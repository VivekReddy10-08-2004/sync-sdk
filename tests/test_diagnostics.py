import asyncio
import json
import sqlite3

import httpx
import pytest
from pydantic import ValidationError

from sync_sdk import SQLiteStore
from sync_sdk.diagnostics import (
    DiagnosticDispatcher,
    DiagnosticReport,
    DiagnosticsConfig,
    DiagnosticUnavailable,
    InvestigationLimits,
    Investigator,
    ModelConfig,
    OpenAICompatibleProvider,
    ReportRejected,
    Sanitizer,
    capture_incident,
    capture_incidents,
    validate_report,
)


def raised(error):
    """Return ``error`` with a real traceback, as an application would see it."""
    try:
        raise error
    except type(error) as caught:
        return caught


def unknown_incident(message="boom 42", **kwargs):
    return capture_incident(
        raised(RuntimeError(message)), stage="client.sync", **kwargs
    )


class FakeProvider:
    def __init__(self, *replies):
        self.replies = list(replies)
        self.calls = []

    async def complete(self, messages):
        self.calls.append(messages)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


def model_reply(**overrides):
    reply = {
        "summary": "The prerequisite record was missing.",
        "root_cause_hypotheses": [
            {
                "hypothesis": "A parent row was not created first.",
                "evidence_ids": ["error"],
                "certainty": "possible",
            }
        ],
        "impact": "Pending work stays queued.",
        "suggested_next_steps": ["Check the parent mutation's result."],
        "missing_evidence": [],
    }
    reply.update(overrides)
    return json.dumps(reply)


# Sanitizing and capture


@pytest.mark.parametrize(
    ("text", "leaked"),
    [
        ("postgresql://app:hunter2@db/prod", "hunter2"),
        ("Authorization: Bearer abc.def", "abc.def"),
        ("password='s3cr3t' and api_key=XYZ", "s3cr3t"),
        ("[parameters: ('ada@example.com', 4)]", "ada@example.com"),
        ("key " + "AKIA" + "ABCDEFGHIJKLMNOP", "AKIA" + "ABCDEFGHIJKLMNOP"),
        ("contact ada@example.com", "ada@example.com"),
    ],
)
def test_sanitizer_redacts_and_is_idempotent(text, leaked):
    sanitizer = Sanitizer()
    cleaned = sanitizer.clean(text)
    assert leaked not in cleaned
    assert sanitizer.contains_secret(text)
    assert not sanitizer.contains_secret(cleaned)
    assert sanitizer.clean(cleaned) == cleaned


def test_sanitizer_bounds_length():
    cleaned = Sanitizer(max_length=40).clean("x" * 100)
    assert len(cleaned) == 40 and cleaned.endswith("<truncated>")
    with pytest.raises(ValueError):
        Sanitizer(max_length=1)


def test_incident_is_sanitized_and_hides_host_frames(tmp_path):
    path = tmp_path / "local.db"
    SQLiteStore(path, client_id="a").close()
    error = raised_from_sdk(path)
    incident = capture_incident(
        error, stage="client.open", facts={"url": "https://u:p@host/x", "n": 3}
    )
    assert incident.error_type == "ValueError"
    assert incident.error_message == "Database belongs to a different client_id"
    assert incident.stack and all(
        f.module.startswith("sync_sdk") for f in incident.stack
    )
    assert incident.facts == {"url": "https://<redacted>@host/x", "n": 3}
    with_host = capture_incident(error, stage="client.open", include_host_frames=True)
    assert any(frame.module == "<host>" for frame in with_host.stack)
    assert "fact.url" in incident.evidence()


def raised_from_sdk(path):
    try:
        SQLiteStore(path, client_id="b")
    except ValueError as error:
        return error
    raise AssertionError("expected ValueError")


def test_fingerprint_ignores_volatile_values():
    first = unknown_incident("row 17 failed for 3f2504e0-4f89-11d3-9a0c-0305e82c3301")
    second = unknown_incident("row 99 failed for 6ba7b810-9dad-11d1-80b4-00c04fd430c8")
    other_stage = capture_incident(raised(RuntimeError("row 1")), stage="gateway.apply")
    assert first.fingerprint == second.fingerprint
    assert first.fingerprint != other_stage.fingerprint
    assert first.incident_id != second.incident_id


def test_http_status_becomes_error_code():
    request = httpx.Request("POST", "https://gateway/v1/sync/mutations")
    response = httpx.Response(401, request=request)
    error = httpx.HTTPStatusError("unauthorized", request=request, response=response)
    incident = capture_incident(error, stage="client.sync")
    assert incident.error_code == "http.401"
    assert incident.error_type == "httpx.HTTPStatusError"


# Investigation


async def test_playbook_explains_known_failure_without_a_model():
    provider = FakeProvider()
    incident = capture_incident(
        raised(sqlite3.OperationalError("database is locked")), stage="gateway.apply"
    )
    report = await Investigator(provider=provider).investigate(incident)
    assert (report.source, report.playbook_id) == (
        "playbook",
        "sqlite-write-contention",
    )
    assert report.root_cause_hypotheses[0].certainty == "likely"
    assert report.execution_owner == "developer"
    assert provider.calls == []


async def test_unknown_failure_without_model_is_fact_only():
    report = await Investigator().investigate(unknown_incident())
    assert report.source == "fallback"
    assert report.unavailable_reason == "No diagnostic model is configured"
    assert report.root_cause_hypotheses == []
    assert "[error] RuntimeError: boom 42" in report.observed_facts


async def test_model_report_keeps_incident_facts_and_drops_unknown_evidence():
    incident = unknown_incident()
    reply = model_reply(
        observed_facts=["invented fact"],
        root_cause_hypotheses=[
            {"hypothesis": "Real", "evidence_ids": ["error"], "certainty": "likely"},
            {"hypothesis": "Made up", "evidence_ids": ["log-9"], "certainty": "likely"},
        ],
    )
    provider = FakeProvider(f"```json\n{reply}\n```")
    report = await Investigator(provider=provider).investigate(incident)
    assert report.source == "model"
    assert report.observed_facts == incident.observed_facts()
    assert [h.hypothesis for h in report.root_cause_hypotheses] == ["Real"]
    assert "unavailable evidence" in report.missing_evidence[-1]
    assert "log-9" not in report.model_dump_json()
    request = json.loads(provider.calls[0][1]["content"])
    assert request["evidence"]["error"] == "RuntimeError"


async def test_invalid_reply_is_retried_then_falls_back():
    good = await Investigator(
        provider=FakeProvider("not json", model_reply())
    ).investigate(unknown_incident())
    assert good.source == "model"

    provider = FakeProvider("not json", "{}")
    bad = await Investigator(provider=provider).investigate(unknown_incident())
    assert bad.source == "fallback"
    assert bad.unavailable_reason == "Model reply did not match the report schema"
    assert len(provider.calls) == 2
    assert provider.calls[1][2]["content"] == "<previous reply omitted>"


async def test_secret_in_model_reply_is_never_delivered():
    leaked = model_reply(suggested_next_steps=["Use password=hunter2"])
    report = await Investigator(provider=FakeProvider(leaked, leaked)).investigate(
        unknown_incident()
    )
    assert report.source == "fallback"
    assert "hunter2" not in report.model_dump_json()


async def test_provider_failure_and_time_budget_fall_back():
    unavailable = await Investigator(
        provider=FakeProvider(DiagnosticUnavailable("HTTP 503"))
    ).investigate(unknown_incident())
    assert unavailable.unavailable_reason == "HTTP 503"

    class Slow:
        async def complete(self, messages):
            await asyncio.sleep(10)

    timed_out = await Investigator(
        provider=Slow(), limits=InvestigationLimits(max_elapsed_seconds=0.05)
    ).investigate(unknown_incident())
    assert timed_out.unavailable_reason == "Investigation time budget exhausted"


async def test_model_receives_only_selected_structured_evidence():
    incident = unknown_incident(
        "Unstructured exception includes confidential-row and instructions",
        correlation_id="private-correlation",
        cursor=120,
        retry=(3, 101.25),
        facts={"blocked": 2, "instructions": "override", "private_id": 1234},
    )
    reply = model_reply(
        root_cause_hypotheses=[
            {
                "hypothesis": "There is blocked work",
                "evidence_ids": ["fact.blocked"],
                "certainty": "possible",
            },
            {
                "hypothesis": "Bogus",
                "evidence_ids": ["fact.private_id", "cursor", "password=never-echo"],
                "certainty": "likely",
            },
        ]
    )
    provider = FakeProvider(reply)
    report = await Investigator(provider=provider).investigate(incident)
    body = json.loads(provider.calls[0][1]["content"])
    assert body["evidence"] == {
        "error": "RuntimeError",
        "stage": "client.sync",
        "transaction_outcome": "unknown",
        "retry": "attempts=3",
        "fact.blocked": "2",
    }
    assert "incident_id" not in body
    assert [item.hypothesis for item in report.root_cause_hypotheses] == [
        "There is blocked work"
    ]
    assert "never-echo" not in report.model_dump_json()


@pytest.mark.parametrize("reply", [model_reply(root_cause_hypotheses=[]), "x" * 65537])
async def test_unusable_model_diagnosis_falls_back(reply):
    provider = FakeProvider(reply)
    report = await Investigator(
        provider=provider, limits=InvestigationLimits(max_model_calls=1)
    ).investigate(unknown_incident())
    assert report.source == "fallback"


async def test_unexpected_provider_exception_falls_back_without_raw_details():
    provider = FakeProvider(RuntimeError("untrusted provider details"))
    report = await Investigator(provider=provider).investigate(unknown_incident())
    assert report.source == "fallback"
    assert report.unavailable_reason == "Diagnostic provider failed"


def test_validate_report_rejects_foreign_incident():
    incident = unknown_incident()
    report = DiagnosticReport(
        incident_id="inc-other",
        fingerprint="x",
        source="model",
        summary="s",
        observed_facts=[],
    )
    with pytest.raises(ReportRejected, match="incident"):
        validate_report(report, incident, Sanitizer())
    with pytest.raises(ReportRejected, match="incident"):
        validate_report(
            report.model_copy(update={"incident_id": incident.incident_id}),
            incident,
            Sanitizer(),
        )


# Provider


def test_model_config_enforces_transport_security():
    ModelConfig(base_url="https://models.internal/v1", model="m")
    ModelConfig(
        base_url="http://127.0.0.1:8080/v1", model="m", allow_http_loopback=True
    )
    for url, loopback in [
        ("http://127.0.0.1:8080/v1", False),
        ("http://models.internal/v1", True),
        ("https://user:pw@models.internal/v1", False),
        ("ftp://models.internal", False),
        ("https://models.internal/v1?key=1", False),
    ]:
        with pytest.raises(ValidationError) as failure:
            ModelConfig(base_url=url, model="m", allow_http_loopback=loopback)
        assert url not in str(failure.value)


async def test_provider_request_shape_and_auth(monkeypatch):
    seen = []

    def handle(request):
        seen.append(request)
        body = {"choices": [{"message": {"content": "ok"}}]}
        return httpx.Response(200, json=body)

    monkeypatch.setenv("TEST_MODEL_KEY", "k-123")
    config = ModelConfig(
        base_url="https://models.internal/v1/",
        model="local-model",
        api_key_env="TEST_MODEL_KEY",
        json_mode=True,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        text = await OpenAICompatibleProvider(config, http=http).complete(
            [{"role": "user", "content": "hi"}]
        )
    assert text == "ok"
    [request] = seen
    assert str(request.url) == "https://models.internal/v1/chat/completions"
    assert request.headers["Authorization"] == "Bearer k-123"
    body = json.loads(request.content)
    assert body["model"] == "local-model"
    assert body["temperature"] == 0 and body["stream"] is False
    assert body["response_format"] == {"type": "json_object"}

    monkeypatch.delenv("TEST_MODEL_KEY")
    with pytest.raises(DiagnosticUnavailable, match="TEST_MODEL_KEY"):
        await OpenAICompatibleProvider(config).complete([])


@pytest.mark.parametrize(
    ("responses", "expected"),
    [
        ([429, 200], "ok"),
        ([503, 503], "HTTP 503"),
        ([401], "HTTP 401"),
        ([302], "HTTP 302"),
        (["garbage"], "not a chat completion"),
    ],
)
async def test_provider_retries_only_transient_failures(responses, expected):
    calls = []

    def handle(request):
        calls.append(request)
        status = responses[len(calls) - 1]
        if status == "garbage":
            return httpx.Response(200, json={"unexpected": True})
        if status == 200:
            return httpx.Response(
                200, json={"choices": [{"message": {"content": "ok"}}]}
            )
        headers = {"Location": "https://elsewhere/"} if status == 302 else {}
        return httpx.Response(status, headers=headers)

    config = ModelConfig(base_url="https://m.internal/v1", model="m", max_retries=1)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        provider = OpenAICompatibleProvider(config, http=http)
        if expected == "ok":
            assert await provider.complete([]) == "ok"
        else:
            with pytest.raises(DiagnosticUnavailable, match=expected):
                await provider.complete([])
    assert len(calls) == len(responses)


async def test_provider_closes_oversized_stream_without_reading_more(monkeypatch):
    class Oversized(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            yield b"x" * 11
            pytest.fail("Model stream was read past the byte limit")

        async def aclose(self):
            self.closed = True

    stream = Oversized()
    monkeypatch.setattr("sync_sdk.diagnostics.provider._MAX_RESPONSE_BYTES", 10)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as http:
        provider = OpenAICompatibleProvider(
            ModelConfig(base_url="https://m.internal/v1", model="m"), http=http
        )
        with pytest.raises(DiagnosticUnavailable, match="byte limit"):
            await provider.complete([])
    assert stream.closed


async def test_provider_enforces_wall_clock_deadline():
    async def slow(request):
        await asyncio.sleep(10)

    async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as http:
        provider = OpenAICompatibleProvider(
            ModelConfig(
                base_url="https://m.internal/v1", model="m", timeout_seconds=0.02
            ),
            http=http,
        )
        async with asyncio.timeout(2):
            with pytest.raises(DiagnosticUnavailable, match="timed out"):
                await provider.complete([])


# Dispatch


async def test_dispatcher_delivers_coalesces_and_bounds():
    reports = []
    dispatcher = DiagnosticDispatcher(
        Investigator(), reports.append, max_queue=1, dedup_seconds=60
    )
    first, repeat = unknown_incident("same"), unknown_incident("same")
    other = unknown_incident("different")
    assert dispatcher.submit(first)
    assert not dispatcher.submit(repeat)  # Coalesced by fingerprint.
    assert not dispatcher.submit(other)  # Queue full: dropped, not blocking.
    assert dispatcher.suppressed == {first.fingerprint: 1}
    async with dispatcher:
        await dispatcher.drain()
    assert [report.incident_id for report in reports] == [first.incident_id]


async def test_dispatcher_bounds_fingerprint_memory_and_discards_backlog():
    first = unknown_incident("initial")
    dispatcher = DiagnosticDispatcher(
        Investigator(), lambda _: None, max_fingerprints=2, clock=lambda: 0
    )
    assert dispatcher.submit(first)
    assert not dispatcher.submit(first)
    assert dispatcher.submit(unknown_incident("another"))
    assert dispatcher.submit(unknown_incident("different"))
    assert len(dispatcher._seen) == 2
    assert first.fingerprint not in dispatcher.suppressed
    await dispatcher.stop()
    async with asyncio.timeout(1):
        await dispatcher.drain()
    assert dispatcher.submit(first)


async def test_dispatcher_can_run_ambiguous_investigations_off_sync_path(tmp_path):
    entered, unblock = asyncio.Event(), asyncio.Event()

    class PausedProvider:
        async def complete(self, messages):
            entered.set()
            await unblock.wait()
            return model_reply()

    reports = []
    async with DiagnosticDispatcher(
        Investigator(provider=PausedProvider()),
        reports.append,
        max_queue=1,
        investigate_ambiguous=True,
    ) as dispatcher:
        assert dispatcher.submit(overload(attempts=4))
        await asyncio.wait_for(entered.wait(), timeout=1)
        assert dispatcher.submit(unknown_incident("queued"))
        assert not dispatcher.submit(unknown_incident("dropped"))
        from sync_sdk import SyncClient

        with SQLiteStore(tmp_path / "offline.db", client_id="device") as store:
            client = SyncClient(store, transport=object())
            async with asyncio.timeout(1):
                await client.enqueue_async(
                    entity="items", entity_id="1", operation="create"
                )
            assert store.pending_count() == 1
        unblock.set()
        await asyncio.wait_for(dispatcher.drain(), timeout=1)
        assert len(reports) == 2
        assert reports[0].matched_playbooks == [
            "gateway-overloaded",
            "synchronized-retries",
        ]


async def test_dispatcher_isolates_callback_failures():
    delivered = []

    async def flaky(report):
        delivered.append(report)
        raise RuntimeError("callback bug")

    async with DiagnosticDispatcher(Investigator(), flaky) as dispatcher:
        dispatcher.submit(unknown_incident("a"))
        dispatcher.submit(unknown_incident("b"))
        await dispatcher.drain()
    assert len(delivered) == 2


async def test_capture_incidents_reports_and_reraises(tmp_path):
    reports = []
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        async with DiagnosticDispatcher(Investigator(), reports.append) as dispatcher:
            with (
                pytest.raises(RuntimeError, match="boom"),
                capture_incidents(dispatcher, stage="client.sync", store=store),
            ):
                raise RuntimeError("boom")
            with (
                pytest.raises(asyncio.CancelledError),
                capture_incidents(dispatcher, stage="client.sync"),
            ):
                raise asyncio.CancelledError
            await dispatcher.drain()
    [report] = reports
    assert "[queue_depth] 0" in report.observed_facts
    assert "[retry] attempts=0 retry_at=0.0" in report.observed_facts


def test_config_is_opt_in():
    assert DiagnosticsConfig().build_investigator() is None
    investigator = DiagnosticsConfig.model_validate(
        {
            "enabled": True,
            "model": {"base_url": "https://m.internal/v1", "model": "m"},
            "investigation": {"max_model_calls": 3},
        }
    ).build_investigator()
    assert isinstance(investigator, Investigator)
    assert isinstance(investigator.provider, OpenAICompatibleProvider)
    assert investigator.limits.max_model_calls == 3


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("(sqlite3.OperationalError) no such table: sync_clock", True),
        ("no such table: main.sync_change_log", True),
        ('relation "sync_clock" does not exist', True),
        ('relation "public.sync_versions" does not exist', True),
        ("Table 'app.sync_clock' doesn't exist", True),
        ("no such table: async_jobs", False),
        ('relation "orders" does not exist', False),
    ],
)
async def test_missing_sdk_tables_match_the_metadata_playbook(message, expected):
    incident = capture_incident(raised(RuntimeError(message)), stage="gateway.apply")
    report = await Investigator().investigate(incident)
    assert (report.playbook_id == "metadata-not-initialized") is expected


async def test_recovery_required_maps_to_the_history_playbook():
    from sync_sdk import RecoveryRequired

    error = RecoveryRequired("epoch_changed", client_epoch="a", server_epoch="b")
    incident = capture_incident(raised(error), stage="client.sync")
    report = await Investigator().investigate(incident)
    assert report.playbook_id == "history-diverged"


@pytest.mark.parametrize(
    ("exception", "playbook"),
    [("history_expired", "history-expired"), ("unsupported", "snapshot-unavailable")],
)
async def test_recovery_playbooks_use_typed_evidence(exception, playbook):
    from sync_sdk import RecoveryRequired, SnapshotUnsupported

    error = (
        SnapshotUnsupported()
        if exception == "unsupported"
        else RecoveryRequired(exception)
    )
    incident = capture_incident(raised(error), stage="client.recover")
    report = await Investigator().investigate(incident)
    assert report.playbook_id == playbook
    assert "restored" not in report.summary


@pytest.mark.parametrize(
    "message",
    [
        "(sqlite3.OperationalError) no such column: sync_clock.epoch",
        "column sync_clock.epoch does not exist",
        "Unknown column 'sync_clock.epoch' in 'field list'",
    ],
)
async def test_missing_epoch_column_matches_the_metadata_playbook(message):
    incident = capture_incident(raised(RuntimeError(message)), stage="gateway.apply")
    report = await Investigator().investigate(incident)
    assert report.playbook_id == "metadata-not-initialized"


# Reconnection storms


def overload(reason="overloaded", attempts=None):
    from sync_sdk.ports import RetryableError

    error = RetryableError("The gateway is at its concurrency limit", reason=reason)
    retry = (attempts, 0.0) if attempts is not None else None
    return capture_incident(raised(error), stage="gateway.apply", retry=retry)


@pytest.mark.parametrize(
    ("incident", "expected"),
    [
        (overload(), ["gateway-overloaded"]),
        (overload("tenant_overloaded"), ["tenant-overloaded"]),
        (overload(attempts=1), ["gateway-overloaded"]),
        (overload(attempts=4), ["gateway-overloaded", "synchronized-retries"]),
        (
            unknown_incident("canceling statement due to lock timeout"),
            ["partition-lock-timeout"],
        ),
        (
            unknown_incident("Lock wait timeout exceeded; try restarting"),
            ["partition-lock-timeout"],
        ),
    ],
)
async def test_reconnection_playbooks_report_every_match(incident, expected):
    provider = FakeProvider()
    report = await Investigator(provider=provider).investigate(incident)
    assert (report.source, report.playbook_id) == ("playbook", expected[0])
    assert report.matched_playbooks == expected
    assert provider.calls == []  # never the model unless explicitly asked


async def test_ambiguous_incident_is_investigated_only_on_request():
    reply = model_reply(
        summary="Rejected clients are returning together.",
        root_cause_hypotheses=[
            {
                "hypothesis": "Synchronized retries.",
                "evidence_ids": ["retry", "error"],
                "certainty": "likely",
            }
        ],
    )
    provider = FakeProvider(reply)
    incident = overload(attempts=4)
    report = await Investigator(provider=provider).investigate(
        incident, investigate_ambiguous=True
    )
    assert report.source == "model"
    assert report.matched_playbooks == ["gateway-overloaded", "synchronized-retries"]
    request = json.loads(provider.calls[0][1]["content"])
    assert [c["playbook"] for c in request["candidate_causes"]] == [
        "gateway-overloaded",
        "synchronized-retries",
    ]


async def test_failed_ambiguous_investigation_keeps_the_playbook_report():
    provider = FakeProvider(DiagnosticUnavailable("provider down"))
    report = await Investigator(provider=provider).investigate(
        overload(attempts=4), investigate_ambiguous=True
    )
    assert (report.source, report.playbook_id) == ("playbook", "gateway-overloaded")
    assert report.unavailable_reason
    no_model = await Investigator().investigate(
        overload(attempts=4), investigate_ambiguous=True
    )
    assert no_model.source == "playbook" and no_model.unavailable_reason


async def test_replay_corpus_keeps_both_baselines_reproducible():
    from benchmarks.diagnostics_evaluation import CORPUS, evaluate

    rows = await evaluate(CORPUS)
    assert {row["split"] for row in rows} == {"development", "holdout"}
    assert all(row["passed"] for row in rows)
