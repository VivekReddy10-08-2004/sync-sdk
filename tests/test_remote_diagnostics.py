import json
from uuid import uuid4

import httpx
import pytest

from sync_sdk import RetryableError
from sync_sdk.diagnostics import Investigator, RemoteDiagnosticClient, capture_incident


def test_remote_client_requires_secure_endpoint():
    with pytest.raises(ValueError, match="HTTPS"):
        RemoteDiagnosticClient(
            httpx.AsyncClient(base_url="http://diagnostics.internal")
        )


@pytest.mark.parametrize(
    "fault", ["busy", "wrong_id", "fabricated", "remote_text", None]
)
async def test_remote_reports_are_validated_against_returned_evidence(fault):
    requests = []

    def respond(request):
        envelope = json.loads(request.content)
        requests.append(envelope)
        if fault == "busy":
            return httpx.Response(429)
        return httpx.Response(
            200,
            json={
                "version": 1,
                "request_id": str(uuid4())
                if fault == "wrong_id"
                else envelope["request_id"],
                "draft": {
                    "summary": "password=must-not-appear"
                    if fault == "remote_text"
                    else "Check the lock waits.",
                    "root_cause_hypotheses": [
                        {
                            "hypothesis": "Database lock waits may explain overload.",
                            "certainty": "possible",
                            "evidence_ids": [
                                "fact.tool.get_dependency_graph"
                                if fault == "fabricated"
                                else "fact.tool.get_partition_metrics"
                            ],
                        }
                    ],
                    "impact": "",
                    "suggested_next_steps": [],
                    "missing_evidence": [],
                },
                "evidence": [
                    {"tool": "get_partition_metrics", "values": {"lock_wait_ms": 52}}
                ],
            },
        )

    incident = capture_incident(
        RetryableError("raw exception context", reason="overloaded"),
        stage="gateway.apply",
        correlation_id="private-correlation",
        retry=(4, 12.5),
        facts={"lock_wait_ms": 52, "private_field": 999},
    )
    async with httpx.AsyncClient(
        base_url="https://diagnostics.internal",
        transport=httpx.MockTransport(respond),
    ) as http:
        investigator = Investigator(remote=RemoteDiagnosticClient(http))
        report = await investigator.investigate(incident, investigate_ambiguous=True)
    [envelope] = requests
    assert envelope["measurements"] == {"lock_wait_ms": 52, "retry_attempts": 4}
    assert envelope["request_id"] != incident.incident_id
    assert "private-correlation" not in str(envelope)
    assert "raw exception context" not in str(envelope)
    if fault is None:
        assert report.source == "model"
        assert (
            "[fact.tool.get_partition_metrics] lock_wait_ms=52" in report.observed_facts
        )
    else:
        assert report.source == "playbook"
        assert report.playbook_id == "gateway-overloaded"
        assert report.unavailable_reason
        assert "must-not-appear" not in report.model_dump_json()
