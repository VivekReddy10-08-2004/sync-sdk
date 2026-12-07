"""Authenticated, bounded execution of the read-only investigation agent."""

import asyncio
import hmac
import json
import logging
import os
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass

from fastapi import FastAPI, HTTPException, Request
from langchain.agents import create_agent
from langchain.agents.middleware import (
    ModelCallLimitMiddleware,
    ToolCallLimitMiddleware,
    wrap_model_call,
    wrap_tool_call,
)
from langchain.agents.structured_output import ToolStrategy
from langchain_core.language_models import BaseChatModel
from langchain_core.tools import StructuredTool
from langsmith import tracing_context
from pydantic import BaseModel, ConfigDict, ValidationError

from sync_sdk.diagnostics.ai import DIAGNOSTIC_INSTRUCTIONS
from sync_sdk.diagnostics.incident import sdk_version
from sync_sdk.diagnostics.provider import ModelConfig, OpenAICompatibleProvider
from sync_sdk.diagnostics.remote import (
    DOC_PATHS,
    MAX_REQUEST_BYTES,
    MAX_RESPONSE_BYTES,
    PATH,
    TOOL_FIELDS,
    DocTopic,
    InvestigationRequest,
    InvestigationResult,
    Metric,
    ToolEvidence,
    ToolName,
)
from sync_sdk.diagnostics.report import (
    DiagnosticDraft,
    ReportRejected,
    validate_model_draft,
)
from sync_sdk.diagnostics.sanitize import Sanitizer

from .model import DiagnosticChatModel

EvidenceReader = Callable[[ToolName], Awaitable[Mapping[str, Metric]]]
logger = logging.getLogger(__name__)

TOOL_DESCRIPTIONS: dict[ToolName, str] = {
    "get_queue_state": "Read pending work, congestion, quarantine and queue age.",
    "get_dependency_graph": "Read dependency-block counts and chain depth summaries for this scope.",
    "get_retry_history": "Read retry attempts, counts, rate limits and the observation window.",
    "get_partition_metrics": "Read scoped database lock waits, admission, and throughput.",
    "get_recovery_status": "Read snapshot progress, recovery status and unresolved work.",
    "get_relay_status": "Read relay lag, failures and checkpoint progress.",
    "get_correlated_traces": "Read previously correlated, numeric trace summaries for this incident or scope.",
    "search_sdk_docs": "Read troubleshooting excerpts for the incident's installed SDK version.",
}

KNOWLEDGE: dict[DocTopic, str] = {
    "queue": "Dispatch preserves order within a record. A quarantined or failed prerequisite can stall dependents while independent work proceeds. Inspect dependency failure roots and backlog age.",
    "retry": "Retryable errors persist an exponential retry deadline with jitter. Correlate retry waves, Retry-After and admission rejects before changing capacity.",
    "recovery": "An epoch mismatch or expired history requires snapshot recovery. Keep the replica and outbox. Acknowledged effects can disappear after restore, and uncertain mutations require authoritative reconciliation.",
    "relay": "The relay checkpoints acknowledged publication. Ambiguous broker acknowledgements can produce duplicate events; deduplicate with the stable event ID.",
    "partitions": "Per-partition write ordering can concentrate lock contention on a hot tenant. Compare lock wait, admission rejection and throughput for the affected partition.",
}

SYSTEM_PROMPT = (
    DIAGNOSTIC_INSTRUCTIONS
    + """
Form competing explanations and retrieve the evidence that distinguishes them.
Operational tools have no arguments and are scoped by the host. Select a
topic when retrieving SDK documentation. An unavailable observation is
unknown. A diagnosis needs at least one hypothesis that cites retrieved
operational evidence. Abstain when that evidence is insufficient."""
)


@dataclass(frozen=True)
class Scope:
    """Evidence callback selected by a trusted credential before model execution."""

    reader: EvidenceReader | None = None


class EmptyArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")


@wrap_tool_call
async def validate_tool_arguments(request, handler):
    name, args = request.tool_call["name"], request.tool_call["args"]
    if name == "search_sdk_docs":
        if (
            args.keys() != {"topic"}
            or not isinstance(args["topic"], str)
            or args["topic"] not in DOC_PATHS
        ):
            raise ValueError("Choose an available documentation topic")
    elif name not in TOOL_FIELDS or args:
        raise ValueError("Operational evidence tools have no arguments")
    return await handler(request)


@wrap_model_call
async def limit_model_reply(request, handler):
    reply = await handler(request)
    if (
        sum(len(item.model_dump_json().encode()) for item in reply.result)
        > MAX_RESPONSE_BYTES
    ):
        raise ValueError("Model turn exceeds the byte limit")
    return reply


def _check_labels(incident: InvestigationRequest) -> None:
    sanitizer = Sanitizer()
    if any(
        sanitizer.contains_secret(value)
        for value in [
            incident.sdk_version,
            *incident.evidence.values(),
            *incident.playbooks,
        ]
    ):
        raise HTTPException(422, "Invalid incident labels")


async def _investigate(
    model: BaseChatModel, incident: InvestigationRequest, scope: Scope
) -> InvestigationResult:
    retrieved: dict[ToolName, ToolEvidence] = {}
    cache: dict[ToolName, str] = {}

    async def search_sdk_docs(topic: DocTopic) -> str:
        """Retrieve one version-matched troubleshooting topic from the SDK knowledge library."""
        if incident.sdk_version != sdk_version():
            return "Documentation unavailable for this SDK version."
        prior = retrieved.get("search_sdk_docs")
        topics = list(dict.fromkeys([*(prior.topics if prior else []), topic]))
        item = ToolEvidence(tool="search_sdk_docs", topics=topics)
        retrieved[item.tool] = item
        return f"[{item.citation}] {DOC_PATHS[topic]} — {KNOWLEDGE[topic]}"

    retrieval = asyncio.Lock()

    async def observe(name: ToolName) -> str:
        async with retrieval:
            if name in cache:
                return cache[name]
            values = {
                key: value
                for key, value in incident.measurements.items()
                if key in TOOL_FIELDS[name]
            }
            if scope.reader is not None:
                try:
                    async with asyncio.timeout(2):
                        extra = await scope.reader(name)
                        if extra:
                            checked = ToolEvidence(tool=name, values=dict(extra))
                            values.update(checked.values)
                except Exception:  # noqa: BLE001 -- continue with available evidence
                    logger.debug("Diagnostic evidence unavailable for %s", name)
            evidence = ToolEvidence(tool=name, values=values) if values else None
            if evidence is None:
                cache[name] = "Evidence unavailable."
            else:
                retrieved[name] = evidence
                cache[name] = f"[{evidence.citation}] {evidence.content()}"
            return cache[name]

    def make_tool(name: ToolName) -> StructuredTool:
        async def run() -> str:
            return await observe(name)

        return StructuredTool.from_function(
            coroutine=run,
            name=name,
            description=TOOL_DESCRIPTIONS[name],
            args_schema=EmptyArguments,
        )

    with tracing_context(enabled=False):
        agent = create_agent(
            model=model,
            tools=[
                *(make_tool(name) for name in TOOL_FIELDS if name != "search_sdk_docs"),
                search_sdk_docs,
            ],
            system_prompt=SYSTEM_PROMPT,
            response_format=ToolStrategy(DiagnosticDraft, handle_errors=False),
            middleware=[
                ModelCallLimitMiddleware(run_limit=5, exit_behavior="error"),
                ToolCallLimitMiddleware(run_limit=6, exit_behavior="error"),
                validate_tool_arguments,
                limit_model_reply,
            ],
        )
        result = await agent.ainvoke(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": json.dumps(
                            {
                                "sdk_version": incident.sdk_version,
                                "initial_evidence": incident.evidence,
                                "candidate_playbooks": incident.playbooks,
                            }
                        ),
                    }
                ]
            },
            config={"recursion_limit": 24},
        )
    try:
        draft = validate_model_draft(
            DiagnosticDraft.model_validate(result.get("structured_response")),
            set(incident.evidence) | {item.citation for item in retrieved.values()},
            Sanitizer(),
            required_evidence={
                item.citation for item in retrieved.values() if item.values
            },
        )
    except ReportRejected:
        raise HTTPException(
            422, "Report could not be grounded in retrieved evidence"
        ) from None
    return InvestigationResult(
        version=1,
        request_id=incident.request_id,
        draft=draft,
        evidence=list(retrieved.values()),
    )


def create_app(
    model: BaseChatModel,
    scopes: Mapping[str, Scope],
    *,
    max_concurrency: int = 2,
) -> FastAPI:
    """Build the optional service with one token and evidence binding per scope."""
    if not 1 <= max_concurrency <= 16 or not 1 <= len(scopes) <= 128:
        raise ValueError("Invalid service admission limits")
    if any(not re.fullmatch(r"[A-Za-z0-9_.~-]{32,128}", secret) for secret in scopes):
        raise ValueError("Diagnostics tokens must be 32–128 URL-safe ASCII characters")
    configured = tuple(
        (token.encode(), scope, asyncio.Semaphore(1)) for token, scope in scopes.items()
    )
    capacity = asyncio.Semaphore(max_concurrency)
    app = FastAPI(title="Sync SDK diagnostics")

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(PATH, response_model=InvestigationResult)
    async def investigate(request: Request) -> InvestigationResult:
        authorization = request.headers.get("Authorization", "")
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not 32 <= len(token) <= 128:
            raise HTTPException(401, "Authentication required")
        supplied = token.encode()
        scope_entry = next(
            (
                (scope, slots)
                for secret, scope, slots in configured
                if hmac.compare_digest(secret, supplied)
            ),
            None,
        )
        if scope_entry is None:
            raise HTTPException(401, "Authentication required")
        scope, slots = scope_entry
        if capacity.locked() or slots.locked():
            raise HTTPException(429, "Diagnostics capacity exhausted")

        async with capacity, slots:
            try:
                async with asyncio.timeout(20):
                    body = bytearray()
                    async for chunk in request.stream():
                        if len(body) + len(chunk) > MAX_REQUEST_BYTES:
                            raise HTTPException(413, "Incident exceeds the byte limit")
                        body.extend(chunk)
                    try:
                        incident = InvestigationRequest.model_validate_json(body)
                    except ValidationError:
                        raise HTTPException(422, "Invalid v1 incident") from None
                    _check_labels(incident)
                    return await _investigate(model, incident, scope)
            except TimeoutError:
                raise HTTPException(504, "Investigation deadline expired") from None
            except HTTPException:
                raise
            except Exception:  # noqa: BLE001 -- model and framework errors stay private
                logger.debug("Diagnostic investigation failed")
                raise HTTPException(503, "Investigation failed") from None

    return app


def from_env() -> FastAPI:
    """Standalone entry point. Embedders can supply their own model and evidence."""
    token = os.environ["SYNC_DIAGNOSTICS_TOKEN"]
    provider = OpenAICompatibleProvider(
        ModelConfig(
            base_url=os.environ["SYNC_DIAGNOSTICS_MODEL_URL"],
            model=os.environ["SYNC_DIAGNOSTICS_MODEL"],
            api_key_env=os.getenv("SYNC_DIAGNOSTICS_MODEL_KEY_ENV"),
            allow_http_loopback=os.getenv("SYNC_DIAGNOSTICS_MODEL_ALLOW_LOOPBACK")
            == "1",
        )
    )
    return create_app(DiagnosticChatModel(provider=provider), {token: Scope()})
