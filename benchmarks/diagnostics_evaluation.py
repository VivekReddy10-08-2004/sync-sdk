"""Compare native diagnostics with scripted replies through the embedded path."""

import argparse
import asyncio
import json
import os
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

from sync_sdk.diagnostics import (
    DiagnosticUnavailable,
    Incident,
    InvestigationLimits,
    Investigator,
    ModelConfig,
    OpenAICompatibleProvider,
    RemoteDiagnosticClient,
)

CORPUS = Path(__file__).with_name("diagnostic_incidents_v1.jsonl")


class Case(BaseModel):
    version: Literal[1]
    id: str
    split: Literal["development", "holdout"]
    ground_truth: str
    incident: Incident
    playbooks: list[str]
    model_reply: dict | None = None
    expected_model_evidence: list[str] = Field(default_factory=list)


class ReplayProvider:
    def __init__(self, reply: dict | None) -> None:
        self.reply = reply
        self.calls = 0

    async def complete(self, messages: list[dict[str, str]]) -> str:
        self.calls += 1
        if self.reply is None:
            raise DiagnosticUnavailable("Scripted fixture contains no reply")
        return json.dumps(self.reply)


async def evaluate(
    path: Path,
    split: str | None = None,
    *,
    hosted: Investigator | None = None,
    live_embedded: Investigator | None = None,
) -> list[dict]:
    results = []
    with path.open(encoding="utf-8") as lines:
        cases = [Case.model_validate_json(line) for line in lines if line.strip()]
    for case in cases:
        if split is not None and case.split != split:
            continue
        replay = ReplayProvider(case.model_reply)
        native = await Investigator().investigate(case.incident)
        embedded = await Investigator(
            provider=replay, limits=InvestigationLimits(max_model_calls=1)
        ).investigate(case.incident, investigate_ambiguous=True)
        evidence = (
            sorted(
                {
                    item
                    for h in embedded.root_cause_hypotheses
                    for item in h.evidence_ids
                }
            )
            if embedded.source == "model"
            else []
        )
        expected_playbook = case.playbooks[0] if case.playbooks else None
        expected_source = (
            "model"
            if case.expected_model_evidence
            else "playbook"
            if case.playbooks
            else "fallback"
        )
        results.append(
            {
                "case": case.id,
                "split": case.split,
                "ground_truth": case.ground_truth,
                "rules_source": native.source,
                "matched_playbooks": native.matched_playbooks,
                "replay_source": embedded.source,
                "replay_calls": replay.calls,
                "replay_evidence": evidence,
                "passed": (
                    native.matched_playbooks == case.playbooks
                    and native.playbook_id == expected_playbook
                    and native.source
                    == ("playbook" if expected_playbook else "fallback")
                    and embedded.source == expected_source
                    and replay.calls == int(len(case.playbooks) != 1)
                    and evidence == sorted(case.expected_model_evidence)
                ),
            }
        )
        for mode, investigator in (("hosted", hosted), ("embedded", live_embedded)):
            if investigator is None:
                continue
            started = time.perf_counter()
            report = await investigator.investigate(
                case.incident, investigate_ambiguous=True
            )
            results[-1][mode] = {
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                "source": report.source,
                "summary": report.summary,
                "hypotheses": [
                    item.model_dump() for item in report.root_cause_hypotheses
                ],
                "suggested_next_steps": report.suggested_next_steps,
                "missing_evidence": report.missing_evidence,
                "unavailable_reason": report.unavailable_reason,
            }
    return results


async def evaluate_hosted(
    path: Path,
    split: str | None,
    url: str,
    token: str,
    live_embedded: Investigator | None = None,
) -> list[dict]:
    import httpx

    async with httpx.AsyncClient(
        base_url=url, headers={"Authorization": f"Bearer {token}"}
    ) as http:
        hosted = Investigator(
            remote=RemoteDiagnosticClient(http, allow_http_loopback=True)
        )
        return await evaluate(path, split, hosted=hosted, live_embedded=live_embedded)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", type=Path, default=CORPUS)
    parser.add_argument("--split", choices=("development", "holdout"))
    parser.add_argument(
        "--service-url",
        help="Also evaluate an approved service using SYNC_DIAGNOSTICS_TOKEN",
    )
    parser.add_argument(
        "--model-config",
        type=Path,
        help="Also evaluate embedded BYOM using a ModelConfig JSON file",
    )
    args = parser.parse_args(argv)
    mode = "scripted_replay"
    live_embedded = None
    if args.model_config:
        config = ModelConfig.model_validate_json(args.model_config.read_bytes())
        live_embedded = Investigator(provider=OpenAICompatibleProvider(config))
        mode += "_and_embedded"
    if args.service_url:
        token = os.getenv("SYNC_DIAGNOSTICS_TOKEN")
        if not token:
            parser.error("--service-url requires SYNC_DIAGNOSTICS_TOKEN")
        rows = asyncio.run(
            evaluate_hosted(
                args.corpus, args.split, args.service_url, token, live_embedded
            )
        )
        mode += "_and_hosted"
    else:
        rows = asyncio.run(
            evaluate(args.corpus, args.split, live_embedded=live_embedded)
        )
    print(json.dumps({"mode": mode, "cases": rows}, indent=2))
    return 0 if rows and all(row["passed"] for row in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
