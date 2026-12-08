"""Native playbook routing and graceful fallback for optional AI diagnosis."""

import asyncio
from collections.abc import Sequence

from .ai import InvestigationLimits, investigate_embedded
from .incident import Incident
from .playbooks import DEFAULT_PLAYBOOKS, Playbook, match_playbooks
from .provider import DiagnosticUnavailable, ModelProvider
from .remote import RemoteDiagnosticClient
from .report import DiagnosticReport, ReportRejected, validate_report
from .sanitize import Sanitizer

__all__ = ["InvestigationLimits", "Investigator"]


class Investigator:
    """Produce one validated report per incident. Never raises for model faults."""

    def __init__(
        self,
        *,
        provider: ModelProvider | None = None,
        remote: RemoteDiagnosticClient | None = None,
        playbooks: Sequence[Playbook] = DEFAULT_PLAYBOOKS,
        limits: InvestigationLimits | None = None,
        sanitizer: Sanitizer | None = None,
    ):
        if provider is not None and remote is not None:
            raise ValueError("Choose one diagnostic provider or remote investigator")
        self.provider = provider
        self.remote = remote
        self.playbooks = tuple(playbooks)
        self.limits = limits or InvestigationLimits()
        self.sanitizer = sanitizer or Sanitizer()

    async def investigate(
        self, incident: Incident, *, investigate_ambiguous: bool = False
    ) -> DiagnosticReport:
        """Explain an incident. Unambiguous playbook matches stay local.

        When several playbooks match, the report names them all and explains
        with the first. ``investigate_ambiguous=True`` instead asks the
        configured model to weigh the candidates; the model stays read-only
        and the first playbook's report is kept if the model cannot answer.
        """
        matched = match_playbooks(incident, self.playbooks)
        ids = [item.id for item in matched]
        if matched:
            report = validate_report(
                matched[0].report(incident), incident, self.sanitizer
            ).model_copy(update={"matched_playbooks": ids})
            if len(matched) == 1 or not investigate_ambiguous:
                return report
            if self.provider is None and self.remote is None:
                return report.model_copy(
                    update={"unavailable_reason": "No diagnostic model is configured"}
                )
            model = await self._bounded(incident, matched)
            if model.source == "fallback":
                return report.model_copy(
                    update={"unavailable_reason": model.unavailable_reason}
                )
            return model.model_copy(update={"matched_playbooks": ids})
        if self.provider is None and self.remote is None:
            return self._fallback(incident, "No diagnostic model is configured")
        return await self._bounded(incident, [])

    async def _bounded(
        self, incident: Incident, candidates: list[Playbook]
    ) -> DiagnosticReport:
        try:
            async with asyncio.timeout(self.limits.max_elapsed_seconds):
                if self.remote is not None:
                    return await self.remote.investigate_report(
                        incident, candidates, self.sanitizer
                    )
                assert self.provider is not None
                return await investigate_embedded(
                    incident, self.provider, candidates, self.limits, self.sanitizer
                )
        except TimeoutError:
            return self._fallback(incident, "Investigation time budget exhausted")
        except DiagnosticUnavailable as error:
            return self._fallback(incident, self.sanitizer.clean(error.reason))
        except ReportRejected as error:
            return self._fallback(incident, self.sanitizer.clean(str(error)))
        except Exception:  # noqa: BLE001 -- custom provider failures stay advisory
            return self._fallback(incident, "Diagnostic provider failed")

    def _fallback(self, incident: Incident, reason: str) -> DiagnosticReport:
        return DiagnosticReport(
            incident_id=incident.incident_id,
            fingerprint=incident.fingerprint,
            source="fallback",
            summary=self.sanitizer.clean(
                f"{incident.error_type} during {incident.stage}."
            ),
            observed_facts=self.sanitizer.clean_all(incident.observed_facts()),
            impact="Unknown; see the contracts guide for this failure class.",
            suggested_next_steps=[
                "Match the error against the failure taxonomy in docs/contracts.md.",
            ],
            unavailable_reason=reason,
        )
