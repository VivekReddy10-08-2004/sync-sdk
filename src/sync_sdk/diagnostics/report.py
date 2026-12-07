"""Evidence-linked diagnostic reports and their validation."""

from collections.abc import Collection
from typing import Literal

from pydantic import BaseModel, Field

from .incident import Incident
from .sanitize import Sanitizer

Certainty = Literal["likely", "possible"]
ReportSource = Literal["playbook", "model", "fallback"]


class Hypothesis(BaseModel):
    hypothesis: str
    evidence_ids: list[str] = Field(min_length=1)
    certainty: Certainty


class DiagnosticDraft(BaseModel):
    """Shared model output for embedded and hosted investigation."""

    summary: str
    root_cause_hypotheses: list[Hypothesis] = Field(default_factory=list)
    impact: str = ""
    suggested_next_steps: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)


class DiagnosticReport(DiagnosticDraft):
    """Advisory output. Nothing in it is executed automatically.

    ``observed_facts`` always come from the incident, never from a model.
    Everything a model contributes is a hypothesis or a suggestion.
    """

    incident_id: str
    fingerprint: str
    source: ReportSource
    observed_facts: list[str]
    references: list[str] = Field(default_factory=list)
    playbook_id: str | None = None
    matched_playbooks: list[str] = Field(default_factory=list)
    """Every playbook that matched; more than one means the cause is ambiguous."""
    unavailable_reason: str | None = None
    """Why model diagnosis did not run or was not used, if it did not."""
    execution_owner: Literal["developer"] = "developer"


class ReportRejected(ValueError):
    """A report failed validation and must not be delivered."""


def validate_report(
    report: DiagnosticReport,
    incident: Incident,
    sanitizer: Sanitizer,
    *,
    evidence_ids: Collection[str] | None = None,
) -> DiagnosticReport:
    """Check a report against its incident and return a safe copy.

    Hypotheses that cite unknown evidence are removed, and the removal is
    recorded in ``missing_evidence``. A report that mentions a secret, or
    belongs to another incident, is rejected.
    """
    if (
        report.incident_id != incident.incident_id
        or report.fingerprint != incident.fingerprint
    ):
        raise ReportRejected("Report does not belong to this incident")
    metadata = [
        *report.references,
        *report.matched_playbooks,
        report.playbook_id or "",
        report.unavailable_reason or "",
    ]
    if any(sanitizer.contains_secret(text) for text in metadata):
        raise ReportRejected("Report text contains secret-like content")

    known = set(incident.evidence())
    if evidence_ids is not None:
        known.intersection_update(evidence_ids)
    return _validated_citations(report, known, sanitizer).model_copy(
        update={"observed_facts": sanitizer.clean_all(incident.observed_facts())}
    )


def _validated_citations[T: DiagnosticDraft](
    draft: T, known: set[str], sanitizer: Sanitizer
) -> T:
    texts = [
        draft.summary,
        draft.impact,
        *draft.suggested_next_steps,
        *draft.missing_evidence,
        *(item.hypothesis for item in draft.root_cause_hypotheses),
    ]
    if any(sanitizer.contains_secret(text) for text in texts):
        raise ReportRejected("Report text contains secret-like content")
    kept = [
        item
        for item in draft.root_cause_hypotheses
        if known.issuperset(item.evidence_ids)
    ]
    missing = list(draft.missing_evidence)
    removed = len(draft.root_cause_hypotheses) - len(kept)
    if removed:
        missing.append(f"Removed {removed} hypotheses with unavailable evidence.")
    return draft.model_copy(
        update={
            "root_cause_hypotheses": kept,
            "missing_evidence": missing,
        }
    )


def validate_model_draft(
    draft: DiagnosticDraft,
    evidence_ids: Collection[str],
    sanitizer: Sanitizer,
    *,
    required_evidence: Collection[str] | None = None,
) -> DiagnosticDraft:
    checked = _validated_citations(draft, set(evidence_ids), sanitizer)
    if not checked.root_cause_hypotheses:
        raise ReportRejected("Model gave no hypothesis citing available evidence")
    if required_evidence is not None and not any(
        not set(item.evidence_ids).isdisjoint(required_evidence)
        for item in checked.root_cause_hypotheses
    ):
        raise ReportRejected(
            "Model gave no hypothesis citing retrieved operational evidence"
        )
    return checked


def model_report(
    incident: Incident,
    draft: DiagnosticDraft,
    evidence_ids: Collection[str],
    sanitizer: Sanitizer,
    *,
    required_evidence: Collection[str] | None = None,
) -> DiagnosticReport:
    checked = validate_model_draft(
        draft,
        set(incident.evidence()).intersection(evidence_ids),
        sanitizer,
        required_evidence=required_evidence,
    )
    return DiagnosticReport(
        incident_id=incident.incident_id,
        fingerprint=incident.fingerprint,
        source="model",
        observed_facts=sanitizer.clean_all(incident.observed_facts()),
        **checked.model_dump(),
    )
