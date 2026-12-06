"""Evidence-linked diagnostic reports and their validation."""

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


class DiagnosticReport(BaseModel):
    """Advisory output. Nothing in it is executed automatically.

    ``observed_facts`` always come from the incident, never from a model.
    Everything a model contributes is a hypothesis or a suggestion.
    """

    incident_id: str
    fingerprint: str
    source: ReportSource
    summary: str
    observed_facts: list[str]
    root_cause_hypotheses: list[Hypothesis] = Field(default_factory=list)
    impact: str = ""
    suggested_next_steps: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)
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
    report: DiagnosticReport, incident: Incident, sanitizer: Sanitizer
) -> DiagnosticReport:
    """Check a report against its incident and return a safe copy.

    Hypotheses that cite unknown evidence are removed, and the removal is
    recorded in ``missing_evidence``. A report that mentions a secret, or
    belongs to another incident, is rejected.
    """
    if report.incident_id != incident.incident_id:
        raise ReportRejected("Report does not belong to this incident")
    texts = [
        report.summary,
        report.impact,
        *report.suggested_next_steps,
        *report.missing_evidence,
        *(item.hypothesis for item in report.root_cause_hypotheses),
    ]
    if any(sanitizer.contains_secret(text) for text in texts):
        raise ReportRejected("Report text contains secret-like content")

    known = set(incident.evidence())
    kept: list[Hypothesis] = []
    missing = list(report.missing_evidence)
    for item in report.root_cause_hypotheses:
        unknown = sorted(set(item.evidence_ids) - known)
        if unknown:
            missing.append(
                f"Removed unsupported hypothesis citing unknown evidence {unknown}"
            )
        else:
            kept.append(item)
    return report.model_copy(
        update={
            "root_cause_hypotheses": kept,
            "missing_evidence": missing,
            "observed_facts": incident.observed_facts(),
        }
    )
