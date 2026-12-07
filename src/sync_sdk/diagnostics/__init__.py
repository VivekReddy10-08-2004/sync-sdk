"""Optional, advisory diagnostics for sync failures.

Nothing here changes sync behavior, writes data, or executes a fix. Model
diagnosis is bring-your-own-model and needs the ``http`` extra.
"""

from .config import DiagnosticsConfig
from .dispatcher import DiagnosticDispatcher, capture_incidents
from .incident import Incident, StackFrame, capture_incident, fingerprint
from .investigator import InvestigationLimits, Investigator
from .playbooks import DEFAULT_PLAYBOOKS, Playbook, match_playbook, match_playbooks
from .provider import (
    DiagnosticUnavailable,
    ModelConfig,
    ModelProvider,
    OpenAICompatibleProvider,
)
from .remote import RemoteDiagnosticClient
from .report import DiagnosticReport, Hypothesis, ReportRejected, validate_report
from .sanitize import Sanitizer

__all__ = [
    "DEFAULT_PLAYBOOKS",
    "DiagnosticDispatcher",
    "DiagnosticReport",
    "DiagnosticUnavailable",
    "DiagnosticsConfig",
    "Hypothesis",
    "Incident",
    "InvestigationLimits",
    "Investigator",
    "ModelConfig",
    "ModelProvider",
    "OpenAICompatibleProvider",
    "Playbook",
    "RemoteDiagnosticClient",
    "ReportRejected",
    "Sanitizer",
    "StackFrame",
    "capture_incident",
    "capture_incidents",
    "fingerprint",
    "match_playbook",
    "match_playbooks",
    "validate_report",
]
