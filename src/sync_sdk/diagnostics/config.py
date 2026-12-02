"""Opt-in diagnostics configuration, loadable from any mapping (YAML, TOML, env)."""

from pydantic import BaseModel, Field

from .investigator import InvestigationLimits, Investigator
from .provider import ModelConfig, OpenAICompatibleProvider
from .sanitize import Sanitizer


class DiagnosticsConfig(BaseModel):
    """``enabled`` defaults to False: diagnostics run only when asked for.

    Without ``model``, known failures still get playbook reports and unknown
    ones get fact-only reports.
    """

    enabled: bool = False
    model: ModelConfig | None = None
    investigation: InvestigationLimits = Field(default_factory=InvestigationLimits)

    def build_investigator(
        self, *, sanitizer: Sanitizer | None = None
    ) -> Investigator | None:
        """Return an investigator, or None when diagnostics are disabled."""
        if not self.enabled:
            return None
        provider = OpenAICompatibleProvider(self.model) if self.model else None
        return Investigator(
            provider=provider, limits=self.investigation, sanitizer=sanitizer
        )
