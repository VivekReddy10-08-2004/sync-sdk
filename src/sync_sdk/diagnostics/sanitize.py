"""Redact secrets and personal data from text before it leaves the process.

Redaction is pattern based. It removes the common shapes of credentials that
appear in exception messages, but it cannot recognize every secret. Incident
capture therefore excludes payloads and source code by default, and sanitizing
is a second line of defense, not the only one.
"""

import re
from collections.abc import Iterable
from dataclasses import dataclass, field

REDACTED = "<redacted>"
_TRUNCATED = " <truncated>"

_DEFAULT_PATTERNS: tuple[tuple[str, str], ...] = (
    # user:password@ in any URL.
    (
        r"(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*://)[^\s/@:]+:[^\s/@]+@",
        r"\g<scheme><redacted>@",
    ),
    # Authorization headers and bearer tokens.
    (r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/\-]+=*", r"\1 <redacted>"),
    # key=value or key: value for secret-looking keys, quoted or not.
    (
        (
            r"(?i)\b(?P<key>[a-z0-9_\-]*(?:password|passwd|pwd|secret|token|api[_\-]?key|"
            r"access[_\-]?key|private[_\-]?key|authorization|credential)s?)"
            r"(?P<sep>\s*[=:]\s*)(?P<quote>['\"]?)(?!<redacted>)[^\s'\",;&}]+(?P=quote)"
        ),
        r"\g<key>\g<sep><redacted>",
    ),
    # SQLAlchemy appends bound parameters, which carry business data.
    (r"\[parameters: (?!<redacted>\])[^\]]*\]", "[parameters: <redacted>]"),
    # AWS access key IDs and common provider key prefixes.
    (r"\bAKIA[0-9A-Z]{16}\b", REDACTED),
    (r"\b(?:sk|pk|rk)-[A-Za-z0-9_\-]{16,}\b", REDACTED),
    # Email addresses.
    (r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b", "<email>"),
)


@dataclass(frozen=True)
class Sanitizer:
    """Apply redaction patterns and a length limit to text."""

    max_length: int = 2000
    extra_patterns: tuple[tuple[str, str], ...] = ()
    """Additional ``(regex, replacement)`` pairs, applied after the defaults."""
    _compiled: tuple[tuple[re.Pattern[str], str], ...] = field(
        init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.max_length < 16:
            raise ValueError("max_length must be at least 16")
        compiled = tuple(
            (re.compile(pattern), replacement)
            for pattern, replacement in (*_DEFAULT_PATTERNS, *self.extra_patterns)
        )
        object.__setattr__(self, "_compiled", compiled)

    def clean(self, text: str) -> str:
        """Return ``text`` with secrets redacted and length bounded."""
        for pattern, replacement in self._compiled:
            text = pattern.sub(replacement, text)
        if len(text) > self.max_length:
            text = text[: self.max_length - len(_TRUNCATED)] + _TRUNCATED
        return text

    def contains_secret(self, text: str) -> bool:
        """True when cleaning would change ``text`` (ignoring truncation)."""
        return any(pattern.search(text) for pattern, _ in self._compiled)

    def clean_all(self, texts: Iterable[str]) -> list[str]:
        return [self.clean(text) for text in texts]
