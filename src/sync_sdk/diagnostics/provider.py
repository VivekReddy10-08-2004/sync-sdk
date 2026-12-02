"""Bring-your-own-model client for an OpenAI-compatible Chat Completions API.

The SDK never hosts or proxies a model. The developer supplies the endpoint,
the model name, and an optional key. Requires the ``http`` extra (httpx).
"""

import asyncio
import ipaddress
import math
import os
import time
from typing import TYPE_CHECKING, Any, Protocol
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, field_validator, model_validator

if TYPE_CHECKING:
    import httpx

_LOOPBACK_NAMES = {"localhost"}


class DiagnosticUnavailable(Exception):
    """Model diagnosis could not run; the caller falls back to facts only."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class ModelProvider(Protocol):
    """Turns chat messages into one text completion, or raises DiagnosticUnavailable."""

    async def complete(self, messages: list[dict[str, str]]) -> str: ...


class ModelConfig(BaseModel):
    """Connection settings for a developer-operated inference endpoint."""

    base_url: str
    """Base URL including any version prefix, for example ``https://host/v1``."""
    model: str = Field(min_length=1)
    api_key_env: str | None = None
    """Name of the environment variable holding the key. Never the key itself."""
    temperature: float = Field(default=0, ge=0, le=2)
    timeout_seconds: float = Field(default=30, gt=0, le=600)
    max_output_tokens: int = Field(default=1024, ge=16, le=32_768)
    max_retries: int = Field(default=1, ge=0, le=5)
    """Retries for transient failures (429, 5xx, timeouts) within the timeout."""
    json_mode: bool = False
    """Send ``response_format={"type": "json_object"}``; enable only if supported."""
    allow_http_loopback: bool = False
    """Permit plain HTTP to localhost or a loopback IP, for local development."""

    @field_validator("base_url")
    @classmethod
    def _check_url(cls, value: str) -> str:
        parts = urlsplit(value)
        if parts.scheme not in ("https", "http") or not parts.hostname:
            raise ValueError("base_url must be an absolute http(s) URL")
        if parts.username or parts.password:
            raise ValueError("base_url must not contain credentials")
        if parts.query or parts.fragment:
            raise ValueError("base_url must not contain a query or fragment")
        return value.rstrip("/")

    @model_validator(mode="after")
    def _check_transport_security(self) -> "ModelConfig":
        parts = urlsplit(self.base_url)
        if parts.scheme == "http" and not (
            self.allow_http_loopback and _is_loopback(parts.hostname or "")
        ):
            raise ValueError(
                "Plain HTTP is allowed only for loopback hosts with "
                "allow_http_loopback=True; use HTTPS"
            )
        return self


def _is_loopback(host: str) -> bool:
    if host.lower() in _LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class OpenAICompatibleProvider:
    """POST ``{base_url}/chat/completions`` and return the first message's text.

    Redirects are never followed, so credentials cannot be forwarded to
    another host. Pass ``http`` to reuse or test a client; otherwise one is
    created per call.
    """

    def __init__(self, config: ModelConfig, *, http: "httpx.AsyncClient | None" = None):
        self.config = config
        self._http = http

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.config.api_key_env:
            key = os.environ.get(self.config.api_key_env)
            if not key:
                raise DiagnosticUnavailable(
                    f"Environment variable {self.config.api_key_env} is not set"
                )
            headers["Authorization"] = f"Bearer {key}"
        return headers

    def _body(self, messages: list[dict[str, str]]) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": self.config.model,
            "messages": messages,
            "temperature": self.config.temperature,
            "max_tokens": self.config.max_output_tokens,
            "stream": False,
        }
        if self.config.json_mode:
            body["response_format"] = {"type": "json_object"}
        return body

    async def complete(self, messages: list[dict[str, str]]) -> str:
        import httpx

        headers = self._headers()
        body = self._body(messages)
        url = f"{self.config.base_url}/chat/completions"
        deadline = time.monotonic() + self.config.timeout_seconds
        owned = self._http is None
        http = self._http or httpx.AsyncClient()
        try:
            attempt = 0
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DiagnosticUnavailable("Model request timed out")
                try:
                    response = await http.post(
                        url,
                        json=body,
                        headers=headers,
                        timeout=remaining,
                        follow_redirects=False,
                    )
                except httpx.TimeoutException:
                    retry_after = 0.0
                    reason = "Model request timed out"
                except httpx.TransportError as error:
                    retry_after = 0.0
                    reason = f"Model endpoint unreachable ({type(error).__name__})"
                else:
                    if response.status_code == 200:
                        return _completion_text(response)
                    if response.status_code != 429 and response.status_code < 500:
                        raise DiagnosticUnavailable(
                            f"Model endpoint returned HTTP {response.status_code}"
                        )
                    retry_after = _retry_after(response)
                    reason = f"Model endpoint returned HTTP {response.status_code}"
                attempt += 1
                wait = max(retry_after, 0.5 * attempt)
                if (
                    attempt > self.config.max_retries
                    or time.monotonic() + wait >= deadline
                ):
                    raise DiagnosticUnavailable(reason)
                await asyncio.sleep(wait)
        finally:
            if owned:
                await http.aclose()


def _retry_after(response: "httpx.Response") -> float:
    try:
        value = float(response.headers.get("Retry-After", "0"))
    except ValueError:
        return 0.0
    return value if math.isfinite(value) and value > 0 else 0.0


def _completion_text(response: "httpx.Response") -> str:
    try:
        content = response.json()["choices"][0]["message"]["content"]
    except (ValueError, KeyError, IndexError, TypeError) as error:
        raise DiagnosticUnavailable(
            "Model response is not a chat completion"
        ) from error
    if not isinstance(content, str) or not content.strip():
        raise DiagnosticUnavailable("Model response has no text content")
    return content
