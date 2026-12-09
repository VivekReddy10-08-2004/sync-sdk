ARG PYTHON_IMAGE=python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ghcr.io/astral-sh/uv:0.12.13@sha256:b485bd65cc2cf1c9a93b3554012c9c3778cf7b1b5fd3d3096ce9e1226c97e1e6 AS uv

FROM ${PYTHON_IMAGE} AS builder
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/diagnostics
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY services/ai-diagnostics/pyproject.toml services/ai-diagnostics/uv.lock ./services/ai-diagnostics/
COPY services/ai-diagnostics/src ./services/ai-diagnostics/src
RUN uv sync --project services/ai-diagnostics --python /usr/local/bin/python \
    --locked --no-dev --no-editable

FROM ${PYTHON_IMAGE}
# Keep the runtime's OpenSSL and zstd packages on Debian security updates.
RUN apt-get update \
 && apt-get install -y --no-install-recommends --only-upgrade \
      libssl3t64 openssl openssl-provider-legacy libzstd1 \
 && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 diagnostics
COPY --from=builder /opt/diagnostics /opt/diagnostics
USER diagnostics
EXPOSE 8001
CMD ["/opt/diagnostics/bin/uvicorn", "sync_diagnostics_service.app:from_env", "--factory", "--host", "0.0.0.0", "--port", "8001"]
