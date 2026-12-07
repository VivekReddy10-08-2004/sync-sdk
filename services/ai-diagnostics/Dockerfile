FROM ghcr.io/astral-sh/uv:0.12.13 AS uv

FROM python:3.12-slim AS builder
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/diagnostics
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY services/ai-diagnostics/pyproject.toml services/ai-diagnostics/uv.lock ./services/ai-diagnostics/
COPY services/ai-diagnostics/src ./services/ai-diagnostics/src
RUN uv sync --project services/ai-diagnostics --python /usr/local/bin/python \
    --locked --no-dev --no-editable

FROM python:3.12-slim
RUN useradd --create-home --uid 10001 diagnostics
COPY --from=builder /opt/diagnostics /opt/diagnostics
USER diagnostics
EXPOSE 8001
CMD ["/opt/diagnostics/bin/uvicorn", "sync_diagnostics_service.app:from_env", "--factory", "--host", "0.0.0.0", "--port", "8001"]
