FROM ghcr.io/astral-sh/uv:0.12.13 AS uv

FROM python:3.12-slim AS builder
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /build
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src
RUN uv build --wheel --no-sources \
 && uv export --locked --extra gateway --no-dev --no-emit-project \
      --output-file /tmp/requirements.txt \
 && uv pip install --system --requirements /tmp/requirements.txt \
 && uv pip install --system dist/*.whl \
 && rm /usr/local/bin/uv

FROM python:3.12-slim
RUN useradd --create-home --user-group --uid 10001 syncsdk
COPY --from=builder /usr/local /usr/local
WORKDIR /srv
COPY --chown=syncsdk:syncsdk app ./app
# Named volumes mounted here inherit this owner; Docker would create it root-owned.
RUN mkdir -p /var/lib/sync-client && chown syncsdk:syncsdk /var/lib/sync-client
USER syncsdk
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
