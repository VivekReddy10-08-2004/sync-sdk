ARG PYTHON_IMAGE=python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ghcr.io/astral-sh/uv:0.12.13@sha256:b485bd65cc2cf1c9a93b3554012c9c3778cf7b1b5fd3d3096ce9e1226c97e1e6 AS uv

FROM ${PYTHON_IMAGE} AS builder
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

FROM ${PYTHON_IMAGE}
# Keep the runtime's OpenSSL and zstd packages on Debian security updates.
RUN apt-get update \
 && apt-get install -y --no-install-recommends --only-upgrade \
      libssl3t64 openssl openssl-provider-legacy libzstd1 \
 && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --user-group --uid 10001 syncsdk
COPY --from=builder /usr/local /usr/local
WORKDIR /srv
COPY --chown=syncsdk:syncsdk app ./app
# Named volumes mounted here inherit this owner; Docker would create it root-owned.
RUN mkdir -p /var/lib/sync-client && chown syncsdk:syncsdk /var/lib/sync-client
USER syncsdk
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
