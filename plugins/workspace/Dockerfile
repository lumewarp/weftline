FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        tini=0.19.0-1+b3 \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip install --no-cache-dir --only-binary=:all: microsandbox==0.8.4 \
    && python -m pip install --no-cache-dir mcp==1.30.0

RUN useradd --uid 1000 --home-dir /tmp --no-create-home --shell /bin/sh workspace \
    && mkdir -p /msb /app \
    && chown 1000:1000 /msb /app \
    && chmod 700 /msb

ARG GUEST_IMAGE
ENV MSB_HOME=/msb \
    HOME=/tmp \
    PYTHONUNBUFFERED=1 \
    WORKSPACE_HOST=0.0.0.0 \
    WORKSPACE_PORT=8001 \
    WORKSPACE_IMAGE=${GUEST_IMAGE} \
    WORKSPACE_IMAGE_ARCHIVE=/app/guest.tar

COPY --chown=1000:1000 workspace/.guest-image.tar /app/guest.tar
COPY --chown=1000:1000 workspace_common/files.py workspace_common/web.py /app/
COPY --chown=1000:1000 workspace/sandbox.py workspace/server.py workspace/test_workspace.py /app/

USER 1000:1000
WORKDIR /app

LABEL org.opencontainers.image.source=https://github.com/lumewarp/weftline

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "/app/server.py"]
