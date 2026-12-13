FROM denoland/deno:2.9.9@sha256:e67caa938875cd44bfa65eb1eca61b5a3f8468da63180d0bdbec293523af3458 AS deno-bin

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        tini=0.19.0-1+b3 \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip install --no-cache-dir mcp==1.30.0

COPY --from=deno-bin /usr/bin/deno /usr/local/bin/deno

RUN useradd --uid 1000 --home-dir /tmp --no-create-home --shell /bin/sh workspace \
    && mkdir -p /data /app /deno-dir /site \
    && chown 1000:1000 /data \
    && chmod 700 /data

ENV DENO_DIR=/deno-dir \
    HOME=/tmp \
    PYTHONUNBUFFERED=1 \
    WORKSPACE_DATA_DIR=/data \
    WORKSPACE_HOST=0.0.0.0 \
    WORKSPACE_PORT=8003

WORKDIR /app

# Build /site from pinned packages. Enforce root ownership and read-only
# permissions in the same layer so overlayfs does not duplicate /site.
COPY workspace-slim/packages.txt workspace-slim/build.ts /app/
RUN deno run -A /app/build.ts \
    && rm -rf /app/build.ts /app/node_modules \
    && find /deno-dir -name '*.whl' -delete \
    && chown -R 0:0 /usr/local/bin/deno /site \
    && chmod 0755 /usr/local/bin/deno \
    && chmod -R go-w,a+rX /site

# Runtime modules owned by the runtime task.
COPY workspace-slim/runner.ts workspace-slim/jail.py workspace-slim/launch.py workspace-slim/test_runtime.py /app/
RUN deno cache /app/runner.ts \
    && chown -R 0:0 /deno-dir /app \
    && chmod -R go-w,a+rX /deno-dir /app

COPY workspace_common/files.py workspace_common/web.py /app/
COPY workspace-slim/sandbox.py workspace-slim/server.py workspace-slim/test_sandbox.py workspace-slim/test_server.py /app/
RUN chown -R 0:0 /app && chmod -R go-w,a+rX /app

USER 1000:1000

LABEL org.opencontainers.image.source=https://github.com/lumewarp/weftline

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "/app/server.py"]
