FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        git=1:2.39.5-0+deb12u3 \
        ripgrep=13.0.0-4+b2 \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip install --no-cache-dir \
    pandas==3.1.2 \
    scipy==1.18.1 \
    matplotlib==3.11.2 \
    tabulate==0.10.0

RUN useradd --uid 1000 --home-dir /work --create-home --shell /bin/bash agent \
    && chown -R agent:agent /work

COPY --chmod=755 ws-run /usr/local/bin/ws-run

ENV HOME=/work \
    MPLBACKEND=Agg

USER agent
WORKDIR /work
