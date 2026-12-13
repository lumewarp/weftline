# syntax=docker/dockerfile:1

FROM rust:1.99-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --locked --release --bin weftline

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 --system weftline \
    && useradd --uid 10001 --gid 10001 --system --no-create-home --shell /usr/sbin/nologin weftline \
    && mkdir -p /data /etc/weftline \
    && chown 10001:10001 /data

COPY --from=builder /src/target/release/weftline /usr/local/bin/weftline

ENV WEFTLINE_CONFIG=/etc/weftline/weftline.yaml
WORKDIR /data
VOLUME ["/data"]
EXPOSE 8787

USER 10001:10001

LABEL org.opencontainers.image.source=https://github.com/lumewarp/weftline

ENTRYPOINT ["/usr/local/bin/weftline"]
