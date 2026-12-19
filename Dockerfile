# syntax=docker/dockerfile:1

# One image, two uses:
#
# - Run it as core, as before (see docs/deployment.md).
# - Copy the binary into your own image, the way uv's image is used:
#
#     COPY --from=ghcr.io/lumewarp/weftline:latest /usr/local/bin/weftline /usr/local/bin/weftline
#
#   The builder is Alpine, so the host target is musl and the binary is fully
#   static: it runs in any Linux image, glibc or musl. That image needs CA
#   certificates for HTTPS model endpoints; see docs/deployment.md.
FROM rust:1.99-alpine AS builder

# cmake and make build aws-lc (rustls); SQLite is bundled and built by cc.
RUN apk add --no-cache musl-dev cmake make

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
