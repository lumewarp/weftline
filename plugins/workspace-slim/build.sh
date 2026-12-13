#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGINS_DIR="$(dirname "$DIR")"
IMAGE_NAME="${1:-weftline-workspace-slim}"

echo "Building $IMAGE_NAME (context=$PLUGINS_DIR)..." >&2
docker build \
    -f "$DIR/Dockerfile" \
    -t "$IMAGE_NAME" \
    "$PLUGINS_DIR"

echo "Built $IMAGE_NAME" >&2
