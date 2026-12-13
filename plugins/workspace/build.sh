#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLUGINS_DIR="$(cd "$DIR/.." && pwd)"
IMAGE_NAME="${1:-weftline-workspace}"
TAR_PATH="$DIR/.guest-image.tar"

cleanup() {
    rm -f "$TAR_PATH"
}
trap cleanup EXIT

echo "Building guest image..." >&2
docker build -t weftline-workspace-guest:build "$DIR/guest"

GUEST_ID="$(docker image inspect --format '{{.Id}}' weftline-workspace-guest:build)"
GUEST_HASH="${GUEST_ID#sha256:}"
GUEST_IMAGE="weftline-workspace-guest:${GUEST_HASH:0:12}"

docker tag weftline-workspace-guest:build "$GUEST_IMAGE"
docker rmi weftline-workspace-guest:build >/dev/null 2>&1 || true

echo "Saving guest image $GUEST_IMAGE..." >&2
docker save "$GUEST_IMAGE" -o "$TAR_PATH"
chmod 644 "$TAR_PATH"

echo "Building server image $IMAGE_NAME (guest=$GUEST_IMAGE)..." >&2
docker build \
    -f "$DIR/Dockerfile" \
    --build-arg "GUEST_IMAGE=$GUEST_IMAGE" \
    -t "$IMAGE_NAME" \
    "$PLUGINS_DIR"

echo "Built $IMAGE_NAME with guest image $GUEST_IMAGE" >&2
