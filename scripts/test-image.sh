#!/usr/bin/env bash
# Test a built image as it will be published.
#
#   scripts/test-image.sh weftline <image>               needs nothing else
#   scripts/test-image.sh weftline-workspace <image>     needs /dev/kvm
#   scripts/test-image.sh weftline-workspace-slim <image>  needs Landlock
set -euo pipefail
cd "$(dirname "$0")/.."

name="$1"
image="$2"
hardening=(--cap-drop ALL --security-opt no-new-privileges --read-only --pids-limit 512 --cpus 4)

cleanup=()
trap 'for command in "${cleanup[@]}"; do $command >/dev/null 2>&1 || true; done' EXIT

# Core starts with the example config and reports the version of this checkout.
test_core() {
  local version found container config
  version="$(sed -n '/^\[workspace\.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)"
  found="$(docker run --rm "$image" --version)"
  if [[ "$found" != "weftline $version" ]]; then
    echo "got '$found', expected version $version" >&2
    return 1
  fi

  container="$(docker create \
    -e LLM_BASE_URL=http://127.0.0.1:1/v1 -e LLM_API_KEY=none -e LLM_DEFAULT_MODEL=none \
    -e CLI_PLUGIN_TOKEN=test-cli-0000000000 -e APPROVAL_PLUGIN_TOKEN=test-approval-00000 \
    -e CONTEXT_PLUGIN_TOKEN=test-context-000000 "$image")"
  cleanup+=("docker rm -fv $container")
  config="$(mktemp -d)"
  cleanup+=("rm -rf $config")
  cp -r examples/config/{weftline.yaml,prompts} "$config"
  sed -i 's#database: .*#database: /data/weftline.sqlite#' "$config/weftline.yaml"
  chmod -R a+rX "$config"
  docker cp -q "$config/." "$container:/etc/weftline"

  docker start "$container" >/dev/null
  for _ in $(seq 20); do
    if docker logs "$container" 2>&1 | grep -q '^listening on'; then return 0; fi
    sleep 0.5
  done
  docker logs "$container" >&2
  return 1
}

# The suites inside the sandbox images, with the flags of docs/plugin/workspace.md.
test_workspace() {
  local volume="weftline-image-test-$$"
  cleanup+=("docker volume rm $volume")
  docker run --rm --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
    "${hardening[@]}" --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
    --memory 5g --memory-swap 5g -v "$volume:/msb" \
    "$image" python -m unittest /app/test_workspace.py
}

test_workspace_slim() {
  local volume="weftline-image-test-$$" suite
  cleanup+=("docker volume rm $volume")
  for suite in runtime sandbox server; do
    docker run --rm "${hardening[@]}" --tmpfs /tmp:rw,size=256m \
      --memory 5g --memory-swap 5g -v "$volume:/data" \
      "$image" python -m unittest "/app/test_${suite}.py"
  done
}

case "$name" in
  weftline) test_core ;;
  weftline-workspace) test_workspace ;;
  weftline-workspace-slim) test_workspace_slim ;;
  *) echo "unknown image '$name'" >&2; exit 2 ;;
esac
echo "$name: image test passed"
