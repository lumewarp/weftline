#!/usr/bin/env bash
# Prepare a release: set every version to X.Y.Z, commit "Release vX.Y.Z" and tag it.
#
#   scripts/release.sh 0.2.0            bump, commit and tag (nothing is pushed)
#   scripts/release.sh 0.2.0-beta.1     a pre-release
#   scripts/release.sh --check 0.2.0    exit 1 unless every version is 0.2.0 (CI)
#
# Versions kept in step: the cargo workspace, its Cargo.lock entries and the Python
# plugin client.
set -euo pipefail
cd "$(dirname "$0")/.."

die() { echo "release: $*" >&2; exit 1; }

check=0
if [[ "${1:-}" == "--check" ]]; then
  check=1
  shift
fi
version="${1:-}"
[[ "$version" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?$ ]] \
  || die "usage: scripts/release.sh [--check] X.Y.Z[-pre] (got '${version}')"

# Prints "<found>\t<where>" per location; with an argument, rewrites it.
versions() {
  python3 -I - "${1:-}" <<'PY'
import re, sys

new = sys.argv[1]
locations = [
    ("Cargo.toml", r'(?m)^\[workspace\.package\][^\[]*?^version = "([^"]+)"'),
    ("Cargo.lock", r'(?m)^name = "weftline"\nversion = "([^"]+)"'),
    ("Cargo.lock", r'(?m)^name = "testkit"\nversion = "([^"]+)"'),
    ("plugins/client/pyproject.toml", r'(?m)^\[project\][^\[]*?^version = "([^"]+)"'),
]
for path, pattern in locations:
    with open(path) as file:
        text = file.read()
    match = re.search(pattern, text)
    if not match:
        sys.exit(f"release: no version found in {path}")
    print(f"{match[1]}\t{path}")
    if new:
        with open(path, "w") as file:
            file.write(text[: match.start(1)] + new + text[match.end(1) :])
PY
}

if (( check )); then
  found="$(versions)"
  bad=0
  while IFS=$'\t' read -r value where; do
    if [[ "$value" != "$version" ]]; then
      echo "::error::${where} has ${value}, the tag is ${version}" >&2
      bad=1
    fi
  done <<<"$found"
  (( bad == 0 )) || die "run scripts/release.sh ${version} and push the release commit"
  echo "release: every version is ${version}"
  exit 0
fi

[[ "$(git rev-parse --abbrev-ref HEAD)" == "main" ]] || die "release from main"
[[ -z "$(git status --porcelain --untracked-files=no)" ]] || die "commit or stash tracked changes first"
if git rev-parse -q --verify "refs/tags/v${version}" >/dev/null; then
  die "tag v${version} already exists"
fi

versions "$version" >/dev/null
scripts/release.sh --check "$version"
git add Cargo.toml Cargo.lock plugins/client/pyproject.toml
# --allow-empty: the first release can already carry its version everywhere.
git commit -q --allow-empty -m "Release v${version}"
git tag -a "v${version}" -m "Release v${version}"
echo "release: committed and tagged v${version}. To publish it:"
echo "  git push origin main && git push origin v${version}"
