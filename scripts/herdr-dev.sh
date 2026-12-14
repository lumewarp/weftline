#!/usr/bin/env bash
# Start or stop the whole development setup in one Herdr tab. Use `make up` and
# `make down`, which set WS, WS_NAME and WS_PORT.
set -euo pipefail

LABEL=weftline-dev
CORE_PORT=8787
CAMOFOX_NAME=weftline-camofox  # also in the Makefile

die() { echo "$*" >&2; exit 1; }
listening() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
running() { [ -n "$1" ] && [ -n "$(docker ps -q --filter "name=^$1\$")" ]; }
find_tab() { herdr tab list | jq -r --arg l "$LABEL" '[.result.tabs[] | select(.label == $l) | .tab_id][0] // empty'; }
tab_panes() { herdr pane list | jq -r --arg t "$1" '.result.panes[] | select(.tab_id == $t) | .pane_id'; }

# split <pane> <right|down> <share kept by the old pane>: prints the new pane
split() {
  herdr pane split "$1" --direction "$2" --ratio "$3" --cwd "$PWD" --no-focus |
    jq -er .result.pane.pane_id
}

# run <pane> <make target>
run() {
  herdr pane rename "$1" "$2" >/dev/null
  herdr pane run "$1" "make $2 WS=$WS" >/dev/null
}

up() {
  local tab created chat core demo approval workspace skills context browser camofox port busy=()
  tab=$(find_tab)
  [ -z "$tab" ] || die "Already running in tab $tab. Run 'make down' first."

  for port in "$CORE_PORT" 8000 8002 8004 9377 "$WS_PORT"; do
    if listening "$port"; then busy+=("$port"); fi
  done
  [ ${#busy[@]} -eq 0 ] ||
    die "Ports already in use: ${busy[*]}. Stop those programs first ('ss -ltnp' and 'docker ps' show them)."

  created=$(herdr tab create --workspace "$HERDR_WORKSPACE_ID" --cwd "$PWD" --label "$LABEL" --no-focus)
  tab=$(jq -er .result.tab.tab_id <<<"$created")
  # shellcheck disable=SC2064  # the tab id must be fixed now
  trap "herdr tab close '$tab' >/dev/null" ERR

  # chat      core       demo
  #                      skills
  # approval  workspace  context
  #           camofox    browser
  chat=$(jq -er .result.root_pane.pane_id <<<"$created")
  core=$(split "$chat" right 0.4)
  demo=$(split "$core" right 0.55)
  approval=$(split "$chat" down 0.65)
  workspace=$(split "$core" down 0.5)
  camofox=$(split "$workspace" down 0.5)
  skills=$(split "$demo" down 0.25)
  context=$(split "$skills" down 0.34)
  browser=$(split "$context" down 0.5)

  run "$workspace" workspace
  herdr pane rename "$workspace" "$WS_NAME" >/dev/null  # `down` reads this name
  run "$demo" demo
  run "$skills" skills
  run "$camofox" camofox
  run "$browser" browser
  run "$core" core
  run "$approval" approval
  run "$context" context
  run "$chat" chat
  trap - ERR

  herdr tab focus "$tab" >/dev/null
  echo "Started in tab $tab. Type in the chat pane; 'make down' stops everything."
}

down() {
  local tab pane container
  tab=$(find_tab)
  [ -n "$tab" ] || { echo "Not running."; return; }

  container=$(herdr pane list | jq -r --arg t "$tab" '[.result.panes[]
    | select(.tab_id == $t) | .label // "" | select(startswith("weftline-workspace"))][0] // empty')

  # Ctrl-C first: core finishes its work and the workspace saves its files.
  for pane in $(tab_panes "$tab"); do
    herdr pane send-keys "$pane" ctrl+c >/dev/null || true
  done
  for _ in $(seq 40); do
    if ! listening "$CORE_PORT" && ! running "$container" && ! running "$CAMOFOX_NAME"; then break; fi
    sleep 0.5
  done
  for container in "$container" "$CAMOFOX_NAME"; do
    if running "$container"; then docker stop "$container" >/dev/null; fi
  done
  herdr tab close "$tab" >/dev/null
  echo "Stopped."
}

[ "${HERDR_ENV:-}" = 1 ] || die "Run this inside a Herdr pane."
command -v jq >/dev/null || die "jq is not installed."
case "${1:-}" in
  up) up ;;
  down) down ;;
  *) die "usage: $0 up|down" ;;
esac
