# Local development. `make` lists the targets.
#
# WS picks the workspace: `slim` (no KVM needed) or `vm` (KVM microVM).
#   make up WS=vm
WS      ?= slim
SESSION ?= default
CONFIG  := examples/config/weftline.yaml
BIN     := ./target/release/weftline

SHELL       := bash
.SHELLFLAGS := -euo pipefail -c
MAKEFLAGS   += --no-print-directory

ifeq ($(WS),slim)
WS_NAME := weftline-workspace-slim
WS_DIR  := plugins/workspace-slim
WS_PORT := 8003
WS_ARGS := -v weftline-workspace-slim-data:/data
AGENT   := assistant-slim
else ifeq ($(WS),vm)
WS_NAME := weftline-workspace
WS_DIR  := plugins/workspace
WS_PORT := 8001
WS_ARGS := --device /dev/kvm --group-add "$$(stat -c %g /dev/kvm)" \
           --tmpfs /run:rw,size=16m -v weftline-workspace-msb:/msb
AGENT   := assistant
else
$(error WS must be slim or vm, got '$(WS)')
endif

# Core and the plugins do not read .env themselves.
ENV := set -a; source ./.env; set +a;

.DEFAULT_GOAL := help
.PHONY: help up down build image images core demo approval skills context \
        workspace chat check test test-e2e

help: ## List the targets
	@awk -F':.*## ' '/^[a-z0-9-]+:.*## /{printf "  %-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo "  Options: WS=slim|vm (now $(WS)), SESSION=<name> for chat"

up: .env build image check ## Start everything in a new Herdr tab
	@WS=$(WS) WS_NAME=$(WS_NAME) WS_PORT=$(WS_PORT) scripts/herdr-dev.sh up

down: ## Stop everything that `make up` started and close its tab
	@scripts/herdr-dev.sh down

core: .env ## Run core
	@$(ENV) exec $(BIN) --config $(CONFIG)

demo: ## Run the demo tools
	@exec uv run plugins/demo_tools/demo_tools.py

approval: .env ## Run the approval plugin
	@$(ENV) exec uv run plugins/approval/approval.py

skills: ## Run the skills server
	@exec uv run plugins/skills/skills.py

context: .env ## Run the context plugin
	@$(ENV) exec uv run plugins/context/context.py

workspace: .env ## Run the workspace container in the foreground
	@$(ENV) exec docker run --rm --name $(WS_NAME) \
	  --cap-drop ALL --security-opt no-new-privileges \
	  --read-only --tmpfs /tmp:rw,size=64m $(WS_ARGS) \
	  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
	  -e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN \
	  -p 127.0.0.1:$(WS_PORT):$(WS_PORT) $(WS_NAME)

chat: .env ## Chat with the agent of the chosen workspace
	@$(ENV) WORKSPACE_URL=http://127.0.0.1:$(WS_PORT) \
	  exec uv run plugins/cli/cli_chat.py --agent $(AGENT) --session "$(SESSION)"

build: ## Build the release binary
	@cargo build --release

image: ## Build the chosen workspace image if it is missing
	@docker image inspect $(WS_NAME) >/dev/null 2>&1 || $(WS_DIR)/build.sh

images: ## Rebuild both workspace images
	./plugins/workspace/build.sh
	./plugins/workspace-slim/build.sh

check: .env ## Check the example configuration
	@$(ENV) $(BIN) --check --config $(CONFIG)

test: ## Run the core and plugin tests
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --all-features -- -D warnings
	cargo test --workspace --all-features
	cargo build
	for t in plugins cli_files skills context knowledge_e2e; do uv run plugins/tests/test_$$t.py; done

test-e2e: build images ## Rebuild the images and run both end-to-end suites
	uv run plugins/workspace/test_e2e.py
	uv run plugins/workspace-slim/test_e2e.py

.env:
	@echo "No .env here. Create it as described in README.md, step 2." >&2; exit 1
