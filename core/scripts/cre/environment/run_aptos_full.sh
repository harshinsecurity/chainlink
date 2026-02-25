#!/usr/bin/env bash
# Start CRE with Aptos topology using remote feature branches and the normal Chainlink Dockerfile.
# Pushes chainlink-aptos, chainlink-protos, chainlink-common (and optionally capabilities) to
# remote branches, then resolves them via go get and builds the standard node image (small context, faster).
#
# Prerequisites: Docker, Foundry (anvil). Remote branches must be pushed.
# Run from: core/scripts/cre/environment.
#
# Optional env vars (defaults shown). Repo default branches: chainlink-evm=develop,
# chainlink-common=main, chainlink-aptos=develop, chainlink-protos=main.
#   CHAINLINK_COMMON_BRANCH=aptos-service-common
#   CHAINLINK_APTOS_BRANCH=develop
#   CHAINLINK_PROTOS_BRANCH=aptos-service-protos
#   CHAINLINK_EVM_BRANCH=develop   (used to pin chainlink-evm so tidy keeps pkg/read, pkg/functions)
#   CAPABILITIES_BRANCH=feature/aptos-service-tmp-2
#   # Optional fallback if aptos-service head is temporarily broken:
#   # CAPABILITIES_BRANCH=fcb512c64aa9
#   CHAINLINK_APTOS_IMAGE=chainlink:aptos-remote

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# Chainlink repo root (core/scripts/cre/environment -> 4 levels up)
CHAINLINK_ROOT="$(cd "$SCRIPT_DIR/../../../.." && pwd)"
BRANCH_COMMON="${CHAINLINK_COMMON_BRANCH:-aptos-service-common}"
BRANCH_APTOS="${CHAINLINK_APTOS_BRANCH:-develop}"
BRANCH_PROTOS="${CHAINLINK_PROTOS_BRANCH:-aptos-service-protos}"
BRANCH_EVM="${CHAINLINK_EVM_BRANCH:-develop}"
BRANCH_CAPABILITIES="${CAPABILITIES_BRANCH:-feature/aptos-service-tmp-2}"
IMAGE_TAG="${CHAINLINK_APTOS_IMAGE:-chainlink:aptos-remote}"
CAPABILITIES_MODULE="github.com/smartcontractkit/capabilities/chain_capabilities/aptos"

if [ -z "${CRE_APTOS_CONTRACTS_PATH:-}" ]; then
  DEFAULT_APTOS_CONTRACTS_PATH="$(cd "$CHAINLINK_ROOT/.." && pwd)/chainlink-aptos/contracts"
  if [ -d "$DEFAULT_APTOS_CONTRACTS_PATH" ]; then
    export CRE_APTOS_CONTRACTS_PATH="$DEFAULT_APTOS_CONTRACTS_PATH"
    echo "Using local Aptos contracts path: ${CRE_APTOS_CONTRACTS_PATH}"
  fi
fi

echo "Using remote branches: chainlink-common@${BRANCH_COMMON}, chainlink-aptos@${BRANCH_APTOS}, chainlink-protos@${BRANCH_PROTOS}"

# Update chainlink go.mod to use remote branches (produces pseudo-versions in go.mod/go.sum)
cd "$CHAINLINK_ROOT"
go get "github.com/smartcontractkit/chainlink-common@${BRANCH_COMMON}"
go get "github.com/smartcontractkit/chainlink-aptos@${BRANCH_APTOS}"
go get "github.com/smartcontractkit/chainlink-protos@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/billing/go@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/cre/go@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/linking-service/go@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/orchestrator@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/ring/go@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/storage-service@${BRANCH_PROTOS}"
go get "github.com/smartcontractkit/chainlink-protos/workflows/go@${BRANCH_PROTOS}"
# Pin chainlink-evm to default branch (develop) so tidy does not pick an older version missing pkg/read and pkg/functions.
go get "github.com/smartcontractkit/chainlink-evm@${BRANCH_EVM}"
go mod tidy
# Re-apply Aptos branches; tidy may have downgraded them to satisfy chainlink-protos.
go get "github.com/smartcontractkit/chainlink-common@${BRANCH_COMMON}"
go get "github.com/smartcontractkit/chainlink-aptos@${BRANCH_APTOS}"

# Keep system-tests modules in sync so the suggested go test command works without
# manual `go mod tidy` after environment startup.
echo "Tidying system-tests modules..."
(
  cd "$CHAINLINK_ROOT/system-tests/lib"
  go mod tidy
)
(
  cd "$CHAINLINK_ROOT/system-tests/tests"
  go mod tidy
)

# Keep remote-branch workflow: point private Aptos + consensus capability plugins
# to CAPABILITIES_BRANCH so report-generation algo changes are picked up together.
PRIVATE_PLUGINS_FILE="$CHAINLINK_ROOT/plugins/plugins.private.yaml"
for capability in aptos consensus; do
  TMP_PRIVATE_PLUGINS="$(mktemp)"
  awk -v branch="$BRANCH_CAPABILITIES" -v capability="$capability" '
    $0 ~ "^  " capability ":$" { in_capability = 1 }
    in_capability && /gitRef:/ {
      $0 = "      gitRef: \"" branch "\""
      in_capability = 0
    }
    { print }
  ' "$PRIVATE_PLUGINS_FILE" > "$TMP_PRIVATE_PLUGINS"
  mv "$TMP_PRIVATE_PLUGINS" "$PRIVATE_PLUGINS_FILE"
done
echo "Using remote capabilities branch for Aptos + consensus plugins: capabilities@${BRANCH_CAPABILITIES}"

# Resolve branch to pseudo-version so Docker cache invalidates when the branch head changes.
CAPABILITIES_APTOS_REF="$(go list -m -f '{{.Version}}' "${CAPABILITIES_MODULE}@${BRANCH_CAPABILITIES}")"
echo "Resolved Aptos capabilities module ref: ${CAPABILITIES_APTOS_REF}"

# Build node image with normal Dockerfile (context = chainlink repo only).
# CL_INSTALL_PRIVATE_PLUGINS=true required for cron (cron-trigger). Capabilities repo is private, so GIT_AUTH_TOKEN is required.
if [ -z "${GIT_AUTH_TOKEN:-}" ]; then
  echo "ERROR: GIT_AUTH_TOKEN must be set to build with private plugins (capabilities/cron). Export a GitHub token with access to the capabilities repo."
  exit 1
fi
echo "Building Chainlink node image (core/chainlink.Dockerfile)..."
docker build -t "$IMAGE_TAG" -f core/chainlink.Dockerfile \
  --secret id=GIT_AUTH_TOKEN,env=GIT_AUTH_TOKEN \
  --build-arg CL_IS_PROD_BUILD=false \
  --build-arg CL_INSTALL_PRIVATE_PLUGINS=true \
  --build-arg CL_CAPABILITIES_APTOS_REF="${CAPABILITIES_APTOS_REF}" \
  .

cd "$SCRIPT_DIR"

export CTF_CONFIGS=configs/workflow-gateway-don-aptos.toml

STATE_FILE="$SCRIPT_DIR/state/local_cre.toml"
READINESS_TIMEOUT=1200
POLL_INTERVAL=20

echo "Starting CRE environment (Aptos topology) with plugins image $IMAGE_TAG (timeout ${READINESS_TIMEOUT}s)..."
go run . env start -p "$IMAGE_TAG" &
ENV_PID=$!

echo "Waiting for state to be cleared by current run..."
for _ in $(seq 1 30); do
  if [ ! -f "$STATE_FILE" ]; then
    break
  fi
  sleep 2
done

elapsed=0
while [ $elapsed -lt $READINESS_TIMEOUT ]; do
  sleep $POLL_INTERVAL
  elapsed=$((elapsed + POLL_INTERVAL))
  if [ -f "$STATE_FILE" ]; then
    if docker ps --format '{{.Names}}' 2>/dev/null | grep -q workflow-node; then
      CAPABILITY_WAIT=${CRE_CAPABILITY_WAIT_SECONDS:-10}
      echo "Waiting ${CAPABILITY_WAIT}s for workflow nodes to sync capabilities (cron, Aptos)..."
      sleep $CAPABILITY_WAIT
      echo "Environment ready (state file and workflow nodes present)."
      echo ""
      echo "Run the Aptos suite test from system-tests/tests:"
      echo "  go test -timeout 15m -run '^Test_CRE_V2_Aptos_Suite\$' ./smoke/cre/"
      echo ""
      echo "To stop CRE when done: go run . env stop -a"
      exit 0
    fi
  fi
  echo "Waiting for environment... ${elapsed}s"
done

echo "Timeout: state file did not appear after ${READINESS_TIMEOUT}s."
echo "You can run manually: CTF_CONFIGS=configs/workflow-gateway-don-aptos.toml go run . env start -p $IMAGE_TAG"
kill $ENV_PID 2>/dev/null || true
exit 1
