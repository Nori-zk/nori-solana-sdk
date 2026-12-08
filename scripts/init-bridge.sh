#!/usr/bin/env bash
# Initialize a deployed token program from an nbhead cold start (no proof).
#
# The bridge head service reads its start position from the bridge state, so
# initialize comes first: this script finds the start point, derives the
# verified state root for it, shows the init values (dry run), asks, sends,
# and prints the stored state. initialize runs once per program id.
#
# Start point, one of:
#   --nbhead <bin> --nbhead-env <.env>   run nbhead with the mock prover until it
#                                        prints its cold start (no proving, no
#                                        cluster use), and take slot + store hash
#   --slot <N> --store-hash <0x..>       a cold start you already have
#
# Usage (from the repo root):
#   scripts/init-bridge.sh --url <solana rpc> --keypair <upgrade-authority.json> \
#     --beacon <beacon api> --eth-rpc <execution rpc> \
#     --queue-address <0x..> --bridge-address <0x..> \
#     (--nbhead <bin> --nbhead-env <.env> | --slot <N> --store-hash <0x..>) \
#     [--program-id <id>] [--queue-cursor <N>] [--yes]
#
# --queue-cursor defaults to the queue head (storage slot 0 of the queue
# contract at the finalized block), i.e. only requests made after the start.
# --url, --keypair and --program-id fall back to nori-cli's env vars
# (SOLANA_RPC_NETWORK_URL, SOLANA_PAYER_KEYPAIR_PATH, NORI_SOL_TOKEN_PROGRAM_ID).
set -euo pipefail

die() { echo "init-bridge: $*" >&2; exit 1; }

URL="" KEYPAIR="" PROGRAM_ID="" BEACON="" ETH_RPC="" QUEUE="" BRIDGE=""
NBHEAD="" NBHEAD_ENV="" SLOT="" STORE_HASH="" CURSOR="" YES=""
while [ $# -gt 0 ]; do
  case "$1" in
    --url) URL=$2; shift 2 ;;
    --keypair) KEYPAIR=$2; shift 2 ;;
    --program-id) PROGRAM_ID=$2; shift 2 ;;
    --beacon) BEACON=${2%/}; shift 2 ;;
    --eth-rpc) ETH_RPC=$2; shift 2 ;;
    --queue-address) QUEUE=$2; shift 2 ;;
    --bridge-address) BRIDGE=$2; shift 2 ;;
    --nbhead) NBHEAD=$2; shift 2 ;;
    --nbhead-env) NBHEAD_ENV=$2; shift 2 ;;
    --slot) SLOT=$2; shift 2 ;;
    --store-hash) STORE_HASH=$2; shift 2 ;;
    --queue-cursor) CURSOR=$2; shift 2 ;;
    --yes) YES=1; shift ;;
    -h|--help) sed -n '2,27p' "$0"; exit 0 ;;
    *) die "unknown argument $1 (see --help)" ;;
  esac
done
[ -n "$BEACON" ] || die "--beacon is required"
[ -n "$ETH_RPC" ] || die "--eth-rpc is required"
[ -n "$QUEUE" ] || die "--queue-address is required"
[ -n "$BRIDGE" ] || die "--bridge-address is required"
command -v curl >/dev/null || die "curl not found"
command -v python3 >/dev/null || die "python3 not found"

json() { python3 -c "import sys,json; d=json.load(sys.stdin); print(eval(sys.argv[1]))" "$1"; }
eth() { curl -sf -m 20 -X POST -H 'content-type: application/json' \
  --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" "$ETH_RPC"; }

# 1. Start point.
if [ -n "$NBHEAD" ]; then
  [ -z "$SLOT$STORE_HASH" ] || die "give either --nbhead or --slot/--store-hash, not both"
  [ -x "$NBHEAD" ] || die "--nbhead $NBHEAD is not executable"
  [ -f "$NBHEAD_ENV" ] || die "--nbhead-env $NBHEAD_ENV not found"
  WORK=$(mktemp -d)
  trap 'kill "$PID" 2>/dev/null || true; rm -rf "$WORK"' EXIT
  cp "$NBHEAD_ENV" "$WORK/.env"
  echo "Cold start: running nbhead with the mock prover in $WORK ..."
  (cd "$WORK" && SP1_PROVER=mock exec "$NBHEAD" > cold.log 2>&1) &
  PID=$!
  for _ in $(seq 1 180); do
    grep -q "Started. Current head" "$WORK/cold.log" 2>/dev/null && break
    kill -0 "$PID" 2>/dev/null || { tail -20 "$WORK/cold.log"; die "nbhead exited before its cold start"; }
    sleep 1
  done
  kill "$PID" 2>/dev/null || true
  SLOT=$(grep -oE "Started. Current head: [0-9]+" "$WORK/cold.log" | grep -oE "[0-9]+$" | head -1)
  STORE_HASH=$(grep -oE "cold start store hash: 0x[0-9a-fA-F]{64}" "$WORK/cold.log" | grep -oE "0x[0-9a-fA-F]{64}" | head -1)
  [ -n "$SLOT" ] && [ -n "$STORE_HASH" ] || { tail -20 "$WORK/cold.log"; die "no cold start in nbhead's log"; }
else
  [ -n "$SLOT" ] && [ -n "$STORE_HASH" ] || die "give --nbhead/--nbhead-env or --slot/--store-hash"
fi

# 2. The slot must be finalized.
FINALIZED=$(curl -sf -m 20 "$BEACON/eth/v1/beacon/headers/finalized" | json "d['data']['header']['message']['slot']")
[ "$SLOT" -le "$FINALIZED" ] || die "slot $SLOT is not finalized yet (finalized: $FINALIZED)"

# 3. Verified state root: the execution block the slot's beacon state commits
# to. Before Glamsterdam that is the block's own payload; from Glamsterdam
# (ePBS) it is the parent of the block the slot's bid builds, which is what
# nbhead proves as its input block.
BLOCK_JSON=$(curl -sf -m 20 "$BEACON/eth/v2/beacon/blocks/$SLOT") || die "beacon block $SLOT not found"
BLOCK_HASH=$(echo "$BLOCK_JSON" | json "(lambda b: b['execution_payload']['block_hash'] if 'execution_payload' in b else b['signed_execution_payload_bid']['message']['parent_block_hash'])(d['data']['message']['body'])")
EXEC=$(eth eth_getBlockByHash "[\"$BLOCK_HASH\",false]") || die "execution block $BLOCK_HASH not found"
BLOCK_NUMBER=$(echo "$EXEC" | json "int(d['result']['number'],16)")
STATE_ROOT=$(echo "$EXEC" | json "d['result']['stateRoot']")

# 4. Queue cursor: default to the queue head at the finalized block.
if [ -z "$CURSOR" ]; then
  CURSOR=$(eth eth_getStorageAt "[\"$QUEUE\",\"0x0\",\"finalized\"]" | json "int(d['result'],16)")
fi

echo
echo "Start point"
echo "  slot                $SLOT (finalized head $FINALIZED)"
echo "  store hash          $STORE_HASH"
echo "  execution block     $BLOCK_NUMBER $BLOCK_HASH"
echo "  verified state root $STATE_ROOT"
echo "  queue cursor        $CURSOR"
echo

ARGS=(initialize
  --verified-state-root "$STATE_ROOT"
  --latest-helios-store-input-hash "$STORE_HASH"
  --eth-proof-queue-address "$QUEUE"
  --eth-token-bridge-address "$BRIDGE"
  --latest-head "$SLOT"
  --queue-cursor "$CURSOR")
COMMON=()
[ -n "$URL" ] && COMMON+=(--url "$URL")
[ -n "$KEYPAIR" ] && COMMON+=(--keypair "$KEYPAIR")
[ -n "$PROGRAM_ID" ] && COMMON+=(--program-id "$PROGRAM_ID")
SHOW=(show-state)
[ -n "$URL" ] && SHOW+=(--url "$URL")
[ -n "$PROGRAM_ID" ] && SHOW+=(--program-id "$PROGRAM_ID")

CLI=(cargo run -q --release -p nori-cli --)
"${CLI[@]}" "${ARGS[@]}" "${COMMON[@]}" --dry-run
echo
if [ -z "$YES" ]; then
  read -r -p "Send initialize? It runs once per program id. [y/N] " ANSWER
  case "$ANSWER" in y|Y|yes) ;; *) echo "not sent"; exit 1 ;; esac
fi
"${CLI[@]}" "${ARGS[@]}" "${COMMON[@]}" --yes
echo
"${CLI[@]}" "${SHOW[@]}"
