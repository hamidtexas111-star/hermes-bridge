#!/usr/bin/env bash
# Scenario test for node/run-node.sh.
#
# It runs the real shift script against stub docker/cloudflared/curl and a stand-in
# bridge, then plays four failures at it: a dead tunnel, a killed gateway, a dead
# router, and a newer shift taking over the front door. Every expectation is read
# back from the bridge's own record of what the shift said.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
PORT=${HARNESS_PORT:-8799}
TMP=$(mktemp -d)
STUB=$TMP/bin
STATE=$TMP/state
mkdir -p "$STUB" "$STATE" "$TMP/home" "$TMP/workspace"
export HARNESS_PORT=$PORT HARNESS_LOG=$STATE/bridge.log HARNESS_STATE=$STATE
fail=0

ok()   { printf '  ok   %s\n' "$1"; }
bad()  { printf '  FAIL %s\n' "$1"; fail=1; }
check(){ if eval "$2"; then ok "$1"; else bad "$1"; fi; }
have() { grep -q "\"kind\":\"$1\"" "$STATE/bridge.log" 2>/dev/null; }

# --- stubs ------------------------------------------------------------------
cat > "$STUB/docker" <<'SH'
#!/usr/bin/env bash
S=$HARNESS_STATE
echo "$*" >> "$S/docker.log"
case "$1" in
  pull) exit 0 ;;
  run)
    if [[ "$*" == *omniroute* ]]; then echo up > "$S/omni.state"; else echo up > "$S/hermes.state"; fi
    exit 0 ;;
  rm) exit 0 ;;
  start|restart)
    if [[ "$2" == "omniroute" ]]; then echo up > "$S/omni.state"; else echo up > "$S/hermes.state"; fi
    exit 0 ;;
  exec) exit 1 ;;   # no archive in the harness
  cp) exit 1 ;;
  logs) echo "stub logs"; exit 0 ;;
  *) exit 0 ;;
esac
SH

cat > "$STUB/cloudflared" <<'SH'
#!/usr/bin/env bash
S=$HARNESS_STATE
n=$(( $(cat "$S/tunnel.count" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$S/tunnel.count"
echo "https://tunnel-$n.trycloudflare.com"
while true; do sleep 1; done
SH

# curl: local ports are answered from stub state, the bridge is answered for real.
cat > "$STUB/curl" <<'SH'
#!/usr/bin/env bash
S=$HARNESS_STATE
orig=("$@")
url=""; wfmt=""; out=/dev/null
while (( $# )); do
  case "$1" in
    -o) out=$2; shift 2 ;;
    -w) wfmt=$2; shift 2 ;;
    -H|--max-time|-X|--data|--data-binary|--data-raw|-d) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
if [[ "$url" == *"127.0.0.1:9120"* ]]; then
  [[ -f "$S/gateway.down" ]] && exit 7
  [[ -n "$wfmt" ]] && printf "200"
  exit 0
fi
if [[ "$url" == *"127.0.0.1:20128"* || "$url" == *"127.0.0.1:20129"* ]]; then
  [[ -f "$S/omni.down" ]] && exit 7
  [[ -n "$wfmt" ]] && printf "200"
  [[ "$out" != /dev/null ]] && printf '{"status":"healthy"}'
  exit 0
fi
if [[ "$url" == *"trycloudflare.com"* ]]; then
  if [[ -n "$wfmt" ]]; then
    [[ -f "$S/tunnel.down" ]] && printf "530" || printf "200"
    exit 0
  fi
  printf '{"ok":true}'
  exit 0
fi
exec /usr/bin/curl "${orig[@]}"
SH

REAL_NODE=$(command -v node)
cat > "$STUB/node" <<SH
#!/usr/bin/env bash
# backup.mjs needs a real Worker; the harness stubs its entry points instead.
case "\$*" in
  *backup.mjs*" list "*) echo '[]'; exit 0 ;;
  *backup.mjs*) exit 1 ;;
esac
exec "$REAL_NODE" "\$@"
SH

cat > "$STUB/xxd" <<'SH'
#!/usr/bin/env bash
cat > /dev/null   # the harness does not need a real recovery key
exit 0
SH

cat > "$STUB/sudo" <<'SH'
#!/usr/bin/env bash
exit 0
SH

cat > "$STUB/timeout" <<'SH'
#!/usr/bin/env bash
# Exercise bounded Docker recovery against the fake Docker implementation.
# The job-worker still stays stubbed: no real inference or remote calls.
if [[ "${2:-}" == docker ]]; then shift; exec "$@"; fi
exit 0
SH

chmod +x "$STUB"/*

node "$HERE/fake-bridge.mjs" & BRIDGE_PID=$!
for _ in $(seq 1 40); do grep -q '"kind":"ready"' "$STATE/bridge.log" 2>/dev/null && break; sleep 0.25; done

cleanup() {
  kill "$BRIDGE_PID" 2>/dev/null
  [[ -n "${SHIFT_PID:-}" ]] && kill "$SHIFT_PID" 2>/dev/null
  if [[ "${KEEP:-0}" == 1 ]]; then echo "kept: $TMP"; else rm -rf "$TMP"; fi
}
trap cleanup EXIT

# --- run the shift ----------------------------------------------------------
echo "scenario: tunnel dies, gateway dies, router dies, another shift takes over"
env -i PATH="$STUB:$(dirname "$(command -v node)"):/usr/local/bin:/usr/bin:/bin" HOME="$TMP/home" \
  HARNESS_STATE="$STATE" GITHUB_WORKSPACE="$TMP/workspace" GITHUB_RUN_ID=111 \
  BRIDGE_URL="http://127.0.0.1:$PORT" NODE_KEY="$(printf 'n%.0s' {1..40})" \
  BRIDGE_KEY="$(printf 'b%.0s' {1..40})" BACKUP_TOKEN="$(printf 't%.0s' {1..40})" \
  RECOVERY_KEY="$(printf 'a%.0s' {1..64})" \
  HERMES_WEBAPP_PASSWORD=pw HERMES_WEBAPP_SECRET=sec \
  OMNI_INITIAL_PASSWORD=op OMNI_JWT_SECRET=jwt OMNI_API_KEY_SECRET=aks OMNI_GATEWAY_KEY=sk-test \
  SHIFT_SECONDS=${HARNESS_SHIFT:-0} BACKUP_EVERY=100000 HEARTBEAT_EVERY=2 SUPERVISE_EVERY=2 OWNER_CHECK_EVERY=4 \
  bash "$REPO/node/run-node.sh" > "$STATE/shift.log" 2>&1 &
SHIFT_PID=$!

wait_for() { # wait_for <description> <predicate>
  for _ in $(seq 1 60); do if eval "$2"; then ok "$1"; return 0; fi; sleep 0.5; done
  bad "$1"; tail -20 "$STATE/shift.log"; return 1
}

wait_for "the shift registers an agent address" 'have register' || exit 1
wait_for "the panel address is registered once the router is up" \
  'grep -q "\"omni\":\"https://tunnel" "$STATE/bridge.log"'

before=$(grep -c '"kind":"register"' "$STATE/bridge.log")

# 1) the tunnel dies -----------------------------------------------------------
touch "$STATE/tunnel.down"
wait_for "a dead tunnel is detected and reopened" \
  '[ "$(grep -c "\"kind\":\"register\"" "$STATE/bridge.log")" -gt '"$before"' ]'
rm -f "$STATE/tunnel.down"
check "the reopened tunnel is a different address" \
  '[ "$(grep -o "tunnel-[0-9]*" "$STATE/bridge.log" | sort -u | wc -l)" -ge 2 ]'

# 2) the gateway is killed -----------------------------------------------------
touch "$STATE/gateway.down"
wait_for "a killed gateway is restarted" 'grep -q "restart hermes" "$STATE/docker.log"'
rm -f "$STATE/gateway.down"

# 3) the router dies -----------------------------------------------------------
touch "$STATE/omni.down"
wait_for "a dead router stops being advertised" \
  '[ "$(grep -c "\"kind\":\"heartbeat\"" "$STATE/bridge.log")" -gt 0 ] && grep -q "\"omni\":null" "$STATE/bridge.log"'
wait_for "the router container is restarted" 'grep -q "restart omniroute" "$STATE/docker.log"'
rm -f "$STATE/omni.down"

# 4) another shift takes the front door ---------------------------------------
echo '222' > "$STATE/owner"
python3 - "$STATE/bridge.log" <<'PY' 2>/dev/null || true
PY
wait_for "the shift stands down when a newer one owns the front door" \
  'grep -q "owns the front door" "$STATE/shift.log"'

sleep 1
check "standing down never deletes the other shift's registration" \
  '! grep -q "\"kind\":\"stop\"" "$STATE/bridge.log"'
check "standing down does not take a final archive" \
  '! grep -q "final backup" "$STATE/shift.log"'

# 5) a standby runner waits for the serving shift, then takes the address ---------
run_shift() { # run_shift <extra env assignments...>
  env -i PATH="$STUB:$(dirname "$(command -v node)"):/usr/local/bin:/usr/bin:/bin" HOME="$TMP/home" \
    HARNESS_STATE="$STATE" GITHUB_WORKSPACE="$TMP/workspace" "$@" \
    BRIDGE_URL="http://127.0.0.1:$PORT" NODE_KEY="$(printf 'n%.0s' {1..40})" \
    BRIDGE_KEY="$(printf 'b%.0s' {1..40})" BACKUP_TOKEN="$(printf 't%.0s' {1..40})" \
    RECOVERY_KEY="$(printf 'a%.0s' {1..64})" \
    HERMES_WEBAPP_PASSWORD=pw HERMES_WEBAPP_SECRET=sec \
    OMNI_INITIAL_PASSWORD=op OMNI_JWT_SECRET=jwt OMNI_API_KEY_SECRET=aks OMNI_GATEWAY_KEY=sk-test \
    SHIFT_SECONDS=0 BACKUP_EVERY=100000 HEARTBEAT_EVERY=2 SUPERVISE_EVERY=2 OWNER_CHECK_EVERY=4 \
    bash "$REPO/node/run-node.sh" >> "$STATE/standby.log" 2>&1
}

before=$(grep -c '"kind":"register"' "$STATE/bridge.log")
run_shift STANDBY=1 STANDBY_TIMEOUT=60 GITHUB_RUN_ID=333 & STANDBY_PID=$!
sleep 6
check "a standby does not steal a live address" \
  '[ "$(grep -c "\"kind\":\"register\"" "$STATE/bridge.log")" = "'"$before"'" ]'
check "the standby says it is waiting" 'grep -q "waiting for the serving shift" "$STATE/standby.log"'
touch "$STATE/free"
wait_for "the standby takes over once the address is free" \
  '[ "$(grep -c "\"kind\":\"register\"" "$STATE/bridge.log")" -gt '"$before"' ]'
# Wait for the same fake standby to finish its second (panel) registration.
# Killing the asynchronous shell function was racy: its child could log a
# registration during the next scenario and falsely blame the duplicate.
wait_for "the standby finishes its panel setup" 'grep -q "OmniRoute panel tunnel ready" "$STATE/standby.log"'
rm -f "$STATE/free"
wait_for "the standby stands down when the simulated owner returns" 'grep -q "owns the front door" "$STATE/standby.log"'
kill "$STANDBY_PID" 2>/dev/null || true; wait "$STANDBY_PID" 2>/dev/null || true

# 6) a recovery dispatch must not fight a healthy shift ---------------------------
before=$(grep -c '"kind":"register"' "$STATE/bridge.log")
run_shift GITHUB_RUN_ID=444
check "a duplicate shift stands down instead" 'grep -q "is already serving" "$STATE/standby.log"'
check "the duplicate never registers" \
  '[ "$(grep -c "\"kind\":\"register\"" "$STATE/bridge.log")" = "'"$before"'" ]'

[[ $fail == 0 ]] && echo "supervisor: all scenarios passed" || echo "supervisor: FAILURES"
exit $fail
