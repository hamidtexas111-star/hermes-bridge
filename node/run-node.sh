#!/usr/bin/env bash
# Hermes runtime node — one GitHub Actions shift.
#
# Lifecycle: pull images -> restore profile -> start gateway -> open the agent tunnel ->
# register with the bridge -> start OmniRoute -> open the panel tunnel -> serve for
# SHIFT_SECONDS (supervising everything) -> final backup -> exit (successor takes over).
# All persistent state lives in Cloudflare (encrypted backups), so losing this runner at
# any moment may lose changes since the last remotely verified checkpoint.
set -euo pipefail
umask 077

IMAGE=${HERMES_IMAGE:-nousresearch/hermes-agent:v1.1.2}
NAME=${HERMES_NAME:-hermes}
OMNI_IMAGE=${OMNI_IMAGE:-diegosouzapw/omniroute:3.8.51}
OMNI_NAME=${OMNI_NAME:-omniroute}
OMNI_PORT=${OMNI_PORT:-20128}
OMNI_PANEL_PORT=${OMNI_PANEL_PORT:-20129}
export HERMES_BACKUP_OWNER="${GITHUB_RUN_ID:-local-$$}"
RUNTIME_NETWORK=${HERMES_DOCKER_NETWORK:-hermes-runtime}
OMNI_DATA=""   # set after the profile directory is known
SHIFT_SECONDS=${SHIFT_SECONDS:-19200}          # 0 = forever (a real host); 5h20m on CI
BACKUP_EVERY=${BACKUP_EVERY:-180}              # target interval; verification can take longer
HEARTBEAT_EVERY=${HEARTBEAT_EVERY:-60}
SUPERVISE_EVERY=${SUPERVISE_EVERY:-45}         # how often the watchdog looks around
OWNER_CHECK_EVERY=${OWNER_CHECK_EVERY:-150}
STANDBY=${STANDBY:-0}                # 1 = boot now, take over when the owner leaves
LANE=${LANE:-a}                      # the concurrency lane this shift occupies
CONTINUOUS=${CONTINUOUS:-1}          # queue a warm successor shortly before the end
HANDOVER_LEAD=${HANDOVER_LEAD:-150}  # seconds of head start given to the successor
STANDBY_TIMEOUT=${STANDBY_TIMEOUT:-600}
PROFILE=${HERMES_HOME:-$HOME/.hermes}
VAULT=${BACKUP_DIR:-$HOME/.hermes-recovery}
WORK=$HOME/.hermes-node
PROJECT_DIR=${HERMES_PROJECT_DIR:-$HOME/.hermes-projects}
PROJECT_STATE_WRITABLE=0
PROJECT_MOUNT_MODE=:ro
SKIP_FINAL=1 # do not publish partial or unverified restored profiles

for v in BRIDGE_URL NODE_KEY BRIDGE_KEY BACKUP_TOKEN RECOVERY_KEY OMNI_INITIAL_PASSWORD OMNI_JWT_SECRET OMNI_API_KEY_SECRET; do
  [[ -n "${!v:-}" ]] || { echo "::error::missing required setting $v"; exit 1; }
done
[[ "$BRIDGE_URL" == https://* || "$BRIDGE_URL" == http://127.0.0.1:* ]] \
  || { echo "::error::BRIDGE_URL must be an https origin"; exit 1; }
BACKUP_TOKEN=$BACKUP_TOKEN NODE_KEY=$NODE_KEY node - <<'JS'
const need=[['BRIDGE_KEY','BACKUP_TOKEN'],['BACKUP_TOKEN','NODE_KEY']];
for(const [a,b] of need) if(process.env[a]===process.env[b]){console.error(`::error::${a} must differ from ${b}`);process.exit(1)}
if(!/^[a-f0-9]{64}$/i.test(process.env.RECOVERY_KEY||'')){console.error('::error::RECOVERY_KEY must be 64 hex characters');process.exit(1)}
JS

echo "::notice::shift=${SHIFT_SECONDS}s backup=${BACKUP_EVERY}s supervise=${SUPERVISE_EVERY}s"
mkdir -p "$PROFILE" "$VAULT" "$WORK"
OMNI_DATA=${HERMES_OMNI_DATA_DIR:-$HOME/.hermes-omniroute}
chmod 700 "$VAULT" "$WORK"
printf '%s' "$RECOVERY_KEY" | xxd -r -p > "$VAULT/recovery.key"
chmod 600 "$VAULT/recovery.key"

api() { # api <path> <key> [json]
  curl -sS --fail-with-body --max-time 20 -X POST "$BRIDGE_URL$1" \
    -H "authorization: Bearer $2" -H 'content-type: application/json' \
    --data "${3:-}"
}
node_body() { # node_body <url> <omni>
  node -e 'let diagnostics;try{diagnostics=JSON.parse(require("fs").readFileSync(process.argv[3],"utf8"))}catch{};process.stdout.write(JSON.stringify({url:process.argv[1],omni:process.argv[2]||"",label:process.env.HERMES_BACKUP_OWNER||"",diagnostics}))' "$1" "${2:-}" "$WORK/diagnostics.json"
}
register_node() {
  api /node/register "$NODE_KEY" "$(node_body "${NODE_URL:-}" "${OMNI_URL:-}")" >/dev/null \
    || { echo "::warning::registration failed"; return 1; }
}
heartbeat() {
  # An empty omni value tells the bridge to forget a panel that stopped answering.
  local body
  body=$(node_body "${NODE_URL:-}" "${OMNI_URL:-}")
  api /node/heartbeat "$NODE_KEY" "$body" >/dev/null && return 0
  sleep 5
  api /node/heartbeat "$NODE_KEY" "$body" >/dev/null && return 0
  echo "::warning::heartbeat failed"
  # Two misses in a row would let the front door consider us stale, so re-register.
  register_node || true
}
http_ready() { # Only real HTTP responses, not curl failure or 5xx.
  local code
  code=$(curl -sS -o /dev/null --max-time "$2" -w '%{http_code}' "$1" 2>/dev/null) || return 1
  [[ "$code" =~ ^(2[0-9][0-9]|301|302|303|307|308|401|403)$ ]]
}
gateway_up() {
  http_ready http://127.0.0.1:9120/api/status 5
}
omni_up() {
  curl -sfo /dev/null --max-time 4 "http://127.0.0.1:$OMNI_PORT/api/monitoring/health" 2>/dev/null
}
probe_public() {
  http_ready "$1/api/status" 8
}
probe_panel() {
  http_ready "$1/api/monitoring/health" 8
}
panel_proxy_up() {
  curl -fsS -o /dev/null --max-time 3 "http://127.0.0.1:$OMNI_PANEL_PORT/api/monitoring/health" 2>/dev/null
}

read_owner() { # "<label>\t<stale>" or "\t" when nobody is registered
  api /node "$NODE_KEY" '{}' 2>/dev/null | node -e '
    let raw="";process.stdin.on("data",c=>raw+=c).on("end",()=>{
      try{const n=JSON.parse(raw).node;
        process.stdout.write(n?`${n.label||""}\t${n.stale?1:0}`:"\t")}catch{process.stdout.write("\t")}});'
}
owner_is_other() { # fresh registration that belongs to a different shift
  local label stale
  IFS=$'\t' read -r label stale <<<"$(read_owner || true)"
  [[ -n "${label:-}" && "$label" != "$HERMES_BACKUP_OWNER" && "${stale:-0}" == 0 ]]
}
dispatch_successor() {
  # A warm successor is queued into the other lane shortly before this shift ends, so
  # the next runner is already booted when the front door is released.
  [[ -n "${GH_TOKEN:-}" && -n "${GH_REPO:-}" ]] || return 1
  local other=b body code
  [[ "$LANE" == b ]] && other=a
  body=$(node -e 'process.stdout.write(JSON.stringify({ref:"main",inputs:{
    shift_seconds:String(process.argv[1]),continuous:"true",min_next_shift:String(process.argv[2]),
    standby:"true",lane:process.argv[3]}}))' "$SHIFT_SECONDS" "${MIN_NEXT:-300}" "$other")
  code=$(curl -sS -o /dev/null --max-time 20 -w '%{http_code}' -X POST     -H "authorization: Bearer $GH_TOKEN" -H 'accept: application/vnd.github+json'     -H 'content-type: application/json' --data "$body" \
    "https://api.github.com/repos/$GH_REPO/actions/workflows/node.yml/dispatches" 2>/dev/null || echo 000)
  if [[ "$code" == 204 ]]; then
    echo "successor queued in lane $other"
    touch "$WORK/successor-queued" "${GITHUB_WORKSPACE:-$PWD}/.node-successor"
    return 0
  fi
  echo "::warning::could not queue a warm successor ($code)"
  return 1
}

cleanup_container() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  docker rm -f "$OMNI_NAME" >/dev/null 2>&1 || true
  [[ -n "${AGENT_TUNNEL_PID:-}" ]] && kill "$AGENT_TUNNEL_PID" >/dev/null 2>&1 || true
  [[ -n "${OMNI_TUNNEL_PID:-}" ]] && kill "$OMNI_TUNNEL_PID" >/dev/null 2>&1 || true
  [[ -n "${PANEL_PROXY_PID:-}" ]] && kill "$PANEL_PROXY_PID" >/dev/null 2>&1 || true
  [[ -n "${JOB_PID:-}" ]] && kill "$JOB_PID" >/dev/null 2>&1 || true
  [[ -n "${OMNI_SAVE_PID:-}" ]] && kill "$OMNI_SAVE_PID" >/dev/null 2>&1 || true
  [[ -n "${PERIODIC_SAVE_PID:-}" ]] && kill "$PERIODIC_SAVE_PID" >/dev/null 2>&1 || true
}

# OmniRoute keeps provider credentials and gateway keys in its SQLite store. It lives
# inside the profile directory so the same encrypted archive carries both services,
# and the heavy ephemeral parts are pruned before every snapshot.
prune_omni() {
  # Runtime caches and logs are excluded by the independent archive builder.
  # Do not delete files from a living router or weaken their permissions here.
  return 0
}
repair_data() {
  # Use the image's configured UID/GID, never expose provider keys to other users.
  local configured identity uid gid
  configured=$(docker image inspect --format '{{.Config.User}}' "$OMNI_IMAGE") || return 1
  if [[ -z "$configured" ]]; then uid=0; gid=0
  else
    identity=$(docker run --rm --network none --entrypoint sh "$OMNI_IMAGE" -c 'printf "%s:%s" "$(id -u)" "$(id -g)"') || return 1
    [[ "$identity" =~ ^([0-9]+):([0-9]+)$ ]] || return 1
    uid=${BASH_REMATCH[1]}; gid=${BASH_REMATCH[2]}
  fi
  sudo -n chown -R --no-dereference "$uid:$gid" "$OMNI_DATA" &&
    sudo -n find -P "$OMNI_DATA" -type d -exec chmod 700 {} + &&
    sudo -n find -P "$OMNI_DATA" -type f -exec chmod u+rw,go-rwx {} +
}

release_node() {
  # Tell the bridge this node is gone so the stable address stops pointing at it.
  api /node/stop "$NODE_KEY" "$(node -e 'process.stdout.write(JSON.stringify({label:process.env.HERMES_BACKUP_OWNER}))')" >/dev/null 2>&1 || true
}

# Hermes writes a redacted auth.json into its own backups, so an archive can never carry
# the Nous Portal login by itself; `hermes import` then drops the credential store on
# boot anyway. The live store is therefore mirrored into a file Hermes does not manage
# (node-auth.json), which rides inside the archive, is unpacked again on restore and is
# written back into the container once the new gateway is up.
keep_auth() { # keep_auth <archive> — mirror the live store into the archive
  local archive=$1 live=$WORK/auth-live.json store=$PROFILE/node-auth.json candidate=""
  if docker exec -i "$NAME" cat /opt/data/auth.json >"$live" 2>/dev/null \
     && node -e 'try{const a=JSON.parse(require("fs").readFileSync(process.argv[1],"utf8"));const p=a.providers||{},c=a.credential_pool||{};process.exit(Object.keys(p).length||Object.keys(c).length?0:1)}catch{process.exit(1)}' "$live"; then
    candidate=$live
  elif [[ -s "$store" ]]; then
    candidate=$store
  fi
  [[ -n "$candidate" ]] || return 0
  if [[ "$candidate" != "$store" ]] && ! cmp -s "$candidate" "$store"; then cp -f "$candidate" "$store" 2>/dev/null || return 0; fi
  chmod 600 "$store" 2>/dev/null || true
  python3 - "$archive" "$store" <<'PYAUTH' || true
import shutil, sys, zipfile
archive, store = sys.argv[1], sys.argv[2]
payload = open(store, "rb").read()
tmp = archive + ".embed"
with zipfile.ZipFile(archive) as src, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as out:
    for item in src.infolist():
        if item.filename == "node-auth.json":
            continue
        out.writestr(item, src.read(item.filename))
    out.writestr("node-auth.json", payload)
shutil.move(tmp, archive)
PYAUTH
  return 0
}
restore_auth() { # restore_auth <archive> — unpack the carried store for re-injection
  local archive=$1
  [[ -s "$archive" ]] || return 0
  python3 - "$archive" "$PROFILE/node-auth.json" <<'PYAUTH' || return 0
import json, os, sys, zipfile
archive, store = sys.argv[1], sys.argv[2]
try:
    with zipfile.ZipFile(archive) as z:
        data = json.loads(z.read("node-auth.json"))
except Exception:
    raise SystemExit(0)
if not data.get("providers") and not data.get("credential_pool"):
    raise SystemExit(0)
with open(store, "wb") as handle:
    handle.write(json.dumps(data).encode())
os.chmod(store, 0o600)
print("carried provider credentials unpacked from the archive")
PYAUTH
}
inject_auth() { # inject_auth — write the carried store into the live container
  [[ -s "$PROFILE/node-auth.json" ]] || return 0
  if docker exec -i "$NAME" sh -c "cat > /opt/data/auth.json && chown $(id -u):$(id -g) /opt/data/auth.json && chmod 600 /opt/data/auth.json" < "$PROFILE/node-auth.json" 2>/dev/null; then
    echo "provider credentials re-injected into the profile"
  else
    echo "::warning::could not re-inject provider credentials"
  fi
}

snapshot() {
  local before after hint hint_epoch saved_id current
  node node/stability.mjs guard "$WORK" || { echo "::warning::insufficient resources for profile backup; earlier copies retained"; return 1; }
  before=$(node node/stability.mjs fingerprint "$PROFILE" 2>/dev/null) || before=""
  # Cheap skip only when the previous verified copy still exists, and never
  # indefinitely: full content verification at least every 15 minutes.
  if [[ -n "$before" && -s "$WORK/profile-hint" && "${FORCE_SNAPSHOT:-0}" != 1 ]]; then
    read -r hint hint_epoch saved_id < "$WORK/profile-hint" || true
    current=$(date +%s)
    if [[ "$before" == "$hint" && "$hint_epoch" =~ ^[0-9]+$ && "$saved_id" =~ ^[0-9a-f]{64}$ ]] &&
      (( current >= hint_epoch && current - hint_epoch < 900 )) &&
      node backup.mjs list --json | grep -Fq "\"$saved_id\""; then
      echo "unchanged metadata; verified remote profile retained"; return 0
    fi
  fi
  prune_omni
  if docker exec "$NAME" hermes backup -o /tmp/rolling.zip >/dev/null 2>&1 \
     && docker cp "$NAME:/tmp/rolling.zip" "$WORK/rolling.zip" >/dev/null 2>&1; then
    local fingerprint previous previous_id output remote_id
    keep_auth "$WORK/rolling.zip"
    fingerprint=$(python3 - "$WORK/rolling.zip" <<'PY'
import hashlib, struct, sys, zipfile
h=hashlib.sha256()
with zipfile.ZipFile(sys.argv[1]) as z:
    for item in sorted(z.infolist(),key=lambda i:i.filename):
        name=item.filename.encode("utf-8"); h.update(struct.pack(">Q",len(name))); h.update(name)
        h.update(struct.pack(">Q",item.file_size))
        with z.open(item) as f:
            for chunk in iter(lambda:f.read(1024*1024),b""): h.update(chunk)
print(h.hexdigest())
PY
    ) || fingerprint=""
    # Keep the content-based optimization even when logs change metadata.
    if [[ "${FORCE_SNAPSHOT:-0}" != 1 && -n "$fingerprint" && -s "$WORK/last-content-check" ]]; then
      read -r previous previous_id hint_epoch < "$WORK/last-content-check" || true
      current=$(date +%s)
      if [[ "$previous" == "$fingerprint" && "$previous_id" =~ ^[0-9a-f]{64}$ && "$hint_epoch" =~ ^[0-9]+$ ]] &&
        (( current >= hint_epoch && current - hint_epoch < 900 )) && node backup.mjs list --json | grep -Fq "\"$previous_id\""; then
        echo "unchanged profile content; verified remote copy retained"
        rm -f "$WORK/rolling.zip" "$WORK/rolling.zip.embed" "$WORK/auth-live.json"
        docker exec "$NAME" rm -f /tmp/rolling.zip >/dev/null 2>&1 || true
        return 0
      fi
    fi
    # The carried store is already embedded by keep_auth; here the archive is uploaded.
    output=$(SOURCE_ZIP="$WORK/rolling.zip" REMOTE_VERIFIED_ONLY=1 node backup.mjs create --upload) || { echo "$output"; echo "::warning::backup upload failed"; return 1; }
    echo "$output"
    remote_id=$(printf "%s\n" "$output" | awk '/Remote backup verified/{print $4}' | tail -1)
    if [[ -n "$fingerprint" && "$remote_id" =~ ^[0-9a-f]{64}$ ]]; then
      printf "%s %s %s\n" "$fingerprint" "$remote_id" "$(date +%s)" > "$WORK/last-content-check"
      after=$(node node/stability.mjs fingerprint "$PROFILE" 2>/dev/null) || after=""
      if [[ -n "$before" && "$before" == "$after" ]]; then printf "%s %s %s\n" "$after" "$(date +%s)" "$remote_id" > "$WORK/profile-hint"; else rm -f "$WORK/profile-hint"; fi
      # Only remove generated temporary copies after remote verification.
      rm -f "$WORK/rolling.zip" "$WORK/rolling.zip.embed" "$WORK/auth-live.json"
      docker exec "$NAME" rm -f /tmp/rolling.zip >/dev/null 2>&1 || true
    fi
  else
    echo "::warning::archive failed"
    return 1
  fi
}
project_checkpoint() {
  [[ "$PROJECT_STATE_WRITABLE" == 1 ]] || return 0
  flock -w 20 "$WORK/project.lock" node node/project-state.mjs save "$PROJECT_DIR" "$VAULT" "$WORK"
}
queue_checkpoint() {
  local state
  if state=$(timeout 45 node node/stability.mjs queue "$VAULT"); then
    printf '%s\n' "$state" > "$WORK/queue-backup-status"
  else
    printf 'failed\n' > "$WORK/queue-backup-status"
    echo "::warning::queue checkpoint failed; retained earlier copies"
  fi
}
periodic_data_checkpoint() {
  if snapshot; then printf 'ok\n' > "$WORK/profile-backup-status"; else
    printf 'failed\n' > "$WORK/profile-backup-status"
    echo "::warning::checkpoint not verified; retained previous remote copies"
  fi
  if node node/stability.mjs guard "$WORK"; then
    project_checkpoint || echo "::warning::project checkpoint failed; retained earlier copies"
    queue_checkpoint
  else
    printf 'skipped\n' > "$WORK/queue-backup-status"
  fi
}
final_backup() {
  [[ "${BACKED_UP_ON_EXIT:-0}" == 1 ]] && return 0
  echo "::group::final backup"
  if [[ -n "${PERIODIC_SAVE_PID:-}" ]]; then wait "$PERIODIC_SAVE_PID" || true; PERIODIC_SAVE_PID=""; fi
  if declare -F omni_final_checkpoint >/dev/null; then omni_final_checkpoint || echo "::warning::independent router checkpoint not verified; earlier copies retained"; fi
  project_checkpoint || echo "::warning::project checkpoint failed; retained earlier copies"
  if ! FORCE_SNAPSHOT=1 snapshot; then
    echo "::error::final backup not verified; retained remote snapshots remain intact"
    echo "::endgroup::"
    return 1
  fi
  queue_checkpoint
  BACKED_UP_ON_EXIT=1
  echo "::endgroup::"
}

finish() {
  set +e
  trap - EXIT INT TERM
  if [[ -n "${JOB_PID:-}" ]] && kill -0 "$JOB_PID" 2>/dev/null; then kill "$JOB_PID" 2>/dev/null || true; wait "$JOB_PID" || true; fi
  [[ "${SKIP_FINAL:-0}" == 1 ]] || final_backup
  [[ "${SKIP_RELEASE:-0}" == 1 ]] || release_node
  cleanup_container
}
trap finish EXIT
trap 'echo "interrupted"; exit 0' INT TERM

echo "::group::images"
# The agent image is pulled alone and first: it is on the critical path to a public
# address. The router image is fetched later, once the agent is already serving.
docker pull --quiet "$IMAGE" || { echo "::error::could not pull the agent image"; exit 1; }
echo "::endgroup::"

echo "::group::profile"
# Restore into a fresh staging directory first. Never publish or back up a
# partial import; preserve the prior working directory on any error.
import_verified_zip() {
  local archive=$1 stage prior
  stage=$(mktemp -d "$(dirname "$PROFILE")/.hermes-restore.XXXXXX")
  python3 - "$archive" <<'PYZIP' || return 1
import sys,zipfile
with zipfile.ZipFile(sys.argv[1]) as z:
    if z.testzip() is not None: raise ValueError('archive CRC failure')
PYZIP
  if ! docker run --rm --name "$NAME-restore" -e HERMES_UID="$(id -u)" -e HERMES_GID="$(id -g)" \
      -v "$stage:/opt/data" -v "$archive:/tmp/restore.zip:ro" "$IMAGE" \
      import --force $import_flags /tmp/restore.zip; then
    echo "::warning::profile importer returned an error; refusing partial restore"
    return 1
  fi
  if ! python3 - "$stage" <<'PYCHECK'
import sqlite3,sys
from pathlib import Path
root=Path(sys.argv[1])
if not (root/'config.yaml').is_file(): raise ValueError('configuration missing')
for p in root.rglob('*'):
    if not p.is_file() or p.is_symlink(): continue
    try:
        with p.open('rb') as f: isdb=f.read(16)==b'SQLite format 3\x00'
    except PermissionError: raise
    if isdb:
        with sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True) as db:
            if db.execute('PRAGMA quick_check').fetchone()!=('ok',): raise ValueError('SQLite integrity')
PYCHECK
  then echo "::warning::profile integrity test failed"; return 1; fi
  prior="$(dirname "$PROFILE")/.hermes-before-$(date +%s)-$$"
  if [[ -d "$PROFILE" ]]; then mv "$PROFILE" "$prior" || return 1; fi
  if ! mv "$stage" "$PROFILE"; then [[ ! -d "$prior" ]] || mv "$prior" "$PROFILE"; return 1; fi
  echo "Hermes profile import and SQLite integrity verified"
}
RESTORE_ID=""
if ! RESTORE_ROWS=$(node backup.mjs list --json); then
  echo "::error::cannot inspect remote snapshots; refusing to initialize empty profile"; exit 1
fi
if ! RESTORE_IDS=$(printf '%s' "$RESTORE_ROWS" | node -e '
  let raw="";process.stdin.on("data",c=>raw+=c).on("end",()=>{
    try{const rows=JSON.parse(raw);if(!Array.isArray(rows)||rows.some(x=>!/^[a-f0-9]{64}$/.test(x.id)))throw Error();process.stdout.write(rows.map(x=>x.id).join("\n"))}catch{process.exitCode=1}
  });'); then echo "::error::invalid remote manifest"; exit 1; fi
import_flags=""
if [[ -n "$RESTORE_IDS" ]]; then
  if docker run --rm "$IMAGE" import --help 2>/dev/null | grep -q -- '--messaging-off'; then
    import_flags="${IMPORT_FLAGS:---keep-host --messaging-off --routines-paused}"
  else
    echo "::error::image does not support safe restore flags; refusing to restore"; exit 1
  fi
  while IFS= read -r candidate; do
    [[ -n "$candidate" ]] || continue
    candidate_zip="$WORK/restore-$candidate.zip"
    echo "checking remote profile $candidate"
    if node backup.mjs recover "$candidate" "$candidate_zip" && import_verified_zip "$candidate_zip"; then
      RESTORE_ID="$candidate"
      RESTORE_ZIP="$candidate_zip"
      restore_auth "$RESTORE_ZIP"
      break
    fi
    echo "::warning::checkpoint rejected; trying older verified version"
  done <<< "$RESTORE_IDS"
  [[ -n "$RESTORE_ID" ]] || { echo "::error::all restore candidates failed; earlier copies retained"; exit 1; }
else
  echo "no remote archive yet; starting with an empty profile"
fi
# Migrate the router directory carried by legacy Hermes archives without
# deleting data. When an independent directory already exists, preserve the
# legacy copy in the imported profile until the standalone restore is verified.
if [[ -d "$PROFILE/omniroute-data" && ! -e "$OMNI_DATA" ]]; then
  mkdir -p "$(dirname "$OMNI_DATA")"
  mv "$PROFILE/omniroute-data" "$OMNI_DATA" || { echo "::error::could not preserve legacy router directory"; exit 1; }
fi
# Independent project files are recovered before the process can modify them.
export HERMES_PROJECT_CHECKPOINT_READY=0
if node node/project-state.mjs restore "$PROJECT_DIR" "$VAULT" "$WORK"; then
  PROJECT_STATE_WRITABLE=1
  PROJECT_MOUNT_MODE=""
  export HERMES_PROJECT_CHECKPOINT_READY=1
else
  echo "::warning::project vault not verified; no project backups will be overwritten"
  mkdir -p "$PROJECT_DIR"
fi
export HERMES_PROJECT_DIR="$PROJECT_DIR" BACKUP_DIR="$VAULT"
# hermes import --keep-host keeps this machine's host config, which is what we want for
# the listener and the tunnel, but it also drops the archived model/provider setup. The
# router entry and the model choice are the part of a profile that makes the agent work,
# so they are merged back from the same archive (and only those keys).
merge_migrated_config() { # merge_migrated_config <archive>
  [[ -s "$PROFILE/config.yaml" && -f "$1" ]] || return 0
  python3 - "$1" "$PROFILE/config.yaml" <<'PY'
import re, sys, zipfile
from pathlib import Path
archive, live = sys.argv[1], Path(sys.argv[2])
TAKE = ('model', 'model_aliases', 'model_catalog', 'providers')
def blocks(text):
    found, current, buf = {}, None, []
    for line in text.splitlines(True):
        m = re.match(r'^([A-Za-z_][\w-]*):(\s|$)', line)
        if m:
            if current:
                found[current] = ''.join(buf)
            current, buf = m.group(1), [line]
        elif current is not None:
            buf.append(line)
    if current:
        found[current] = ''.join(buf)
    return found
def duplicates(text):
    keys = re.findall(r'(?m)^([A-Za-z_][\w-]*):', text)
    return {k for k in keys if keys.count(k) > 1}
try:
    with zipfile.ZipFile(archive) as z:
        src = z.read('config.yaml').decode('utf-8', 'replace')
except Exception:
    print('no archived configuration to merge')
    raise SystemExit(0)
text = live.read_text(encoding='utf-8')
want = [k for k in TAKE if k in blocks(src)]
if not want:
    raise SystemExit(0)
merged = text
for key in want:
    block = blocks(src)[key]
    if key in blocks(text):
        merged = merged.replace(blocks(text)[key], block, 1)
    else:
        merged = merged.rstrip('\n') + '\n\n' + block.rstrip('\n') + '\n'
if not duplicates(merged) <= duplicates(text):
    print('migrated configuration would duplicate a section; keeping the host configuration')
    raise SystemExit(1)
(live.with_name('config.yaml.pre-migration')).write_text(text, encoding='utf-8')
live.write_text(merged, encoding='utf-8')
print('merged migrated sections: ' + ', '.join(want))
# Provider keys live in .env; the import keeps the host .env and can drop the archived
# provider credentials, which would leave the merged providers without a key. Only keys
# the host does not define are added, so nothing this machine set is overwritten.
env = live.with_name('.env')
if env.exists():
    try:
        with zipfile.ZipFile(archive) as z:
            archived = z.read('.env').decode('utf-8', 'replace')
    except Exception:
        archived = ''
    if archived:
        current = env.read_text(encoding='utf-8')
        have = set(re.findall(r'(?m)^([A-Za-z_][A-Za-z0-9_]*)', current))
        extra = [line for line in archived.splitlines()
                 if re.match(r'^[A-Za-z_][A-Za-z0-9_]*=', line) and line.split('=', 1)[0] not in have]
        if extra:
            env.with_name('.env.pre-migration').write_text(current, encoding='utf-8')
            env.write_text(current.rstrip('\n') + '\n' + '\n'.join(extra) + '\n', encoding='utf-8')
            print('restored %d archived provider key(s) into .env' % len(extra))
PY
}

configure_profile() {
  # Preserve the complete recovered configuration. Only migrate the old generated router address.
  if [[ -s "$PROFILE/config.yaml" ]]; then
    python3 - "$PROFILE/config.yaml" "$OMNI_PORT" <<'PY' || return 1
import os, re, sys, tempfile
from pathlib import Path
path = Path(sys.argv[1])
port = sys.argv[2]
original = path.read_text(encoding='utf-8')
pattern = r'(?m)^([ \t]+base_url:[ \t]*)(["\']?)http://(?:127\.0\.0\.1|localhost):[0-9]+/v1\2([ \t]*(?:#.*)?)$'
updated = re.sub(pattern, lambda m: m[1]+m[2]+'http://omniroute:'+port+'/v1'+m[2]+m[3], original)
bridge = os.environ.get('BRIDGE_URL', '')
if bridge:
    # A profile migrated from an older host still points the dashboard (and any
    # webhook URL) at that host's dead tunnel; pin it to this deployment's origin.
    updated = re.sub(r'https://[A-Za-z0-9.\-]*go\.altare\.global', bridge, updated)
    # A profile made on a bare host listens on 127.0.0.1 there; inside the runtime
    # container the published port only reaches 0.0.0.0.
    inside = False
    seen = set()
    pinned = []
    for line in updated.splitlines(True):
        if re.match(r'^webapp:\s*(#.*)?$', line):
            inside = True
            pinned.append(line)
            continue
        if inside and re.match(r'^\S', line):
            inside = False
        elif inside:
            m = re.match(r'^(\s+)(host|port|public_url):.*$', line)
            if m:
                values = {'host': '0.0.0.0', 'port': '9120', 'public_url': '"' + bridge + '"'}
                pinned.append('%s%s: %s\n' % (m.group(1), m.group(2), values[m.group(2)]))
                seen.add(m.group(2))
                continue
        pinned.append(line)
    updated = ''.join(pinned)
    if not re.search(r'(?m)^webapp:', updated):
        updated = updated.rstrip('\n') + '\n\nwebapp:\n  enabled: true\n  host: 0.0.0.0\n  port: 9120\n  public_url: "' + bridge + '"\n'
if updated != original:
    fd, name = tempfile.mkstemp(prefix='.config-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(updated)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name): os.unlink(name)
PY
    chmod 600 "$PROFILE/config.yaml"
  else
cat > "$PROFILE/config.yaml" <<YAML
webapp:
  enabled: true
  host: 0.0.0.0
  port: 9120
  public_url: "$BRIDGE_URL"
security:
  allow_lazy_installs: false
model:
  default: ${OMNI_MODEL:-auto/smart}
  provider: custom
  base_url: http://omniroute:${OMNI_PORT}/v1
  api_key: ${OMNI_GATEWAY_KEY:-loopback}
YAML
chmod 600 "$PROFILE/config.yaml"
  fi
}
merge_migrated_config "${RESTORE_ZIP:-}"
configure_profile
# An isolated Docker network lets the gateway reach OmniRoute by service name, not its own loopback.
docker network inspect "$RUNTIME_NETWORK" >/dev/null 2>&1 || docker network create "$RUNTIME_NETWORK" >/dev/null
echo "::endgroup::"

echo "::group::gateway"
cleanup_container
start_gateway() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  # Provider credentials are referenced as key_env in the profile config. Hermes
  # rewrites .env on boot and drops provider keys it does not manage, so they are
  # also handed to the process environment, where key_env resolves them first.
  local provider_env=()
  if [[ -f "$PROFILE/.env" ]]; then
    while IFS= read -r line; do
      [[ "$line" =~ ^(HERMES_PROVIDER_[A-Z0-9_]*_API_KEY)=(.*)$ ]] || continue
      [[ -n "${BASH_REMATCH[2]}" ]] && provider_env+=(-e "${BASH_REMATCH[1]}=${BASH_REMATCH[2]}")
    done < "$PROFILE/.env"
  fi
  # A workflow secret can supply the same key. The process environment is applied
  # after the file so it wins, and it survives Hermes rewriting .env on boot.
  local provider_name
  for provider_name in $(printenv | sed -n 's/^\(HERMES_PROVIDER_[A-Z0-9_]*_API_KEY\)=.*/\1/p'); do
    provider_env+=(-e "$provider_name=$(printenv "$provider_name")")
  done
  # Sign-in: Nous Portal OAuth when a Portal client id for this Webapp is provisioned,
  # username/password only as the local fallback. A non-loopback bind fails closed with
  # no provider at all, so the fallback stays unless the OAuth path is really configured.
  local auth_env=()
  local oauth_id="${DASHBOARD_OAUTH_CLIENT_ID:-}"
  local basic="${WEBAPP_BASIC_AUTH:-on}"
  if [[ -n "$oauth_id" ]]; then
    auth_env+=(-e HERMES_DASHBOARD_OAUTH_CLIENT_ID="$oauth_id")
  fi
  if [[ "$basic" == "on" || -z "$oauth_id" ]]; then
    [[ "$basic" != "on" && -z "$oauth_id" ]] && echo "::warning::no Webapp sign-in provider configured; keeping the password fallback"
    auth_env+=(-e HERMES_DASHBOARD_BASIC_AUTH_USERNAME="${WEBAPP_USER:-admin}")
    auth_env+=(-e HERMES_DASHBOARD_BASIC_AUTH_PASSWORD="${HERMES_WEBAPP_PASSWORD:?set HERMES_WEBAPP_PASSWORD}")
    auth_env+=(-e HERMES_DASHBOARD_BASIC_AUTH_SECRET="${HERMES_WEBAPP_SECRET:?set HERMES_WEBAPP_SECRET}")
  fi
  docker run -d --name "$NAME" --restart no --network "$RUNTIME_NETWORK" \
    ${provider_env[@]+"${provider_env[@]}"} \
    ${auth_env[@]+"${auth_env[@]}"} \
    -e HERMES_UID="$(id -u)" -e HERMES_GID="$(id -g)" \
    -e API_SERVER_HOST=0.0.0.0 \
    -p 127.0.0.1:9120:9120 -p 127.0.0.1:8642:8642 \
    -v "$PROFILE:/opt/data" -v "$PROJECT_DIR:/workspace$PROJECT_MOUNT_MODE" -e HERMES_PROJECT_DIR=/workspace -e TERMINAL_CWD=/workspace --shm-size=1g "$IMAGE" gateway run >/dev/null
}
start_gateway
for i in $(seq 1 60); do
  if gateway_up; then echo "gateway is answering after ${i}s"; break; fi
  if [[ $i -eq 60 ]]; then
    echo "::error::gateway did not answer on 127.0.0.1:9120"
    docker logs --tail 60 "$NAME" || true
    exit 1
  fi
  sleep 1
done
# The profile import intentionally drops provider credentials, so the copy kept by
# the last snapshot is written back when the gateway is already running. Without it
# every Nous Portal login dies at the next shift change.
inject_auth
echo "::endgroup::"

echo "::group::tunnel"
# trycloudflare returns 429 when tunnels are created in bursts, so each attempt backs
# off. In steady state this runs once per shift, every five hours.
NODE_URL=""
OMNI_URL=""
# start_tunnel <local port> <log file> -> sets TUNNEL_URL and TUNNEL_PID
start_tunnel() {
  local port=$1 log=$2 max_attempts=${3:-5} polls=${4:-40} attempt
  TUNNEL_URL=""
  for attempt in $(seq 1 "$max_attempts"); do
    : >"$log"
    cloudflared tunnel --no-autoupdate --protocol http2 --url "http://127.0.0.1:$port" \
      >"$log" 2>&1 &
    TUNNEL_PID=$!
    for _ in $(seq 1 "$polls"); do
      TUNNEL_URL=$(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$log" | head -1 || true)
      [[ -n "$TUNNEL_URL" ]] && return 0
      grep -q 'provisioning failed' "$log" && break
      sleep 2
    done
    kill "$TUNNEL_PID" >/dev/null 2>&1 || true
    wait "$TUNNEL_PID" >/dev/null 2>&1 || true
    echo "::warning::tunnel on port $port attempt $attempt failed, backing off"
    tail -3 "$log" || true
    if (( attempt < max_attempts )); then sleep $((attempt*40)); fi
  done
  return 1
}
if ! start_tunnel 9120 "$WORK/tunnel.log"; then
  echo "::error::tunnel did not report a public address"
  tail -40 "$WORK/tunnel.log" || true
  exit 1
fi
NODE_URL="$TUNNEL_URL"
AGENT_TUNNEL_PID=$TUNNEL_PID
echo "private tunnel ready"
for i in $(seq 1 20); do
  probe_public "$NODE_URL" && break || sleep 3
done
# A standby runner is fully booted but waits for the serving shift to leave, which is
# what turns a two minute handover into a few seconds.
if [[ "$STANDBY" == 1 ]]; then
  echo "::group::standby"
  waited=0
  while (( waited < STANDBY_TIMEOUT )); do
    owner_is_other || break
    echo "waiting for the serving shift to release the front door (${waited}s)"
    sleep 10
    waited=$((waited+10))
  done
  if owner_is_other; then
    echo "::error::the front door never became free; leaving it to the running shift"
    SKIP_FINAL=1; SKIP_RELEASE=1
    exit 1
  fi
  # Anything the previous shift archived after our restore is newer than our memory.
  LATEST_ID=$(node backup.mjs list --json | node -e '
    let raw="";process.stdin.on("data",c=>raw+=c).on("end",()=>{
      try{process.stdout.write(JSON.parse(raw)[0]?.id||"")}catch{process.stdout.write("")}
    });')
  if [[ -n "${LATEST_ID:-}" && "$LATEST_ID" != "${RESTORE_ID:-}" ]]; then
    echo "picking up the last archive from the outgoing shift"
    SKIP_FINAL=1; SKIP_RELEASE=1
    if node backup.mjs recover "$LATEST_ID" "$WORK/restore-late.zip" \
        && docker stop "$NAME" >/dev/null \
       && import_verified_zip "$WORK/restore-late.zip"; then
      RESTORE_ID=$LATEST_ID
      restore_auth "$WORK/restore-late.zip"
      configure_profile
      start_gateway
      for i in $(seq 1 40); do gateway_up && break; sleep 1; done
      if ! gateway_up; then echo "::error::gateway failed after restoring newest profile"; exit 1; fi
      # The import of the newest archive wiped the live store again; put it back.
      inject_auth
      SKIP_FINAL=0; SKIP_RELEASE=0
    else
      echo "::error::could not adopt newest archive; refusing to publish an older profile"
      exit 1
    fi
  fi
  echo "::endgroup::"
elif owner_is_other; then
  # A recovery dispatch that finds a healthy shift must not fight it for the address.
  echo "::error::shift $(read_owner | cut -f1) is already serving; standing down"
  SKIP_FINAL=1; SKIP_RELEASE=1
  exit 0
fi
# The agent is live from here on: register before the router is even unpacked, so the
# public address comes back as early as possible after a handover.
if ! register_node; then SKIP_FINAL=1; SKIP_RELEASE=1; exit 1; fi
# Only now does the second image start downloading: it used to compete with the image
# the agent needs to boot, which pushed the public address back by a minute.
docker pull --quiet "$OMNI_IMAGE" & OMNI_PULL=$!
READY_MARK="${GITHUB_WORKSPACE:-$PWD}/.node-ready"
touch "$WORK/ready" "$READY_MARK"
SKIP_FINAL=0
# A cancelled job is killed, not asked politely, so the trap cannot be relied on.
# Taking a snapshot as soon as we are live keeps the loss window short.
echo "initial snapshot"
if snapshot; then printf 'ok\n' > "$WORK/profile-backup-status"; else printf 'failed\n' > "$WORK/profile-backup-status"; echo "::warning::initial checkpoint not verified"; fi
echo "::endgroup::"

echo "::group::omniroute"
start_omni_checkpoint() {
  [[ "${OMNI_STATE_WRITABLE:-0}" == 1 ]] && omni_up && node node/stability.mjs guard "$WORK" || return 0
  if [[ -z "${OMNI_SAVE_PID:-}" ]] || ! kill -0 "$OMNI_SAVE_PID" 2>/dev/null; then
    [[ -n "${OMNI_SAVE_PID:-}" ]] && wait "$OMNI_SAVE_PID" || true
    node node/omni-state.mjs save "$OMNI_DATA" "$VAULT" "$WORK" & OMNI_SAVE_PID=$!
  fi
}
omni_final_checkpoint() {
  [[ "${OMNI_STATE_WRITABLE:-0}" == 1 ]] && omni_up || return 0
  [[ -n "${OMNI_SAVE_PID:-}" ]] && wait "$OMNI_SAVE_PID" || true
  node node/omni-state.mjs save "$OMNI_DATA" "$VAULT" "$WORK"
}
start_panel_proxy() {
  local attempts=${1:-10}
  [[ -n "${PANEL_PROXY_PID:-}" ]] && kill "$PANEL_PROXY_PID" >/dev/null 2>&1 || true
  node --input-type=commonjs - "$OMNI_PORT" "$OMNI_PANEL_PORT" <<'JS' &
const http=require("node:http"), path=require("node:path");
const upstream=Number(process.argv[2]), listen=Number(process.argv[3]);
const server=http.createServer((req,res)=>{
  const raw=req.url||"/";
  try{
    if(!raw.startsWith("/")||raw.startsWith("//")||raw.includes("\\"))throw Error("path");
    let decoded=raw.split("?")[0];
    for(let i=0;i<4;i++){const next=decodeURIComponent(decoded);if(next===decoded)break;decoded=next;}
    if(/%[0-9a-f]{2}/i.test(decoded))throw Error("ambiguous path");
    const normalized=path.posix.normalize(decoded.replace(/\\/g,"/"));
    if(/(?:^|\/)v1(?:\/|$)/i.test(normalized)||/(?:^|\/)v1(?:\/|$)/i.test(decoded)){res.writeHead(403,{"content-type":"text/plain"});return res.end("Inference API is private");}
  }catch{res.writeHead(400);return res.end("Invalid path");}
  const headers={...req.headers};
  for(const name of ["connection","proxy-connection","keep-alive","upgrade","transfer-encoding","te","trailer"])delete headers[name];
  const forward=http.request({hostname:"127.0.0.1",port:upstream,path:raw,method:req.method,headers},up=>{
    const output={...up.headers};for(const name of ["connection","proxy-connection","keep-alive","upgrade","transfer-encoding","te","trailer"])delete output[name];
    res.writeHead(up.statusCode||502,output);up.pipe(res);
  });
  forward.on("error",()=>{if(!res.headersSent)res.writeHead(502);res.end();});
  req.on("aborted",()=>forward.destroy());req.pipe(forward);
});
server.listen(listen,"127.0.0.1");
JS
  PANEL_PROXY_PID=$!
  for i in $(seq 1 "$attempts"); do
    curl -fsS -o /dev/null --max-time 3 "http://127.0.0.1:$OMNI_PANEL_PORT/api/monitoring/health" && return 0
    sleep 1
  done
  return 1
}

# OmniRoute is the OpenAI-compatible router the agent talks to. It listens on loopback
# only; the dashboard gets its own tunnel, the /v1 plane stays private.
run_omni() {
  docker rm -f "$OMNI_NAME" >/dev/null 2>&1 || true
  docker run -d --name "$OMNI_NAME" --restart no --network "$RUNTIME_NETWORK" --network-alias omniroute \
    -e DATA_DIR=/app/data -e HOSTNAME=0.0.0.0 -e PORT="$OMNI_PORT" -e NODE_ENV=production \
    -e REQUIRE_API_KEY=false \
    -e FETCH_CONNECT_TIMEOUT_MS="${OMNI_FETCH_CONNECT_TIMEOUT_MS:-25000}" \
    -e FETCH_TIMEOUT_MS="${OMNI_FETCH_TIMEOUT_MS:-300000}" \
    -e INITIAL_PASSWORD="$OMNI_INITIAL_PASSWORD" \
    -e JWT_SECRET="$OMNI_JWT_SECRET" \
    -e API_KEY_SECRET="$OMNI_API_KEY_SECRET" \
    -e BASE_URL="${OMNI_PUBLIC_URL:-}" -e NEXT_PUBLIC_BASE_URL="${OMNI_PUBLIC_URL:-}" \
    -p "127.0.0.1:$OMNI_PORT:$OMNI_PORT" -v "$OMNI_DATA:/app/data" "$OMNI_IMAGE" >/dev/null
}
wait_omni() {
  local ticks=$1 i
  for i in $(seq 1 "$ticks"); do
    omni_up && return 0
    sleep 2
  done
  return 1
}
if ! wait "$OMNI_PULL"; then
  echo "::warning::could not pull the router image"
fi
mkdir -p "$OMNI_DATA"
OMNI_STATE_WRITABLE=1
if ! node node/omni-state.mjs restore "$OMNI_DATA" "$VAULT" "$WORK"; then
  OMNI_STATE_WRITABLE=0
  echo "::warning::independent router restore not verified; keeping existing recovered data and preventing overwrites"
fi
# A provider egress proxy written for a host where the router shared a namespace
# (127.0.0.1:port) cannot be reached from a container on its own bridge network:
# every combo target on that provider is skipped before dispatch and the caller
# only sees 503 "all targets were skipped by pre-dispatch filters". Detach those
# assignments in the restored checkpoint so the provider goes out directly.
heal_router_egress() {
  [[ "${OMNI_PROXY_HEAL:-1}" == 1 ]] || return 0
  local healed
  if healed=$(node node/omni-heal.mjs "$OMNI_DATA" 2>/dev/null) && [[ "$healed" == *'"changed":1'* ]]; then
    echo "::warning::router egress repair: $healed"
  elif [[ -n "$healed" ]]; then
    echo "router egress: $healed"
  fi
}
repair_data
heal_router_egress
run_omni
if wait_omni 60; then
  echo "omniroute is answering"
else
  echo "::warning::omniroute did not answer, repairing its data directory and retrying"
  docker logs --tail 15 "$OMNI_NAME" 2>&1 || true
  repair_data
  heal_router_egress
  run_omni
  if wait_omni 60; then
    echo "omniroute is answering after the retry"
  else
    echo "::warning::omniroute is still down; the agent keeps running"
    docker logs --tail 30 "$OMNI_NAME" 2>&1 || true
  fi
fi
# A second tunnel carries the dashboard. It is not fatal for the agent.
if omni_up && start_panel_proxy && start_tunnel "$OMNI_PANEL_PORT" "$WORK/tunnel-omni.log"; then
  OMNI_URL="$TUNNEL_URL"
  OMNI_TUNNEL_PID=$TUNNEL_PID
  echo "OmniRoute panel tunnel ready"
  register_node || true
else
  echo "::warning::the panel has no public address this shift"
fi
echo "::endgroup::"

start_omni_checkpoint
echo "::group::serve"
started=$SECONDS
next_backup=$((SECONDS+BACKUP_EVERY))
next_beat=$SECONDS
next_supervise=$((SECONDS+SUPERVISE_EVERY))
next_owner=$((SECONDS+OWNER_CHECK_EVERY))
tunnel_misses=0; gw_misses=0; omni_misses=0; panel_misses=0; panel_retry_after=0; panel_local_misses=0
while (( SHIFT_SECONDS == 0 || SECONDS - started < SHIFT_SECONDS )); do
  if (( SECONDS >= next_beat )); then
    heartbeat
    next_beat=$((SECONDS+HEARTBEAT_EVERY))
  fi
  if [[ "$CONTINUOUS" == 1 && -z "${SUCCESSOR_SENT:-}" ]] \
     && (( SHIFT_SECONDS > 0 && SECONDS - started >= SHIFT_SECONDS - HANDOVER_LEAD )); then
    if dispatch_successor; then SUCCESSOR_SENT=1; else SUCCESSOR_SENT=2; fi
  fi
  if (( SECONDS >= next_backup )); then
    echo "periodic backup"
    start_omni_checkpoint
    if [[ -z "${PERIODIC_SAVE_PID:-}" ]] || ! kill -0 "$PERIODIC_SAVE_PID" 2>/dev/null; then
      [[ -z "${PERIODIC_SAVE_PID:-}" ]] || wait "$PERIODIC_SAVE_PID" || true
      periodic_data_checkpoint & PERIODIC_SAVE_PID=$!
    else
      echo "::notice::previous data checkpoint is still running"
    fi
    next_backup=$((SECONDS+BACKUP_EVERY))
  fi
  if (( SECONDS >= next_supervise )); then
    next_supervise=$((SECONDS+SUPERVISE_EVERY))

    # Distinguish an application outage from a transport outage. Never replace
    # a healthy tunnel merely because its local process is restarting.
    hlocal=down; hpath=unknown; olocal=down; opath=unknown; provider_state=unknown
    if gateway_up; then
      hlocal=ok; gw_misses=0
      if probe_public "$NODE_URL"; then hpath=ok; tunnel_misses=0; else hpath=down; tunnel_misses=$((tunnel_misses+1)); fi
      if (( tunnel_misses >= 3 )); then
        echo "::warning::agent transport failed repeatedly while gateway is healthy"
        kill "$AGENT_TUNNEL_PID" >/dev/null 2>&1 || true
        # One bounded repair attempt: lengthy provisioning backoff must not
        # starve the other service or the regular heartbeat.
        if start_tunnel 9120 "$WORK/tunnel.log" 1 8; then
          NODE_URL="$TUNNEL_URL"; AGENT_TUNNEL_PID=$TUNNEL_PID
          register_node || true
          echo "::notice::agent tunnel recovered"
        else
          echo "::warning::agent transport recovery attempt failed"
        fi
        tunnel_misses=0
      fi
    else
      tunnel_misses=0
      gw_misses=$((gw_misses+1))
      echo "::warning::gateway is not answering (${gw_misses})"
      if (( gw_misses == 2 )); then
        if ! timeout 20 docker restart "$NAME" >/dev/null 2>&1; then
          if ! timeout 5 docker inspect "$NAME" >/dev/null 2>&1; then start_gateway
          else echo "::warning::gateway restart did not finish"; fi
        fi
      fi
      if (( gw_misses >= 10 )); then
        echo "::error::the gateway cannot be recovered inside this shift"
        exit 1
      fi
    fi

    # Router local health is distinct from its dashboard's transport. Do not
    # rewrite SQLite provider configuration during a live recovery.
    if health=$(curl -fsS --max-time 4 --max-filesize 65536 "http://127.0.0.1:$OMNI_PORT/api/monitoring/health" 2>/dev/null); then
      olocal=ok; omni_misses=0
      provider_state=$(printf '%s' "$health" | node node/stability.mjs provider-report) || provider_state=unknown
      if panel_proxy_up; then
        panel_local_misses=0
      else
        panel_local_misses=$((panel_local_misses+1))
        panel_misses=0
        if [[ -z "${PANEL_PROXY_PID:-}" ]] || ! kill -0 "$PANEL_PROXY_PID" 2>/dev/null || (( panel_local_misses >= 2 )); then
          if start_panel_proxy 3; then panel_local_misses=0; else echo "::warning::panel proxy unavailable"; fi
        fi
      fi
      if [[ -n "$OMNI_URL" ]] && (( panel_local_misses == 0 )); then
        if probe_panel "$OMNI_URL"; then opath=ok; panel_misses=0; else opath=down; panel_misses=$((panel_misses+1)); fi
        if (( panel_misses >= 3 )); then
          echo "::warning::OmniRoute panel transport failed while router is healthy"
          [[ -z "${OMNI_TUNNEL_PID:-}" ]] || kill "$OMNI_TUNNEL_PID" >/dev/null 2>&1 || true
          OMNI_TUNNEL_PID=""; OMNI_URL="";
          heartbeat
        fi
      fi
      if [[ -z "$OMNI_URL" ]] && (( panel_local_misses == 0 && SECONDS >= panel_retry_after )); then
        panel_retry_after=$((SECONDS+120))
        if start_tunnel "$OMNI_PANEL_PORT" "$WORK/tunnel-omni.log" 1 8; then
          OMNI_URL="$TUNNEL_URL"; OMNI_TUNNEL_PID=$TUNNEL_PID; panel_misses=0
          register_node || true
          echo "::notice::OmniRoute panel recovered"
        fi
      fi
    else
      panel_misses=0; panel_local_misses=0
      omni_misses=$((omni_misses+1))
      echo "::warning::omniroute is not answering (${omni_misses})"
      if (( omni_misses == 2 )); then
        OMNI_URL=""
        [[ -n "${OMNI_TUNNEL_PID:-}" ]] && kill "$OMNI_TUNNEL_PID" >/dev/null 2>&1 || true
        OMNI_TUNNEL_PID=""
        heartbeat
      fi
      # Restart the existing process, preserving configuration and provider data.
      if (( omni_misses == 2 )) || (( omni_misses % 6 == 0 )); then
        if ! timeout 20 docker restart "$OMNI_NAME" >/dev/null 2>&1; then
          if ! timeout 5 docker inspect "$OMNI_NAME" >/dev/null 2>&1; then run_omni
          else echo "::warning::router restart did not finish"; fi
        fi
      fi
    fi

    # Attach observations to the next existing heartbeat, without extra probes.
    node node/stability.mjs diagnostics "$WORK" "$hlocal" "$hpath" "$olocal" "$opath" "$provider_state" \
      "$(cat "$WORK/profile-backup-status" 2>/dev/null || echo unknown)" \
      "$(cat "$WORK/queue-backup-status" 2>/dev/null || echo unknown)" > "$WORK/diagnostics.tmp" && \
      mv "$WORK/diagnostics.tmp" "$WORK/diagnostics.json" || true

    # 4) if a newer shift somehow owns the front door, stand down without touching
    #    its registration or its archives.
    if (( SECONDS >= next_owner )); then
      next_owner=$((SECONDS+OWNER_CHECK_EVERY))
      IFS=$'\t' read -r owner_label owner_stale <<<"$(read_owner || true)"
      if [[ -n "${owner_label:-}" && "$owner_label" != "$HERMES_BACKUP_OWNER" && "${owner_stale:-0}" == 0 ]]; then
        echo "::error::shift $owner_label owns the front door; standing down"
        SKIP_FINAL=1; SKIP_RELEASE=1
        exit 0
      fi
    fi
  fi
  # The queue worker must not block ownership heartbeats while an answer is running.
  if (( SHIFT_SECONDS == 0 || SHIFT_SECONDS - (SECONDS - started) > 160 )); then
    if [[ -z "${JOB_PID:-}" ]] || ! kill -0 "$JOB_PID" 2>/dev/null; then
      [[ -n "${JOB_PID:-}" ]] && wait "$JOB_PID" || true
      timeout 150 node node/job-worker.mjs & JOB_PID=$!
    fi
  fi
  sleep 5
done
# Archive first, release second: the successor is queued the moment this job ends, so
# nothing that can be done earlier may sit between the last snapshot and the handover.
[[ -n "${JOB_PID:-}" ]] && wait "$JOB_PID" || true
final_backup
release_node
echo "handing over after ${SECONDS}s"
echo "::endgroup::"
