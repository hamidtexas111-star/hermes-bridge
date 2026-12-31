#!/usr/bin/env bash
# Synthetic profile only. No host ports, model credentials or network inside the containers.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
tmp=$(mktemp -d)
name="hermes-test-$(openssl rand -hex 12)"
image=nousresearch/hermes-agent@sha256:9f8dd7b15c93167a77a9fc0b72eca822d1ff35c322f5cdd0381c3bb18ca3d312
cleanup() {
  docker rm -fv "$name" >/dev/null 2>&1 || true
  docker volume rm "$name-source" "$name-new" >/dev/null 2>&1 || true
  rm -rf -- "$tmp"
}
trap cleanup EXIT
cat > "$tmp/config.yaml" <<'YAML'
webapp:
  enabled: true
  host: 0.0.0.0
  port: 9120
  public_url: "https://hermes-test.invalid"
security:
  allow_lazy_installs: false
YAML
chmod 644 "$tmp/config.yaml"
docker pull --quiet "$image"
docker volume create "$name-source" >/dev/null
docker volume create "$name-new" >/dev/null
run_probe() {
  local volume=$1 phase=$2
  HERMES_DASHBOARD_SESSION_TOKEN=$(openssl rand -hex 32)
  export HERMES_DASHBOARD_SESSION_TOKEN
  docker create --network none --name "$name" -e HERMES_DASHBOARD_SESSION_TOKEN \
    -v "$name-$volume:/opt/data" "$image" gateway run >/dev/null
  if [[ $phase == seed ]]; then docker cp "$tmp/config.yaml" "$name:/opt/data/config.yaml"; fi
  docker start "$name" >/dev/null
  docker exec -i --user hermes "$name" python - "$phase" <probe-hermes.py
}
run_probe source seed
docker kill "$name" >/dev/null
docker rm -v "$name" >/dev/null
run_probe source restart
docker exec --user hermes "$name" hermes backup -o /tmp/profile.zip >/dev/null
docker cp "$name:/tmp/profile.zip" "$tmp/profile.zip"
docker rm -fv "$name" >/dev/null
node test-recovery.mjs "$tmp/profile.zip" "$tmp/recovered.zip"
# The directory is private. Allow the unprivileged user in this offline container to read its synthetic fixture.
chmod 644 "$tmp/recovered.zip"
docker run --rm --name "$name" --network none -v "$name-new:/opt/data" \
  -v "$tmp/recovered.zip:/tmp/recovered.zip:ro" "$image" import --force /tmp/recovered.zip
run_probe new restored
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  printf 'Isolated Gateway and Webapp checks passed. Verified synthetic sessions, files and preferences after a crash and a fresh-volume restore. D1 was emulated. No permanent service or mobile connection.\n\nTested image `%s`\n' "$image" >> "$GITHUB_STEP_SUMMARY"
fi
