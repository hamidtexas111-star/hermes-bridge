#!/usr/bin/env bash
# One-command setup for an always-on Docker host.
# Works on Oracle Cloud Always Free (Ubuntu 24.04 ARM or x86), a small VPS, or a home server.
# Run from the repository root:  sudo bash node/install-host.sh
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=$(pwd)
DEST=${DEST:-/opt/hermes-bridge}
ENVFILE=/etc/hermes-node.env
NODE_VERSION=${NODE_VERSION:-22.20.0}

say() { printf '\n== %s\n' "$*"; }
need() { command -v "$1" >/dev/null 2>&1; }

if [[ $EUID -ne 0 ]]; then
  echo "run with sudo: sudo bash node/install-host.sh" >&2
  exit 1
fi

say "docker"
if ! need docker; then
  curl -fsSL https://get.docker.com | sh
fi
systemctl enable --now docker >/dev/null 2>&1 || true

say "node ${NODE_VERSION}"
if ! need node || [[ $(node -p 'process.versions.node.split(".")[0]' 2>/dev/null || echo 0) -lt 22 ]]; then
  arch=$(uname -m); case "$arch" in aarch64|arm64) a=arm64;; *) a=x64;; esac
  curl -fsSL "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${a}.tar.xz" -o /tmp/node.tar.xz
  tar xf /tmp/node.tar.xz -C /usr/local --strip-components=1 --exclude=CHANGELOG.md --exclude=LICENSE --exclude=README.md
  rm -f /tmp/node.tar.xz
fi
node -v

say "cloudflared"
if ! need cloudflared; then
  arch=$(uname -m); case "$arch" in aarch64|arm64) a=arm64;; *) a=amd64;; esac
  curl -fsSL -o /usr/local/bin/cloudflared \
    "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-${a}"
  chmod 0755 /usr/local/bin/cloudflared
fi
cloudflared --version | head -1

say "files"
mkdir -p "$DEST"
if [[ "$SRC" != "$DEST" ]]; then
  tar -C "$SRC" -cf - --exclude node_modules --exclude .git . | tar -C "$DEST" -xf -
fi
chmod +x "$DEST/node/run-node.sh"

if [[ ! -f "$ENVFILE" ]]; then
  umask 077
  cat > "$ENVFILE" <<'ENV'
# Fill these in, then run:  systemctl restart hermes-node
BRIDGE_URL=
NODE_KEY=
BRIDGE_KEY=
BACKUP_TOKEN=
RECOVERY_KEY=
HERMES_WEBAPP_PASSWORD=
HERMES_WEBAPP_SECRET=
# Optional Telegram delivery
# BOT_TOKEN=
# OWNER_ID=
ENV
  chmod 600 "$ENVFILE"
  echo "created $ENVFILE — fill in the values and run again"
  exit 0
fi
chmod 600 "$ENVFILE"

say "systemd"
cat > /etc/systemd/system/hermes-node.service <<UNIT
[Unit]
Description=Hermes agent node (bridge client)
After=docker.service network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=$ENVFILE
Environment=SHIFT_SECONDS=0
Environment=HERMES_IMAGE=nousresearch/hermes-agent:v1.1.2
WorkingDirectory=$DEST
ExecStart=/bin/bash $DEST/node/run-node.sh
Restart=always
RestartSec=15
TimeoutStopSec=90
KillMode=control-group

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable hermes-node
systemctl restart hermes-node
sleep 3
systemctl --no-pager --lines=20 status hermes-node || true

cat <<'DONE'

Done. Useful commands:
  journalctl -u hermes-node -f          # live log
  systemctl restart hermes-node         # after editing /etc/hermes-node.env
  docker exec -it hermes hermes setup   # configure the model once
  docker exec -it hermes hermes auth add nous
DONE
