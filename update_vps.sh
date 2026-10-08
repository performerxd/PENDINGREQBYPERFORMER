#!/usr/bin/env bash
# Update TelePilot on the VPS: pull latest code, rebuild, restart.
set -e
APP_DIR="/opt/telepilot"
CONTAINER="telepilot"
[ "$(id -u)" -eq 0 ] || { echo "Run as root."; exit 1; }
cd "$APP_DIR"
echo "==> Pulling latest code..."
git pull --rebase
echo "==> Rebuilding image..."
docker build -t telepilot:latest .
echo "==> Restarting container (session + data are preserved)..."
docker rm -f "$CONTAINER" 2>/dev/null || true
docker run -d --name "$CONTAINER" \
  --restart unless-stopped \
  --env-file "$APP_DIR/.env" \
  -v "$APP_DIR/session:/app/session" \
  -v "$APP_DIR/data:/app/data" \
  telepilot:latest
echo "✅ Updated. Logs: docker logs -f $CONTAINER"
