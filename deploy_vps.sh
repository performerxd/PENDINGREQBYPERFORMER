#!/usr/bin/env bash
# TelePilot VPS deployment (Ubuntu/Debian)
# Usage (as root):
#   curl -fsSL https://raw.githubusercontent.com/performerxd/PENDINGREQBYPERFPRMER/main/deploy_vps.sh -o deploy_vps.sh && bash deploy_vps.sh
set -e

REPO_URL="https://github.com/performerxd/PENDINGREQBYPERFPRMER.git"
APP_DIR="/opt/telepilot"
CONTAINER="telepilot"

[ "$(id -u)" -eq 0 ] || { echo "Run as root."; exit 1; }

echo "==> Installing Docker if missing..."
if ! command -v docker >/dev/null 2>&1; then
  apt-get update -y
  apt-get install -y ca-certificates curl git
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" > /etc/apt/sources.list.d/docker.list
  apt-get update -y
  apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin
  systemctl enable --now docker
fi

echo "==> Getting the bot code..."
if [ -d "$APP_DIR/.git" ]; then
  cd "$APP_DIR" && git pull --rebase || true
else
  rm -rf "$APP_DIR"
  git clone "$REPO_URL" "$APP_DIR"
  cd "$APP_DIR"
fi

echo "==> Writing .env (existing values kept as defaults; press Enter to keep)..."
ask() {
  local prompt="$1" default="$2" var="$3"
  read -r -p "$prompt [$default]: " input
  eval "$var=\"\${input:-$default}\""
}
if [ ! -f .env ]; then touch .env; fi
get_env() { grep -E "^$1=" .env | head -1 | cut -d= -f2-; }
set_env() {
  local key="$1" val="$2"
  if grep -qE "^$key=" .env; then
    sed -i "s|^$key=.*|$key=$val|" .env
  else
    echo "$key=$val" >> .env
  fi
}

ask "API_ID" "$(get_env API_ID)" API_ID
ask "API_HASH" "$(get_env API_HASH)" API_HASH
ask "BOT_TOKEN" "$(get_env BOT_TOKEN)" BOT_TOKEN
ask "CHANNEL_ID (private force-join channel, like -100...)" "$(get_env CHANNEL_ID)" CHANNEL_ID
ask "CHANNEL_INVITE_LINK (optional)" "$(get_env CHANNEL_INVITE_LINK)" CHANNEL_INVITE_LINK
ask "ADMIN_USER_IDS (your Telegram ID)" "$(get_env ADMIN_USER_IDS)" ADMIN_USER_IDS
ask "USERBOT_PHONE (optional, international format)" "$(get_env USERBOT_PHONE)" USERBOT_PHONE
ask "SUPABASE_URL (optional)" "$(get_env SUPABASE_URL)" SUPABASE_URL
ask "SUPABASE_SERVICE_KEY (optional)" "$(get_env SUPABASE_SERVICE_KEY)" SUPABASE_SERVICE_KEY
ask "TUTORIAL_URL (optional, shown on Tutorial button)" "$(get_env TUTORIAL_URL)" TUTORIAL_URL

set_env API_ID "$API_ID"
set_env API_HASH "$API_HASH"
set_env BOT_TOKEN "$BOT_TOKEN"
set_env CHANNEL_ID "$CHANNEL_ID"
set_env CHANNEL_INVITE_LINK "$CHANNEL_INVITE_LINK"
set_env ADMIN_USER_IDS "$ADMIN_USER_IDS"
set_env USERBOT_PHONE "$USERBOT_PHONE"
set_env SUPABASE_URL "$SUPABASE_URL"
set_env SUPABASE_SERVICE_KEY "$SUPABASE_SERVICE_KEY"
set_env TUTORIAL_URL "$TUTORIAL_URL"
chmod 600 .env

echo "==> Building image (first build takes a few minutes)..."
docker build -t telepilot:latest .

echo "==> Starting container with persistent storage..."
docker rm -f "$CONTAINER" 2>/dev/null || true
mkdir -p "$APP_DIR/session" "$APP_DIR/data"
docker run -d --name "$CONTAINER" \
  --restart unless-stopped \
  --env-file "$APP_DIR/.env" \
  -v "$APP_DIR/session:/app/session" \
  -v "$APP_DIR/data:/app/data" \
  telepilot:latest

echo
echo "✅ Deployed! Bot is running."
echo "   Logs:    docker logs -f $CONTAINER"
echo "   Restart: docker restart $CONTAINER"
echo "   Update:  bash $APP_DIR/update_vps.sh"
