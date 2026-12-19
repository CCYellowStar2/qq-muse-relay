#!/bin/bash
# Run on the front server interactively: prompts for QQ AppID (visible) and
# AppSecret (hidden), writes $FRONT_HOME/qq-bot.env (default
# ~/messaging-front/qq-bot.env) with 0600, never echoes the secret.
set -euo pipefail
FRONT_HOME="${FRONT_HOME:-$HOME/messaging-front}"
DEST="$FRONT_HOME/qq-bot.env"
mkdir -p "$FRONT_HOME"
read -rp "QQ AppID: " APPID
read -rsp "QQ AppSecret (hidden, paste then Enter): " SECRET; echo
if [ -z "$APPID" ] || [ -z "$SECRET" ]; then echo "Empty value, aborting."; exit 1; fi
umask 077
printf 'QQ_APP_ID=%s\nQQ_APP_SECRET=%s\n' "$APPID" "$SECRET" > "$DEST.tmp"
chmod 600 "$DEST.tmp"
mv "$DEST.tmp" "$DEST"
unset SECRET APPID
echo "OK: $DEST written, perms $(stat -c %a "$DEST")"
