#!/usr/bin/env bash
# Route https://translate.3speak.tv/search to the subtitle API (port 3300).
#   sudo bash ~/mantequilla/3speak-subtitles/deploy/subtitle-api/nginx-search.sh
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
F=/etc/nginx/sites-available/translate.3speak.tv
if grep -q 'location = /search' "$F"; then echo "already present"; exit 0; fi
BK=/root/translate.3speak.tv.bak-$(date +%Y%m%d-%H%M%S)   # outside sites-enabled
cp -p "$F" "$BK"
python3 - "$F" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read()
block = """    # Video search (subtitle API); /subtitles/search also works
    location = /search {
        proxy_pass http://127.0.0.1:3300;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    location / {"""
assert s.count("    location / {") == 1
open(p, "w").write(s.replace("    location / {", block, 1))
PY
if nginx -t; then
  systemctl reload nginx; sleep 2  # let old workers drain
  echo "ok, backup at $BK"
  curl -s 'https://translate.3speak.tv/search?q=bitcoin&limit=1' | head -c 200; echo
else
  cp -p "$BK" "$F"; echo "nginx -t failed, restored"; exit 1
fi
