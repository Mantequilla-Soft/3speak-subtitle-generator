#!/usr/bin/env bash
# Deploy video search + analysis to the subtitle API (translate.3speak.tv).
#
#   sudo bash ~/mantequilla/3speak-subtitles/deploy/subtitle-api/install.sh
#
# 1. Moves Meilisearch onto the shared docker network `3speak-search`
#    (brief restart, data persists) and re-pushes the whole index.
# 2. Installs index.js / db.js / docker-compose.yml into the translator repo
#    (backups of the old files are kept as *.bak-<timestamp>).
# 3. Adds the search-only Meilisearch key to the translator .env.
# 4. Rebuilds and restarts the subtitle-api container, then smoke-tests it.
# Safe to re-run.
set -euo pipefail

SUBS=/home/tibfox/mantequilla/3speak-subtitles
TR=/home/eddiespino/3speak-translator
SRC=$SUBS/deploy/subtitle-api
TS=$(date +%Y%m%d-%H%M%S)

[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }

echo "== 1/4 Meilisearch on the shared network"
cd "$SUBS"
docker compose up -d meilisearch
# restart, not up -d: only the mounted code changed, and the loop must reload it
docker compose restart search-sync
for i in $(seq 1 30); do
  curl -sf http://127.0.0.1:7700/health >/dev/null && break; sleep 1
done
docker compose exec -T search-sync python -u src/search_sync.py --full --once

echo "== 2/4 Install API files into $TR"
for f in api/src/index.js api/src/db.js docker-compose.yml; do
  cp -p "$TR/$f" "$TR/$f.bak-$TS"
done
install -o eddiespino -g eddiespino -m 664 "$SRC/index.js" "$TR/api/src/index.js"
install -o eddiespino -g eddiespino -m 664 "$SRC/db.js" "$TR/api/src/db.js"
install -o eddiespino -g eddiespino -m 664 "$SRC/docker-compose.yml" "$TR/docker-compose.yml"

echo "== 3/4 Search key"
if ! grep -q '^MEILI_SEARCH_KEY=' "$TR/.env"; then
  grep '^MEILI_SEARCH_KEY=' "$SUBS/.env" >> "$TR/.env"
  echo "added MEILI_SEARCH_KEY to $TR/.env"
else
  echo "already present"
fi

echo "== 4/4 Rebuild subtitle-api"
cd "$TR"
docker compose up -d --build subtitle-api
for i in $(seq 1 30); do
  curl -sf http://127.0.0.1:3300/health >/dev/null && break; sleep 1
done

echo "== smoke test"
curl -s 'http://127.0.0.1:3300/subtitles/search?q=parranda&limit=2' | head -c 400; echo
curl -s 'http://127.0.0.1:3300/subtitles/encuentro/k8ityde0/meta' | head -c 300; echo
echo "done. Backups: $TR/*.bak-$TS"
