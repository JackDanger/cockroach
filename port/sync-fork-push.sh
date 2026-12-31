#!/usr/bin/env bash
# Sync port artifacts (harness-side source of truth) into the ./crdb worktree
# on the fork's `danger` branch, commit, and push — the resilience loop.
# Run under flock so only one instance is active:
#   flock -n /tmp/cr-sync.lock port/sync-fork-push.sh
set -u
ROOT=/home/jdanger/termag/projects/cockroachdb
CRDB=$ROOT/crdb
LOG=$ROOT/port/sync.log
mkdir -p "$ROOT/docs/recon" "$ROOT/docs/design" "$ROOT/danger" "$ROOT/port"

cd "$CRDB"
while :; do
  sleep 300
  {
    git checkout -q danger
    cp -f "$ROOT"/docs/recon/*.md  "$CRDB/docs/recon/"  2>/dev/null
    cp -f "$ROOT"/docs/design/*.md "$CRDB/docs/design/" 2>/dev/null
    cp -f "$ROOT"/danger/*.dg      "$CRDB/danger/"      2>/dev/null
    cp -f "$ROOT"/port/*.md        "$CRDB/port/"        2>/dev/null
    if [ -n "$(git status --porcelain docs port danger 2>/dev/null)" ]; then
      git add docs port danger
      git commit -q -m "port sync: $(date -u +"%Y-%m-%d %H:%M")" || true
      if git push fork danger >/dev/null 2>&1; then
        echo "$(date -u +"%Y-%m-%d %H:%M") synced+pushed" >> "$LOG"
      else
        echo "$(date -u +"%Y-%m-%d %H:%M") PUSH FAILED" >> "$LOG"
      fi
    fi
  }
done
