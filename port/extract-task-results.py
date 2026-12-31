#!/usr/bin/env python3
"""Extract full task results from pi session logs (undoes the ~12KB
result-transport truncation). Walks the newest session jsonl under
~/.pi/agent/sessions/--home-jdanger-termag-projects-cockroachdb--/,
collects goal_dispatch toolResult messages (with details.state.tasks),
and writes each task's full result body to port/results/<TID>-<slug>.txt.
Usage: python3 port/extract-task-results.py [n-back]
"""
import glob, json, os, re, sys

SESS = glob.glob(os.path.expanduser(
    "~/.pi/agent/sessions/--home-jdanger-termag-projects-cockroachdb--/*.jsonl"))
SESS.sort()
back = int(sys.argv[1]) if len(sys.argv) > 1 else 0
out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
os.makedirs(out_dir, exist_ok=True)

batches = []  # (timestamp, path, tasks) in session order, oldest first
for path in SESS:
    for line in open(path):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("type") != "message":
            continue
        m = obj.get("message") or {}
        if m.get("toolName") != "goal_dispatch":
            continue
        state = ((m.get("details") or {}).get("state") or {})
        tasks = state.get("tasks") or []
        if not tasks:
            continue
        batches.append((obj.get("timestamp", ""), path, tasks))
if not batches:
    print("no goal_dispatch result found")
    sys.exit(0)
batches.sort(key=lambda b: str(b[0]))
# resolve n-back from the end
idx = len(batches) - 1 - back
for i in range(idx, len(batches)):
    ts, path, tasks = batches[i]
    tag = str(ts).replace(":", "").replace(".", "") or "unknown"
    for t in tasks:
        res = t.get("result") or ""
        slug = re.sub(r"[^a-z0-9]+", "-", t["title"].lower()).strip("-")[:40]
        out = os.path.join(out_dir, f"{tag}-{t['id']}-{slug}.txt")
        with open(out, "w") as f:
            f.write(f"<!-- task {t['id']} status={t.get('status')} title=\"{t['title']}\" agent={t.get('agent')} batch={ts} bytes={len(res)} -->\n")
            f.write(res)
    print(f"extracted {len(tasks)} task results (batch {ts}) from {os.path.basename(path)}")
