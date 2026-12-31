# findings.md — CockroachDB → Danger port

Numbered registry of (a) bugs found in CockroachDB via models/audit,
(b) engine capabilities hit as named hand-offs, (c) process findings.
Numbering: B<n> = CRDB bug/x-risk, F<n> = danger-engine hand-off, P<n> = process.

## B-series — CockroachDB findings

(none yet)

## F-series — danger engine hand-offs

Standing user rule: **improve danger wherever you can.** Engine friction
encountered during this port is not silently worked around in models; it is
fixed in the engine. Protocol: prototype in a private build tree
(`/tmp/<tag>-danger`), verify against the existing gate suite, land in
`~/danger` (`git pull --rebase` first; never `git add -A`), record here.

- F1 (2025-12-31): `danger fast` requires the Rattle backend; `danger toolchain
  install` releases have no `aarch64-unknown-linux-gnu` Rattle tarball (404 on
  v0.2.2; doctor suggests building clang-19 too). Engine lane task: teach
  `danger toolchain install` to build Rattle from the in-repo `rattle/` fork
  on aarch64 hosts (or ship the artifact), so syntax-turns work on this box.
  Interim: models go through `danger check`/`danger prove` directly.
- F2 (2026-12-31, cockroach_hlc): a free-running environment daemon (a physical-
  clock ticker looping `load`/`store` or `fetch` until a horizon) multiplies the
  explored space superlinearly: >20M states at the tiniest params (2 nodes,
  horizon 3, 1 round) where the same behavior set folded into the readers checks
  in 244k. Every daemon block interleaves at every point of every other proc,
  and each tick position yields distinct states (the clock value leaks into
  locals). Neither one-step `fetch` ticks nor jump-oracle `choose` ticks help —
  the state set is the same. Model-side fix: fold the environment advance into
  the atomic reads of its consumers (`let nxt = choose(cur..HORIZON+1)` before
  the read) when, as with hlc's per-node physical clock, only one node's procs
  ever read the word. Engine hand-off candidate: a reduction for daemon loops
  whose stores commute with other procs' blocks (the dpor-mover pass reported
  0 both-movers on this shape).
- F3 (2026-12-31, cockroach_hlc): design-time state estimates can be off by
  >1000x: docs/design/hlc.md projected ~16k states for WALL_MAX=7/LOGICAL_MAX=7/
  ROUNDS=2; measured >20M (2 procs' interleavings x both nodes' phys
  trajectories is superlinear; the one-shot RefreshHLCUpperBound choose arm
  alone was an 85x multiplier, and ROUNDS 1->2 was >100x). Rule: measure the
  exhaust tier empirically before freezing params; freeze only after the first
  smoke run. Related model-soundness trap: when a tuple is packed into one word
  (pack(w,l) = w*(L+1)+l), a field that can exceed its radix (hlc's logical
  counter runs past LOGICAL_MAX via adopted remote values + own increments)
  silently collides packed words — order comparisons stay true and claims go
  vacuous, a silent PASS. Size the pack radix for the worst reachable field
  value (LPACK = LOGICAL_MAX + ROUNDS + 2), not the nominal cap.

## P-series — process findings

- P1: `goal_dispatch` transport truncates each subagent result at ~12 KB —
  long documents passed as chat output arrive cut mid-sentence (~54% of a
  recon doc). Rule: any subagent that produces a FILE (recon/design/findings)
  must also WRITE it itself — use `worker` agents (not read-only `scout`s)
  when the deliverable is a file. Recover seed text from the session jsonl
  (`~/.pi/agent/sessions/*/*.jsonl`, task results in `message/details.state`)
  and have workers verify+complete from the seed.
- P2: scouts are read-only (read/grep/find/ls only). Recon docs they author
  must be handed to a write-enabled agent for deposition, or the content is
  stranded.
- P3: parallel dispatch of 8 subagents hit one 429 rate limit on T1; a
  retry lane (T9) succeeded — transient, no rate-cap change recommended.
- P5: user steering aborts running goal waves gracefully (T33-T40 prover
  wave aborted mid-flight on a queued message; partial model artifacts on
  disk; tasks revert to pending and re-dispatch resumes them). Waves should
  expect re-dispatch and be resumable from artifacts — the harness now
  persists full task results to ~/.pi/goal-results/<agent>-<slug>.txt and
  auto-retries 429s (goal extension patch, session must reload to pick it
  up; headless lanes get it on next start).
- P6: campaign tooling now lives in port/: briefs/<s>.txt (per-subsystem
  pinned context), gen-tasks.sh (briefs -> pilot task files), run-model.sh
  (engine wrapper: nice/threads/timeout/verdict.tsv), run-gates.sh,
  status.sh (STATUS.md matrix), engine-lane.sh (private danger trees + land
  protocol), pilot/subsystems.tsv (registry for ops/pilot.sh with
  PORT_ROOT=<this repo>).
- P4 (settled rule): scouts AND planners are read-only. Every file-producing
  task (recon, design, model, review verdict, audit) goes to a write-enabled
  agent (worker/prover); read-only agents only feed reasoning text. Recovery
  harness for anything already stranded: `port/extract-task-results.py`
  pulls full untruncated results from the session jsonl
  (`~/.pi/agent/sessions/*/*.jsonl`).
