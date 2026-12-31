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

- F4 (2026-03, cockroach_raft): the local explorer's symmetry reduction never
  engages on message-passing models — the interchangeability test
  (docs/explorer.md "Interchangeable processes") requires "no messages" among
  other things, so every raft-style model explores all 3!-process relabelings.
  On cockroach_raft `--no-symmetry` produced byte-identical state counts
  (212,405 = 212,405 on the term-1 ablation). Engine hand-off: an indexed
  machine set whose only index uses are self-addressed sends/arrays is
  interchangeable in practice; lifting the no-messages exclusion (or a
  mailbox-aware canonicalization) would cut this model class ~6x.
- F5 (2026-03, cockroach_raft): a faithful 3-voter / 2-term / 2-entry raft
  election+commit model is 10^7..10^8 reachable states — two terms of election
  traffic alone (replication arm disabled) exhaust at 5,339,187 states, and the
  full model's frontier was still ~4.2M after 8M explored. Design docs must not
  size raft-class models by domain-product estimates (docs/design/raft.md §7.1
  projected ~100k): measure the elections-only ablation first, and treat any
  2-term model as prove-tier (cookbook §2's >2^22 rule). Reductions that each
  cut real states without removing behaviors: drop `duplicating` when every
  handler is idempotent (but model retransmit-on-timeout explicitly, or the
  lossy discipline's main consequence — a dropped ack — is never exercised);
  skip replies the recipient cannot act on; zero dead progress tables on
  step-down; don't reply to no-op heartbeats. Reductions that do NOT pay:
  cluster-wide in-flight message caps, campaign budgets (shared counters add
  interleaving points that eat the savings).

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

- F2 (2026-01-01, liveness prover): the local explorer rejects `lock` as an
  expression (`let x = lock g = m { .. };`) even though syntax-v3's grammar
  table gives `lock` the block's value; the error ("`m` is protected by its
  lock: reach it through `lock g = m { .. }`") points at the very form it
  rejects. Workaround: statement form with a mut local assigned inside.
  Engine lane: either accept lock-as-expression per the grammar or fix the
  diagnostic to name the real restriction.
- F3 (2026-01-01, liveness prover): the "kept growing: unless something
  bounds them, no larger bound on the states is enough" heuristic fires on
  structurally bounded packed words (record vtag bumping makes word VALUES
  grow along the frontier while remaining bounded). Harmless but spooky;
  engine lane could teach the heuristic about record field widths.
- B1 (carried from recon/liveness.md section 10): `Cache.checkForStaleEntries`
  (cache.go:338-348) writes `lastUnavailableTime` to a loop copy and never
  back to `c.mu.lastNodeUpdate` — the suspect-window logic is a no-op at pin
  11147ab57483. Not model-confirmable (the path has no effect on C1-C4 state);
  cockroach_liveness.dg pins the violated contract as claim C5 +
  `mutate_inplace` variant, and the no-op path stays omitted with an
  `accept break_c5_omitted` note. Upstream-fix candidate, needs a real review.
- P7 (liveness prover): design-stage sizing estimates need a proc-count x
  per-arm multiplier, not just the shared-state product — design/liveness.md
  projected 36 states; the measured smoke space was >8M before cuts. The
  playbook that got it under 250k with all guards live: fold same-node
  goroutines into one proc per node (each extra proc cost ~50x), fold the
  clock to a monotone jump-choose daemon (hlc idiom), drop unbounded aux
  counters (map_gen), shape gossip to cross-node delivery only (own-column
  gossip enabled a renewal cascade: 330k -> >1M), and bound loop rounds so
  every claim guard is reached across runs, not within one run.
