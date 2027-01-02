# findings.md — CockroachDB → Danger port

Numbered registry of (a) bugs found in CockroachDB via models/audit,
(b) engine capabilities hit as named hand-offs, (c) process findings.
Numbering: B<n> = CRDB bug/x-risk (B-1 = known-by-design behavior), F<n> =
danger-engine hand-off, P<n> = process. One entry per finding; full evidence
lives in the cited log/model/design docs.

## B-series — CockroachDB findings

- B-1 (hlc, crash-by-design): a stale HLC upper bound crashes the node
  intentionally — round-0 Now keeps wall 0, refresh persists ub = 0+DELTA,
  round-1 phys advance takes the reset arm and
  `enforceWallTimeWithinBoundLocked` Fatals (hlc.go:431,434→441-449; also
  reachable via Update adoption past the ceiling, hlc.go:487-498). Production
  keeps the ceiling ahead via persistInterval×3 slack
  (clock_monotonicity.go:174-178,212-215; setting ships disabled,
  clock_monotonicity.go:29-40). Model pins the provisioned envelope BY NAME
  (`within_ceiling`); full trace in danger/cockroach_hlc.dg header.
- B1 (liveness, latent bug): `Cache.checkForStaleEntries` writes
  `lastUnavailableTime` to a loop copy and never back to
  `c.mu.lastNodeUpdate` — the suspect-window logic is a no-op at pin
  11147ab57483 (cache.go:338-348). Not model-confirmable; contract pinned as
  claim C5 + `mutate_inplace` variant (violates C5 on cue, 2,036 states).
  Upstream-fix candidate, needs real review (docs/recon/liveness.md §10;
  port/logs/liveness-prove-summary.md).
- B2 (intents, CONFIRMED): cross-lease abort-record loss — push persists
  ABORTED + tsCache tombstone, resolve poisons the AbortSpan, GC deletes the
  record, then a lease transfer drops the tombstone (incoming tsCache starts
  empty, replica_tscache.go:60-95), leaving nothing to block
  `CanCreateTxnRecord` revival — the documented
  `ABORT_REASON_NEW_LEASE_PREVENTS_TXN` window (replica_tscache.go:641-648).
  Real 16-step explorer trace at full params, 428,162 states; recorded per
  design §5, NOT patched. Trace + 5-step distillation:
  port/logs/intents-prove-summary.md §B2.

## F-series — danger engine hand-offs

Standing user rule: **improve danger wherever you can.** Engine friction is
fixed upstream (prototype in `/tmp/<tag>-danger`, gate suite, land in
`~/danger` with `git pull --rebase`, never `git add -A`), not worked around.

- F1 (toolchain, 2025-12-31, FIXED): `danger toolchain install` had no
  `aarch64-unknown-linux-gnu` Rattle tarball (404 on v0.2.2), so `danger fast`
  was unavailable on this box. Fixed: `danger toolchain install --version
  0.2.1` ships the aarch64 artifact. Remaining upstream gap: the 0.2.2+
  releases still lack the aarch64 Rattle package.
- F2 (hlc): free-running environment daemons (a clock ticker looping until a
  horizon) multiply the explored space superlinearly — >20M states at the
  tiniest params vs 244k with the advance folded into consumers' atomic reads
  (`choose(cur..HORIZON+1)` before the read). Candidate: a dpor reduction for
  daemon loops whose stores commute with other procs (0 both-movers found on
  this shape). port/logs/hlc-prove-summary.md.
- F3 (hlc): design-time state estimates can be off >1000x (hlc projected 16k,
  measured >20M; ROUNDS 1→2 alone >100x) — freeze params only after a measured
  smoke run. Companion trap: an under-sized packed-word radix makes fields
  collide silently and claims go VACUOUS — size the radix for the worst
  reachable field value, not the nominal cap (danger/cockroach_hlc.dg note 6).
- F4 (raft): explorer symmetry reduction never engages on message-passing
  models (interchangeability excludes models with messages; `--no-symmetry`
  byte-identical, 212,405 = 212,405). Candidate: mailbox-aware
  canonicalization would cut this model class ~6x.
- F5 (raft): a faithful 3-voter/2-term/2-entry raft model is 10^7..10^8 states
  (elections-only ablation alone 5,339,187) — treat any 2-term model as
  prove-tier (cookbook §2 >2^22 rule); don't size by domain-product estimates
  (docs/design/raft.md §7.1 projected ~100k). Working reductions and
  non-paying ones listed in port/logs/raft-prove-summary.prelim.md.
- F6 (hlc prove wave): induction caught a model bug exhaust couldn't reach —
  pack radix under-sized for CROSS-NODE ping-pong (logical bounded only by
  NODES*ROUNDS): a hand-verified schedule at LOGICAL_MAX=0/ROUNDS=4 reaches a
  packed-word DECREASE, falsifying non_regression. Fix shipped: type-level
  radix (logical: u8, LPACK=256). Engine note: `c <= NODES*ROUNDS`-style
  counting invariants are NOT inductive/auto-found even on trivial counter
  models. port/logs/hlc-prove-summary.md §1.
- F7 (hlc prove wave): prove-tier composition idioms — plain proc locals are
  havoc'd per position (bind claim values in the receive pattern; keep pure
  derivations in the same merged step); state branch-guarded stores as `cas`;
  seed facts are position-gated relations; declared claims cannot read proc
  locals through a quantified index but .proof `fact`s can; `--assume` takes
  invariants/lemmas only; proof records key on .dg text (any edit invalidates
  the chain bottom-up). port/logs/hlc-prove-summary.md.
- F8 (leases prove wave): four semantics — (1) `by` RESTRICTS hypotheses, so
  "contradicts lemmas: X,Y,Z" names proved lemmas excluded from the `by` set;
  (2) claims indexing arrays at decoded packed fields panic in the envelope —
  state facts over literal array lengths and size arrays to the field domain;
  (3) `property`+`fair strong` is absent from `danger prove`'s claim set
  entirely — settle in the smoke gate with triggered-state counts;
  (4) pack-site panic is not closed by proved cap lemmas — constraint bands +
  `given panic`, explorer settles at model values. Full text:
  port/logs/leases-prove-summary.md.
- F9 (liveness wave; collided as "F2" with hlc's F2): the explorer rejects
  `lock` as an expression (`let x = lock g = m { .. }`) although the syntax-v3
  grammar gives `lock` the block's value — and the diagnostic points at the
  very form it rejects. Engine lane: accept the form or fix the diagnostic.
  port/logs/liveness-prove-summary.md.
- F10 (liveness wave; collided as "F3" with hlc's F3): the "kept growing: no
  larger bound is enough" heuristic fires on structurally bounded packed words
  (record vtag bumping grows word VALUES along the frontier). Harmless but
  spooky; teach the heuristic about record field widths.
  port/logs/liveness-prove-summary.md.
- F11 (liveness prove wave): control-flow induction does not track lock
  mutual exclusion — compositions place two processes inside regions of the
  SAME lock, so claims relating a region-local/aux ghost across two positions
  of a lock region are unprovable (suggested exclusion chain fails at release
  positions). Working idiom: pack every coupled multi-word update into ONE
  record word stored in ONE statement (the Snap-record repair; same C content,
  store_raft.go:1068-1088). Candidate: track at(region-position) ⟹ locked(g).
  port/logs/liveness-prove-summary.md.
- F12 (splitmerge H1): the prover declines ANY `while` loop whose trip count
  is not syntactically literal-bounded, in procs and in pure claim helper fns
  (extends the cookbook's interleaving-point rule). Rewrite: literal-count
  counter loop + data condition as inner `if`; exhaust validates identity
  (128,093 states byte-identical). port/logs/splitmerge-prove-summary.md.
- F13 (splitmerge H2): `--try` fact authoring over proc locals — loop-local
  flags tear at the proc `start` step (gate with at("start")/at(begin-label)/
  done() disjuncts); `label` positions and the following statement's position
  are DISTINCT; per-id array facts must be restricted to live kinds (EMPTY
  cells carry stale ids); the working anti-ABA base is id-uniqueness +
  id<next_id + per-id gen monotonicity. port/logs/splitmerge-slotbounds-try.log.
- F14 (splitmerge H3): a weak-fair `leads_to` property (reader_unblocked) and
  `overflow` (u64 counters) are deferred by the prover itself to `danger
  check`, although docs/formal-induction.md describes a leads_to tier under
  weak fairness — meanwhile panic/deadlock ARE proved inductively in the same
  run. Explorer: CHECKED, triggered in 5,363/128,093 states (not vacuous).
  port/logs/splitmerge-prove-summary.md.
- F15 (splitmerge H4): a whole saved proof was discharged by the engine's own
  `solver "every state"` over an 888,776-state abstract copy with may-stop
  loops — z3 queried during search but no saved fact needs it; `--check`
  replay exit 0. First full proof ~15 min at DANGER_PROVE_WORK=1e9.
  port/logs/splitmerge-prove-full-1.log.
- F16 (intents H1): whole-file `danger prove` ≠ per-claim `--only`: the group
  run exhausts the helper-fact search and leaves 15 claims open that ALL prove
  per-claim with 0 facts; group "stuck at the step of ..." reports are
  unrefuted fact-search candidates (pre-states violate the claim), NOT
  induction counterexamples — reading them as real costs hours.
  port/logs/intents-prove-summary.md.
- F17 (intents H2): `danger prove --only` exits 2 for BOTH "proved given
  panic" and "not proved" — lane automation must parse `pass:`/`error:` lines,
  not the exit code (an early ladder script silently accepted two unproved
  claims). port/logs/intents-prove-ladder.sh.
- F18 (intents H3): `--assume` with a PARTIAL lemma set can fail with stuck
  states that violate the assumed lemmas — assume the full prior stack
  (no_cross_status). Also: proof records key on file text INCLUDING comments —
  any header edit invalidates the chain bottom-up (extends F7).
  port/logs/intents-prove-summary.md.
- F19 (intents H4, extends F7/F8 envelope idioms): unassigned proc locals
  read 0 in the envelope — state local bands one-sided; no ungated band on a
  loop counter is inductive when increment and post-guard body differ by one
  position (drop the band); `by ()` claims fail the initial-state check if any
  conjunct excludes the all-zero local state. port/logs/intents-prove-summary.md.

## P-series — process findings

- P1: `goal_dispatch` transport truncates subagent results at ~12 KB — any
  file-producing subagent must WRITE its deliverable itself; recover seeds
  from the session jsonl (`port/extract-task-results.py`).
- P2: scouts are read-only (read/grep/find/ls) — recon docs they author must
  be handed to a write-enabled agent or the content is stranded.
- P3: one transient 429 on an 8-agent parallel dispatch (T1); retry lane
  succeeded. No rate-cap change recommended; the harness now auto-retries 429s.
- P4 (settled rule): scouts AND planners are read-only — every file-producing
  task (recon, design, model, review, audit) goes to worker/prover; read-only
  agents feed reasoning text only. Recovery: `port/extract-task-results.py`.
- P5: user steering aborts running goal waves gracefully (T33-T40 prover wave;
  tasks revert to pending) — waves must be resumable from on-disk artifacts.
  Harness persists full results to ~/.pi/goal-results/<agent>-<slug>.txt.
- P6: campaign tooling lives in port/: briefs/<s>.txt, gen-tasks.sh,
  run-model.sh (nice/threads/timeout/verdict.tsv), run-gates.sh, status.sh,
  engine-lane.sh, pilot/subsystems.tsv (registry for ops/pilot.sh).
- P7: design-stage sizing estimates need proc-count × per-arm multipliers, not
  just the shared-state product (liveness projected 36 states, measured >8M
  pre-cuts; playbook that got it under 250k in
  port/logs/liveness-prove-summary.md and the P7 paragraph of findings history).
- P8: model restructures can grow the SETTLED smoke space past a pinned gate
  cap (liveness restructure 224k → 275,556; the 250k gate then reports
  INCOMPLETE). Re-measure and raise the cap (300k+) — a cap trip after a
  faithful restructure is a gate update, not a fidelity alarm
  (port/logs/liveness-prove-summary.md "Smoke-space note").
- P9: interactive 8-lane goal dispatches kept being steered-aborted (P5 at
  campaign scale) — campaign orchestration moved to DETACHED lanes:
  `ops/pilot.sh` state machine + `port/run-chain.sh` per-lane wrappers
  (`setsid nohup`), which survive steering and pane respawns; interactive
  dispatches reserved for small waves.
- P10 (cross-port routing, observed on the redis AOF repair ask): `termag ask`
  clones cannot edit a project's live checkout (their harness forbids it) and
  `termag send` cannot reach pane-run agents at all (`not_a_chat`) — repairs
  must be queued by the OWNING project's session (chat) or its own pilot
  lanes. Also: `--find` matches ask threads whose titles name a project
  ("aof repair chain (review+audit fixes)" matched "redis") — two probe
  messages leaked into a foreign thread; clean up with an explicit --no-reply
  note. Keep asks/result routing in the thread id, not keyword matches.
