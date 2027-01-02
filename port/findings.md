# findings.md — Redis→Danger port ledger

Findings numbered F-series (engine / tooling hand-offs) and B-series (model-of-record notes).
Started <date>. Engine: ~/danger (jackdanger/danger). Target: redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0.

## F-series (engine and harness hand-offs)

(none yet)

## B-series (model notes)

(none yet)

<<<<<<< HEAD
### F1  Engine/build paths on this box (aarch64 linux)
- `danger` built from source: dev 1e867632d807, `~/danger/target/release/danger`, needs
  `~/.cargo/bin` on PATH for check/test/build (they shell out to cargo/rustc).
- Upstream toolchain releases (v0.3.1) ship `danger-rattle-*` archives for **x86_64 only**;
  there is no prebuilt aarch64 rattle toolchain. Consequence: `danger build` of a Cargo
  package (LLVM backend) is unavailable on this box without building the aarch64-native
  compiler per docs/backends.md (`rattle/rattle/dev/aarch64-native.sh` + qemu seed).
- Standalone `.dg` builds work and this is the chosen deliverable path:
    danger build F.dg            # fast/dev (outline build, quick)
    danger build F.dg --release  # optimized (rustc backend, aarch64)
  Example timings: peterson.dg dev+release both < 3s; 200k-round native run 39.7ms.
- clang-19/lld-19/llvm-19 installed via apt.llvm.org (for a later x86 box or the native build path).
=======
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

- F6 (2026-03, cockroach_hlc prove wave): induction caught a real model-soundness
  bug that exhaust at the smoke params could never reach — the pack radix
  (LPACK = LOGICAL_MAX + ROUNDS + 2, header note 6) was under-sized for CROSS-NODE
  ping-pong accumulation: adoption copies a peer's logical, then the node's own Now
  ticks add more, so a logical value is bounded only by the system-wide Now count
  NODES*ROUNDS. At constraint-allowed params LOGICAL_MAX=0, ROUNDS=4 (lpack=6) a
  hand-verified schedule reaches (wall=0, logical=7) [packed 7]: B ticks to 4 and
  sends; A adopts 4 and ticks 5,6,7; phys jumps; A's next Now takes the reset arm
  (hlc.go:431) and writes (1,0) [packed 6] — a packed-word DECREASE that falsifies
  non_regression. F3's trap (size the radix for the worst reachable field) applied
  one level up: the worst case is the SYSTEM-wide tick count, not one node's.
  Fix shipped: type-level radix (logical: u8, LPACK=256) — l < LPACK holds by the
  field's type, mirroring the native int32 (timestamp.go). Motivation: the
  alternative bound is a counting invariant (logical <= NODES*ROUNDS), and even
  `c <= NODES*ROUNDS` on a trivial 2-proc fetch-increment model is NOT inductive
  and not auto-found (round-local window: the counter passes the bound mid-iteration).
- F7 (2026-03, cockroach_hlc prove wave): prove-tier composition semantics that
  model authors must design for. The control-flow induction composes ARBITRARY
  values for plain process locals at every position (declared proc-top locals are
  garbage at the process's `start` step; fn-inline temporaries read as 0), while
  receive-pattern bindings stay tracked to their message. Working idioms (each
  validated in the hlc ladder; the engine auto-derives all of them on small models
  but its helper-fact search does not reach them at hlc's size within
  DANGER_PROVE_WORK=1e9, so they are seeded in cockroach_hlc.proof):
  (1) branch-guarded shared-word stores belong in `cas word: expected => value`
  form — the cas carries the arm's freshness precondition itself (the engine's own
  documented advice), always succeeding under the mutex so exhaust is unchanged;
  (2) values a claim reads at a label should be bound BY the receive pattern
  (`Msg::Remote { packed: got }`), not copied to a plain local — copies tear from
  the tracked message in compositions;
  (3) pure derivations (unpack/adjust) should sit in the same merged step as their
  consumers, or the intermediate locals tear the same way;
  (4) seed facts are position-gated relations (`!p.at("stmt") || rel`) plus
  branch-membership facts (`!(p[a].at(node0-positions)) || a == 0`) — and DECLARED
  claims in the .dg cannot read process locals through a quantified index
  (refused: "the process local ...") while .proof `fact`s can. Also learned:
  `--assume` accepts invariants/lemmas only, never transitions; proof records key
  on the .dg text, so any model edit invalidates the --assume chain bottom-up.

- F8 (2026-03, cockroach_leases induction wave): four prove-tier engine
  semantics, each of which cost a debugging cycle:
  (1) A `by` clause RESTRICTS a claim's hypotheses to the claims named (plus
      helper facts) — the induction's counterexamples then land exactly in the
      excluded stack: the report's "last counterexample contradicts lemmas: X,
      Y, Z" names lemmas that are PROVED but were not in the `by` set. For two
      mutually-dependent claims, name each other AND the whole prior stack;
      otherwise drop `by` (a claim without it may use every prior proof).
  (2) A claim that indexes a shared array at a DECODED PACKED FIELD
      (liveness_epoch[lease_holder(w)]) panics in evaluation in the induction
      envelope, and a panicking claim evaluation counts against induction. The
      engine's own --try suggestions then come over the LITERAL array length
      (`0..world.applied.len()`), not `0..N` — state array facts over literal
      lengths, and size the array to the packed field's whole domain
      (liveness_epoch: [u64; 4] for a u2 holder) to make the indexing total.
  (3) `property` obligations (leads_to) that rest on `fair strong` are not in
      `danger prove`'s claim set at all (`--only` names only invariants, lemmas,
      transitions and the built-ins; the prover's liveness tier assumes weak
      fairness). The explorer's verdict at the model's values is the strongest
      tier for such properties — settle them in the smoke gate and record the
      triggered-state counts.
  (4) `panic` at a packed-record PACK site is not closed by proving field-cap
      lemmas: the pack-safety obligation does not fold the build gates
      (seq < SEQ) plus the caps, even with the caps proved and --assume'd. The
      workable tier is constraint bands that make the packing wrap-free by
      construction + `given panic` in the .proof, with the explorer settling
      panic at the model's values.
  Also: the winning lemma shape for packed-word models is a PURE per-record
  field-relations rung first (no arrays, no max, no eff functions —
  word_bands proved immediately where the eff_exp form stalled), then the
  eff-function lift as a second rung; and the induction envelope is where
  fidelity bugs surface — it forced the removal of a PROSCRIBED-arm
  acquisition that build.go:204-228 forbids in C (the arm was commit-dead in
  the explorer's reachable set, invisible to exhaust).
>>>>>>> 3b95a86 (batching overhaul: detached pilot launched, Rattle aarch64 fast mode restored (F1), wave-2 recon lanes, record lane)

### F2  Harness pitfalls (lanes)
- `grep "run-chain.sh $TAG"` over `/proc/*/cmdline` matches its own pipeline; use the
  `[r]un-chain.sh` character-class trick (landed in port/launch-recon.sh).
- pkill -f self-match: a shell whose own cmdline contains the pattern kills itself
  (exit 143 seen); kill via lockfile pid (port/pilot/leader.lock/pid) instead.
- pilot cycle cadence is env-tunable now: PORT_CYCLE_SECS (default 600; run at 120 here),
  fleet cap PORT_FLEET_CAP (default 8 here, was 6).

<<<<<<< HEAD
### F3  Language gotchas learned (from the smoke experiments)
- Quantifier over a proc set reads proc LOCALS (`forall n in node { !n.active }`); to index
  a shared array use the numeric quantifier (`forall k in 0..2 { a[k] }`), not `forall k in proc`.
- `goto STATE` is machine-only; proc control flow uses loops (and `label NAME;` for predicates).
- `aux {}`/`aux let` may not interleave: load the value BEFORE the aux block (S7).
- Default check mode is coarse (steps end at each atomic op); `--fine` splits per op for the
  stronger schedule search — the checker catches the same overflow in rd4 either way, but
  lanes should iterate in coarse and re-check settled models with --fine (cheap).
- An unconditional u64 `<-= 1` chain that canre-read its own underflowed value (p>0 with
  p = huge) makes an INFINIt state space: bound every model variable (params + guards) so no
  claim's counterexample can staircase unboundedly (PORT-COOKBOOK pitfall 6).

### F4  blocked-model engine/harness notes (redis_blocked.dg chain)
- run-model.sh bug (fixed in place): `nice -n 10 VAR=val cmd` is not a valid GNU nice
  invocation (`nice: 'VAR=val': No such file or directory`, exit 127) — the env
  assignment needs `env`: `nice -n 10 env VAR=val cmd`.
- `danger check` does NOT check `lemma` items — "lemmas, which only `danger prove`
  reads. To check one, write it as an `invariant`". Exhaust-tier ladder steps must be
  `invariant` (the design's L1-L4 were authored as invariants for this reason).
- A `load`/`store` of a shared atomic INSIDE a `lock` body splits the explorer step:
  torn intermediate states of the lock body are claim-visible (first smoke run broke
  c5 through exactly this). Read atomics before the lock body (redis_blocked.dg note D7).
- `danger prove` readability gates hit on redis_blocked, with the fixes that worked:
  loop ranges must be literal or params pinned by a `constraint` (`constraint KEYS <= 2`);
  no `as usize` casts in the proved fragment (make the fields usize-typed instead);
  no `if let` on a cas `Result` (use `match`); computed-bound `while` loops are declined
  (use a literal-bounded `for`, e.g. the count-bound drain loop as `for _t in 0..2`).
- The prove guard defaults to 900s ("time ran out ... DANGER_PROVE_GUARD"); a 2400s
  guard run is how you give a real model a longer induction attempt.
- `danger test` takes the FIRST broken claim (declaration order) as a case's verdict;
  expects must name that one (double_unblock breaks l1_waiter_membership before
  c2_consume_exactly_once — the expect lists both, in order).
- Sizing reality vs estimate: recon/design estimated ~80k reachable states for the
  brief model (KEYS=2, POPPERS=2, MAXLEN=2, PUSHER_ELEMS=2, T_CAP=3, DEADLINES=2);
  actual reachable = 1,204,218 (2.5s wall, DANGER_CHECK_THREADS=4). The brief's 300k
  cap was insufficient; no claim weakening was needed, only a larger --max-states.

### B1  redis_blocked: two design variants are inert in the base model
- `no_rotate` and `timeout_reset_on_reblock` cannot bite for plain BLPOP: the shape
  re-validation (blocked.c:649-661) and the command re-execution (blocked.c:753) are
  one atomic stretch, so the re-scan never finds the signaled key empty — the re-block
  arm is BLMOVE's (recon §4.9, out of scope), and rotation is observable only through
  a shape-fail/mismatch skip with a second waiter queued behind. Rotation's observable
  arm is checked by the [no_rotate, mismatched_waiter] pair (violates c4). Both inert
  variants are kept with `=> pass` expects and header note D3, per design §5's own
  escape hatch. Design §5's expects for these two variants would otherwise mislead
  the repair chain.
- The timeout walk is folded into the tick arm (header note D6): design §4.9's literal
  encoding ("E1 may not fire while a T1 is enabled") makes the walk unreachable — the
  clock could never cross a deadline — and C5 vacuous. The fold matches
  handleBlockedClientsTimeout reading a fresh clock and firing every expired entry in
  one beforeSleep (timeout.c:120, 118-137 -> blocked.c:829-832).

### F4  Prove-tier declines (bio lane, 2027-01-01)
- `danger prove --only fifo|drain_release` on redis_bio.dg declines with
  "a loop that can repeat without an interleaving point" at a choose whose one arm is a no-op
  (round loop). `danger check` settles both exhaustively (2.3M states). Engine `next` says
  rely on check. Repair-phase options: give the no-op arm an interleaving statement, or
  restructure the round loop. Hand-off: engine could accept no-op choose arms in round loops
  the way it accepts single-visit read/write bodies.

### F5  Audit ergonomics (bio lane, 2027-01-01) — from docs/audit/bio.md
- F5.1 `danger audit` requires cargo on PATH but misreports as "install Rust from rustup.rs".
- F5.2 audit ignores a named `model audit {}` block by default; remedy `--model audit` only
  appears inside per-break detail text. Suggest: honor/selectably surface named model blocks.
- F5.3 audit's suggested --max-states is the per-break floor, not the model total (161x off);
  fine, document it.
- F5.4 audit emits actionable relaxable-load hints ("could be relaxed: 492") — unapplied so far.
- audit baseline exits non-zero on WEAK/UNDECIDED — lane wrappers must parse verdicts, not rc.

## B-series (model notes)

### B1  First fully verified redis models (2027-01-01)
- blocked: 15/15 claims, all settled exhaustively (smoke 86k; full 1.2M + fine modes) + full
  audit wave (7 named gaps, repair chain filed for later coverage).
- bio: 13/13 at 2.3M states; prove tier declined per F4 (lanes' engine-decline hand-off).
- scripts / pubsubtrack: 14/14 and 16/16 exhaustively settled at smoke.

### F6  Engine friction, sentinel lane E1..E5 (2027-01-01) — worked around per-model, none patched upstream yet
- E1 proc/machine locals spanning an interleaving point stay in the state vector; inlining temps
  into conditions was worth ~2x states on redis_sentinel. Hand-off: shrink state vector for
  dead-before-next-interleave temps when possible.
- E2 a `loop { choose { .. } }` branch with no shared op spins past the 1M local-step fuel
  (same root as F4). Hand-off: make no-op choose branches an interleave point / fuel-neutral.
- E3 `fair weak` on a named choose branch is unimplemented in this prototype build.
- E4 prover declines loops that repeat around an interleaving point, plus load-assignments into
  array cells ("type not known"); manual unroll with scalar temps required.
- E5 `danger check` does not read `lemma` items; exhaust-tier ladder rungs must be declared as
  `invariant`. Hand-off: checker-sided aliasing or error message ("lemma is prove-only").
Source: danger/redis_sentinel.dg header + port/logs/sentinel-prove-summary.md. LANDING RULE:
prototype in /tmp/engine-danger worktree; gate with danger's own suite; record patch in port/patches/.

### F7 (channel closed) F5.1 landed upstream: commit c0f23a2bb (~/danger, pushed)
check + audit now say "cargo was not found on PATH … export PATH=$HOME/.cargo/bin:$PATH"
instead of implying rustup is missing. Gate: scripts/verify.sh --quick fully matched.
Engine dev: c0f23a2bb300 (was 1e867632d807). E1..E4 left as named hand-offs: each touches
explorer step semantics or the prover's induction obligations (proofs/Reduction.antt) —
enders say "recorded, not patched fast".

### F8  Engine hand-offs E6/E7 + candidate sentinel election finding (2027-01-01, prove-sentinel lane)
- E6 prove treats the proc START step as firable from any claim-allowed pre-state: daemon
  initializers re-run, resetting machine locals while aux state keeps arbitrary values. Any
  invariant relating aux mirrors to locals (redis_sentinel MirrorFacts) is therefore
  non-inductive even though it holds on every run (aux writes are co-located with their local
  writes). Hand-off: scope init steps to the initial state in induction, or provide an
  `at-start` predicate. Workaround: `danger prove FILE --only CLAIM` (which assumes the file's
  other claims at both ends) banks the mirror-dependent claims conditionally.
- E7 no PC-correlation facts: pre-states like `at("load up[promoted]") && fo_state == 5` (a PC
  inside a branch its dispatch guard excludes) are claim-allowed but run-unreachable, and the
  claim-under-test is not assumed at the pre-state, so run-true facts such as AbortWindow and
  EpochOrdering's promotion stamp stay non-inductive. Hand-off: assume the claim under test at
  pre (standard 1-induction), or let invariants reference at().
- CANDIDATE PROTOCOL FINDING (induction stuck-state, not yet run-witnessed): sentinelGetLeader
  counts peer votes at sentinel.current_epoch (redis/src/sentinel.c:5040-5042) but the election
  authorizes a failover stamped failover_epoch, and asks solicit votes carrying
  sentinel.current_epoch (4940-4946), not failover_epoch. A candidate whose current_epoch is
  hello/ask-bumped past its failover_epoch while in WAIT_START can be elected leader of an
  epoch-e failover using epoch-(e+k) votes — two leaders for one failover epoch, two
  promotions stamped the same config_epoch (2851). In redis_sentinel.dg this needs
  EPOCH_CAP >= 3 to witness on runs (current model caps at 2, where the claim is expected
  true). Exact witness interleaving in port/logs/sentinel-prove-summary.md.

### F9  Engine hand-off E8 + kvrehash repair audit record (2027-01-01, repair-kvrehash lane)
- E8 `danger audit` UNDECIDED class on event-loop-boundary locks: mutants that remove the
  cooperative-boundary `lock`/`until` (the single-threaded event loop's atomicity, redis
  kvrehash: scanner/cron regions) explode the mutant state space >7x past the audit's
  default 400k budget, so the audit can neither notice nor clear them. The suggested
  remedies don't fit: the smoke tier is already the minimal model (a `model audit {}`
  block cannot shrink further) and `--max-states 1600000` on a mutant that grows
  superlinearly is open-ended on a loaded box. Resolution used: `accept` lines naming the
  B-4 scheduler-artifact class (the lock IS the modeling boundary). Hand-off: a budgeted
  "decide or refuse" mode for lock-removal mutants, or an audit-level accept for
  boundary-lock classes.
- kvrehash repair (review docs/review/kvrehash.md APPROVE-WITH-NITS): M1 hoisted the
  dict.c:878 unconditional completion check out of the three sequential dictRehash(d,1)
  arms (84574 -> 81592 states, over-approximation removed, all claims re-settled); M2's
  premise (expand fires on DICT_OK) was itself inverted at the pin — kvstore.c:664-665
  fires dictExpandIfNeeded on DICT_ERR — D8 re-derived and rewritten. Audit gaps closed:
  +1 claim (scan_progress liveness property: cursor-always-returns-to-0), 45 accepts in
  the model, audit WEAK -> STRONG (0 unnoticed/undecided). 17 never-run lines all named
  deviations (D2 shrink window, LOW-4 dead branch, PS=0, no_pause_scan-only path).

### F10  Audit ergonomics, failover lane (2027-01-01) — full context docs/audit/failover.md
- F10.1 `danger audit F` refuses outright ("expects no case to pass …") when the file's
  expects declare the default case broken — which is the steady state for a file carrying
  a true-finding expect (failover's `expect [] => violates MFOffsetGate`, B2, broken in
  every configuration). The refusal keys on the expect binding, not on reality: the
  param-IDENTICAL `model audit {}` block unblocks it. Hand-off: run the case and take
  actual claim results as the baseline, or print which expect rows block + the minimal
  escape. (Sibling of F5.2.)
- F10.2 The audit's original phase has no state budget by default (1536MB = the whole
  >16M-state failover space) and emits zero output until the end — >105 min with no
  bytes on a shared 4-core box; the parent polls at 0% CPU so even `ps` looks stuck.
  Working invocation, found by trial after F5.3: `--model audit --max-states 400000`.
  Hand-off: per-phase progress (original-phase state counts, per-break verdicts streamed
  to stderr even under --json).
- F10.3 No completion envelope and no checkpoint/resume: the break census is never
  printed up front, judged-so-far never at all; a killed run loses everything. Hand-off:
  print the census before judging; persist judged-break results incrementally.
- Model-side note (not engine): abstraction A17 (paused-branch isolation) makes
  `master_write`'s `!paused` guard dead code — the audit's break of it is a false
  "no difference" (gap G1 in docs/audit/failover.md; fix = offer master_write while
  paused, keep the other A17 prunes).

### B2 — a real finding on both pins (failover model, 2027-01-01)
Both redis @ 2c5cf6d and valkey @ cd9f4b3e populate `mf_primary_offset` under a
`== -1` gate only (valkey cluster_legacy.c:4449-4457; no round/epoch guard). A stale
PAUSED-offset PING from manual-failover round 1 can arm `mf_can_start` against a stale
offset in round 2 (model: MFOffsetGate broken by default, trace 12 steps). The only
protection is timing (mf_end expiry vs the pause window), not a state argument; the
code-true companion claim MFOffsetGateCode holds. This is shipped as an
expected-violation row in the model + the wave record. Candidate upstream report for
the valkey issue tracker (model fix would be a stop-time/round guard).

## Waves 3–4 wrap (2027-01-02)
- repair chains landed: replication (PASS 20.8M, 16/16, gaps accepted-with-reason),
  aof (SwitchAtomicity witness window corrected), iothreads (H2 token protocol closed
  round_closure), cluster_bus (all review+audit findings fixed or accepted; zero broken
  at caps), pubsubtrack (trkE rerun 22/22), streamsgroup (tiny 22/22), module_gil
  (full @smoke 22/22, expect rows re-verified).
- quiet-window induction wave: sentinel 18/29 inductive given-panic + 2 exhaust; kvrehash
  invariant ladder all-param proved; replication/aof closed via repair exhausts.
- still open (honest long poles, recorded): cluster_bus L2..L7 + iothreads assign_from_empty /
  round_closure induction remain guard-limited (3600-7200s sweeps queued); cluster_bus's own
  design marks it prove-tier; exhaust probes to 64M found ZERO broken claims.
- verdict rows in the wave: 12 of 15 PROVE-COMPLETE; cluster_bus + iothreads + (sentinel
  liveness arms) remain the recorded prove-tier gap.
=======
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
- P8: lane stdout/stderr caches created in the wrong cwd (`~/danger`) trip
  the upstream uncommitted-file guard mid-flight when wrappers `mv` them only
  at completion. Rule: create lane logs under the project's port/logs/ BEFORE
  the engine starts; mv-at-completion is a porter-alarm race.
- P9 (resolved pattern): every interactive 8-lane goal dispatch this session
  was aborted mid-flight by user steering (6/6 batches). Long waves now run
  detached via `ops/pilot.sh` (PORT_ROOT here; state machine per subsystem,
  fleet<=6, load gates) + `port/run-chain.sh` lanes the pilot does not model;
  interactive dispatch only for short resumable steps.
- F1 update (harness inline): RESOLVED — `danger toolchain install --version
  0.2.1` ships `danger-rattle-0.2.1-aarch64-unknown-linux-gnu`; verified
  `danger fast danger/cockroach_hlc.dg` (rc=0). Upstream nit: 0.2.2+ stopped
  packaging aarch64 — a release-pipeline gap for the engine lane.
>>>>>>> 3b95a86 (batching overhaul: detached pilot launched, Rattle aarch64 fast mode restored (F1), wave-2 recon lanes, record lane)
