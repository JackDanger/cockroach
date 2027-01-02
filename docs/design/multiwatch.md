# Design: redis_multiwatch.dg — MULTI/EXEC + WATCH

Model file: `danger/redis_multiwatch.dg`. Recon: `docs/recon/multiwatch.md`
(interleaving points I1–I10, claims C1–C8, omissions 1–13 — all named there).
Pin: `redis` @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`.
Idioms: `~/danger/examples/postgres_group.dg` (param/model blocks, lemma ladder,
bug variants with `expect`, scripted driver procs), `docs/design/closedts.md`
(this repo's design-doc shape).

The model's backbone (per the brief) is the **refinement spec**: a ghost
`applied_log` records every applied write with its EXEC id; the top invariant
reads the log and asserts the atomic-apply contract (recon C1). Design the log
first; everything else feeds it.

## 1. Scope and abstractions (named; recon §"What is modeled away" has the full 13)

In scope: the per-client MULTI state machine (flags + queue), the dual-linked
watcher index (per-client mask ⟺ per-key watcher set), the three dirty funnels
(single-key touch, EXEC-time expiry check, whole-DB flush as a variant), all five
release paths, and the module-unblock FIFO hand-off (variant).

Abstractions:
- **Scheduler = the event loop.** One client command = one atomic transition;
  one EXEC (dirty check + apply-all + discard, multi.c:150-276) = one atomic
  transition. Interleaving only between commands. This *is* the single-thread
  contract, not a simplification of it.
- **Commands** collapse to abstract ops: `SET k v`, `DEL k`, `UNWATCH` (the only
  queueable op with state-machine effects, recon C7). Reply bytes become a ghost
  verdict per EXEC: `NIL | EXECABORT | APPLIED`.
- **TTL** collapses to one `expired` bit per key (keyIsExpired, db.c:3077),
  toggled by an environment daemon between commands (recon omission 13); writes
  clear it (setKey overwrites, db.c:848-858); the `wk->expired` exemption bits
  (multi.c:352, :431-440) are modeled faithfully — they are load-bearing for C2.
- **Module unblock** collapses to a one-deep FIFO token moved by a module-thread
  proc into a mutex-guarded slot and drained in append order by the main loop
  (module.c:290-291, :9123-9134, :9222-9330; blocked.c:172-182).
- **Dual lists become dual masks**: `watch_mask[c]` (c->watched_keys,
  server.h:1699) and `watchers[k]` (db->watched_keys, server.h:1286) are kept as
  *separate* state so the bipartite invariant (recon C5) can actually fail.

## 2. Params

    param CLIENTS: u64 = 2;   // 2..3; 3 is prove-tier (recon sizing table)
    param KEYS:    u64 = 2;   // 2 keys suffice for every recon claim (C5 needs 2)
    param MAXQ:    u64 = 3;   // queue capacity, brief sizing
    param VALS:    u64 = 2;   // distinct values; presence/absence is the 3rd state

    model smoke { CLIENTS = 2; KEYS = 2; MAXQ = 2; VALS = 2; }
    model       { CLIENTS = 2; KEYS = 2; MAXQ = 3; VALS = 2;
                  constraint CLIENTS < 3; constraint KEYS < 3; constraint MAXQ < 5; }
    model three { CLIENTS = 3; KEYS = 2; MAXQ = 3; VALS = 2; }  // prove-tier only

## 3. Shared state

DB (one database; recon omission 9):

    db_val[KEYS]     : u64   // 0 = absent, 1..VALS (setKey db.c:848-858 / dbSyncDelete db.c:1479)
    db_expired[KEYS] : bool  // TTL abstraction (db.c:3077); set by T10, cleared by T8

Watcher index (dual, deliberately redundant — recon C5):

    watchers[KEYS]      : bitmask[CLIENTS]      // db->watched_keys (server.h:1286)
    watch_mask[CLIENTS] : bitmask[KEYS]         // c->watched_keys (server.h:1699)
    watch_exp[CLIENTS][KEYS] : bool             // wk->expired (multi.c:292, :352)

Per client c (`client` struct; flags server.h:422/424/432):

    in_multi[c]   : bool              // CLIENT_MULTI
    dirty_cas[c]  : bool              // CLIENT_DIRTY_CAS
    dirty_exec[c] : bool              // CLIENT_DIRTY_EXEC
    flush_dirtied[c] : bool           // ghost: dirty came from T9 flush (L2 needs this, recon I7)
    queue[c][MAXQ]: op                // op = {SET k v | DEL k | UNWATCH}; mstate.commands (server.h:1362)
    qcount[c]     : u64               // mstate.count (server.h:1364)

Ghost (spec state, never read by transitions' guards):

    applied_log[]   : seq of (exec_id, op)   // the refinement target
    next_exec_id    : u64
    verdict[c]      : {NONE, NIL, EXECABORT, APPLIED}  // multi.c:151-155
    cycle2_ok[c]    : bool  // set when a *second* EXEC of c applies (recon C3 witness)

## 4. Procs

    proc client[i in 0..CLIENTS]   // scripted driver, postgres_group idiom:
                                   // a fixed program with choose-points for keys/values.
                                   // Program shape: WATCH k; MULTI; [SET/DEL/UNWATCH choose ×≤MAXQ];
                                   // EXEC; optional DISCARD path; second clean cycle (C3 witness);
                                   // plus a free "write somebody's key" arm (adversary role, I1/I2)
    proc clock daemon              // expiry environment: T10 between any two commands
    proc modthread                 // variant-only: module thread; T11a appends the
                                   // unblock token under the mutex (module.c:9123-9134)

## 5. Transitions (each cites the redis path:line)

- **T1 watch(c,k)** — `watchCommand` multi.c:514-529 → `watchForKey` :321-358.
  Guard: `!in_multi[c]` (else reply-only error, :517-520 — modeled as guard
  failure since no state changes) ∧ `!dirty_cas[c]` (no-op while dirty, :522-525).
  Dedup: `watch_mask[c] ∌ k` required (:330-334). Set `watch_mask[c]`,
  `watchers[k]`, `watch_exp[c][k] = db_expired[k]` (:352, :354-355).
- **T2 unwatch(c)** — `unwatchCommand` multi.c:531-535. Clear `watch_mask[c]`,
  all `watchers[·] ∋ c`, all `watch_exp[c][·]`; clear `dirty_cas[c]` (:533).
  Immediate-command form only; a *queued* UNWATCH is T4 enqueueing op UNWATCH,
  applied by T6 (recon C7).
- **T3 multi(c)** — `multiCommand` multi.c:91-99. Guard `!in_multi[c]`; set it
  (:96). Nested MULTI is a reply-only error (:93-96) → guard failure, no state.
- **T4 enqueue(c,op)** — `processCommand` queueing predicate server.c:5133-5140
  → `queueMultiCommand` multi.c:35-74. Guard `in_multi[c] ∧ qcount[c] < MAXQ`.
  Dirty short-circuit: if `dirty_cas[c] | dirty_exec[c]`, **no append**
  (:38-40) — transition is enabled but a no-op on the queue (keeps the frozen-
  count behavior of recon I5 reachable). Else `queue[c][qcount[c]] = op`,
  `qcount[c]++` (:55-63).
- **T5 queue_error(c)** — `rejectCommand` server.c:4562-4574 → `flagTransaction`
  multi.c:86-89. Guard `in_multi[c]`; set `dirty_exec[c]`. (Stands for unknown
  command / wrong arity / OOM / ACL-at-queue-time rejects; the rejected command
  itself is never enqueued.)
- **T6 exec(c)** — `execCommand` multi.c:127-276. **One atomic transition**
  (the event-loop contract; recon omissions 1, 3). Guard `in_multi[c]`
  (:134-137). In order:
  1. expiry check: if ∃k ∈ watch_mask[c] with `!watch_exp[c][k] ∧
     db_expired[k]`, set `dirty_cas[c]` (:140-142 via isWatchedKeyExpired
     :393-409, exemption :402-403);
  2. dirty check (:150): if `dirty_cas[c] | dirty_exec[c]` — apply nothing;
     `verdict[c] = dirty_exec[c] ? EXECABORT : NIL` (:151-155, EXECABORT
     precedence); discard (:157): clear queue/qcount/all flags/watches
     (discardTransaction :77-82); done;
  3. else: unwatch first (:167 — clear masks, recon I3), then for j =
     0..qcount[c]-1 apply `queue[c][j]` in order (:186-237): SET k v →
     `db_val[k]=v, db_expired[k]=false` (db.c:848-858); DEL k → `db_val[k]=0`
     (db.c:1479-1483); UNWATCH → T2's effects (:531-535 — no-op here, already
     unwatched; kept for C7's script). Each write runs T8's touch step against
     **other** clients (c itself already unwatched → self-immunity, recon I3/C6)
     and appends `(next_exec_id, op)` to `applied_log`; `verdict[c]=APPLIED`;
     if c's ghost `cycle2_armed`, set `cycle2_ok[c]`;
  4. discard (:274): clear queue/qcount/flags.
- **T7 discard(c)** — `discardCommand` multi.c:101-108 → :77-82. Guard
  `in_multi[c]` (:103-105); clear queue/qcount/flags/watches.
- **T8 touch(w,k)** — writer w's standalone write: `keyModified` db.c:1253-1260
  → `touchWatchedKey` multi.c:415-454. Update `db_val[k]` (and clear
  `db_expired[k]`), then per c ∈ watchers[k], c ≠ w when w is mid-EXEC (already
  handled by T6's unwatch — in T8 the writer never touches itself because a
  standalone write requires `!in_multi[w]` … but watch_mask[w] may be set:
  **self-touch dirties self**, matching multi.c:415-454 which has no self-
  exemption; only EXEC's pre-unwatch gives immunity): if `watch_exp[c][k] ∧
  db_val[k] == 0` after the update (expired-watched key now absent = "logically
  no change") → clear `watch_exp[c][k]`, skip (:431-440); else set
  `dirty_cas[c]`, `flush_dirtied[c]=false`, and unwatch c fully (:445-449,
  recon I6). `watch_exp[c][k]` recreate-break (:442) is subsumed: after dirtying,
  c watches nothing.
- **T9 flushdb** (variant op) — `touchAllWatchedKeysInDb` multi.c:466-511:
  every watcher c of every key gets `dirty_cas[c]`, `flush_dirtied[c]=true`,
  **watches retained** (:503-507, recon I7); all `db_val[*]=0`, `db_expired[*]=false`.
- **T10 expire_tick** — `clock` daemon: pick k, set `db_expired[k]` (TTL
  abstraction, db.c:3077; recon omission 13); or "delete-expired": if
  `db_expired[k]`, set `db_val[k]=0` and run T8's touch (expire.c:824-834's
  already-expired-delete signals, :833).
- **T11 module unblock** (variant) — two half-transitions modeling the one real
  mutex (module.c:290-291): **T11a** `modthread` appends the token under the
  mutex (:9123-9134); **T11b** main-thread drain in append order (:9222-9330) →
  `queueClientForReprocessing` (blocked.c:172-182) → the blocked client's
  buffered `MULTI … EXEC` script resumes at its next pc (blocked.c:116-155 →
  networking.c:3743). Claim: buffered commands apply in FIFO order; T6 remains
  atomic across the drain (recon C8).

## 6. Invariant ladder (declaration order = prove consumption order, cookbook §3)

- **L1 `watcher_bipartite`** (lemma): ∀c,k: `watch_mask[c] ∋ k ⟺ watchers[k] ∋ c`.
  Dual-list sync (recon C5): construction T1 (:354-355), teardown T2/T6/T7
  (:361-390), touch-driven unwatch T8 (:449), flush T9 keeps both (:503-507).
- **L2 `dirty_implies_unwatched`** (lemma, by L1): `dirty_cas[c] ∧
  !flush_dirtied[c] ⇒ watch_mask[c] == 0` (T8's :449); and `dirty_cas[c] ⇒ `
  no T1 can fire (watchCommand's dirty no-op, :522-525) — dirty clients' watch
  sets never grow. (The flush variant weakens the first conjunct only.)
- **L3 `queue_shape`** (lemma): `!in_multi[c] ⇒ qcount[c] == 0` (:19, :77-82);
  `qcount[c] ≤ MAXQ`; once `dirty_cas[c] | dirty_exec[c]`, `qcount[c]` is
  frozen (T4's :38-40). Recon C4.
- **L4 `reset_clean`** (invariant, by L1 L3): after every T6/T7/T2 step for c:
  `!in_multi[c] ∧ !dirty_cas[c] ∧ !dirty_exec[c] ∧ watch_mask[c]==0 ∧
  qcount[c]==0` (:77-82, :157, :274, :531-535). Plus the witness half of recon
  C3 as a `leads_to` (liveness, optional per cookbook §1): a second clean cycle
  sets `cycle2_ok[c]`.
- **L5 `dirty_precision`** (invariant, by L2): at T6's step-2 for c,
  `dirty_cas[c]` holds iff some key watched by c at that moment (or watched
  since last reset and since unwatched by dirtying) was T8-touched / T9-flushed
  / T10-expired, modulo the `watch_exp` exemption (recon C2; cites multi.c:150,
  :352, :431-440). No false aborts, no false applies.
- **L6 `exec_atomicity`** (top invariant, by L3 L5): `applied_log` is a
  concatenation of EXEC blocks: each block carries one `exec_id`, contains
  exactly that EXEC's queued ops in queue order, and an EXEC with verdict NIL/
  EXECABORT contributes an empty block (recon C1; multi.c:150-159, :185-237).
  Equivalently: the queue→log map is the spec refinement — interleaved-queue
  execution refines atomic apply.
- **L7 `module_order`** (variant invariant, by L6): across a T11a/T11b cycle,
  the drained client's buffered commands enter `applied_log` in script (FIFO)
  order, and no other client's block interleaves its EXEC block (recon C8;
  module.c:9123-9134 append order = :9222-9330 drain order).

## 7. Variants and expected verdicts

| Variant | Change | Expected verdict |
|---------|--------|------------------|
| `base` | as designed | all L1–L6 hold (exhaust); L7 in the module variant |
| `v1_no_expire_check` | T6 drops step 1 (multi.c:140-142) | **L5 fails**: EXEC applies despite an expiry crossing (recon I4) |
| `v2_sticky_dirty` | discard keeps `dirty_cas` (drop multi.c:80's clearing) | **L4 fails**: second cycle can never succeed (recon C3) |
| `v3_apply_despite_dirty` | T6 applies the queue even when dirty (skip multi.c:150-159) | **L6 fails**: aborted EXEC contributes a non-empty block |
| `v4_touch_first_watcher_only` | T8 dirties only the first watcher (break after :445) | **L5 fails** for the second watcher (multi-client dirty precision) |
| `v5_queued_unwatch` (semantics probe, recon C7) | script queues UNWATCH after being dirtied | **L5 holds / EXEC aborts** — documents that a queued UNWATCH cannot rescue a dirty EXEC (multi.c:150 precedes :186-260; server.c:5133-5140 omits unwatchCommand) |
| `v6_flush_keeps_watches` (semantics probe, recon I7) | enable T9 | **L2's strong form fails, weakened L2 holds** — guardrail proving the flush asymmetry is modeled, not forgotten (multi.c:503-507) |
| `v7_module_unblock` | enable modthread + T11 | **L7 holds** |

## 8. Sizing estimate

Per recon §"Sizing Estimate Summary", scripted-driver determinism (queue contents
and flags are functions of pc) collapses the raw 2^28 product to a reachable
envelope of ≈ pc-product (≤144 skeletons at CLIENTS=2) × flag/watch coupling
(≤ ~100) × db state (36) ≈ **2^16–2^17 worst case; expected < 100k states**.

- `smoke` (MAXQ=2): < 10k states — syntax + first counterexamples.
- default model (CLIENTS=2, KEYS=2, MAXQ=3): **exhaust tier**,
  `bash port/run-model.sh multiwatch -- --max-states 300000` (3× headroom over
  the estimate, per the brief).
- `three` (CLIENTS=3): skeleton product ~2^11 × coupling > 2^21 → **prove tier**
  per cookbook §2: `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000
  ./target/release/danger prove danger/redis_multiwatch.dg`. Per-claim iteration
  with `--only L6` etc.; `danger fast` for syntax turns (cookbook §2).

Growth projection (design-doc rule: params grow only here, never mid-iteration):
KEYS=3 multiplies db by 6 and watch masks by 2 — still exhaust. MAXQ=5 multiplies
queue domain ~25× but not the skeleton — borderline exhaust/prove. CLIENTS is the
expensive axis (skeleton exponent); it is capped at 2 for exhaust, 3 for prove.

## 9. Engine commands (for the authoring chain)

    danger fast danger/redis_multiwatch.dg                      # syntax turns
    bash port/run-model.sh multiwatch -- --max-states 300000    # exhaust tier
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
      ./target/release/danger prove danger/redis_multiwatch.dg  # induction tier
    danger audit danger/redis_multiwatch.dg                     # claim-gap hunt

DESIGN-COMPLETE
