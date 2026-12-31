<!-- task T22 status=done title="Design: intents.dg" agent=planner batch=2026-12-31T17:48:56.217Z bytes=12156 -->
# Design plan: `docs/design/intents.md`

## 1. Understanding

Produce exactly one artifact — the design doc for the intent-resolution Danger model — at `docs/design/intents.md`. Nothing else: no `.dg` authoring, no commits, no pushes.

Grounded facts I verified directly (not just from recon):

- **Commit gate**: `commit = status==COMMITTED && epochsMatch && timestampsValid` — `crdb/pkg/storage/mvcc.go:5537-5541`; newer-epoch/older-ts intents treated as uncommitted via `inProgress`/`pushed` — `mvcc.go:5566-5568`; timestamp regression is a fatal assertion — `mvcc.go:5644-5650` (verified in my read of 5525–5660).
- **Push**: record fetch + missing-record synthesis with `AmbiguousAbort` and *no record write* — `crdb/pkg/kv/kvserver/batcheval/cmd_push_txn.go:166-192` (verified); expired→PUSH_ABORT override and PUSH_TOUCH never wins — `cmd_push_txn.go:222-231` (verified); STAGING guard — `cmd_push_txn.go:258-296` (verified); PUSH_ABORT persists only if the record existed, "only the transaction's own coordinator can create its transaction record" — `cmd_push_txn.go:305-338` (verified).
- **tsCache markers**: tombstone marker at `MinTimestamp`, push marker at `WriteTimestamp` — `crdb/pkg/kv/kvserver/replica_tscache.go:246-287` (verified).
- **AbortSpan**: `WriteAbortSpanOnResolve(status, poison, removedIntents)` — `crdb/pkg/kv/kvserver/batcheval/transaction.go:54-72` (verified); pusher-side `Poison: true` — `intentresolver/intent_resolver.go:661` (verified); GC-side `poison: false` — `intent_resolver.go:835-841` (verified).
- **Single-flight**: `lockInFlightTxnCleanup` mutex-guarded set — `intent_resolver.go:717-738` (verified).
- Claims and sizing come from `docs/recon/intents.md` (INT-C1..C6, INT-L1/L2, §5 table), which ends `RECON-COMPLETE`; sizing/exhaust-vs-prove rules from `docs/PORT-COOKBOOK.md` §1–§3; model idioms (header cites, variants + `expect`, model block, claim style) from `~/danger/examples/postgres_fastpath.dg`; item grammar (`shared`, `aux`, `proc`, `invariant`, `transition`, `model`, `expect`, `variant`) from `~/danger/docs/syntax.md` + `syntax-v3.md`.

**Constraint I must flag**: my toolset in this lane is read-only (`read`, `grep`, `find`, `ls`). I cannot create the file myself. The plan below contains the **complete, final text** of `docs/design/intents.md`, ready to be written verbatim by the executing lane (one `write` call). That is the only file creation in the plan.

## 2. Plan

**Step 1 (only step) — Write `docs/design/intents.md` with exactly this content:**

```markdown
# Design — `danger/cockroach_intents.dg` (intent resolution & txn coordination)

Source: cockroach @ `11147ab57483aac4bd8bf18193ff0492f409db6` (crdb/.git/packed-refs:2).
Recon: `docs/recon/intents.md` (RECON-COMPLETE). Cookbook: `docs/PORT-COOKBOOK.md`.

Scope: the push → resolve → GC-record pipeline (`intentresolver/doc.go:57-64`) reduced to a
state-space model: per-key intent slots, the per-txn record, tsCache tombstone/push markers,
AbortSpan bits, and the dedup state (inFlightPushes, inFlightTxnCleanups). Modeled away, by
name: Raft proposal boundaries (each command eval is one atomic step, the interleaving the
bug surface lives in is between evals), priorities/iso levels (push always wins when attempted,
except PUSH_TOUCH), STAGING/parallel-commit recovery (prove tier only), sequence-number
rollback (`IgnoredSeqNums`), rangefeed and txnwait queue polling, async-task semaphore
exhaustion (fault-injected as ASYNC_LOSS in the prove tier instead).

## 1. Params

    param KEYS:   u64 = 2;   // intent slots; grow 2 -> 3 post-smoke only
    param TXNS:   u64 = 2;   // transactions; grow 2 -> 3 post-smoke only
    param TS_MAX: u64 = 2;   // timestamps 0..=TS_MAX; grow 2 -> 3 post-smoke
    param EPOCHS: u64 = 1;   // epoch domain {0}; prove tier {0,1}
    param STAGING: bool = false;  // STAGING records + recovery: prove tier only
    param LEASE:  bool = false;   // lease-transfer transition: prove tier only

    model { KEYS = 2; TXNS = 2; TS_MAX = 2; EPOCHS = 1; STAGING = false; LEASE = false; }
    model full { KEYS = 2; TXNS = 2; TS_MAX = 3; EPOCHS = 2; STAGING = true; LEASE = true; }

## 2. State

    // per-key intent slot: free | intent(owner, epoch, ts) | committed(ts)
    // resolution must match txn ID (mvcc.go:5291, else error 5500-5501)
    shared slot: [Slot; KEYS]      // Slot{ owner: i64(-1=free), epoch, ts, committed: bool }

    // per-txn record at txn.Key: NONE | PENDING(ts) | STAGING | COMMITTED(ts) | ABORTED(ts)
    // created only by its own coordinator (cmd_push_txn.go:325-334 comment)
    shared rec: [Rec; TXNS]        // Rec{ status: u8, ts, epoch }

    // record-home-range tsCache markers (lease-scoped substitute durable state)
    shared tombstone: [bool; TXNS]   // replica_tscache.go:246-261 (marker at MinTimestamp)
    shared pushmark:  [u64; TXNS]    // replica_tscache.go:262-287 (marker at WriteTimestamp)

    // AbortSpan entry per txn (single modeled range)
    shared abortspan: [bool; TXNS]   // transaction.go:79-115

    // dedup state
    shared in_flight_push:    [u64; TXNS]  // refcount map, intent_resolver.go:216-222
    shared in_flight_cleanup: [bool; TXNS] // set, intent_resolver.go:224-227,717-738

    // ghost/aux for claims (never read by transitions)
    ghost final_status: [u8; TXNS]         // authoritative outcome once finalized
    ghost push_delivered: [u8; TXNS]       // last status a PushTxn response carried
    aux resolved_commit: [bool; TXNS]      // some intent of t resolved COMMITTED
    aux resolved_abort:  [bool; TXNS]      // some intent of t resolved ABORTED
    aux poisoned_by_push: [bool; TXNS]     // abortspan set by pusher-side resolution

## 3. Procs

    proc writer[t in 0..TXNS]    // txn writer + its own coordinator (EndTxn path)
    proc pusher                  // contending txn: PUSH_ABORT / PUSH_TOUCH on encountered intents
    proc resolver                // lock-table-waiter / cleanup-path intent resolution
    proc gc                      // MVCC GC sweep of finalized records + intents
    proc lease  (dormant unless LEASE) // lease transfer: clears tsCache markers

## 4. Transitions (each cites its source)

writer[t]:
  W1 write_intent: choose key k, ts in 0..=TS_MAX; requires slot[k].owner == -1 and
     rec[t].status ∈ {NONE, PENDING}; set slot[k] = intent(t, epoch 0, ts); first write also
     creates rec[t] = PENDING(ts) — only the coordinator creates the record
     (cmd_push_txn.go:325-334).
  W2 finalize_commit: requires rec[t] = PENDING; choose commit ts ≥ rec ts; rec[t] =
     COMMITTED(ts); ghost final_status[t] = COMMITTED (cmd_end_transaction.go:340-397 status
     machine, commit write 446-476). Local intent resolution in the same step is folded into
     resolver R1/R2 (EndTxn resolves local locks in-batch, cmd_end_transaction.go:528-543 —
     folded, named in header).
  W3 finalize_abort: rec[t] = ABORTED(ts); ghost final_status[t] = ABORTED
     (cmd_end_transaction.go:516-524).

pusher:
  P1 push_abort(t): read rec[t] (cmd_push_txn.go:143-150).
     - rec[t] == NONE: synthesize from intent meta; if tombstone[t] (or MinTimestamp below the
       tombstone) the result is ABORTED + AmbiguousAbort with NO record write
       (cmd_push_txn.go:166-192); else push fails (still active, case 1 of the comment block).
     - rec[t] finalized: no-op return (cmd_push_txn.go:196-199).
     - rec[t] == PENDING: pusher wins (expiry/priority collapsed, cmd_push_txn.go:222-239);
       write rec[t] = ABORTED only because the record existed (cmd_push_txn.go:305-338) and
       set tombstone[t] = true at MinTimestamp (replica_tscache.go:246-261, addToTSCache).
     ghost push_delivered[t] = ABORTED. refcount in_flight_push[t] +=1/-=1 around the batch
     (intent_resolver.go:456-476).
  P2 push_touch(t): never wins the push (cmd_push_txn.go:228-231); delivers the observed
     status to the pusher's cache and may skip intents of in-flight txns
     (intent_resolver.go:599-647, 426-429).

resolver:
  R1 resolve(k, t, status): requires slot[k].owner == t (MatchTxnID, mvcc.go:5291).
     - COMMITTED: requires epoch match AND slot ts ≤ rec commit ts (mvcc.go:5537-5541);
       slot[k] = committed(commit ts). aux resolved_commit[t] = true.
     - ABORTED: slot[k] = free; aux resolved_abort[t] = true; if the status came from a push
       (ghost push_delivered), poison: abortspan[t] = true iff an intent was actually removed
       (transaction.go:54-67 WriteAbortSpanOnResolve; Poison:true call site
       intent_resolver.go:661). aux poisoned_by_push[t].
     - PENDING (push forward): rewrite slot ts forward only, never regress
       (mvcc.go:5566-5568, 5626-5640; regression fatal 5644-5650 — model asserts, never
       reaches it by construction; the claim is the no-exception form, INT-C1).
     - newer-epoch / older-ts intent under a final status: treated as uncommitted → abort
       removal (mvcc.go:5547-5560).
  R2 resolve_status_gate: the status argument must equal ghost push_delivered[t] or
     final_status[t] — resolutions never invent a status (intent_resolver.go:367-384
     updateIntentTxnStatus fatals on unmapped intents; duplicates fatal 508-518).

gc:
  G1 sweep(t): requires final_status[t] final and no intents of t remain; delete rec[t];
     clear abortspan[t] (poison:false, intent_resolver.go:835-841); GC of a record by any
     path other than the coordinator's cleanup is forbidden (intent_resolver.go:678-686) —
     modeled by restricting G1 to finalized txns.
  G2 cleanup_lock(t): CAS-shaped acquire/release of in_flight_cleanup[t]
     (intent_resolver.go:717-738); a failed acquire skips (skipIfInFlight,
     intent_resolver.go:426-429).

lease (prove tier only):
  L1 transfer: bump lease epoch; clear all tombstone/pushmark entries
     (replica_tscache.go:60-95). This is the documented ABORT_REASON_NEW_LEASE_PREVENTS_TXN
     window (replica_tscache.go:641-648): INT-C3 is expected to hold only "while the tombstone
     is live" and its cross-lease form is the experiment, not an assumption.

## 5. Invariant ladder (declared bottom-up; each proves before the ones above — cookbook §3)

    lemma L0 record_provenance: rec[t].status != NONE  ==>  coordinator-created or
        push-abort-rewritten; never created by a pusher (cmd_push_txn.go:325-334).
    invariant INT_C1 status_consistent_resolution: every intent slot transition is one of
        (a) commit with epoch match && slot_ts <= commit_ts, (b) forward-only ts rewrite,
        (c) abort removal. (mvcc.go:5537-5543,5547-5568,5626-5650) — "epoch gate holds".
    invariant INT_C2 no_invented_status: resolved_commit[t] || resolved_abort[t]  ==>
        push_delivered[t] or final_status[t] carries that status — "no resolved-without-status"
        (intent_resolver.go:367-384,508-518).
    invariant INT_C3 no_lost_abort: push_delivered[t] == ABORTED  ==>
        rec[t].status == ABORTED || tombstone[t]; and while tombstone[t] holds, no
        transition creates rec[t] (cmd_push_txn.go:305-338; replica_tscache.go:237-287,598-659).
        Cross-lease form (with L1 enabled) expected to FAIL — that failure is the documented
        NEW_LEASE window, recorded as a finding, not patched (replica_tscache.go:641-648).
    invariant INT_C4 no_cross_status: !(resolved_abort[t] && final_status[t] == COMMITTED) &&
        !(resolved_commit[t] && final_status[t] == ABORTED)
        (cmd_push_txn.go:258-271; cmd_recover_txn.go:100-130; transaction.go:118-127).
    invariant INT_C5 poison_conservation: abortspan[t]  ==>  resolved_abort[t]; and
        poisoned_by_push[t] ==> an intent of t was removed by that resolution
        (transaction.go:54-67; intent_resolver.go:661,835-841).
    invariant INT_C6 single_flight: in_flight_cleanup counted ≤ 1 concurrent holder per t;
        in_flight_push[t] never underflows (delete-at-zero, intent_resolver.go:456-476,717-738).

    Deferred to the prove tier (recon INT-L1/L2): eventual resolution of a finalized txn's
    intents, and chunk-loop progress (intent_resolver.go:624-647). Not claimed in smoke.

## 6. Variants (bug injection, verdicts checked by `danger test`)

    variant async_loss;   // GC-side cleanup lost before it starts — skip if inFlight (intent_resolver.go:779),
                          // no record GC, no abortspan clear, no resolveAttempted bump — model as skipped gc state
    variant push_stale;   // PushTxn returns stale txns via txnwait/queue (lock_table_waiter.go:865-892); no-op
                          // for already-finalized txns (cmd_push_txn.go:196-199) — skip if rec final or tombstone live

    expect [] => pass;                        // no injected bugs: all claims hold
    expect [async_loss] => violates INT-L1;   // eventual resolution fails when GC step is skipped
    expect [push_stale] => violates INT-C3;   // cross-lease abort record loss exposed

## 7. Full model block (engine commands, per-port-cookbook §2)

    model smoke { KEYS = 2; TXNS = 2; TS_MAX = 2; EPOCHS = 1; STAGING = false; LEASE = false; }
    model full   { KEYS = 2; TXNS = 2; TS_MAX = 3; EPOCHS = 2; STAGING = true; LEASE = true; }

    # exhaust tier (smoke), 3 procs, estimate ~2–5·10⁵ states
    DANGER_STATE_MEMORY_MB=8192 danger check docs/design/intents.dg -- --max-states 500000

    # prove tier (full), per-claim iteration
    DANGER_PROVE_WORK=1000000000 danger prove docs/design/intents.dg

    # syntax turn (no model run)
    danger fast docs/design/intents.dg

## 8. Sizing projection

| Tier | KEYS | TXNS | TS_MAX | EPOCHS | STAGING | LEASE | Estimate | Command |
|------|------|------|--------|--------|---------|-------|----------|---------|
| smoke | 2 | 2 | 2 | 1 | false | false | ~2–5·10⁵ | `danger check ... --max-states 500000` |
| full  | 2 | 2 | 3 | 2 | true  | true  | > 2^23 | `danger prove ...` |

Post-smoke growth plan: keys 2→3, txns 2→3, ts 3→4, epochs {0,1}, full model with ASYNC_LOSS events.
Per `docs/PORT-COOKBOOK.md` §2, prove tier is the expected landing spot for INT-C1/C3/C4 full forms.

DESIGN-COMPLETE
