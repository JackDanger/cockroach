# Lock Table Design — cockroach_locktable.dg

**Target:** `crdb/pkg/kv/kvserver/concurrency/lock_table.go` @ 11147ab57483aac4bd8bf18193ff0492f409db6
**Recon:** docs/recon/locktable.md (claims C1–C8) · **Model:** `danger/cockroach_locktable.dg` + `danger/cockroach_locktable.proof` seed (cookbook §3: `.dg` seeds are silently ignored)
**Idiom base:** ~/danger/examples/postgres_lmgr.dg — flat shared struct per key, compacted queue array, notify flag written in the same critical section as the state change.

## Scope

Modeled: the per-key lock state machine (`keyLocks`): holders; `queuedLockingRequests` with
active/inactive (claim) flags; per-request `waitingState` (waitFor / waitSelf / doneWaiting);
`queueOrder` fairness; claim-before-proceed; queue recomputation; lock release waking the
compatible prefix; request-done claim discharge; waiter re-check (`informActiveWaiters`) on
every relevant event.

Named omissions (cookbook §4 fidelity rule):
- `treeMu`/btree and `doSnapshotForGuard` (lock_table.go:4604) — per-key mutexes modeled directly; tree is a per-range scalability structure.
- `waitingReaders` / non-locking reads (`maybeEnqueueNonLockingReadRequest` :3057) — deferred to a phase-2 model; drops `None` strength and the None×Intent timestamp conflict (lock/locking.go:112-115).
- Non-transactional writers (`claimBeforeProceeding` nil-txn branch :3241-3252).
- Replicated locks, `tryFreeLockOnReplicatedAcquire` (:4023), lock export.
- Memory-pressure `tryClearLock` / `waitElsewhere` (:3573, enum :47-52).
- `waitQueueMaxLengthExceeded` rejection (:3104-3112).
- `Update` strength (unsupported by the table itself, :3834-3837 comment).
- VIR (`resolvableLocks` :558+), push/deadlock/lock-timeout timers (`lock_table_waiter.go:187-245` — no lost-wakeup surface there because notify is fused with state change), metrics/logging.
- Latch isolation (acquireLock :3356-3367): claim *breaking* is modeled (a later compatible request claims ahead of an inactive claimant); the latches that isolate claimant from breaker are not.

## Params

    param KEYS: u64 = 2;
    param TXNS: u64 = 2;
    param REQS: u64 = 2;        // full tier: 3 (recon C3/C4: waiters 2–3)
    param ROUNDS: u64 = 1;      // one lock cycle per request in the checker
    // STRENGTHS fixed at 3: Shared=1, Exclusive=2, Intent=3 (None excluded; no readers)
    model { KEYS = 2; TXNS = 2; REQS = 2; ROUNDS = 1; }          // smoke / exhaust tier
    model full { KEYS = 2; TXNS = 2; REQS = 3; ROUNDS = 1; }

Per-request assignment: `txn[r] = r % TXNS` (with REQS=3, TXNS=2 two requests share a txn — the
waitSelf shape of the enum comment, lock_table.go:55-84). `seqnum[r] = r` (arrival order is fixed;
`isPromoting` is computed at insert from current holders, `makeQueueOrder` :1436).

Conflict matrix (`lock.Conflicts`, lock/locking.go:119-124):
    Shared    × Shared              → compatible (the only compatible pair)
    Shared    × {Exclusive, Intent} → conflict
    Exclusive × any non-None        → conflict
    Intent    × Intent              → conflict

## State (per key k, flat arrays — lmgr idiom; one Mutex<KeyLocks> per key)

    holders:      [u64; KEYS*TXNS]   // strength held by txn t on key k, 0 = none
                                     // (holders list + heldBy map, :1826-1867, collapsed
                                     //  to per-txn strongest; multiple holders only Shared)
    queue:        [i64; KEYS*REQS]   // queuedLockingRequests (:2172), compacted, ordered
    queue_len:    [u64; KEYS]
    q_active:     [bool; KEYS*REQS]  // queuedGuard.active (:1394): true = actively waiting,
                                     // false = holds a (possibly joint) claim
    q_str:        [u64; KEYS*REQS]   // queuedGuard.mode strength (:3140-3145)
    q_promoting:  [bool; KEYS*REQS]  // queueOrder.isPromoting snapshot (:1428-1434)

Per-request guard state (g.mu fields; lock order kl.mu > g.mu, :3954-3956, is honored by
fusing every guard-state mutation into the key's lock section):

    ws_kind:   [u64; REQS]   // 0 not-waiting / 1 waitFor / 2 waitSelf / 3 doneWaiting (:36-101)
    ws_txn:    [i64; REQS]   // waitingState.txn (:110)
    ws_held:   [bool; REQS]  // waitingState.held (:119)
    notified:  [bool; REQS]  // signal chan (:1001-1012) fused: written in the same key-lock
                             // section as the waitingState change — the lmgr granted_latch trick,
                             // so informActiveWaiters/release scans are single model steps

## Procs

`proc request[r in 0..REQS]` — one lock cycle per round; choose key k and strength s:

1. **scan** (`scanAndMaybeEnqueue` :2872-2942), one key-lock section:
   - empty lock (:2876) or own txn holds ≥ s (`alreadyHoldsLockAndIsAllowedToProceed` :2975-3008) → proceed.
   - else `insertLockingRequest` (:3132-3170) — sorted insert via `queueOrder.after` (:1451-1462);
     then `shouldRequestActivelyWait` (:3173-3208): conflict with a holder
     (`conflictsWithLockHolders` :3011) or with an earlier queued guard of a *different* txn
     (same-txn skip :3196; active/inactive status deliberately ignored :3184-3196 — this is the
     claim-breaking door) → `constructWaitingState` (:2951-2972) via `claimantTxnFor` (:2623-2656):
     waitFor, or waitSelf if claimant is own txn (:2968-2970) → `startWaitingWithWaitingState` (:828).
   - else `claimBeforeProceeding` (:3224-3261): `q_active = false` (claim) → `recomputeWaitQueues`
     (:3833-3913, which ends in `informActiveWaiters` :3912) → proceed.
2. **wait** — poll `notified`/`ws_kind` under the key lock (`CurState` :801-819; WaitOn select
   loop, lock_table_waiter.go:150-158). On `doneWaiting` → `resumeScan` (:1252) = re-run step 1
   with notify=true. On waitFor/waitSelf update → keep polling. Push timers omitted (named).
3. **proceed → acquire** (`acquireLock` :3334-3436): `releaseLockingRequestsFromTxn` own txn
   (:3381, promoters re-scan), `holders[txn] = max(old, s)` (`lockAcquiredOrDiscovered` :2843),
   `recomputeWaitQueues` (:3429).
4. **requestDone** (:3953-4019): if still queued, remove and `recomputeWaitQueues` (:3995) —
   the claim-discharge-without-acquire path.
5. **release / break claim** (`releaseLock` :2809-2837): clear holder, `releaseLockingRequestsFromTxn`
   (:2837); if key now unheld → `releaseWaitersOnKeyUnlocked` (:4133-4154) →
   `maybeReleaseCompatibleLockingRequests` (:4174-4247): walk from the head, mark the mutually
   compatible prefix inactive + `doneActivelyWaitingAtLock` (:4233-4237), stop at first conflict
   (:4225), then `informActiveWaiters` (:4245/:2527-2584) recomputes every remaining active
   waiter's claimant and notifies.

**Waiter re-check on relevant events** is exactly the set of key-lock sections that call
`recomputeWaitQueues` / `releaseWaitersOnKeyUnlocked` / `informActiveWaiters`: claim (:2938-2940),
acquire (:3429), release (:4144), requestDone (:3995). All are fused single steps in the model.

## Invariant ladder (declaration order = consumption order, cookbook §3)

    L1 queue_shape      slot < queue_len ⟹ valid req id; no dup; a req queued on ≤ 1 key
    L2 queue_sorted     adjacent slots ordered by queueOrder.after (:1451)
    L3 holder_compat    C1: two different txns hold k ⟹ both Shared
                        (testingAssertCompatibleLockMode :4255; lock/locking.go:119-124)
    L4 waiter_blocked   C4: every active waiter conflicts with a holder or an earlier-queued
                        different-txn guard (mirror of shouldRequestActivelyWait :3173-3208)
    L5 claim_prefix     C2: inactive claimants form a mutually compatible prefix of the queue;
                        no active waiter precedes a claimant (:4218-4237, :3880-3896)
    L6 claimant_correct C3/C6: active waiter's (ws_txn, ws_held) == claimantTxnFor (:2623-2656):
                        first different-txn holder if held, else queue head (:2651-2655)
    L7 waitself_unheld  C5: ws_kind == waitSelf ⟹ no holders on k
                        (enum comment :55-62; panic guard :2567-2570)
    L8 queue_settled    THE CRUX (lmgr analog): on every unheld key, no active waiter sits in
                        the compatible prefix — maybeReleaseCompatibleLockingRequests would be a
                        no-op. A missed release wake, phantom conflict, or wrong claimant
                        surfaces here with a shortest trace.

    property waiter_terminates for r in 0..REQS:
        request[r].at(wait_entry) leads_to request[r].at(wait_done);
    // no feast of lost wakeups: weak fairness + fused notify (syntax.md "Fairness":
    //  every process weakly fair by default)

Deliberate-break variants (proof the checks are live, lmgr style):
    missed_wake   releaseLock skips releaseWaitersOnKeyUnlocked → violates L8 / waiter_terminates
    no_self_skip  conflict walk drops the same-txn skip (:3196) → phantom self-conflict → violates L7

## Sizing projection (cookbook §2: sizing FIRST)

Domain product (worst case): holders 4^2 per key → 2^8 total; queue arrangements of ≤3 reqs over
2 keys with order/flags/strengths ≤ 2^17; waiter states (4 kinds × 3 txns × held)^3 ≤ 2^14;
program counters ~15^3 ≈ 2^12. Worst bound ~2^51; reachability pruning historically removes 4–6
orders (lmgr analog: same shape, 2 backends × 1 round = 12.8M states ≈ 2^24, postgres_lmgr.dg
verdict rows).

- **Smoke (default model: REQS=2):** expected ≤ 2^22 → **exhaust tier**.
- **Full (model full: REQS=3):** expected 2^24–2^27 → attempt exhaust at 8 GB; if the explorer
  exceeds, this is a **prove-tier** model: `danger prove` with seed `cockroach_locktable.proof`,
  per-claim `--only` iteration. Decision recorded after first smoke run.

## Engine commands

    danger fast danger/cockroach_locktable.dg                                  # syntax turns
    nice -n 10 env DANGER_STATE_MEMORY_MB=8192 \
      danger check danger/cockroach_locktable.dg --allow-slow-storage \
      -- --max-states 8000000                                                  # smoke exhaust
    DESIGN-COMPLETE
