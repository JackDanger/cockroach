# Lock Table + Concurrency Manager Recon

**Target:** `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/concurrency/`  
**Sources:** `lock_table.go`, `concurrency_manager.go`, `lock_table_waiter.go`  
**Commit:** 11147ab57483aac4bd8bf18193ff0492f409db6  
**Scope:** Lock state machine only — SKIP metrics, iterators, logging, promotion/graduated paths.

---

## Sources File Map

| File | Purpose |Concurrency scope|
|------|---------|-----------------|
| `lock_table.go` | `keyLocks` — per-key state (holders, waiters), `lockTableImpl` — btree of `keyLocks`, `lockTableGuardImpl` — per-request waiting state machine | `lockTableMu` (tree) → `keyLocks.mu` (per-key) |
| `concurrency_manager.go` | `managerImpl` — orchestrates latch + lock table + waiter; `SequenceReq` latch+lock pipeline | Global, per-range instance |
| `lock_table_waiter.go` | `lockTableWaiterImpl.WaitOn` — blocking loop on `waitingState` transitions, push timers, deadlocks | Per-waiter goroutine |

---

## State Machine States + Transitions

### waitingState (per request, mutable)

| State (kind) | Meaning | Trigger |
|--------------|---------|---------|
| `waitFor` | Waiting on lock holder or queued request; must push | Conflict on held lock or queued request ahead |
| `waitSelf` | Same txn has claimed lock; no push allowed | `claimantTxnFor` returns own txn, lock NOT held |
| `waitElsewhere` | Memory pressure clearing state; defer to elsewhere | `tryClearLock` when replicated lock still held |
| `waitQueueMaxLengthExceeded` | Queue length ≥ configured max | `enqueueLockingRequest` length check |
| `doneWaiting` | All conflicts cleared; resume scan | Lock released, claimant changed, or all waiters removed |

### Transitions & Citing Paths

| From → To | Trigger | Code path |
|-----------|---------|-----------|
| `startWaitingWithWaitingState(ws)` → `updateWaitingStateLocked(ws)` | First conflict detected | `keyLocks.scanAndMaybeEnqueue`, line ~2735 |
| `doneActivelyWaitingAtLock()` → `notify()` → resume scan | Claim/queue change, lock release | `recomputeWaitQueues`, `releaseWaitersOnKeyUnlocked`, line ~3835+ |
| `updateStateToDoneWaitingLocked()` | All waiters cleared, key unlocked | `tryClearLock`, `requestDone`, `releaseWaitersOnKeyUnlocked`, line ~3610+ |
| `maybeUpdateWaitingStateLocked(ws,notify)` → conditional `notify()` | Meaningful state change (key/txn/held differs) | `informActiveWaiters`, line ~2588+ |
| `CurState()` → `resumeScan(false)` → `updateStateToDoneWaitingLocked()` | `doneWaiting` after scan completes | `lockTableGuardImpl.CurState`, line ~755+ |

---

## Synchronization Surface

### lockTableMu scope
- **Protected by:** `treeMu.mu` (RWMutex) — covers the btree of `keyLocks` objects
- **Critical sections:**
  - `t.locks.mu.Lock/RLock` — all btree insert/delete/iteration (e.g., `AddDiscoveredLock`, `ScanAndEnqueue`, `ClearGE`)
  - Lock ordering: `enabledMu > treeMu > keyLocks.mu`
- **Snapshotting:** `doSnapshotForGuard` clones btree under `RLock`, used in `resumeScan`

### Per-key state (`keyLocks.mu`)
- **Protected by:** `keyLocks.mu` (Mutex)
- **Fields covered:**
  - `holders` list + `heldBy` map
  - `queuedLockingRequests`, `waitingReaders` lists
  - `notRemovable` refcount (prevents GC during claim)
  - `claims`, `active` flags on queued guards

### lockTableGuardImpl.mu scope
- **Protected by:** `lockTableGuardImpl.mu` (Mutex)
- **Fields covered:**
  - `state` (waitingState)
  - `signal` chan (notification)
  - `locks` map (bookkeeping: which `keyLocks` per strength)
  - `mustComputeWaitingState`, `startWait`

---

## Interleaving Points

| Point | Description |
|-------|-------------|
| **Claim vs. lock release race** | Request A claims lock (inactive), B queues, A releases → `recomputeWaitQueues` may promote B |
| **Claim breaking** | Higher seqnum request barges in front of inactive claimant if lock not held; safe due to latching isolation |
| **Memory pressure clear** | `tryClearLocks` clears waiters → `waitElsewhere` or `doneWaiting` while requests hold stale snapshots |
| **TxnFinalized resolution** | `updateLockInternal` with finalized status releases holder, wakes waiters |
| **Concurrent ScanAndEnqueue** | Same guard reused (re-scan) while earlier snapshot still in use → anomalies tolerated (see comments) |
| **ClaimantTxn change** | When lock holder changes, `informActiveWaiters` nudge waiters to push new holder |

---

## Candidate Claims

### Claim C1 — Single holder per key per strength
> A key can be held by multiple transactions **only if** lock strengths are compatible; otherwise exactly one holder.

**Citation:** `keyLocks.testingAssertCompatibleLockMode`, line ~5075; `txnLock.getLockMode` returns strongest strength held.

**Sizing estimate:**  
- Keys = 2 (e.g., A,B), strengths = {Intent,Exclusive,Shared,None}  
- State space ≈ (holders per key)² × (strength combinations)  
- For 2 keys, 2 txns, 3 strengths: ~36 states → exhaust feasible.

### Claim C2 — Claim discharge before handoff
> An inactive waiter (claimant) must discharge its claim (become active again or exit) before another request can claim the same key.

**Citation:** `claimBeforeProceeding`, line ~3512 — marks request inactive for claim; `recomputeWaitQueues`, line ~3725 — releases incompatible waiters.

**Sizing estimate:**  
- Keys = 2, inactive claimants = 2  
- Transitions: claim → active → release  
- Estimate ≤ 2^10 states → exhaust.

### Claim C3 — Waits-for DAG updates match lock states
> A waiter's `waitingState.txn` matches `claimantTxnFor(guard)` (lock holder if held, or head of queue if not).

**Citation:** `keyLocks.claimantTxnFor`, line ~2592; `informActiveWaiters`, line ~2638; `constructWaitingState`, line ~2760.

**Sizing estimate:**  
- Keys = 2, waiters = 2–3, txns = 2  
- DAG edges ≤ waiters × keys  
- Exhaust tier ≤ 2^12.

### Claim C4 — Waiter never blocked by non-existent lock
> A request is only enqueued/active if a conflicting lock exists (held or queued claimant).

**Citation:** `shouldRequestActivelyWait`, line ~3353 — checks conflicts with holders OR queued requests in front; `maybeEnqueueNonLockingReadRequest`, line ~2958.

**Sizing estimate:**  
- Keys = 2, potential blockers = holders + queued claimants  
- With 2 keys, 2 txns, max 3 queued: ≤ 2^9 states.

### Claim C5 — waitSelf implies no held locks
> `waitSelf` state (same txn) only occurs when key is NOT locked (no holders).

**Citation:** `keyLocks.constructionWaitingState`, line ~2764; comment at `waitSelf` enum, line ~51.

**Sizing estimate:**  
- Keys = 2, txns = 2  
- Excluded states: (waitSelf + held lock)  
- Exhaust feasible: ≤ 2^8.

### Claim C6 — Claimant is head compatible request or lock holder
> `claimantTxnFor` returns either a lock holder or head of queue (lowest seqnum claimant).

**Citation:** `claimantTxnFor`, line ~2595 (holders iteration first, then queue head).

**Sizing estimate:**  
- Same as C3 (DAG consistency), ≤ 2^12.

### Claim C7 — Non-locking readers block only on intents/exclusive
> `waitingReaders` list maintains only readers conflicting with held intents (or exclusive under setting).

**Citation:** `maybeEnqueueNonLockingReadRequest`, line ~2958; `conflictsWithLockHolders`, line ~2901.

**Sizing estimate:**  
- Read-only requests, 1–2 keys → ≤ 2^7 states.

### Claim C8 — Queue ordering preserves fairness via sequence numbers
> `queuedLockingRequests` sorted by `queueOrder` (seqnum, isPromoting flag); promoting requests precede non-promoting.

**Citation:** `queueOrder.after`, line ~1850; `makeQueueOrder`, line ~1842.

**Sizing estimate:**  
- With 2–3 queued requests, permutations = 3! = 6; seqnums break ties deterministically. Exhaust ≤ 2^6.

---

## Abstraction Notes

1. **Claim abstraction** — Requests that hold claims (inactive) can proceed with scan without latches; they are *not* blocked by their own claims but may conflict with other transactions.
2. **waitingState abstraction** — A waiting request observes at most *one* claimant/txn to push (simplifies deadlock detection);
   multiple holders are collapsed into the strongest compatible holder or queue head.
3. **VIR (Virtual Intent Resolution)** — When enabled (`VirtualIntentResolution`), `lockTableGuardImpl.toResolve` persists across scans; claims are resolved virtually during evaluation, not in the lock table.
4. **Memory pressure handling** — `tryClearLocks` may clear locks mid-wait, forcing `waitElsewhere` or `doneWaiting` — waiter must re-fetch state.
5. **WaitSelf optimization** — Prevents dependency cycles when same-txn requests interleave in wait queues; no push toward self.

---

## Size Estimation Summary

| Claim | Keys | Waiters | Est. States | Tier |
|-------|------|---------|-------------|------|
| C1, C5 | 2 | ≤2 | ≤ 2^10 | exhaust |
| C2, C6, C8 | 2 | ≤3 | ≤ 2^12 | exhaust |
| C3, C4 | 2 | 2–3 | ≤ 2^12–2^15 | probe if above 2^21 |
| C7 (readers) | 2 | ≤2 | ≤ 2^7 | exhaust |

---

RECON-COMPLETE
