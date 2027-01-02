# Rangefeed Recon

crdb pin: `11147ab57483aac4cbd8bf18193ff0492f409db6` (verified ancestor of
checkout HEAD; `pkg/kv/kvserver/rangefeed/` identical at both).

Scope: per-range resolved timestamp tracking, checkpoint/arrival racing,
catch-up scan boundary, memory-pressure pushback, and checkpoint behavior over
raft-triggered changes (splits, merges, lease loss, SST ingest, excise).

## Sources

| Path | LOC | Description |
|------|-----|-------------|
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/resolved_timestamp.go` | 573 | `resolvedTimestamp` + `unresolvedIntentQueue`: RTS computation, intent refcount heap |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/scheduled_processor.go` | 864 | `ScheduledProcessor`: event channel, request queue, consume/publish paths, txn-push scheduling |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/processor.go` | 311 | `Processor` interface, `Config`, `event` union type |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/registry.go` | 516 | `registry` interval tree, publish fan-out, disconnect/unregister sweeps |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/buffered_registration.go` | 371 | `bufferedRegistration`: per-reg buffer, overflow flag, output loop, catch-up detach |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/unbuffered_registration.go` | 455 | `unbufferedRegistration`: catchUpBuf, drain-then-direct handoff, overflow |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/catchup_scan.go` | 536 | `CatchUpSnapshot.CatchUpScan`: incremental iterator, reorder buffer, prev-value fill |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/budget.go` | 384 | `FeedBudget` + `SharedBudgetAllocation`: refcounted memory tokens, replenish channel |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/task.go` | 416 | `initResolvedTSScan`, `txnPushAttempt` (incl. ambiguous-abort Barrier) |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/scheduler.go` | 747 | `Scheduler`: sharded worker pool, event coalescing bitmask, Stopped terminal state |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/buffered_sender.go` | 388 | `BufferedSender`: node-level queue, per-stream overflow state machine |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/stream_manager.go` | 248 | `StreamManager`: streamID→Disconnector map, OnError/Disconnect lifecycle |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/txn_push_notifier.go` | 74 | periodic PushTxnQueued broadcast to all processors |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/rangefeed/event_queue.go` | 152 | chunked FIFO shared by `BufferedSender` |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/replica_rangefeed.go` | 1010 | raft-side glue: `raftMu`-locked registration, op-log handling, CT forwarding, disconnects |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/replica_app_batch.go` | ~30 of 700 | apply-path calls: op log, SSTable, split/merge/excise disconnects |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/store.go` | ~30 of 5000 | `store.go:2690-2720`: closed-timestamp updater loop over rangefeed replicas |

Total: ~6800 lines of relevant Go code (excluding tests, metrics, event_size).

## Data Structures

### Resolved timestamp core (resolved_timestamp.go)

```go
type resolvedTimestamp struct {
    init       bool
    closedTS   hlc.Timestamp
    resolvedTS hlc.Timestamp
    intentQ    unresolvedIntentQueue
    settings   *cluster.Settings
}

type unresolvedIntentQueue struct {
    txns             map[uuid.UUID]*unresolvedTxn  // txnID -> txn
    minHeap          unresolvedTxnHeap             // min by (timestamp, txnID)
    allowNegRefCount bool                          // true until Init()
}

type unresolvedTxn struct {
    txnID     uuid.UUID
    timestamp hlc.Timestamp  // max ts seen for this txn (Forward only)
    refCount  int            // count of unresolved intents on this range
    index     int            // position in minHeap
}
```

Key facts:

- `resolvedTS = min(closedTS, Oldest().timestamp.Prev())`, truncated to
  `Logical = 0` (resolved_timestamp.go:243-262). The truncation to Logical=0 is
  a gift for modeling: the RTS domain is wall-time only.
- Single-goroutine ownership: all `resolvedTimestamp`/`intentQ` mutation happens
  inside the processor callback (`process` → `consumeEvent`), so the structure
  itself is unsynchronized. Concurrency enters only through the event channel.
- Fatal assertions encode the safety contract (resolved_timestamp.go):
  `closedTS < resolvedTS` → fatal (:239-242); `Oldest().ts <= resolvedTS` →
  fatal (:246-250); RTS regression → fatal (:262-265); op ts ≤ resolvedTS →
  fatal (or error, for CommitIntent behind an env flag) in `assertOpAboveRTS`
  (:282-302).

### Processor plumbing (scheduled_processor.go, processor.go)

```go
type ScheduledProcessor struct {
    Config
    scheduler ClientScheduler
    reg       registry
    rts       resolvedTimestamp
    requestQueue chan request    // cap 20 (scheduled_processor.go:103)
    eventC       chan *event     // cap cfg.EventChanCap
    stopping   atomic.Bool       // set only in stopInternal (:316-321)
    stoppedC   chan struct{}     // closed in cleanup (:257-278)
    txnPushActive bool            // at most one push in flight (:219-250)
    pendingUnregistrations atomic.Bool
}

type event struct {              // union; exactly one variant set
    ops     opsEvent             // []enginepb.MVCCLogicalOp
    ct      ctEvent              // closed ts
    initRTS initRTSEvent         // init scan done
    sst     *sstEvent
    sync    *syncEvent           // barrier for causality
    alloc   *SharedBudgetAllocation
}
```

All ordering-sensitive state changes flow through the single `eventC` channel,
which is what makes the raft-side total order survivable: ops, closed-ts
updates, init-done, and sync barriers are FIFO (processor.go:254-264 "so that
all events can be sent over the same channel, which is necessary to prevent
reordering").

### Registrations (registry.go, buffered/unbuffered_registration.go)

```go
type baseRegistration struct {
    span             roachpb.Span
    catchUpTimestamp hlc.Timestamp  // exclusive
    shouldUnreg      atomic.Bool
    ...
}

type bufferedRegistration struct {   // legacy gRPC-stream path
    baseRegistration
    buf           chan *sharedEvent  // cap EventChanCap
    mu.overflowed bool               // sticky; set on dropped live event
    mu.disconnected bool
    mu.catchUpSnap  *CatchUpSnapshot
}

type unbufferedRegistration struct {  // BufferedStream path
    baseRegistration
    mu.catchUpBuf        chan *sharedEvent  // nil => direct send mode
    mu.catchUpOverflowed bool               // sticky
    mu.disconnected      bool
    mu.catchUpSnap       *CatchUpSnapshot
}
```

The registry is an interval tree keyed by span; `PublishToOverlapping`
(registry.go:381-419) computes `minTS` per event variant — checkpoints use
`hlc.MaxTimestamp` (:398-404) so they reach every overlapping registration
regardless of `catchUpTimestamp`.

### Budget (budget.go)

```go
type FeedBudget struct {
    mu.memBudget *mon.BoundAccount
    mu.closed    bool
    limit        int64
    replenishC   chan interface{}   // cap 1, non-blocking signal
    stopC        chan interface{}
}

type SharedBudgetAllocation struct {
    refCount int32   // atomic
    size     int64
    feed     *FeedBudget
}
```

One allocation token is shared by an event across processor queue and every
registration queue it fans out to; each holder calls `Use` (+1) on retain and
`Release` (-1) on consume; at 0 the bytes return to the budget
(budget.go:248-264). `Use` after a full release is fatal (:252-254).

### Scheduler (scheduler.go)

```go
type schedulerShard struct {
    syncutil.Mutex
    procs  map[int64]Callback
    status map[int64]processorEventType  // pending bitmask incl. Queued, Stopped
    queue  *idQueue
    cond   *sync.Cond
    quiescing bool
}
```

Event types coalesce as a bitmask per processor id; the `Queued` bit means
"worker owns or will own this id" (scheduler.go:37-62). `Stopped` is sticky
and terminal: `enqueueLocked` rejects everything once `Stopped` is pending
(:402-421).

## Synchronization Surface

### Producer → processor (raft apply thread vs scheduler worker)

| Producer call | Path:line | Mechanism |
|---|---|---|
| `ConsumeLogicalOps` | scheduled_processor.go:401-416 → `enqueueEventInternal` :458-554 | budget `TryGet`/`WaitAndGet`, then `eventC` send with timeout; timeout → `sendStop(newErrBufferCapacityExceeded())` + return false |
| `ForwardClosedTS` | scheduled_processor.go:433-444 | same channel, `ctEvent` |
| `ConsumeSSTable` | scheduled_processor.go:418-431 | same channel |
| `setResolvedTSInitialized` | scheduled_processor.go:557-559 | same channel (init scan task, task.go:58-70) |
| `syncEventC` | scheduled_processor.go:564-568 | `syncEvent` + wait on `se.c`: full FIFO barrier |
| `Register`/requests | scheduled_processor.go:646-658 `enqueueRequest` | `requestQueue`, drained by `processRequests` :176-198 before events? No — `process` (:158-174) drains requests first, then events, per callback |

All producers serialize on `raftMu` on the replica side
(replica_rangefeed.go:377-378 `r.raftMu.Lock()` during registration;
replica_app_batch.go:476 `handleLogicalOpLogRaftMuLocked` during apply), so the
**multi-producer side is already totally ordered by raftMu**; the channel
preserves that order into the single consumer. This is the load-bearing
invariant of the whole subsystem.

### Processor → registrations

| Call | Path:line | Locking |
|---|---|---|
| `PublishToOverlapping` | registry.go:381-419 | runs on processor goroutine; interval tree unsynchronized |
| `bufferedRegistration.publish` | buffered_registration.go:114-153 | `br.mu`; non-blocking send to `buf`, else set `overflowed` (or block in tests) |
| `unbufferedRegistration.publish` | unbuffered_registration.go:127-163 | `ubr.mu`; either `SendBuffered` direct (catchUpBuf==nil) or non-blocking catchUpBuf send, else `catchUpOverflowed=true` (:154) |
| output loops | buffered_registration.go:202-247 (`outputLoop`), unbuffered_registration.go:216-253 (`runOutputLoop`) | separate goroutine per registration; races with `publish` via `mu` |
| `unregisterClientAsync` | scheduled_processor.go:666-675 | sets `shouldUnreg` atomic + `pendingUnregistrations` atomic; swept in `processRequests` :181-189 |

### Catch-up snapshot ownership

`CatchUpSnapshot` is created under `raftMu` (replica_rangefeed.go:387-404),
handed to the registration, detached exactly once by the output-loop goroutine
(`detachCatchUpSnap`, buffered_registration.go:352-360 /
unbuffered_registration.go:401-410), and closed either by the output loop after
the scan or by `Disconnect` if the scan never started
(buffered_registration.go:171-188). Double-close is excluded by the
`mu.catchUpSnap = nil` detach protocol.

### Node-level senders

`BufferedSender.sendBuffered` (buffered_sender.go:174-224) is thread-safe via
`queueMu`; per-stream state machine `active → overflowing → errored`
(:98-124, :227-263); an error event is always admitted and always last
(:232-236). `run` (:270-312) is the single drainer; `popEvents` decrements
per-stream counts under the same lock (:314-329).

## Interleaving Points

### 1. Closed-TS forward vs intent arrival (checkpoint/arrival racing)

`ForwardClosedTS` (resolved_timestamp.go:125-135) and `ConsumeLogicalOp`
(:137-145) both end in `recompute` (:235-267). The order in which a closed-ts
event and an intent-write event are interleaved in `eventC` fully determines
whether RTS stalls behind the intent. The design doc comment
(resolved_timestamp.go:76-81) states the requirement: *"changes to the closed
timestamp and the tracking of unresolved intents be handled carefully and in a
total order"* — the channel provides it, `raftMu` producers create it.

**Race window**: a `ctEvent` enqueued after an `MVCCWriteIntentOp` at ts ≤ ct
must not advance RTS past `intent.ts.Prev()`; conversely if the ct event is
enqueued first, the intent op must trip `assertOpAboveRTS` (i.e., the closed
timestamp mechanism promised no such intent exists).

**Claimable invariant**: after processing any prefix of the event stream, every
previously emitted checkpoint has `resolvedTS < ts` of every subsequently
consumed value-producing op (the *checkpoint guarantee*).

### 2. Intent refcount zero-crossing vs timestamp push

`updateTxn` (resolved_timestamp.go:475-532): refCount passes through 0 → txn
removed from map+heap (:507-512); `UpdateTS` from a txn push `Forward`s the
timestamp and `heap.Fix`es (:514-519); `DecrRef` on unknown txn is a no-op
post-init, creates a negative entry pre-init (:483-497). `MVCCAbortTxnOp`
`Del`s the txn unconditionally (:534-547) — but only after init
(:204-230).

**Race window**: a pushed txn (UpdateTS to t2) whose last intent is
concurrently resolved (DecrRef): removal must win, and the UpdateTS must be a
no-op on the unknown txn. If the txn is the heap minimum (`wasMin`), RTS
recomputation must be triggered in both orders.

**Claimable invariant**: `Oldest()` always returns the minimum-timestamp txn
with refCount > 0; a txn with refCount 0 is never in the heap; post-init no
txn has refCount ≤ 0 (`assertOnlyPositiveRefCounts`, :567-573).

### 3. Catch-up scan boundary (snapshot vs live buffer)

Registration under `raftMu` (replica_rangefeed.go:377-412): snapshot taken in
the same critical section as `Register`; `Register` first `syncEventC()`-flushes
the event pipeline (scheduled_processor.go:339) so the new registration sees no
pre-registration events, then publishes a checkpoint as the registration's
first buffered event (:374), then starts the output loop (:386-398). Catch-up
scan emits `(startTS, snapshot]` via `SendUnbuffered`; live events accumulate in
`buf`/`catchUpBuf`; after the scan the buffered prefix is drained *in order*
before direct sends begin (unbuffered_registration.go:268-361: drain once
unlocked, drain again under `mu`, only then `catchUpBuf = nil` at :354).

**Race window**: live events arriving while the catch-up scan runs must all
land in the buffer; the transition from buffered to direct mode must be atomic
w.r.t. `publish` — the comment at unbuffered_registration.go:221-235 calls out
that disconnect-before-drain is what prevents `publish` from observing a
half-drained nil buffer.

**Claimable invariant**: for each key, the registration emits catch-up events
(ts > startTS) followed by live events with no gap and no duplication across
the boundary; the first live-derived event any client can rely on is a
checkpoint (the registration-time checkpoint).

### 4. Buffer overflow vs output loop drain (slow consumer pushback)

`bufferedRegistration.publish` drops a live event when `buf` is full and sets
`overflowed` (buffered_registration.go:144-152); `outputLoop` drains the
remaining buffer *in order* and only then returns `REASON_SLOW_CONSUMER`
(:217-229). The same shape exists one level up in `BufferedSender`:
at `perStreamCapacity` the stream transitions to `overflowing`, the
registration is told to error, and that error is the last event admitted
(buffered_sender.go:227-263).

**Race window**: `publish` setting `overflowed` while `outputLoop` is between
the `len(br.buf)==0` check and the blocking receive (:209-215). Because both
hold `br.mu` for the check and channel ops are rendezvous, the drain-then-error
order holds.

**Claimable invariant**: a registration that overflows delivers every buffered
event in order and then exactly one error; no live event is delivered after the
overflow point (events are dropped, never reordered).

### 5. Memory budget: allocation token lifecycle across queues

`enqueueEventInternal` acquires `alloc` on the producer thread
(scheduled_processor.go:462-518); the token is `Use`d per retaining
registration (buffered_registration.go:126-128,
unbuffered_registration.go:143-146, buffered_sender.go:217) and `Release`d on
every consume/drain path, including the deferred release on send failure
(scheduled_processor.go:513-517). `processEvents` releases after consume
(:208-210). `FeedBudget.Close` frees everything and makes future acquisitions
no-ops (budget.go:224-235).

**Race window**: `Release` on the processor thread racing `Use` on a
registration publish; atomic refcount handles it, but a `Use` arriving after
the count hits 0 is use-after-free and is fatal (budget.go:252-254). The
ordering that prevents it: `PublishToOverlapping` `Use`s before the processor
releases its own reference.

**Claimable invariant**: outstanding bytes = sum of live token sizes ≤ limit
(budget.go:163-167); every token is released exactly once; after `Close`, no
release returns bytes twice (guard at :207-210).

### 6. Scheduler coalescing vs callback execution

`enqueueLocked` (scheduler.go:402-421) ORs event bits into `status[id]`; a
worker in `processEvents` (:463-548) pops the id, snapshots pending bits,
re-marks `Queued`, runs the callback *unlocked*, then reschedules if new bits
arrived. `Stopped` delivered once; after it, the status is pinned to `Stopped`
(:524-535).

**Race window**: an enqueue during callback execution must cause exactly one
reschedule; an enqueue after `Stopped` must be dropped. Two workers must never
run the same id concurrently — guaranteed because the id is only re-queued by
the worker that ran it, after the callback returns.

**Claimable invariant**: at most one in-flight callback per processor id; no
queued event bit is lost without eventual delivery (except after `Stopped`);
`Stopped` is delivered exactly once and nothing is delivered after it.

### 7. Txn push ambiguous-abort barrier (checkpoint over raft writes)

`txnPushAttempt.pushOldTxns` (task.go:257-383): if any push returned an
ambiguous abort, a `Barrier` command is proposed through raft and awaited
(:365-377) *before* the `MVCCAbortTxnOp`/`MVCCUpdateIntentOp` batch is enqueued
(:379). The barrier guarantees the local replica has applied — and therefore
enqueued into `eventC` — any intent resolutions that raced the push. This is
the fix for issue #104309 (premature checkpoint before committed writes).

**Race window**: without the barrier, the `MVCCAbortTxnOp` could reach
`recompute` before the racing `MVCCCommitIntentOp`, advancing RTS past the
commit ts and emitting a checkpoint that skips a committed value.

**Claimable invariant**: an `MVCCAbortTxnOp` for txn X is consumed only after
all of X's commit-intent ops that were resolved before the push returned have
been consumed (queue order induced by Barrier-before-send).

### 8. Checkpoint over raft membership/topology changes

Apply path (replica_app_batch.go): MVCC history mutation →
`disconnectRangefeedSpanWithErr` (:279-283); AddSSTable →
`handleSSTableRaftMuLocked` (:289-291); LinkExternalSSTable/Excise → disconnect
(:297-305); merge → both sides `REASON_RANGE_MERGED` (:393-397); split →
`REASON_RANGE_SPLIT` (:341, shown at :337-341); replica removal →
`REASON_REPLICA_REMOVED` (store_remove_replica.go:178). Nil op log with
non-nil WriteBatch → `REASON_LOGICAL_OPS_MISSING`
(replica_rangefeed.go:721-729). Slow closed ts → nudge, then
`REASON_RANGEFEED_CLOSED` cancel (replica_rangefeed.go:909-951).

**Claimable invariant**: any raft-applied change that could invalidate the
checkpoint guarantee (ops without logical logs, history mutation, excise,
split/merge boundary) disconnects the affected registrations with an error
rather than emitting a checkpoint that might skip data. I.e. *the feed fails
loud, never stale*.

### 9. Registration vs processor stop

`stopInternal` sets `stopping` then `StopProcessor` (scheduled_processor.go:
316-321); `runRequest` may observe `stoppedC` closed and return zero value
(:614-644); `Register` fails fast on `stopping` (:358-360); the replica then
unsets the dead processor and creates a new one
(replica_rangefeed.go:483-510). `processEvents` drops remaining events once
stopping (:200-217).

**Claimable invariant**: a registration is either fully installed on a live
processor (and will be disconnected by its shutdown) or fails and the caller
retries on a fresh processor; no registration is orphaned on a stopped
processor without an error delivered.

## Candidate Claims

### Claim RF-1 (resolved-TS monotonicity and intent lower bound)

**Path:line**: resolved_timestamp.go:235-267 (`recompute`), :125-135
(`ForwardClosedTS`), :137-145 (`ConsumeLogicalOp`)

**Statement**: Over the sequential event stream, `resolvedTS` never regresses,
never exceeds `closedTS`, and never reaches `Oldest().timestamp` while a txn
with refCount > 0 tracks an intent below `closedTS`. Formally after each step:
`resolvedTS' ≥ resolvedTS ∧ resolvedTS' ≤ closedTS ∧ (intentQ ≠ ∅ →
resolvedTS' < Oldest().ts)`.

**Sizing estimate**: state = `{closedTS, resolvedTS} ∈ 0..W` + heap of ≤3 txns
with `ts ∈ 0..W`, `refCount ∈ 0..2`. With W=7: ≤ 8² × (3 txns × 8 × 2 + empty)
≈ 64 × 49³ ≈ 7.5M — too big; with W=3, 2 txns, refcount ∈{0,1}: ~16 × 9² ≈
1.3k core states × event alphabet ~10 → **exhaust feasible** at tiny params.
Larger W → **prove tier** (all three conjuncts are inductive given heap-min
correctness from RF-3 as a lemma).

**Abstraction notes**: single consumer goroutine → sequential model; Logical
always 0 in RTS (source truncates, :258-260); `Prev()` modeled as `ts-1` with
floor at 0.

---

### Claim RF-2 (checkpoint guarantee: no late arrival below an emitted checkpoint)

**Path:line**: resolved_timestamp.go:282-302 (`assertOpAboveRTS`),
scheduled_processor.go:703-746 (`consumeLogicalOps` publishes value *before*
recompute+checkpoint, :727-742)

**Statement**: if a checkpoint with `resolvedTS = c` is published to a
registration, then no value/delete-range event with `ts ≤ c` is published to
that registration afterwards. Equivalently the sequence emitted to each
registration respects: `∀ value event v, checkpoint c: c emitted after v ∧
v.ts ≤ c.rts → contradiction` (v must precede c).

**Sizing estimate**: needs the publish path: 1 processor, 2 registrations
(spans overlapping/disjoint), event alphabet {writeIntent, commitIntent,
writeValue, closedTS} with ts ∈ 0..3. Core states ≈ RF-1 state × per-reg
last-emitted-event tag (~4²) → ~20k-100k — **exhaust feasible** at tiny
params; **prove tier** with the checkpoint monotonicity lemma from RF-1.

**Abstraction notes**: model `publish` to a registration as an append-only
per-reg log; span overlap as a boolean; filtering (omitInRangefeeds/omitRemote)
as nondeterministic drop *before* append (safe: filtered events are dropped for
both value and checkpoint... note checkpoints are *not* filtered — registry.go
:398-404 — model that asymmetry).

---

### Claim RF-3 (intent queue heap & refcount integrity)

**Path:line**: resolved_timestamp.go:475-532 (`updateTxn`), :534-547 (`Del`),
:363-371 (`Less` tie-break by txnID), :107-116 (`Init` →
`AllowNegRefCount(false)` + `assertOnlyPositiveRefCounts`)

**Statement**: (a) heap invariant: parent.(ts,txnID) ≤ child.(ts,txnID) after
every op; (b) `Oldest()` = min over `txns` map; (c) refCount=0 ⟺ txn absent
from both map and heap; (d) post-init, refCount > 0 for all tracked txns
(negative entries are pre-init-only artifacts); (e) `|delta| ≤ 1` per op
(panic otherwise, :501-506).

**Sizing estimate**: 3 txnIDs (totally ordered), ts ∈ 0..3, refcount ∈
-1..2 (need -1 to model pre-init negative counts), heap size ≤ 3.
State ≈ (3 × 4 × 4 + absent)³ ≈ 49³ ≈ 117k with `init ∈ {0,1}` → ~234k —
**exhaust feasible** (borderline; trim ts to 0..2 → ~50k). Op alphabet:
IncRef/DecrRef/UpdateTS/Del per txn × Init.

**Abstraction notes**: model the heap as a sorted set + explicit heap-array
permutation if we want (a) checked structurally; (b)-(e) hold for the set
abstraction alone, so prefer set + "Oldest = min" and treat container/heap as
correct (it's a stdlib-style package, named omission).

---

### Claim RF-4 (init gating: no RTS advance before backfill completes)

**Path:line**: task.go:58-90 (`initResolvedTSScan` feeds `MVCCWriteIntentOp`s
through the same `sendEvent`), resolved_timestamp.go:107-116 (`Init`),
:204-230 (AbortTxn ignored pre-init), scheduled_processor.go:766-770
(`initResolvedTS` event)

**Statement**: (a) `recompute` never advances RTS before the init event is
consumed (resolved_timestamp.go:236-238); (b) every intent existing at
processor start is either consumed as a backfill `MVCCWriteIntentOp` before
the init event (FIFO of `eventC` + scan-then-signal order in task.go:72-90),
or was consumed as a live op; (c) pre-init negative refcounts are balanced
exactly by backfill increments so that `assertOnlyPositiveRefCounts` passes at
init.

**Sizing estimate**: 1 scanner proc + 1 raft-apply proc + 1 consumer; 2
txns, ts ∈ 0..2, refcount ∈ -1..1. ~2 procs × small channel (cap 2-3) ×
RF-3 state (~10k) → **exhaust feasible** at channel cap 2.

**Abstraction notes**: `raftMu` ordering between snapshot creation and first
live op is an axiom (replica_rangefeed.go:549 asserts held in the iterator constructor); the scan
itself is an oracle producing a set of intents that is exactly the set present
under raftMu at start.

---

### Claim RF-5 (catch-up boundary: no gap, no dup, checkpoint-first)

**Path:line**: replica_rangefeed.go:377-412 (registration + snapshot under
`raftMu`), scheduled_processor.go:339 (`syncEventC` flush), :374
(registration-time checkpoint published first), :386-398 (output loop start),
catchup_scan.go:157-177 (scan emits `(startTS, ∞)` from snapshot),
unbuffered_registration.go:268-361 (two-phase drain then `catchUpBuf=nil` at
:354), buffered_registration.go:307-323 (scan before output loop)

**Statement**: for each registration: (a) every committed write with
`startTS < ts` is delivered exactly once — either by the scan or as a live
event, never both, never neither (note: live events with `ts ≤ catchUpTimestamp`
are suppressed by `shouldPublishLogicalOp`, registry.go:160-178; scan emits
only `ts > startTS`); (b) all scan events precede all live events on the
stream; (c) the first post-scan event the client can synchronize on is a
checkpoint.

**Sizing estimate**: 1 key × 2 versions (ts ∈ {1,2}), startTS ∈ {0,1}, 1
writer proc interleaved with {register, scan step, publish, drain step},
catchUpBuf cap 2. Product ≈ 2^6 × ~6 proc-PCs → **exhaust feasible** (<50k).

**Abstraction notes**: the MVCC snapshot is an oracle returning the set of
versions ≤ snapshot ts; `syncEventC` models as an atomic "flush point" that
orders registration after all prior events; the replica-side `raftMu`
critical section (create snapshot + Register) models as one atomic step.

---

### Claim RF-6 (overflow ⇒ loud error after in-order drain)

**Path:line**: buffered_registration.go:144-152 (`overflowed=true` on full
buf), :202-247 (outputLoop drains then `newErrBufferCapacityExceeded` at
:243), unbuffered_registration.go:154 (`catchUpOverflowed`), :340-356 (drain
completes before error returned), buffered_sender.go:227-263 (active →
overflowing → errored; error always admitted, always last)

**Statement**: (a) once `overflowed` is set, no further live event is appended
(dropped, not reordered); (b) the registration's output is: some prefix of the
intended event sequence (in order), then exactly one error, then nothing;
(c) in the BufferedSender state machine, `errored` is absorbing and the error
event is the final event admitted for that stream.

**Sizing estimate**: buf cap 2, 1 publisher + 1 drainer, event count ≤ 4,
flags {overflowed, disconnected}. States ≈ 3²(buf content tags) × 4 × 4 ×
PCs ≈ few hundred — **exhaust feasible**, this is a small protocol.

**Abstraction notes**: model Go channel as bounded FIFO; `mu` as atomic
check-and-set on the flag; ignore the `blockWhenFull` test path
(buffered_registration.go:131-143).

---

### Claim RF-7 (budget token conservation)

**Path:line**: budget.go:154-176 (`TryGet` limit check :163-167), :178-203
(`WaitAndGet`), :206-221 (`returnAllocation` + replenish signal), :224-235
(`Close`), :248-264 (`Use`/`Release`, use-after-free fatal :252-254),
scheduled_processor.go:462-518 (acquire-on-enqueue, deferred release :513-517)

**Statement**: (a) `Σ sizes of live tokens + budget.free = limit` (bytes are
neither created nor destroyed); (b) every token reaches refcount 0 exactly
once and is returned exactly once (no leak, no double-free); (c) `Use` never
observes refcount 0; (d) after `Close`, acquisitions fail with
`budgetClosedError` and pending `WaitAndGet` calls return (via `stopC`,
:193-196).

**Sizing estimate**: limit = 3 units, ≤2 tokens in flight of size 1-2,
refcount ≤ 3 (processor + 2 registrations), closed ∈ {0,1}. States ≈ (4
refcount × 3 held-or-free)² × 2 × budget-used ∈ 0..3 ≈ ~2.3k — **exhaust
feasible** comfortably.

**Abstraction notes**: collapse `replenishC` signaling to a wakeup oracle
(liveness only; safety doesn't depend on it — waiters re-check `TryGet`);
`mon.BoundAccount` Grow/Shrink modeled as exact arithmetic.

---

### Claim RF-8 (scheduler: per-id mutual exclusion, no lost wakeup, Stopped terminal)

**Path:line**: scheduler.go:402-421 (`enqueueLocked` coalescing + Stopped
rejection :410-412), :463-548 (`processEvents` worker loop; status snapshot
:478-481; reschedule :537-547), :550-571 (`stop` synchronous drain)

**Statement**: (a) callbacks for a given id never execute concurrently; (b) any
bit enqueued while not `Stopped` is eventually delivered to some callback
(coalescing may merge bits but never drops a not-yet-delivered bit); (c) after
`Stopped` is enqueued, no other bit is delivered without `Stopped`, and after
the `Stopped` callback, no callback runs for that id; (d) ids with empty
status are removed from the queue (:541-542).

**Sizing estimate**: 1 shard, 2 workers, 2 ids, 3 event bits (Event, Request,
Stopped). Status bitmask ∈ 0..2⁴, queue ≤ 2. States ≈ (16 × 3)² × worker PCs
≈ ~5k — **exhaust feasible**.

**Abstraction notes**: `sync.Cond` wait/signal modeled as scheduler
nondeterminism with the queue contents as ground truth; latency histogram
sampling (`maybeEnqueueStartTime`) omitted; bulk enqueue `enqueueN` is a
repeated `enqueueLocked` (chunk unlock/relock at :441-444 is atomicity-neutral).

---

### Claim RF-9 (txn-push barrier ordering)

**Path:line**: task.go:257-383 (`pushOldTxns`), :365-377 (Barrier gate on
`anyAmbiguousAbort`), :379 (`sendEvent(ops)` after barrier),
replica_rangefeed.go:198-247 (`Barrier` impl: raft propose + wait local
apply)

**Statement**: if the processor consumes `MVCCAbortTxnOp(X)` that originated
from a push attempt, then every `MVCCCommitIntentOp(X, ·)` whose resolution
was applied to the state machine before the push's barrier was applied is
consumed strictly earlier. Combined with RF-1: no checkpoint skips a committed
intent value (the #104309 property).

**Sizing estimate**: 1 pusher proc, 1 apply proc, 1 consumer, shared FIFO cap
3, 1 txn with state {pending, committed-unresolved, resolved, aborted}.
Interleavings ≈ 4! × channel contents ~ small — **exhaust feasible** (<20k).
The Barrier models as a synchronous rendezvous that flushes apply→channel.

**Abstraction notes**: `PushTxns` result (ambiguous or not) is an oracle;
`PushTxnsBarrierEnabled=false` degradation is a named omission (documented
escape hatch, processor.go:45-54); mixed-version <24.1 fallback omitted.

---

### Claim RF-10 (disconnect idempotence & unregister-after-disconnect)

**Path:line**: buffered_registration.go:171-188 (`Disconnect` guarded by
`mu.disconnected`), unbuffered_registration.go:165-185 + :187-191
(`Unregister` asserts `IsDisconnected`), scheduled_processor.go:666-675
(`unregisterClientAsync`), :176-198 (sweep + auto-stop when empty at :190-192),
stream_manager.go:119-133 (`OnError` asserts disconnected), :148-169
(`AddStream` race with in-flight error)

**Statement**: (a) `Disconnect` delivers an error to the stream at most once
and `SendError` is called exactly once per registration; (b) `Unregister` is
called only when `IsDisconnected()` (enforced by assertion); (c) a
registration removed from the interval tree is never published to again —
`forOverlappingRegs` collects-then-removes under the processor goroutine
(registry.go:443-462), so remove and publish don't interleave; (d) when the
last registration is swept, the processor stops itself (:184-188).

**Sizing estimate**: 2 registrations, 1 processor, {publish, disconnect,
unregister, sweep} alphabet, flags per reg {disconnected, shouldUnreg,
inTree}. States ≈ 8² × PCs ≈ few hundred — **exhaust feasible**.

**Abstraction notes**: `catchUpSnap` close ownership (disconnect vs output
loop) folds into the disconnected flag — model as "resource closed at most
once" sub-claim.

---

## Abstraction Notes

### What is modeled away (and why)

1. **Closed timestamp mechanism**: the CT is an oracle input (separate
   `docs/recon/closedts.md` recon). Rangefeed consumes `RaftClosedTimestamp`
   from apply state (replica_app_batch.go:681-683) and the store updater loop
   (store.go:2690-2720).

2. **`container/heap` internals**: stdlib-style package; we model the intent
   queue as an ordered set and check heap-level properties via RF-3's set
   formulation.

3. **MVCCIncrementalIterator / Pebble**: iterator recreation
   (catchup_scan.go:262-296), `NextIgnoringTime` semantics, range-key stacks —
   the scan is an oracle emitting a chronologically-ordered, deduplicated
   event stream over `(startTS, snapshotTS]`. The reorder buffer
   (catchup_scan.go:165-190) is single-threaded.

4. **gRPC / MuxRangeFeed framing** (`stream.go`, node pkg): stream send is a
   blocking sink with error return; flow control is client-side.

5. **Filter / NeedPrevVal** (filter.go): a perf optimization deciding which
   ops need value reads; correctness-neutral because filtered-out ops are
   still consumed by the RTS tracker (replica_rangefeed.go:764-770 comment).

6. **The retired non-scheduled processor**: `RangeFeedUseScheduler` is
   `settings.Retired` (replica_rangefeed.go:92-101); `ScheduledProcessor` is
   the only implementation (processor.go:236-241).

7. **`PushTxnsBarrierEnabled=false` / pre-24.1 mixed version**: documented
   checkpoint-guarantee escape hatches (processor.go:45-54, task.go:355-364);
   model assumes barrier enabled.

8. **Admission pacing, lag observer, nudges** (`replica_rangefeed_lag_observer.go`,
   catchup pacer): liveness/perf only; the cancel path they trigger is just
   another disconnect reason covered by RF-10.

9. **`eventSyncPool`/`sharedEventSyncPool`/budget allocation pools**: memory
   reuse is invisible to the model (zeroing on put/get is asserted by usage).

10. **`TxnPushNotifier` ticker** (txn_push_notifier.go): models as
    nondeterministic `PushTxnQueued` events; `txnPushActive` ensures ≤1 push
    in flight (scheduled_processor.go:221-250).

### Modeling approach for exhaust vs prove

- **Exhaust tier** (all at tiny params as sized above): RF-3, RF-4, RF-5,
  RF-6, RF-7, RF-8, RF-9, RF-10. Each is a self-contained protocol with
  boolean/small-int state.
- **Prove tier** (or exhaust at very small ts domain): RF-1, RF-2 — the
  timestamp-domain claims. Lemma ladder: RF-3 (heap-min correctness) → RF-1
  (RTS monotonicity + intent bound) → RF-2 (checkpoint guarantee), with RF-9
  as the cross-proc ordering lemma feeding RF-2.

### First port model recommendation

Start with **RF-1 + RF-3 combined** (the resolved timestamp state machine,
pure sequential code — no channel modeling needed) at W=3, 2 txns:
- **Params**: `maxTS, maxTxns, maxRefCount`
- **State**: `closedTS, resolvedTS, init ∈ {0,1}, txns: map[id]→{ts,refCount,present}`
- **Procs/steps**: `forwardClosedTS(t)`, `writeIntent(id,t)`,
  `commitIntent(id,t)`, `abortIntent(id)`, `abortTxn(id)`, `updateTS(id,t)`,
  `init()`
- **Invariant ladder**: (1) `resolvedTS ≤ closedTS`; (2) `init → ∀txn:
  refCount > 0`; (3) `present ⟺ refCount ≠ 0`; (4) `init ∧ nonempty →
  resolvedTS < min ts`; (5) `resolvedTS` non-decreasing.
Then **RF-5 + RF-2** (registration boundary + per-registration emission
sequence) as the second model, since that is the client-visible guarantee
changefeeds depend on.

RECON-COMPLETE
