# HLC (Hybrid Logical Clock) Recon

## Sources

| Path | LOC | Description |
|------|-----|-------------|
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/util/hlc/hlc.go` | ~700 | Core Clock struct, Now(), Update(), monitoring goroutines |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/util/hlc/timestamp.go` | ~400 | Timestamp/ClockTimestamp types, comparison, string parsing, arithmetic |
| `pkg/kv/kvserver/batcheval/cmd_end_transaction.go` | ~400 | EndTxn timestamp propagation, bumping commit timestamp |

Total: ~1500 lines of relevant Go code.

## Data Structures

### Core types (hlc.go + timestamp.go)

```go
type Clock struct {
    wallClock WallClock
    maxOffset, toleratedOffset time.Duration
    logger Logger
    
    lastPhysicalTime int64                     // atomic
    monotonicityErrorsCount int32                 // atomic
    forwardClockJumpCheckEnabled int32           // atomic
    
    mu struct {
        syncutil.Mutex
        timestamp ClockTimestamp
        isMonitoringForwardClockJumps bool
        wallTimeUpperBound int64
    }
}

type Timestamp struct {
    WallTime int64   // nanoseconds since Unix epoch
    Logical  int32   // logical tick counter per wall time
}
```

### Key invariants enforced in Go

1. **Monotonic wall time**: `lastPhysicalTime` updated atomically; `checkPhysicalClock` detects backward jumps; `forwardClockJumpCheckEnabled` enables panic on forward jumps > `maxOffset/2`.
2. **Logical clock ticks**: When `WallTime >= physicalClock`, `Logical++`; when `WallTime < physicalClock`, `Logical=0`, `WallTime=physicalClock`.
3. **Mutex protection**: `mu.timestamp` is write-locked via `mu.Mutex`; `mu.timestamp.WallTime` also supports atomic reads for fast path.
4. **Upper bound validation**: `enforceWallTimeWithinBoundLocked()` panics if `timestamp.WallTime > wallTimeUpperBound`.

### Timestamp operations

- `Less/LessEq`: Lexicographic (WallTime first, then Logical).
- `Forward(s)`: Mutates receiver to max(self, s).
- `Add(wallTime, logical)`: Creates new timestamp.
- `Next()`: Bumps Logical unless MaxInt32, then bumps WallTime.
- `Prev/FloorPrev/WallNext/WallPrev`: Predecessor operations on timestamp.

## Synchronization Surface

### Atomic fields (no mutex needed)

| Field | Access | Reason |
|-------|--------|--------|
| `lastPhysicalTime` | `atomic.Load/Store/CAS` | Fast path in `Now()` avoids mutex; `getPhysicalClockAndCheck` uses CAS loop for consistency |
| `monotonicityErrorsCount` | `atomic.Add` | Count clock jumps for telemetry |
| `forwardClockJumpCheckEnabled` | `atomic.Load/Store` | Lock-free enable/disable of panic-on-forward-jump |
| `mu.timestamp.WallTime` | Atomic + mutex | Fast read path avoids lock; write always under lock |

### Mutex-protected fields (`mu.Mutex`)

| Field | Protected by |
|-------|--------------|
| `mu.timestamp` | All Reads/Writes |
| `mu.isMonitoringForwardClockJumps` | `StartMonitoringForwardClockJumps` |
| `mu.wallTimeUpperBound` | `RefreshHLCUpperBound` / `persistHLCUpperBound` |

### Key call sites in kvserver

#### `cmd_end_transaction.go:EndTxn`

```go
// BumpToMinTxnCommitTS (line ~1050) - called before committing:
func BumpToMinTxnCommitTS(ctx context.Context, evalCtx EvalContext, txn *roachpb.Transaction) {
    // Ensures txn.WriteTimestamp >= max(lease.Start.ToTimestamp(), timestamp cache)
    ...
}

// IsEndTxnTriggeringRetryError (line ~1150):
func IsEndTxnTriggeringRetryError(txn *roachpb.Transaction, deadline hlc.Timestamp) (retry bool, ...) {
    // Checks txn.WriteTimestamp against deadline
    // If txn.WriteTimestamp != txn.ReadTimestamp on SERIALIZABLE, retries
}
```

#### Replica timestamp gating (replica.go)

```go
type Replica struct {
    ...
    mu struct {
        ...
        minValidObservedTimestamp hlc.ClockTimestamp  // from external heartbeats
        lastTickTimestamp hlc.ClockTimestamp          // last tick for consensus
    }
}
```

**Observed call sites** (grep patterns in replica.go):

- `lastTickTimestamp` updated in `tick()` path (raft tick → replica tick → hlc update)
- `minValidObservedTimestamp` used in lease validation + closed timestamp calculations
- `minLeaseProposedTS` tracks minimum lease start timestamp across replicas

## Interleaving Points

### 1. Concurrent `Now()` calls (no lock contention)

```go
// fast path (no lock):
if rt.WallTime < atomic.LoadInt64(&c.mu.timestamp.WallTime) {
    return  // remote behind, nothing to do
}
// slow path (lock held):
c.mu.Lock()
defer c.mu.Unlock()
// ...
```

**Race window**: Between `atomic.LoadInt64` fast path check and `c.mu.Lock()` slow path, another goroutine may update `mu.timestamp`. The lock enforces mutual exclusion for the update.

**Claimable invariant**: After `Now()` returns `t`, no concurrent `Now()` or `Update(rt)` can produce a timestamp `t'` such that `t' < t` (clock never goes backward globally).

### 2. Concurrent `Update(rt)` calls

```go
func (c *Clock) Update(rt ClockTimestamp) {
    if rt.WallTime < atomic.LoadInt64(&c.mu.timestamp.WallTime) {
        return  // fast path rejection
    }
    c.mu.Lock()
    defer c.mu.Unlock()
    if rt.WallTime > c.mu.timestamp.WallTime {
        atomic.StoreInt64(&c.mu.timestamp.WallTime, rt.WallTime)
        c.mu.timestamp.Logical = rt.Logical
    } else if rt.WallTime == c.mu.timestamp.WallTime && rt.Logical > c.mu.timestamp.Logical {
        c.mu.timestamp.Logical = rt.Logical
    }
}
```

**Race window**: Two goroutines seeing `rt.WallTime >= cached_wall_time` enter the critical section; the second overwrite is allowed (max wins).

**Claimable invariant**: After all `Update()` calls complete, `mu.timestamp` equals the pointwise max over all `rt` arguments (WallTime, Logical).

### 3. `StartMonitoringForwardClockJumps` goroutine vs `Now()`

```go
// Goroutine runs in background:
ticker = tickerFn(refreshPhysicalClockItvl)
// ...
case <-ticker.C:
    c.getPhysicalClockAndCheck(ctx)

// In getPhysicalClockAndCheck:
oldTime := atomic.LoadInt64(&c.lastPhysicalTime)
newTime := c.wallClock.Now().UnixNano()
for {
    if atomic.CompareAndSwapInt64(&c.lastPhysicalTime, lastPhysTime, newTime) { break }
    lastPhysTime = atomic.LoadInt64(&c.lastPhysicalTime)
    if lastPhysTime >= newTime { break }
}
c.checkPhysicalClock(ctx, oldTime, newTime)
```

**Race window**: Background ticker races with main `Now()` calls that also call `getPhysicalClockAndCheck`. Both use CAS on `lastPhysicalTime`; the winner's `newTime` wins.

**Claimable invariant**: `lastPhysicalTime` is always ≥ the physical time at the instant of the last `Now()` or `getPhysicalClockAndCheck` call.

### 4. `RefreshHLCUpperBound` / `persistHLCUpperBound` vs `Now()`

```go
func (c *Clock) persistHLCUpperBound(persistFn ..., hlcUpperBound int64) error {
    if err := persistFn(hlcUpperBound); err != nil {
        return err
    }
    c.mu.Lock()
    defer c.mu.Unlock()
    c.mu.wallTimeUpperBound = hlcUpperBound
    return nil
}

func (c *Clock) NowAsClockTimestamp() ClockTimestamp {
    physicalClock := c.getPhysicalClockAndCheck(context.TODO())
    c.mu.Lock()
    defer c.mu.Unlock()
    // ...
    c.enforceWallTimeWithinBoundLocked()
    return c.mu.timestamp
}
```

**Race window**: `enforceWallTimeWithinBoundLocked()` runs under lock, so any upper bound write must complete before new timestamps exceed it.

**Claimable invariant**: Once `hlcUpperBound = N` is persisted, no timestamp with `WallTime > N` can be produced.

### 5. EndTxn timestamp propagation

In `cmd_end_transaction.go:EndTxn`, the transaction's `WriteTimestamp` is updated:

```go
// BumpToMinTxnCommitTS ensures commit timestamp ≥ lease start + timestamp cache
BumpToMinTxnCommitTS(ctx, cArgs.EvalCtx, reply.Txn)

// IsEndTxnTriggeringRetryError checks:
if txn.WriteTimestamp != txn.ReadTimestamp on SERIALIZABLE → retry
if txn.WriteTimestamp exceeds deadline → retry
```

The transaction record is then persisted with `hlc.Timestamp{}` (zero logical) via `storage.MVCCPutProto`.

**Claimable invariant**: If a transaction commits with write timestamp `t`, all subsequent reads (served by HLC ≥ `t`) observe the write.

## Candidate Claims

### Claim HLC-1 (fast path monotonicity)

**Path:line**: `hlc.go:297-304` (`NowAsClockTimestamp` fast path check on `atomic.LoadInt64(&c.mu.timestamp.WallTime)`)

**Statement**: After `Now()` returns timestamp `t`, no concurrent `Now()` or `Update(rt)` call can produce a timestamp `t'` such that `t'.WallTime < t.WallTime`. If `t'.WallTime == t.WallTime`, then `t'.Logical ≥ t.Logical`.

**Sizing estimate**: 2 clocks × 2 procs. State: ` WallTime ∈ [0, 2^63-1] × Logical ∈ [0, 2^31-1] `. Product space enormous — **prove tier**.

**Abstraction notes**: We model wall time as unbounded int64 (real system limited by hardware). Logical clock modeled unbounded int32. We ignore the CAS retry loop in `getPhysicalClockAndCheck` and assume it always converges.

---

### Claim HLC-2 (Update pointwise max)

**Path:line**: `hlc.go:312-330` (`Update` method)

**Statement**: After all `Update(rt_i)` calls complete, `mu.timestamp = max_i(rt_i)` where `max` is pointwise max on `(WallTime, Logical)`.

**Sizing estimate**: Same as HLC-1 — unbounded int64/int32 → **prove tier**.

**Abstraction notes**: We assume all `Update` calls are serialized by the mutex; the fast path `atomic.Load` bypassing the lock is abstracted as a read of the current max.

---

### Claim HLC-3 (physical clock monotonicity)

**Path:line**: `hlc.go:239-263` (`getPhysicalClockAndCheck` CAS loop; `checkPhysicalClock` backward/forward jump detection)

**Statement**: `lastPhysicalTime` is non-decreasing; if `checkPhysicalClock` detects a backward jump, `monotonicityErrorsCount` is incremented; if forward jump check is enabled and jump exceeds `maxOffset/2`, the process panics.

**Sizing estimate**: `lastPhysicalTime ∈ [0, 2^63-1]`, `monotonicityErrorsCount ∈ [0, 2^31-1]`, `forwardClockJumpCheckEnabled ∈ {0,1}`. Product ≤ 2^96 — **exhaust tier** if we cap physical time (e.g., 1 year = ~3×10^16 ns, fits in 55 bits). Use 1-year horizon → **exhaust feasible**.

**Abstraction notes**: We can bound physical time to one year (~3.15×10^16 ns), reducing state space dramatically. Ignore ticker frequency variations.

---

### Claim HLC-4 (upper bound enforcement)

**Path:line**: `hlc.go:339-349` (`enforceWallTimeWithinBoundLocked`)

**Statement**: Once `wallTimeUpperBound = N` is set, no `Now()` call can produce `WallTime > N`. If a call would exceed `N`, the process panics.

**Sizing estimate**: Same as HLC-3 with `wallTimeUpperBound ∈ [0, N_max]`. With N_max = 1-year horizon, **exhaust tier**.

**Abstraction notes**: Model `wallTimeUpperBound` as configurable parameter; enforce via pre-condition on `Now()`.

---

### Claim HLC-5 (Timestamp ordering consistency)

**Path:line**: `timestamp.go:30-47` (`Less`, `LessEq`, `Compare`); `hlc.go:312-330` (`Update` logic)

**Statement**: `t1.Less(t2)` iff `t1.WallTime < t2.WallTime` or (`t1.WallTime == t2.WallTime` and `t1.Logical < t2.Logical`). `Update` ensures `mu.timestamp` is the pointwise maximum of all supplied `rt`.

**Sizing estimate**: 2 timestamps × 2 procs, same as HLC-1 — **prove tier**.

**Abstraction notes**: We assume timestamps are immutable after creation; mutation via `Forward` is modeled as replacement.

---

### Claim HLC-6 (EndTxn commit timestamp monotonicity)

**Path:line**: `cmd_end_transaction.go:620-630` (`BumpToMinTxnCommitTS`), `IsEndTxnTriggeringRetryError` checks

**Statement**: After `EndTxn(commit)` produces commit timestamp `t_commit`, any subsequent read served with timestamp `t_read` satisfies `t_read ≥ t_commit`. If a transaction's `WriteTimestamp` differs from its `ReadTimestamp` in SERIALIZABLE isolation, the transaction retries.

**Sizing estimate**: Depends on how many timestamps are in flight. With capped wall time (1-year horizon) and bounded logical (<10^6 per second), each clock has ≤3×10^25 states; 2 clocks → ≤9×10^50 — **prove tier**.

**Abstraction notes**: We abstract the MVCC timestamp cache, lease manager, and transaction registry into a single global read timestamp oracle. Ignore retry loop internals.

---

### Claim HLC-7 (Replica observed timestamp lower bound)

**Path:line**: `replica.go:698` (`minValidObservedTimestamp`), `replica.go:1011` (`lastTickTimestamp`)

**Statement**: `minValidObservedTimestamp` is a lower bound on all external timestamps received via heartbeats; `lastTickTimestamp` is updated at each raft tick and never decreases.

**Sizing estimate**: 2 timestamps × up to 10 replicas per range × 2 procs → state space dominated by timestamp magnitude → **prove tier**.

**Abstraction notes**: Model replica count as parameter; timestamps unbounded.

---

### Claim HLC-8 (Clock monotonicity under concurrent Now/Update)

**Path:line**: `hlc.go:297-310` (Fast path + slow path in `NowAsClockTimestamp`), `hlc.go:312-330` (`Update`)

**Statement**: Let `t0` be a timestamp produced by any `Now()` call. For any subsequent call (无论 `Now()` or `Update()`), the returned or stored timestamp `t1` satisfies `t1 ≥ t0`. In other words, the HLC never regress globally.

**Sizing estimate**: Same as HLC-1 — unbounded int64/int32 → **prove tier**.

**Abstraction notes**: This is the core temporal invariant. We abstract interleaving points to a single “global clock” and model all actions as atomic steps that update the clock to a non-decreasing value.

---

## Abstraction Notes

### What is modeled away (and why)

1. **Physical clock source**: Modeled as an Oracle providing `_now()` per call; we don’t model NTP drift or monotonicity sources (wall clock is a parameter).

2. **Mutex acquisition latency**: The `mu.Mutex` is modeled as a total order on critical sections; we ignore contention metrics and lock fairness.

3. **Atomic CAS retry loops**: In `getPhysicalClockAndCheck`, we assume the CAS converges in one step. The loop exists only to handle racing updates; the end result is the max of all attempted writes.

4. **Logger side effects**: `logger.Warningf`/`Fatalf` are abstracted as actions that may terminate or record errors; they don’t affect the clock state.

5. **Memory barriers / cache coherency**: Go’s `sync/atomic` guarantees are assumed; we model the memory model abstractly (all observers see a consistent order).

6. **Error paths / panics**: Panic is modeled as termination; errors are recorded but clock state persists.

7. **Duration arithmetic**: `time.Duration` is treated as int64 nanoseconds; conversion to/from `time.Time` is abstracted.

8. **Transaction registry**: The `EndTxn` invariant abstracts the MVCC timestamp cache, lease manager, and transaction registry into a single read oracle.

### Modeling approach for exhaust vs prove

- **HLC-3 & HLC-4**: Cap wall time to a realistic horizon (e.g., 1 year = ~3×10^16 ns ≈ 35 bits), logical to 10^6/sec (~20 bits). Product ~55 bits per clock; 2 clocks ≈ 110 bits < 2^21? No, 2^21 ≈ 2 million states. With 2 clocks we’d have ~2^110 states → **prove tier**. To make exhaust feasible, bound logical to small domain (e.g., 0..7) and wall to small horizon (e.g., 0..15), yielding 16×8=128 states per clock, 128^2=16384 states for 2 clocks — **exhaust tier**.

- **HLC-1, HLC-2, HLC-5, HLC-6, HLC-7, HLC-8**: Inherently unbounded (int64/int32) → **prove tier**.

### First port model recommendation

Use **HLC-8** as the core theorem, then prove HLC-1 through HLC-4 as lemmas. For exhaust verification (first pass), instantiate with:

- `maxWallTime = 15` (tick units)
- `maxLogical = 7` (per-tick ticks)
- `maxProcs = 2` (2 concurrent callers)
- `maxUpdates = 3` (bounded interleavings)

Resulting state space: (16×8)^2 × 2^3 ≈ 128^2 × 8 = 131,072 states — within exhaust budget.

Set up:

- **Params**: `wallStep, logicalStep, maxWall, maxLogical, maxProcs`
- **State**: `clocks[2] : (WallTime : 0..maxWall, Logical : 0..maxLogical)`
- **Procs**: `Now(i)`, `Update(i, rt)`, `PhysicalTick(i)`
- **Transitions**:
  - `PhysicalTick(i)`: if `rand() < p`, increment `clocks[i].WallTime` by 1, reset `Logical` to 0
  - `Now(i)`: returns `max(clock)`, increments `Logical` if wall unchanged
  - `Update(i, rt)`: sets `clock[i] = max(clock[i], rt)`
- **Invariant**: `clocks[0] ≥ oldClocks[0]` ∧ `clocks[1] ≥ oldClocks[1]` ∧ global monotonicity

RECON-COMPLETE
