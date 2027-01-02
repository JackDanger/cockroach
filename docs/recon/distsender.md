# DistSender Transport + Circuit Breakers Recon

**status:** recon-complete · **target:** distsender-transport-circuit-breakers · **sources:** `/home/jdanger/termag/projects/cockroachdb/crdb` @ pinned `11147ab57483aac4cbd8bf18193ff0492f409db6` (verified: `refs/remotes/origin/master` in `crdb/.git/packed-refs`; working tree content-identical for all paths below — note the task-specified hash `11147ab57483aac4bd8bf18193ff0492f409db6` drops one `c` and does not resolve).

**scope correction vs task text:** there is no `pkg/kv/kvserver/dist_sender*.go` and no `pkg/kv/kvserver/circuit/` at this pin. The DistSender lives in `pkg/kv/kvclient/kvcoord/`, the generic breaker library in `pkg/util/circuit/`, and the kvserver-side replica breaker is `pkg/kv/kvserver/replica_circuit_breaker.go`. Those are the paths recon'd below.

## Sources

| Path | LOC | Description |
|------|-----|-------------|
| `crdb/pkg/kv/kvclient/kvcoord/dist_sender.go` | 3474 | DistSender.Send → sendPartialBatch retry loop → sendToReplicas per-range replica loop; NLHE/RNFE/RUE handling; transport driving |
| `crdb/pkg/kv/kvclient/kvcoord/dist_sender_circuit_breaker.go` | 1128 | Per-replica client-side breakers: Track/done, error/stall classification, probe loop, request cancellation, GC |
| `crdb/pkg/util/circuit/circuitbreaker.go` | 351 | Generic Breaker: Signal/Report/Reset/Probe, errAndCh stable-view contract, probe dedup |
| `crdb/pkg/util/circuit/options.go`, `event_handler.go` | 148 | Options (AsyncProbe contract: at most one active probe), EventHandler hooks |
| `crdb/pkg/kv/kvserver/replica_circuit_breaker.go` | 298 | Server-side per-replica breaker: slow-proposal trip, ProbeRequest probe, latch poisoning, RUE construction |
| `crdb/pkg/kv/kvserver/replica_send.go` | ~1100 (relevant ~150) | Request pipeline; poison-policy selection; PoisonedError→RUE conversion (l. 460-535) |
| `crdb/pkg/kv/kvserver/replica_write.go` / `replica_read.go` | relevant ~60 | Breaker check ordering vs lease check (NLHE precedence) |
| `crdb/pkg/kv/kvserver/replica_range_lease.go` | relevant ~250 | `redirectOnOrAcquireLease`: NLHE-with-lease vs NLHE-empty-lease; lease-acquisition wait vs breaker signal (l. 1360-1569) |
| `crdb/pkg/kv/kvserver/replica_raft.go` | relevant ~120 | `refreshProposalsLocked` slow-proposal detection → `TripAsync` (l. 1616-1710); `poisonInflightLatches` (l. 1739) |
| `crdb/pkg/kv/kvclient/kvcoord/transport.go` | relevant ~120 | Transport: NextReplica/SkipReplica/MoveToFront/Reset/SendNext/IsExhausted (l. 176-330) |
| `crdb/pkg/kv/kvserver/store_send.go` | relevant ~40 | RaftGroupDeletedError → RangeNotFoundError conversion (l. 349) |

Total: ~2500 lines of relevant Go code.

## Data Structures

### Generic breaker (`circuitbreaker.go:32-52`)

```go
type Breaker struct {
    mu struct {
        syncutil.RWMutex
        *Options          // replaced wholesale by Reconfigure
        errAndCh *errAndCh // {ch chan struct{}, err error}; err written ONCE, then ch closed
        probing  bool
    }
}
// errAndCh INVARIANT (circuitbreaker.go:306-316): err can only be written once,
// immediately before closing ch; readable only after ch closed. A handed-out
// errAndCh is a stable view: Signal() is allocation-free and the caller always
// gets the error that closed "their" channel.
```

State machine per breaker: `(tripped := errAndCh.err != nil, probing)` with transitions `Report(err)` (untripped→tripped, close ch; tripped→tripped, swap errAndCh wholesale and close new ch), `Reset()` (tripped→untripped only if err != nil, swap errAndCh), `maybeTriggerProbe(force)` (probing: false→true, spawn AsyncProbe; guarded by `!probing && (force || tripped)`).

### DistSender per-replica breaker (`dist_sender_circuit_breaker.go:432-478`)

```go
type ReplicaCircuitBreaker struct {
    breaker      *circuit.Breaker
    inflightReqs atomic.Int32          // paired Add(+1) in Track / Add(-1) in done; Fatalf if < 0
    lastRequest  crtime.AtomicMono     // GC input
    errorSince   crtime.AtomicMono     // first error of current streak; 0 = no streak
    stallSince   crtime.AtomicMono     // set when inflight 0→1; bumped on ANY response; NOT cleared at 0
    closedC      chan struct{}         // closed exactly once by gcLoop after atomic LoadAndDelete
    mu.cancelFns [2]map[*kvpb.BatchRequest]context.CancelCauseFunc // [cbCancelImmediately, cbCancelAfterGracePeriod]
}
```

Request classification (`cbRequestCancellationPolicyFromBatch`, l. 159-172): `ba.IsWrite() || withCommit` → cancel-after-grace-period; else cancel-immediately.

Error classification in `done()` (l. 734-777): send error with live client ctx → ignored (RPC breakers' job); any response incl. `br.Error` bumps `stallSince`; NLHE **with** non-empty lease = success; NLHE with nil/empty lease = error; RangeNotFound/RangeKeyMismatch/StoreNotFound = ignored (replica going away); ReplicaUnavailableError = ignored (defer to server-side breaker); all other errors = error. First error sets `errorSince`; streak ≥ `CircuitBreakerProbeThreshold` (3s) → `breaker.Probe()`.

### Server-side replica breaker (`replica_circuit_breaker.go:69-79`)

Thin wrapper: `wrapped *circuit.Breaker` + `enabled()` gate on `kv.replica_circuit_breaker.slow_replication_threshold`. Trip source: `refreshProposalsLocked` finds a proposal in-flight longer than threshold → `TripAsync` → `Report(replicaUnavailableError(err))` (replica_raft.go:1694-1709). Probe: `poisonInflightLatches(brErr)` then `sendProbe` = ProbeRequest through full `SendWithWorkStats` (replica_circuit_breaker.go:187-233). `signallerForBatch` (replica_backpressure.go:133-151): bypass-requests → neverTrip; leaderless-too-long → leaderlessWatcher; else breaker.

### Transport (`transport.go`)

Per-send cursor over an ordered replica slice: `NextReplica`, `SkipReplica`, `MoveToFront(repl) bool` (false if replica absent from slice), `Reset` (rewind cursor), `SendNext`, `IsExhausted`. Transport snapshot is fixed at construction; routing (EvictionToken) can be updated mid-loop by NLHE/RangeInfos — `skipStaleReplicas` (dist_sender.go:3400-3432) reconciles: skips replicas no longer in the descriptor, returns `selectBestError` when exhausted or routing invalidated.

## Synchronization Surface

### Generic breaker

| Field | Access | Reason |
|-------|--------|--------|
| `mu.errAndCh` | RWMutex (RLock in Signal; Lock in Report/Reset) | Wholesale swap keeps Signal allocation-free and views stable |
| `errAndCh.err` | Written once under exclusive Lock **before** `close(ch)`; read only after `<-ch` | Happens-before via channel close (circuitbreaker.go:152-160, 306-316) |
| `mu.probing` | Exclusive Lock | Probe dedup; `done()` idempotent via `sync.Once` (l. 268-279) |
| `mu.Options` | Replaced wholesale under Lock; `Opts()` copies under RLock | Reconfigure never resets breaker state |

Trigger graph: `Report` (first trip only, `prevErr == nil`) → `maybeTriggerProbe(false)`; `errAndCh.Err()` (i.e. a Signal observing closed ch) → `maybeTriggerProbe(false)` — but guarded against stale signals by re-checking current `errAndCh.err != nil` under Lock (l. 252-266 comment: probe launched an hour after trip is prevented); probe `report(err≠nil)` → `Report` — but since breaker already tripped, `prevErr != nil` → **no** new probe spawn (anti-self-perpetuation, l. 161-168); probe `report(nil)` → `Reset`.

### DistSender per-replica breaker

| Field | Access | Reason |
|-------|--------|--------|
| `inflightReqs` | atomic Add(+1)/Add(-1) | Track/done pairing; negative = fatal (l. 630-633, 682-684) |
| `errorSince` / `stallSince` / `lastRequest` | `crtime.AtomicMono` | Lock-free streak/stall/GC timestamps; stall test requires `inflightReqs > 0` to avoid reset-sync (l. 446-453, 542-550) |
| `mu.cancelFns[2]` | `syncutil.Mutex` | Insert in Track (l. 655-659), delete-then-cancel in probe failure (l. 899-914), delete in done (l. 695-702); map delete precedes `cancel()` so a concurrent done never double-cancels |
| `closedC` | Closed once, only by gcLoop, after atomic `LoadAndDelete` (l. 352-378) | Synchronizes GC with probe launch; `launchProbe` checks `isClosed()` first (l. 802-806) |

Cross-component: gcLoop (a) atomically deletes breaker from map, (b) closes closedC, (c) calls `breaker.Probe()` — either launches a noop probe (immediate `OnProbeDone` resets gauge) or dedups onto the running probe whose shutdown path does the same (l. 360-377; OnProbeDone l. 1103-1127). This is the metrics-leak-avoidance protocol: gauge ownership lives in OnTrip/OnReset/OnProbeDone, not in GC.

### Server-side ordering invariants (replica request path)

1. Write path: `checkExecutionCanProceedRWOrAdmin` (lease check) **before** `signallerForBatch(ba).Err()` (replica_write.go:118-127, comment: "NotLeaseholderError has precedence").
2. Read path: poison policy chosen from `signallerForBatch().C()` (replica_send.go:467-470); RUE arises only via poisoned latches (spanlatch/manager.go:624 → PoisonedError → replica_send.go:517-535) or via the lease-acquisition wait's `brSig.C()` arm (replica_range_lease.go:1528-1531). With no latch conflict and a known valid remote lease, a read still gets NLHE, not RUE.
3. PoisonedError conversion marks both `circuit.ErrBreakerOpen` and produces `ReplicaUnavailableError` — stated invariant (replica_send.go:519-531) that **all** replica breaker errors contain both marks.
4. `RequestLease` bypasses the breaker (so the range can heal); `TransferLease` observes it (replica_range_lease.go:680-694 comment).
5. NLHE lease payload: empty lease when (a) lease state ERROR and lease locally owned (avoid self-redirect, l. 1395-1401), (b) acquisition lost to an expired lease (l. 1509), (c) acquisition ctx-canceled/quiescing (l. 1542, 1546), (d) epoch increment failed (l. 652). Non-empty lease when redirecting to a known holder (l. 1413, 1441, 1512).

### DistSender send-loop state (`sendToReplicas`, dist_sender.go:2669-3296)

Per-call mutable: `ambiguousError`, `replicaUnavailableError`, `leaseholderUnavailable`, `sameReplicaRetries` (reset on replica change), `inTransferRetry` backoff, transport cursor. Loop arms:

- **send error**: if `nonIdempotent && !grpcutil.RequestDidNotStart(err)` → `ambiguousError = err` (l. 2986); if curReplica == cached leaseholder → `leaseholderUnavailable = true` (l. 2991-2994).
- **RUE from curReplica** (l. 3072-3140): if from cached leaseholder → record + `leaseholderUnavailable = true`; else record first RUE. If nonIdempotent and no ambiguousError yet → set it (breaker may have cancelled an in-flight write). NLHE pointing back at such a replica is then ignored — the redirect-loop breaker.
- **NLHE** (l. 3142-3257): `SyncTokenAndMaybeUpdateCache(errLease, errDesc)`; if leaseholder **changed** → `leaseholderUnavailable = false`, `transport.Reset()`; `MoveToFront(lh)` skipped when `lh == curReplica && sameReplicaRetries ≥ 10` or `leaseholderUnavailable`; `MoveToFront` false → bail with `selectBestError` (stale-client guard, l. 3203-3223); backoff only if `!updatedLeaseholder && !intentionallySentToFollower && !leaseholderUnavailable`.
- **RNFE** (l. 3062-3070): no cache action, try next replica.
- **default br.Error**: return (ambiguous wraps if pending).
- **exhausted / stale routing**: `skipStaleReplicas` → `selectBestError(ambiguous, RUE, sendError)` (l. 2618-2631: ambiguous > RUE > last error).
- **outer loop** (`sendPartialBatch`, l. 2326-2390): sendError → `routingTok.Evict()` + relookup with prevTok as generation lower bound; RangeKeyMismatch → `EvictAndReplace(tErr.Ranges)` with sanity check against identical-descriptor infinite loop (l. 2405-2417); ctx done + stale leaseholder-contact → `RandomizeLeaseholder` (l. 2450-2463).
- **breaker interplay**: `ForReplica(...).Track(ctx, ba, nonIdempotent, tBegin)` per attempt (l. 2897-2904); tripped → `cbErr`, `SkipReplica`, error known non-ambiguous (request provably not started); else `SendNext` on the breaker-wrapped ctx, then `cbToken.Done(br, err, tEnd)` — breaker-cancelled send collapses `br` into `err = cancelErr` so it retries like a send error (l. 2905-2912).

## Interleaving Points

### 1. Signal stability vs Report/Reset swap (circuitbreaker.go:85-96, 117-168, 170-181)

Two goroutines: G1 holds `sig := Signal()` (untripped errAndCh E1); G2 `Report(err)` swaps in E2 (closed, err set); G1's `sig.Err()` still reads E1 — returns nil until E1 closes. But Report **mutates E1** (sets err, closes ch) when E1 was the live untripped errAndCh — only the *second* Report allocates E2. So G1 always eventually sees an error; G2's later reports are invisible to G1.

**Race window**: Report between G1's `Signal()` and `sig.Err()`. The write-once-then-close protocol under exclusive Lock is the whole safety story; violation = caller reads partially-written err (data race) or nil-forever (lost wakeup).

**Claimable invariant (CB-core)**: For any Signal `s` handed out: (a) `s.Err()` is nil until `s.C()` closes, non-nil after, and stable thereafter; (b) once closed, `errors.Is(s.Err(), ErrBreakerOpen)`; (c) every live errAndCh is closed exactly once (Reset on untripped breaker must NOT allocate a fresh errAndCh — l. 174-178 — else waiters leak).

### 2. Probe dedup and the stale-signal trap (circuitbreaker.go:252-297)

`maybeTriggerProbe` re-checks `b.mu.errAndCh.err == nil` under Lock precisely because `errAndCh.Err()` triggers it on a possibly-stale view. Interleave: trip → heal (Reset) → waiter from before the trip calls `sig.Err()` → without the re-check a probe launches on a healthy breaker.

**Claimable invariant (CB-probe)**: At most one AsyncProbe invocation is active at any time (`probing` flag; `done()` via sync.Once); a probe is launched only if the breaker is tripped at launch-decision time (unless `Probe()` force); probe-reported errors never spawn a further probe (prevErr != nil gate, l. 161-168) — no self-perpetuating probe loop.

### 3. Track/done pairing and cancelFns lifecycle (dist_sender_circuit_breaker.go:599-666, 668-784, 899-925)

Interleave: request R tracked (cancel fn in map) → probe fails → `cancelRequests` deletes+cancels R's fn under mu → R's `done()` runs: map lookup misses, `cancel == nil` → skip; reverse order (done first, then cancelRequests) → fn already gone. Either interleaving: cancel called ≤ 1 time per request, map empty when inflightReqs returns to 0.

**Claimable invariant (DSB-cancel)**: (a) `inflightReqs ≥ 0` always and returns to 0 when all tracked requests complete; (b) each registered cancel fn is invoked at most once (breaker-cancel, done-cleanup with nil cause, or client ctx); (c) after a probe failure, no entry remains in `cancelFns[cbCancelImmediately]`; entries in `[cbCancelAfterGracePeriod]` survive only until grace-timer expiry, which is guaranteed to fire (or was never started because already tripped / period 0 — in which case cancellation happens at the failure point, l. 910-914).

### 4. Stall/error classification vs response arrival (l. 628-633, 720-777)

`stallSince` is set on 0→1 inflight and bumped on every response; never zeroed. `stallDuration` requires `inflightReqs > 0` (l. 544-549) — the comment admits this avoids synchronization between the two atomics. Interleave: last request completes (inflight 0) concurrent with probeStallLoop scan → scan sees stale stallSince but inflight==0 → no probe. Safe by construction, but the compound condition (two atomics, no snapshot) is exactly the kind of thing to model-check.

**Claimable invariant (DSB-stall)**: probeStallLoop launches a probe for replica r only if r has had ≥1 in-flight request continuously and no response (any kind) for ≥ probeThreshold; a tripped breaker is never stall-probed (dedup to client-triggered probing, l. 306-317).

### 5. NLHE-with-lease vs NLHE-empty vs RUE sequencing in sendToReplicas (dist_sender.go:3062-3257)

The redirect-loop hazard: replicas A, B, C; cached leaseholder A; A's server-side breaker tripped → A returns RUE (leaseholderUnavailable=true); B returns NLHE pointing to A — must be ignored (guard at l. 3200 `!leaseholderUnavailable`) or the loop ping-pongs A→B forever; C returns NLHE-empty (lease state unknown) → no cache update, next replica. Termination rests on: transport cursor monotonically advances except (a) `transport.Reset()` — only on leaseholder *change*, and (b) `MoveToFront` — suppressed when lh==curReplica after 10 same-replica retries or when leaseholderUnavailable.

**Claimable invariant (DS-loop)**: sendToReplicas terminates for any finite replica set and any interleaving of NLHE(±lease)/RUE/RNFE/send-error responses, returning either a BatchResponse or `selectBestError(ambiguousError, replicaUnavailableError, sendError)` — with the precedence ambiguous > RUE > sendError; and for `nonIdempotent` batches, any attempt whose success can't be ruled out (send error where `!RequestDidNotStart`, or RUE) forces the final error to be AmbiguousResultError — never a silent retry-as-success.

### 6. Breaker-cancelled write vs DistSender retry (dist_sender.go:2897-2912; dist_sender_circuit_breaker.go:159-172)

Writes (or withCommit batches) are *not* cancelled on trip, only after `CircuitBreakerCancellationWriteGracePeriod` (10s) — because retrying them risks ambiguity. If the grace period fires, `done()` converts the cancellation into a send-style error (`br, err = nil, cancelErr`), the nonIdempotent arm sets `ambiguousError`, and the client ultimately sees AmbiguousResultError rather than a falsely-clean failure.

**Claimable invariant (DSB-grace)**: a tracked write request cancelled by the breaker is always reported upward as ambiguous-eligible (never as a definitive not-applied failure); a tracked read is cancelled at the first probe failure after trip.

### 7. GC vs probe vs first-request-after-GC (l. 325-383, 583-597, 799-815, 1103-1127)

gcLoop: `LoadAndDelete` (only deleter) → `close(closedC)` → `breaker.Probe()` (noop-or-dedup). Concurrent Track on the same replica: `ForReplica` Load misses → LoadOrStore creates a **fresh** breaker with fresh closedC — but the old breaker's handed-out tokens still call `done()` on the old object: counters diverge harmlessly, old probe exits on closedC, gauge consistency maintained because OnProbeDone resets the old tripped breaker (l. 1113-1120).

**Claimable invariant (DSB-GC)**: closedC is closed at most once; after close, no new probe goroutine launches for the old breaker and the running one exits; `ReplicasTripped` gauge returns to its pre-trip value even if GC intervenes mid-trip (no metrics leak); a breaker removed from the map can no longer reject new requests (fresh breaker starts untripped).

### 8. Server-side: trip → poison vs lease acquisition in flight (replica_circuit_breaker.go:187-198; replica_range_lease.go:1480-1550)

Probe launch poisons all *currently* held latches; requests that arrive after poisoning but before the next periodic check keep waiting — the file admits this and relies on `refreshProposalsLocked` re-tripping/re-probing (replica_circuit_breaker.go:192-196 comment; replica_raft.go:1699-1704). Lease waiters select on `brSig.C()` and abort with the breaker error (l. 1528-1531), while the lease request itself bypasses the breaker (l. 680-687).

**Claimable invariant (SS-poison)**: every latch waiter present at trip time eventually unblocks with PoisonedError→RUE (marked ErrBreakerOpen ∧ ReplicaUnavailableError); every lease waiter unblocks on trip with the breaker error; no *new* indefinite waiter is created between poison and probe-success (this is the admitted-approximation claim — model it to find the gap precisely).

## Candidate Claims

### Claim CB-1 (Signal stability / no lost trip, no partial error)

**Path:line**: `circuitbreaker.go:85-96` (Signal), `:117-160` (Report), `:170-181` (Reset), `:306-333` (errAndCh)

**Statement**: For every Signal `s` obtained from Breaker `b`: (a) `s.C()` closes at most once; (b) after close, `s.Err()` is stable, non-nil, and `errors.Is(err, ErrBreakerOpen)`; (c) before close, `s.Err() == nil`; (d) Reset on an untripped breaker does not invalidate outstanding Signals (their channels still close on the next trip).

**Sizing estimate**: Breaker FSM = {tripped, probing} × ≤2 outstanding Signals × ≤3 reports. State space ~2×2×(2³)×3 ≈ 100 — **exhaust tier**, trivially.

**Abstraction notes**: Model errAndCh as (id, closed, errWritten); channel close = atomic publish; errors as opaque tokens with mark bits {ErrBreakerOpen, selfMark}.

---

### Claim CB-2 (probe dedup + no self-perpetuation)

**Path:line**: `circuitbreaker.go:252-297` (maybeTriggerProbe + sync.Once done), `:161-168` (prevErr gate)

**Statement**: (a) ≤1 probe active at any time; (b) a probe is launched only when tripped at decision time (stale-signal re-check) or forced; (c) probe-reported errors never directly launch another probe; (d) every launched probe eventually calls done() exactly once, re-enabling future probes.

**Sizing estimate**: Same FSM plus a 2-state probe process and a report(err|nil) oracle. ~200 states — **exhaust tier**.

**Abstraction notes**: AsyncProbe modeled as a process that nondeterministically calls report(err)/report(nil) then done(), or double-done() (must be tolerated).

---

### Claim CB-3 (Report hygiene)

**Path:line**: `circuitbreaker.go:117-131` (nil-ignore, self-mark-ignore, double-mark wrapping)

**Statement**: `Report(nil)` is a no-op; `Report(err)` where err already carries this breaker's mark is a no-op (error chains never grow); after the first effective Report the breaker is tripped; subsequent effective Reports replace the visible error for *new* Signals without changing old ones.

**Sizing estimate**: Same as CB-1 — **exhaust tier**.

---

### Claim DSB-1 (Track/done accounting)

**Path:line**: `dist_sender_circuit_breaker.go:599-666` (Track), `:668-784` (done), `:682-684` (Fatalf on negative)

**Statement**: `inflightReqs` never goes negative; when all successfully-Tracked requests have called done(), `inflightReqs == 0`; every `cancelFns` entry is removed exactly once (by done or cancelRequests) and its cancel invoked at most once; when `inflightReqs == 0` both cancelFns maps are empty.

**Sizing estimate**: 2 concurrent requests × 2 req kinds × {tracked, sent, cancelled, done} × probe{idle, fail} — ~10³ states — **exhaust tier**.

**Abstraction notes**: Abstract contexts to a cancelled-bit; the WithCancelCause child is faithful to "cancel propagates to send". Model mu as a total order.

---

### Claim DSB-2 (error/stall classification → probe gating)

**Path:line**: `dist_sender_circuit_breaker.go:720-777` (done classification), `:275-322` (probeStallLoop), `:542-560` (duration helpers)

**Statement**: (a) A response carrying NLHE-with-lease resets the error streak (treated as success); NLHE-empty and other errors extend it; RNFE/RKME/SNFE/RUE are streak-neutral (ignored); send errors with live client ctx are ignored; client-ctx-cancelled sends count as errors. (b) A probe is launched (error path) only after a continuous error streak ≥ threshold. (c) A stall probe is launched only while `inflightReqs > 0` and no response for ≥ threshold. (d) The breaker itself trips only via probe failure — never directly from client-traffic errors (module-header invariant, l. 199-201).

**Sizing estimate**: Time abstracted to event ordering (threshold = "two ticks without counter-event"). Streak ∈ {none, started, expired} × inflight ∈ {0,1,2} × response-class ∈ 7 classes × scan tick — ~10³-10⁴ states — **exhaust tier**.

**Abstraction notes**: Collapse wall-clock to a two-phase clock (tick1, tick2 ≥ threshold). Response classes enumerated exactly as the switch at l. 739-766.

---

### Claim DSB-3 (cancellation policy: reads now, writes after grace)

**Path:line**: `dist_sender_circuit_breaker.go:159-172` (policy), `:843-857` (grace timer arm), `:895-925` (cancelRequests), `:912-946` (grace-fire select arm)

**Statement**: After the first probe failure that trips the breaker: every tracked read-class request is cancelled before the probe loop iterates again; every tracked write-class request is cancelled no later than gracePeriod after the trip point (or immediately if the grace timer was never started); no request is cancelled before the trip; a request that completed before cancellation is never cancelled (map-delete-before-cancel ordering).

**Sizing estimate**: 1 read + 1 write in flight × graceTimer ∈ {notStarted, running, fired} × probe ∈ {fail1, waiting, fail2} — ~10³ states — **exhaust tier**.

---

### Claim DSB-4 (GC protocol: close-once, probe handoff, gauge consistency)

**Path:line**: `dist_sender_circuit_breaker.go:325-383` (gcLoop), `:583-597` (isClosed), `:799-815` (launchProbe closed-check), `:1103-1127` (OnProbeDone reset-on-closed)

**Statement**: closedC closes at most once; no new probe launches after close; a probe running at close time exits; if the breaker was tripped at GC time it is Reset via the noop/running probe's OnProbeDone (gauge cannot leak); ForReplica after GC returns a fresh untripped breaker.

**Sizing estimate**: GC × probe ∈ {none, running, done} × tripped ∈ {0,1} × concurrent ForReplica — ~10²-10³ states — **exhaust tier**.

**Abstraction notes**: The `syncutil.Map` LoadAndDelete/LoadOrStore atomicity is the whole correctness argument — model the map as atomic RMW.

---

### Claim DS-1 (sendToReplicas termination)

**Path:line**: `dist_sender.go:2792-2796` (skipStaleReplicas), `:3062-3257` (RNFE/RUE/NLHE arms), `:3200-3207` (MoveToFront guards), `:3191` (Reset on lh change), `:388` (sameReplicaRetryLimit=10)

**Statement**: For a fixed descriptor with N replicas and leaseholder-identity changes bounded by L, the replica loop terminates in ≤ f(N, L, sameReplicaRetryLimit) iterations: every iteration either returns, advances the transport cursor, or performs a Reset/MoveToFront that is provably bounded (Reset only on lh *change*; MoveToFront suppressed after 10 same-lh retries or when leaseholderUnavailable). Final result is always a BatchResponse or selectBestError output — never an infinite redirect.

**Sizing estimate**: N=3 replicas, L=2 lh changes, retry cap 2 (model-reduced from 10), response alphabet {ok, sendErr, NLHE+lease(lh∈{A,B,C,none}), NLHE-empty, RUE, RNFE} per replica ≈ 7³ leaf alphabet × cursor 3 × flags {amb, rue∈{none,lh,other}, lhUnavail} — ~10⁵-10⁶ states with the retry cap folded in — **exhaust tier (smoke), prove tier for the ranking-function argument at full generality**.

**Abstraction notes**: The server collapses to a per-replica response oracle constrained by a global lease state (at most one valid lease; NLHE+lease must name the current lease holder; RUE implies tripped server breaker). Range cache generation monotonicity assumed (relookup lower bound).

---

### Claim DS-2 (ambiguity accounting for non-idempotent batches)

**Path:line**: `dist_sender.go:2986-2994` (send err → ambiguousError), `:3135-3140` (RUE → ambiguousError), `:2618-2631` (selectBestError), `:3270-3283` (ctx-done arm), `:2824-2850` (AmbiguousReplayProtection + CanForwardReadTimestamp pinning)

**Statement**: If `nonIdempotent` and any attempt ended with (a) a send error where `!grpcutil.RequestDidNotStart(err)` or (b) an RUE, then the eventual result is an AmbiguousResultError (or a definitive server response that rules the attempt out); and every subsequent attempt carries `AmbiguousReplayProtection=true` and `CanForwardReadTimestamp=false`. Conversely, a batch that only ever saw `RequestDidNotStart` errors (incl. cbErr trip rejections, l. 2934-2936) never surfaces as ambiguous.

**Sizing estimate**: Folded into DS-1's response alphabet with a did-not-start bit per send error — **exhaust tier at N=3**, prove tier for the general claim.

---

### Claim DS-3 (RUE/NLHE redirect-loop freedom)

**Path:line**: `dist_sender.go:3072-3140` (RUE arm + ignore-NLHE-back-to-unavailable-lh), `:3120-3124` (RUE from lh recorded), `:3200` (`!leaseholderUnavailable` guard), `:3185-3187` (lh change resets flag)

**Statement**: Once a replica has returned RUE while being the cached leaseholder, no subsequent NLHE redirect to that same replica is followed within this sendToReplicas call (until a *different* leaseholder is learned); consequently the loop cannot ping-pong between an RUE-ing leaseholder and NLHE-redirecting followers, and exhaustion yields the recorded replicaUnavailableError rather than a sendError (unless ambiguity takes precedence).

**Sizing estimate**: Subset of DS-1's space — **exhaust tier**.

---

### Claim DS-4 (outer-loop cache discipline)

**Path:line**: `dist_sender.go:2364-2380` (sendError → Evict + relookup with prevTok lower bound), `:2400-2423` (RKME → EvictAndReplace + identical-desc assertion), `:3031-3038` (RangeInfos replace), `:2450-2463` (RandomizeLeaseholder on ctx error)

**Statement**: A descriptor generation used for routing is never reused after a sendError eviction; relookup yields generation ≥ evicted generation (token lower-bound contract); EvictAndReplace never installs a descriptor identical to the evicted one (assertion at l. 2412-2416 — model as a checked invariant: violation ⇒ infinite retry loop).

**Sizing estimate**: generations ∈ {g0, g1, g2} × 2 concurrent batches sharing one cache entry × {evict, replace, relookup} — ~10⁴ states — **exhaust tier**.

---

### Claim SS-1 (NLHE precedence over RUE)

**Path:line**: `replica_write.go:118-127` (breaker checked after lease check, comment explicit), `replica_send.go:467-470, 517-535` (read-path poison), `replica_range_lease.go:1413, 1441` (NLHE-with-lease returns before any breaker involvement)

**Statement**: A replica that (a) knows a valid lease held elsewhere and (b) has a tripped breaker answers a normal request with NLHE-with-lease, not RUE — for both read and write paths (reads: no latch conflict ⇒ no PoisonedError ⇒ lease check runs first). Corollary for the client model: RUE is only observable from a replica that cannot produce a redirect.

**Sizing estimate**: Per-request pipeline FSM: {latch-wait? poisoned?} × leaseState ∈ {valid-local, valid-remote, none/unknown} × breaker ∈ {ok, tripped} × reqKind — ~10²-10³ states — **exhaust tier**.

---

### Claim SS-2 (lease-acquisition vs breaker trip)

**Path:line**: `replica_range_lease.go:1480-1550` (wait loop with `brSig.C()` arm at :1528-1531), `:680-687` (RequestLease bypasses breaker), `replica_raft.go:1694-1709` (TripAsync from refreshProposalsLocked)

**Statement**: Every request blocked in lease acquisition unblocks when the replica breaker trips (with the breaker error, i.e. RUE-shaped); the in-flight RequestLease itself is never cancelled by the breaker (bypass) and eventually resolves — so the lease handle always closes, and waiters join exactly one resolution (JoinRequest coalescing).

**Sizing estimate**: 2 waiters × 1 lease request × breaker {ok, tripped} × handle {pending, ok, err} — ~10² states — **exhaust tier**.

---

### Claim SS-3 (latch poisoning completeness)

**Path:line**: `replica_circuit_breaker.go:187-198` (asyncProbe poisons then probes), `replica_raft.go:1739` (poisonInflightLatches), `spanlatch/manager.go:624` (PoisonedError), `replica_send.go:517-535` (conversion + mark invariant)

**Statement**: Every latch waiter holding/waiting at trip time eventually fails with an error carrying both `ReplicaUnavailableError` and `ErrBreakerOpen` marks; any waiter arriving between poison and probe-success either completes without poison exposure or is caught by a subsequent probe's poison (relies on refreshProposalsLocked re-tripping — the admitted gap, worth a claim that pins down exactly when the gap is harmless).

**Sizing estimate**: 2 waiters × arrival ∈ {before, between, after} × poison ∈ {notYet, done} × probe {fail, success} — ~10³ states — **exhaust tier**.

---

## Abstraction Notes

### What is modeled away (and why)

1. **Real time**: all thresholds (probeThreshold/interval/timeout, grace period, GC threshold, idle timeout) become event-order boundaries ("two ticks passed with no counter-event"). Durations never appear numerically.
2. **RPC/network**: transport.SendNext collapses to an oracle over the per-replica response alphabet; gRPC semantics enter only via the `RequestDidNotStart` bit (did the attempt provably not execute?).
3. **The server**: for client-side claims, each replica is a response oracle constrained by a single global lease state machine (≤1 valid lease; NLHE+lease names the holder; RUE ⇒ server breaker tripped at that replica; RNFE ⇒ replica removed). For server-side claims, one replica + its breaker + latch manager is modeled directly.
4. **Range cache internals**: EvictionToken operations are modeled as atomic RMW over (desc generation, leaseholder, leaseSeq); relookup monotone in generation. The rangecache's own singleflight is out of scope (covered by a different subsystem).
5. **Metrics**: gauges appear only where gauge consistency is itself a claim (DSB-4).
6. **Proxy requests** (dist_sender.go:2870-2895, sendProxyRequest l. 1427-1530): same Track/Done wrapper; adds a ProxyFailedError unwrap arm (l. 2923-2936). Folded into the response alphabet as "send error with did-not-start=⊥".
7. **Mux rangefeed path**: separate transport machinery, no breaker interaction — out of scope.
8. **Go memory model**: channel close and mutex are taken as the synchronization primitives the code claims them to be; we check protocol logic, not the runtime.
9. **Settings changes mid-flight** (mode flips, threshold changes): modeled as nondeterministic environment inputs where a claim depends on them (DSB-2(d), probe loop's mode check at l. 873-877 which reports nil to untrip when disabled).
10. **`crtime.Mono` non-monotonicity / overflow**: ignored (durations compared only against thresholds).

### Modeling approach for exhaust vs prove

- **CB-1/2/3, DSB-1/2/3/4, SS-1/2/3**: all finite small FSMs with caps (≤2 requests/waiters, 2-phase clocks) — **exhaust tier** directly; these are the strongest candidates for the first models because the state machines are small but the interleaving surface (swap-while-holding-signal, delete-before-cancel, close-once, dedup-via-flag) is exactly where silent bugs hide.
- **DS-1/2/3**: exhaust at N=3 replicas / L=2 / retry-cap=2 (est. ≤10⁶ states with flags folded); the general termination argument (ranking function over (cursor, sameReplicaRetries, lh-changes-remaining)) is **prove tier**.
- **DS-4**: exhaust with generations ≤ g2 and 2 concurrent batches.

### First port model recommendation

Start with **CB-1+CB-2 as one model** (the generic Breaker): it is the foundation everything else composes, ~100-200 states, and its contracts (stable Signal, write-once-then-close, probe dedup, stale-signal re-check, prevErr anti-loop gate) are *relied on* by both breaker stacks. Then **DSB-1+DSB-3 as one model** (Track/done/cancel/grace), which exercises the generic breaker as a sub-FSM. Then **DS-1** (sendToReplicas termination + DS-2/DS-3 as claims over the same transition system) at N=3. SS-1/2/3 form the fourth model (single replica server pipeline).

Sketch for the Breaker model:

- **Params**: `NSig=2`, `NReport=3`, `NProbe=2`
- **State**: `breaker: {cur: eacID, tripped: bool, probing: bool}`, `eacs[2]: {closed: bool, errSet: bool}`, `probe: {idle, running, doneCalled}`
- **Procs**: `Signaler(i)` (Signal → poll Err/C), `Reporter` (Report(err|nil|selfMarked)), `Resetter`, `ProbeDriver` (report(err|nil); done; maybe done again)
- **Transitions**: as per Report/Reset/Signal/maybeTriggerProbe above; mutex = atomic transition; channel close = set closed+errSet atomically
- **Invariants**: CB-1(a)-(d), CB-2(a)-(d), CB-3

RECON-COMPLETE
