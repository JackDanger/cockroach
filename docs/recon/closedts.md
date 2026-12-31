# Recon: Closed Timestamps (container + side-transport)

Target: CockroachDB closed-timestamp machinery — per-replica closed-ts container
(`sidetransportAccess`), the side-transport `Sender`/`Receiver` protocol, and
per-range policy computation.
Pin: `crdb` @ `11147ab57483aac4cbd8bf18193ff0492f409db6` (branch `danger`).
Paths below are relative to `crdb/`.

Scope note: there is no `closedts/container.go` on this pin; the container role
is now `sidetransportAccess` in `pkg/kv/kvserver/replica_closedts.go:189`. The
`closedts/` package holds policy + settings (`pkg/kv/kvserver/closedts/{policy.go,policy_calculation.go,setting.go}`),
the `ctpb` wire protos (`pkg/kv/kvserver/closedts/ctpb/service.proto`), the
policy refresher (`pkg/kv/kvserver/closedts/policyrefresher/`), the eval-time
trackers (`pkg/kv/kvserver/closedts/tracker/`), and the side-transport
(`pkg/kv/kvserver/closedts/sidetransport/{sender.go,receiver.go,debug.go}`).

## 1. What it is (30-second version)

Two transports advance every range's closed timestamp (a lower bound on "no
future writes at or below this timestamp"):

- **Raft transport**: every proposed command carries a closed timestamp at
  LAI-flush time (`pkg/kv/kvserver/replica_proposal_buf.go:766-811`); the applied
  state keeps the max (`pkg/kv/kvserver/replica_app_batch.go:280-283`,
  `pkg/kv/kvserver/kvstorage/stateloader.go:84,243`).
- **Side transport**: one `Sender` per node loops all local leaseholders every
  `SideTransportCloseInterval` (200ms default), computes one target closed
  timestamp **per policy bucket**, bumps each leaseholder, and streams a delta /
  snapshot `Update` to each follower node; a `Receiver` per node applies it to
  per-stream state and forwards to local replica
  containers (`pkg/kv/kvserver/closedts/sidetransport/sender.go:59-70,337-508`,
  `pkg/kv/kvserver/closedts/sidetransport/receiver.go:30-46,235-300`).

Consumers: follower reads (`pkg/kv/kvserver/replica_follower_read.go:30-113`),
rangefeeds (`pkg/kv/kvserver/replica_rangefeed.go:857-900`), bounded-staleness
SQL. Singularly interesting for modeling: the container's `cur`/next+LAI
gating is the whole "follower never ahead of leaseholder / never regresses"
story.

## 2. Structures

### Per-replica container — `sidetransportAccess`
- Fields: `rangeID`, `receiver`, `mu.cur`, `mu.next`, each `closedTimestamp{ts,lai}`
  (`pkg/kv/kvserver/replica_closedts.go:189-222`).
- `cur` = largest closed ts whose LAI is definitely applied locally; `next` =
  larger communicated ts whose LAI may not be applied yet (`replica_closedts.go:196-207`).
- `closedTimestamp.regression(b)`: illegal iff lai increases while ts decreases;
  equal-lai pairs can't regress (`replica_closedts.go:225-236`).
- `merge(b)`: equal lai → `ts.Forward(b.ts)` (max); larger lai → replace both
  (`replica_closedts.go:238-246`).
- `forward(ts, lai, knownApplied)`: asserts `!regression` on cur/next (Fatalf on
  violation, `replica_closedts.go:271-292,294-299`); if `up.lai <= cur.lai` the
  update is effectively known-applied (`:275-278`); known-applied merges into
  `cur` and clears `next` if dominated; else merges into `next`
  (`replica_closedts.go:278-292`).
- `get(leaseholder, appliedLAI, sufficient)`: returns cur, or promotes `next`
  when `appliedLAI >= next.lai`, else consults the receiver stream from the
  leaseholder node and forward-merges; documented "return never regresses across
  sequential calls" (`replica_closedts.go:308-374`). Callers may pass lower
  appliedLAI than a previous caller (`replica_closedts.go:297-308`).

### Sender (per node)
- `Sender` struct: `trackedMu{streamState, closingFailures}`, `leaseholdersMu{leaseholders map[RangeID]leaseholder{Replica, leaseSeq}}`,
  `buf *updatesBuf`, `connsMu{conns map[NodeID]conn}` (`sidetransport/sender.go:59-96`).
- `streamState`: `lastSeqNum`, `lastClosed map[policy]hlc.Ts`, `tracked map[RangeID]trackedRange{lai,policy}`
  — shared type with the receiver, by symmetry (`sidetransport/sender.go:99-111`,
  comment "wonderful symmetry").
- `Replica` interface used by sender: policy refresh + accessors +
  `BumpSideTransportClosed(ctx, now, targetByPolicy) -> {OK, FailReason, Desc, LAI, Policy}`
  (`sidetransport/sender.go:151-177`).
- `CantCloseReason`: Unknown, ReplicaDestroyed, InvalidLease,
  TargetOverLeaseExpiration, MergeInProgress, ProposalsInFlight,
  RequestsEvaluatingBelowTarget (7 incl. Unknown; `sidetransport/sender.go:188-213`).
- `updatesBuf`: 50-deep circular buffer, dual condition variables swapped per
  push, `Push` fatals on seq gap, `GetBySeq` blocks/`nil`s and conn falls back to
  snapshot (`sidetransport/sender.go:559-605,627-691,707-771`,
  `const updatesBufSize` at `:604-605`).
- `rpcConn`: per-follower-node stream task; `lastSent` reset to 0 on stream
  teardown so reconnects re-snapshot (`sidetransport/sender.go:856-1020`,
  `cleanupStream` at `:886-903`, `run` at `:944-1020`).
- Pacing: `taskpacer` smears condition-variable wakeups across connections using
  `SideTransportPacingRefreshInterval`/`SmearInterval` (`sidetransport/sender.go:118-135,
  660-686, 689-705`; settings `closedts/setting.go:78-93`).

### Receiver (per node)
- `Receiver`: `mu.conns map[NodeID]*incomingStream`, `historyMu.lastClosed`
  (`sidetransport/receiver.go:30-53`); exposed at `/debug/closedts-receiver`
  (`sidetransport/debug.go:15-42`).
- `incomingStream`: per-sender-node state `mu.streamState` + `lastReceived`
  (`sidetransport/receiver.go:177-192`).
- `Stores` interface: `ForwardSideTransportClosedTimestampForRange` pushes a
  (ts,lai) into every local replica of a range (`sidetransport/receiver.go:201-207`;
  impl `pkg/kv/kvserver/stores.go:124-136`; `Replica.ForwardSideTransportClosedTimestamp`
  → `forward(..., knownApplied=false)` `pkg/kv/kvserver/replica_closedts.go:161-172`).

### Eval-time tracker (what bounds closing on the leaseholder)
- `Tracker` interface: `Track(wts) -> token`, `Untrack(token)`, `LowerBound()`,
  `Count()`; lower bound is a conservative min over evaluating requests' write
  timestamps (`closedts/tracker/tracker.go:29-73`).
- Production `lockfreeTracker`: two counting buckets, LowerBound = b1.ts, deliberately lossy;
  Track is lock-free under rlock, Untrack exclusive under wlock
  (`closedts/tracker/lockfree_tracker.go:17-100`). Reference `heapTracker`: exact
  min-heap, internally locked (`closedts/tracker/heap_tracker.go:13-80`).

### Wire protocol (`ctpb`)
- Enum `RangeClosedTimestampPolicy`: LAG_BY_CLUSTER_SETTING=0,
  LEAD_FOR_GLOBAL_READS_WITH_NO_LATENCY_INFO=1, 15 latency buckets
  LESS_THAN_20MS..EQUAL_OR_GREATER_THAN_300MS=17, MAX=18
  (`ctpb/service.proto:39-80`).
- `Update{NodeID, SeqNum, Snapshot, ClosedTimestamps[]GroupUpdate{policy,ts},
  Removed[]RangeID, AddedOrUpdated[]RangeUpdate{RangeID,LAI,Policy}}`; SeqNum
  resets on node restart, valid only within a stream; snapshots re-initialize
  receiver state (`ctpb/service.proto:82-140`).
- RPC: `service SideTransport { rpc PushUpdates(stream Update) returns (stream Response) }`
  (`ctpb/service.proto:143-145`), gRPC+DRPC adapters (`closedts/ctpb/rpc_clients.go`,
  `receiver.go:84-97`).

## 3. Lock/partition scheme

- Replica: `BumpSideTransportClosed` takes `r.mu` write lock for the whole
  check+bump (`pkg/kv/kvserver/replica_closedts.go:74-143`); container has its
  own `syncutil.RWMutex` so `get` can be called without replica.mu
  (`replica_closedts.go:197-207,297-308`). Receiver's `processUpdate` forwards
  Removed entries under the stream's RLock, not WLock, because replicas call
  `GetClosedTimestamp` under the stream lock — deadlock avoidance comment
  (`sidetransport/receiver.go:250-262`).
- Sender: `publish` holds `trackedMu` for the whole round (126 successive
  `BumpSideTransportClosed` replica calls), but copies `leaseholders` first and
  never holds `leaseholdersMu` while calling into replicas (replicas call
  Register/Unregister taking `leaseholdersMu`) (`sidetransport/sender.go:337-508`,
  deadlock-avoidance comment `:378-386`). So the model's single conflict point
  is: `publish` round vs concurrent lease register/unregister vs replica state
  (proposals/evaluation/lease).
- updatesBuf: one producer (publisher), N consumer conns; seqnum discipline
  Push-fatal (`sidetransport/sender.go:639-644`), GetBySeq fatal on skipping
  (`:746-748`).
- Receiver: conns keyed by sender NodeID; a second stream from the same node is
  rejected with an error (`sidetransport/receiver.go:124-140`) — in the model
  this constrains topology to ≤1 stream per (sender→receiver) pair.
- Apply path: `raftMu` at batch-commit time (`pkg/kv/kvserver/replica_app_batch.go:642-689`),
  raft-transport closed-ts nudge to rangefeed under `raftMu`
  (`replica_rangefeed.go:864-900`).

## 4. The protocol, step by step (acquire/release/conflict paths)

**Publish round** (`Sender.publish`, `sidetransport/sender.go:337-508`):
1. `lastSeqNum++; msg.Snapshot = (SeqNum==1)` (`:353-357`).
2. Compute target per policy 0..17 from `now`, maxClockOffset, settings via
   `closedts.TargetForPolicy` (`:359-377`; pure function
   `closedts/policy.go:96-124`: LAG → `now - targetDuration`; LEAD →
   `now + computeLeadTimeForGlobalReads(...)` ≈ 800ms default lead, `policy.go:47-94`;
   logical part truncated, `policy.go:112-117`).
3. Copy leaseholders map (`:380-387`).
4. For every tracked RangeID no longer a leaseholder → `msg.Removed`, untrack
   (`:401-406`).
5. Per leaseholder: `BumpSideTransportClosed` (below); add follower nodes
   (including cross-store same node) to `nodesWithFollowers` before close/fail
   decision (`:409-421`); on failure bump `closingFailures[reason]` and Remove
   if tracked (`:423-429`); on success add explicit update iff range newly
   tracked, LAI advanced, or policy changed, else implicit (`:432-462`).
6. Reconcile conns to `nodesWithFollowers` (open/close; conns persist across
   network blips) (`:468-496`).
7. `buf.Push(msg)` (`:503`).

**Replica-side bump** (`Replica.BumpSideTransportClosed`, `pkg/kv/kvserver/replica_closedts.go:69-143`):
fail in order with: destroyed → invalid lease (must own; UNUSABLE ok,
`:93-97`) → `st.ClosedTimestampUpperBound().Less(target)` → merge in progress →
`len(r.mu.proposals)>0 || applyingEntries` → `!propBuf.MaybeForwardClosedLocked(target)`;
then `r.sideTransportClosedTimestamp.forward(target, lai, knownApplied=true)`
(`:140-142`). ILAI comes from applied replica state (`:87`).

**MaybeForwardClosedLocked** (`pkg/kv/kvserver/replica_proposal_buf.go:989-1005`):
returns false if evalTracker.LowerBound ≤ target (requests evaluating at or
below target) or target ≤ `b.assignedClosedTimestamp` — this is the explicit
"side-transport never publishes a closed-timestamp regression for a given LAI"
gate (comment `:990-1000`).

**Raft proposals carry closed ts**: at flush/insert, target =
`min(closedTsTarget(now,policy), trackerLowerBoundPrev,
leaseStatus.ClosedTimestampUpperBound)`, baseline lease/subsume requests close
nothing (`replica_proposal_buf.go:684-780`, esp. `:745-751`, `:762-766`); the (LAI,
closedTS) footer is marshaled into the command (`:779-811`). Applied batch
advances `RaftClosedTimestamp` forward-only with ReportOrPanic on regression
(`pkg/kv/kvserver/replica_app_batch.go:650-682`), and application asserts writes
never land at/below the batch closed ts for cache-applying commands
(`:808-835`). Applied-state `stageTrivialResult` overwrites `b.state.RaftClosedTimestamp`
from the command (`pkg/kv/kvserver/app_batch.go:278-282`); per-batch ordering
makes per-batch regressions the interesting case (asserted:
`replica_app_batch.go:838-880`).

**Receive + apply**: first msg must be snapshot (`sidetransport/receiver.go:325-340`);
`processUpdate` forwards Removed ranges to local replicas before consuming the
msg (Removed ranges' ts not covered by it), requires NodeID match, requires
seqnum increment (fatal skip), and snapshots re-init state
(`sidetransport/receiver.go:220-312`); `forward` invocation respects
`knownApplied` (`replica_closedts.go:161-172`). `processUpdate` is called
synchronously in the receiver's Run goroutine (`receiver.go:208-222`); a
stream from the same sender node is rejected (`receiver.go:124-140`). The
receiver holds `mu.RLock` across `ForwardSideTransportClosedTimestampForRange`
calls (`receiver.go:250-262`) — deadlock avoidance with `Replica.get()` which
calls `forward` while holding `mu.RLock`.

## 5. Concrete claims

### Claim 1: `closedts` never regresses per range (per transport)
**Source:** `sidetransportAccess.forward` asserts no regression on `cur`/`next`
before merge (`replica_closedts.go:271-299`); `assertNoRegression` calls
`regression` which returns true when `lai` strictly increases and `ts` strictly
decreases (`replica_closedts.go:225-236`).

**Formalization:**
- State: `closedTimestamps[rangeID] ∈ {cur, next}` with fields `ts:hlc.Timestamp`, `lai:LeaseAppliedIndex`
- Transition: `forward(rangeID, ts, lai, knownApplied)` → merges `ts,lai` into the
  appropriate field (cur if `knownApplied && lai ≥ next.lai`, else next)
- Invariant: `¬regression(prev.ts, prev.lai, ts, lai)` for all transitions; `regression`
  iff `lai₁ < lai₂ ∧ ts₁ > ts₂`.

**Path:** `pkg/kv/kvserver/replica_closedts.go:225-236,271-299`.

### Claim 2: Follower never reports a closed-ts larger than the leaseholder's `cur`
**Source:** The side-transport only publishes a `taget` when `BumpSideTransportClosed`
succeeds (`sidetransport/sender.go:409-462`), which first calls
`MaybeForwardClosedLocked(target)` that enforces `target ≥ assignedClosedTimestamp`
(comment `replica_proposal_buf.go:990-1000`) — the latter is the leaseholder's
`cur`. The receiver merges strictly forward (no backtracking per
`closedTimestamp.merge` at `replica_closedts.go:238-246`).

**Formalization:**
- Leaseholder state: `lh.cur.ts` (per range)
- Follower state: `fl.cur.ts` (per range, from side-transport)
- Invariant: `∀range. fl.cur.ts ≤ lh.cur.ts`

**Path:** `pkg/kv/kvserver/replica_closedts.go:69-143`, `replica_proposal_buf.go:989-1005`, `replica_closedts.go:238-246`.

### Claim 3: `tracked` set shrinks only on acks (explicit `Removed` in updates)
**Source:** Sender only adds a range to `trackedMu.tracked` on explicit
`AddedOrUpdated` (`sidetransport/sender.go:432-462`) and removes only when
`msg.Removed` appears (`:401-406`). Receiver mirrors this: `processUpdate`
handles `Removed` before consuming the message and deletes from `tracked`
(`sidetransport/receiver.go:220-258`).

**Formalization:**
- `tracked[rangeID] ∈ {lai,policy}` per stream
- Transition: `Removed` in `Update` → `delete(tracked, rangeID)` (receiver)
- Transition: `AddedOrUpdated` in `Update` → `tracked[rangeID] = {lai,policy}`
- Invariant: `tracked` never shrinks spontaneously — only on explicit `Removed`.

**Path:** `pkg/kv/kvserver/closedts/sidetransport/sender.go:401-406,432-462`,
`pkg/kv/kvserver/closedts/sidetransport/receiver.go:220-258`.

### Claim 4: LAI gating prevents spec advance ahead of applied data
**Source:** `sidetransportAccess.forward` treats `knownApplied` specially:
if `up.lai ≤ cur.lai`, it merges into `cur` and clears `next` if dominated
(`replica_closedts.go:275-278,278-282`); else it merges into `next`
(`replica_closedts.go:278-292`). The `get` method only promotes `next` to `cur`
when the caller's `appliedLAI ≥ next.lai` (`replica_closedts.go:308-325`).
Thus, no caller can see `next.ts` until their `appliedLAI` has caught up.

**Formalization:**
- State: `(cur.ts, cur.lai, next.ts, next.lai)`
- Transition: `forward(ts,lai,true)` → `cur ← merge(cur, (ts,lai))`, clear `next` if `lai ≥ next.lai`
- Transition: `forward(ts,lai,false)` → `next ← merge(next, (ts,lai))`
- Access: `get(appliedLAI)` returns `cur.ts` unless `next.lai ≤ appliedLAI`,
  then promotes and returns `next.ts`.
- Invariant: `cur.lai ≤ appliedLAI` ⇒ `cur.ts` safe to serve; `next.ts` never
  served when `next.lai > appliedLAI`.

**Path:** `pkg/kv/kvserver/replica_closedts.go:271-299,308-374`.

### Claim 5: `regression()` as an invariant already-`in` the code (engine claim)
**Source:** `closedTimestamp.regression(b)` is a pure function that returns
`true` iff `lai` strictly increases while `ts` strictly decreases
(`replica_closedts.go:225-236`). `forward` calls `assertNoRegression` before
every merge (`replica_closedts.go:271-273,294-296`); on violation it
`log.KvExec.Fatalf` — this is the engine's "must not break the invariant"
assertion.

**Formalization:**
- Invariant: `∀a,b: regression(a,b) ⇒ ¬(a→b transition occurs)`
- Where `regression(a,b) ≡ (a.lai < b.lai ∧ a.ts > b.ts) ∨ (a.lai > b.lai ∧ a.ts < b.ts)`

**Path:** `pkg/kv/kvserver/replica_closedts.go:225-236,271-299`.

## 6. Sizing estimate & abstraction notes

**Parameters to model:**
- `nodes ∈ [2..3]` — side-transport requires at least 2 nodes to have
  follower/leader separation; 3 covers the typical replication factor.
- `rts ∈ [2..3]` — ranges per node (one per store is a safe worst case).
- `lai ∈ [0..2]` — LAI depth; in practice the proposal buffer holds ~dozen
  entries, but many are read-only; a tight bound is the depth of evaluating
  write requests (2-3 is ample for an exhaustive run).

**Abstracted away:**
- Exact LAI values (only relative ordering matters: `lai₁ < lai₂`).
- Timestamp arithmetic (only ordering `ts₁ < ts₂`).
- Tracker exact count (only `LowerBound` and whether it's empty).
- SeqNum wraparound (seqnum is monotonic within a stream; restarts trigger snapshot).
- Network topology beyond sender→receiver connections.
- Per-policy buckets (19 policies can be collapsed to two abstractions:
  LAG vs LEAD with fixed lead time).

**Why exhaustive first:**
With these bounds, the state space is bounded:
- Each range has up to two `closedTimestamp` records (cur,next) × two fields each.
- With 3 nodes × 3 ranges × 2 timestamps × 3 LAI values × 3 TS values ≈ 324
  atomic states; far below typical 100k-state limits. Adding the proposal buffer
  tracker (2 buckets) and a few in-flight updates keeps us well within
  exhaust reach. If `next` can hold a higher LAI than `cur` only by one step,
  and `lai` is capped at 2, the model fits exhaust.

**Fallback strategy if exhaust blows:**
Move to **prove** with the same invariant ladder:
1. `cur` never regresses across transitions (purely local to `forward`).
2. `next ≥ cur` in both ts and lai (by `merge` semantics).
3. `get` only returns `cur.ts` unless `next.lai ≤ appliedLAI`.
4.Follower `cur` never exceeds leaseholder `cur` (by side-transport publish gate).
5. `tracked` only shrinks on explicit `Removed` (stream-local state).

The first four are pure relational invariants that Z3 handles easily; the
fifth is an inductive property of the stream protocol.

---

RECON-COMPLETE
