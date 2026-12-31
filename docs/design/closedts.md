# Design: closedts.dg — closed timestamps (container + side-transport)

Model file: `danger/closedts.dg`. Seed facts: `danger/closedts.proof`
(cookbook §3: a `.dg` seed is silently ignored).
Recon: `docs/recon/closedts.md`. Pin: `crdb` @ `11147ab57483aac4cbd8bf18193ff0492f409db6`.
Idioms: `~/danger/examples/postgres_group.dg` (param/model blocks, lemma ladder,
bug variants with `expect`), `~/danger/examples/quorum_ack.dg` (leader fan-out,
per-receiver state).

## 1. Scope and abstractions (named, per cookbook §4)

In scope: the per-replica `sidetransportAccess` container (`cur`/`next`),
`Replica.BumpSideTransportClosed`'s gate chain, the sender publish round
(snapshot/delta discipline), the receiver `processUpdate` + per-range forward,
and the reader-side `get` promotion. The Raft transport appears only as the
LAI/closed-ts source that drives gating.

Abstracted away (each named here, and again in the model header):
- **Policies**: 19 buckets collapsed to 2 — `LAG` (policy 0) and `LEAD` (policy 1)
  (`ctpb/service.proto:39-80`; recon §6). Target computation `TargetForPolicy`
  (`closedts/policy.go:106-124`) becomes: LAG → `now - 1`, LEAD → `now + 1`,
  on a bounded logical clock.
- **Timestamps**: HLC collapsed to a logical counter `0..TS_CAP`; only ordering
  matters (recon §6).
- **LAI**: values `0..LAI_CAP`; lai 0 doubles as Go's "empty" sentinel
  (`replica_closedts.go:266-269` tests `lai != 0`).
- **updatesBuf / rpcConn / taskpacer** (`sidetransport/sender.go:559-605,856-1020`):
  the 50-deep delta buffer and reconnect re-snapshot collapse into Danger's
  default FIFO-per-sender mailbox, which already gives ordered delivery and the
  seqnum discipline the receiver asserts (`sidetransport/receiver.go:283-287`).
  Stream teardown/re-snapshot is out of scope for v1 (see Risks in findings hand-off).
- **Lease/merge/destroyed dynamics**: fail reasons
  (`sidetransport/sender.go:188-213`) are `choose` branches on the bump path,
  not simulated state machines.
- **evalTracker**: `Tracker.LowerBound` (`closedts/tracker/tracker.go:29-73`)
  becomes one boolean per range: "a request is evaluating at or below target".
- **Cross-store same-node followers** (`sender.go:420-429`): one replica per
  (range, node); the leaseholder's own replica is bumped directly with
  `knownApplied=true` (`replica_closedts.go:138-142`).

## 2. Params

    param NODES:   u64 = 2;   // model: 2..3; leaseholder of range r = node r % NODES (static, postgres_group's leader_member idiom)
    param RANGES:  u64 = 2;   // model: 1..2 (rts cap; recon §6 allows 3, deferred to the named model)
    param TS_CAP:  u64 = 3;   // logical timestamps 0..3
    param LAI_CAP: u64 = 2;   // lai 0..2 (recon §6: depth of evaluating writes)
    param ROUNDS:  u64 = 2;   // publish rounds per sender; bounds in-flight messages (postgres_group's ROUNDS idiom)

    model smoke { NODES = 2; RANGES = 1; ROUNDS = 1; TS_CAP = 2; LAI_CAP = 1; }
    model       { NODES = 2; RANGES = 2; ROUNDS = 2; TS_CAP = 3; LAI_CAP = 2;
                  constraint NODES < 4; constraint RANGES < 3;
                  constraint TS_CAP < 5; constraint LAI_CAP < 3; constraint ROUNDS < 4; }
    model three { NODES = 3; RANGES = 2; ROUNDS = 2; TS_CAP = 3; LAI_CAP = 2; }  // prove-tier only, like postgres_group's threeproc

## 3. State

Per (range r, node n) replica — one `Mutex<Container>` mirror of
`sidetransportAccess` (`replica_closedts.go:189-207`); the container's own
RWMutex (`:197`) means `get`/`forward` interleave freely with replica.mu work:

    cur_ts, cur_lai      // mu.cur (lai 0 = empty)
    next_ts, next_lai    // mu.next

Per range r, leaseholder-side shared words (written only by leaseholder[r],
read under the bump gate chain):

    applied_lai[r]     // r.shMu.state.LeaseAppliedIndex (replica_closedts.go:87)
    assigned_closed[r] // propBuf.assignedClosedTimestamp (replica_proposal_buf.go:1000-1015)
    raft_closed[r]     // r.mu.state.RaftClosedTimestamp (replica_app_batch.go:650-682)
    eval_below[r]      // evalTracker.LowerBound <= target abstraction (tracker.go:29-73)
    inflight[r]        // len(r.mu.proposals)>0 || applyingEntries (replica_closedts.go:117-127)
    now                // shared logical clock, advanced by sender rounds

Per sender node n (`Sender.trackedMu`, `sender.go:99-111`):

    s_tracked[n][r] = {present, lai, policy}
    s_last_closed[n][2]     // lastClosed per policy bucket
    s_seq[n]                // lastSeqNum (sender.go:353-357)

Per receiver node n, one stream per sender (`incomingStream.mu.streamState`,
`receiver.go:177-192`):

    r_tracked[n][r] = {present, lai, policy}   // single remote sender while NODES=2; indexed [sender] when NODES=3
    r_last_closed[n][2]
    r_last_seq[n]

Messages (default FIFO mailbox on `receiver[n]` — matches the gRPC stream's
ordered, reliable delivery; `receiver.go:283-287` asserts the seq discipline):

    enum Wire { Update { seq: u64, snapshot: bool,
                         removed: [bool; RANGES],              // sender.go:400-406
                         added_lai: [u64; RANGES],             // 0 = absent; sender.go:432-462
                         added_pol: [u64; RANGES],
                         closed: [u64; 2] } }                 // lastClosed per policy

Ghost: `served[r]` (last ts a reader served for range r) for the
never-regresses-across-gets claim (`replica_closedts.go:304-312` doc comment).

## 4. Procs

    proc leaseholder[r in 0..RANGES]            // one per range, on its leaseholder node
    proc sender[n in 0..NODES]                  // ROUNDS publish rounds
    proc receiver[n in 0..NODES] daemon         // mailbox consumer
    proc reader[r in 0..RANGES]                 // follower-read consumer of get()

## 5. Transitions (each cites the C)

- **T1 raft_flush** — `leaseholder[r]`: pick target = min(now, assigned floor),
  forward `assigned_closed[r]` (propBuf flush/insert path,
  `replica_proposal_buf.go:762-811`); nondeterministically toggle
  `eval_below[r]` / `inflight[r]` between rounds (evaluation/proposal churn,
  `replica_closedts.go:117-136`).
- **T2 raft_apply** — `leaseholder[r]`: if `applied_lai[r] < LAI_CAP`,
  `applied_lai[r] += 1` and forward `raft_closed[r]` from the carried command
  footer — forward-only, the `ReportOrPanic` regression check of
  `replica_app_batch.go:650-682` and the trivial-result overwrite of
  `app_batch.go:278-282`.
- **T3 bump_gates** — inside `sender[n]`'s round, per locally-leaseheld range:
  the ordered fail chain of `BumpSideTransportClosed`
  (`replica_closedts.go:83-136`): destroyed → invalid lease →
  lease-expiration → merge → `inflight[r]` → `eval_below[r]` via
  `MaybeForwardClosedLocked` (`replica_proposal_buf.go:1000-1015`, which also
  refuses `target <= assigned_closed[r]` — the no-publish-regression gate).
  First five reasons are `choose` branches (variant-injectable); the last two
  read real model state.
- **T4 container_forward** — shared helper `forward(c, ts, lai, known_applied)`
  implementing `sidetransportAccess.forward` verbatim
  (`replica_closedts.go:260-291`): `assertNoRegression` on cur and next
  (`:264-273`, predicate `regression` at `:225-236`); `up.lai <= cur.lai`
  reclassifies to known-applied (`:275-278`); known-applied merges into cur and
  clears a dominated next (`:279-286`); otherwise merges into next
  (`:287-289`); `merge` at `:238-246`.
- **T5 publish_round** — `sender[n]`: `s_seq[n] += 1`;
  `snapshot = (seq == 1)` (`sender.go:353-357`); target per policy bucket
  (`:359-377` via `TargetForPolicy`, `policy.go:106-124`); ranges no longer
  leaseheld → `removed` + untrack (`:400-406`); on T3 success, explicit
  `AddedOrUpdated` iff newly tracked / lai advanced / policy changed, else
  implicit (`:432-462`); update `s_last_closed`; `send Wire::Update` to every
  other node (`:503` Push → conn fan-out `:944-1020`).
- **T6 receive_process** — `receiver[n]` arm: `processUpdate`
  (`receiver.go:235-303`): for `removed` ranges, forward last-known
  (ts, lai) to the local container BEFORE consuming the message
  (`:251-269`, deadlock-avoidance RLock comment included as a model comment);
  snapshot re-initializes stream state (`:279-282`); assert
  `seq == r_last_seq + 1` (`:283-287` — engine assertion, the Go `Fatalf`);
  apply added/removed/closedTimestamps (`:291-303`).
- **T7 follower_apply** — `receiver[n]`: for each added-or-implicit range,
  T4 with `known_applied = false`
  (`Stores.ForwardSideTransportClosedTimestampForRange`,
  `receiver.go:201-207` → `stores.go:124-136` →
  `Replica.ForwardSideTransportClosedTimestamp`, `replica_closedts.go:166-172`).
  Simplification: the Go code forwards on the following consume; folding it
  into T6's arm is sound because both run under the same stream lock.
- **T8 get_serve** — `reader[r]`: on the local replica's container, `get` with
  `appliedLAI = applied_lai[r]` (callers may pass a stale lower value,
  `replica_closedts.go:309-313`): sufficient short-circuit (`:324-327`);
  promote next→cur via T4(known_applied=true) iff `next.lai <= appliedLAI`
  (`:329-341`); else consult receiver stream state and forward-merge with
  `knownApplied = recLAI <= appliedLAI` (`:348-367`); ghost-record
  `served[r]`.

## 6. Invariant ladder (declaration order = prove consumption order, cookbook §3)

- **L1 `container_shape`** (lemma): per container, next empty ∨
  `next_lai > cur_lai` ∨ (`next_lai == cur_lai` ∧ `next_ts >= cur_ts`).
  Purely local to T4 merge semantics (`replica_closedts.go:238-246`).
- **L2 `lai_gating`** (lemma, by L1): per container, `cur_lai <= applied_lai[r]`
  — cur never carries an LAI the local replica hasn't applied. Sources:
  T3/T4 known-applied path (`replica_closedts.go:138-142,275-286`) and T8's
  promotion guard (`:333-341`). This IS recon claim 4 ("no advance beyond
  applied").
- **L3 `no_regression`** (transition, by L1): across every T4 step, the
  (lai, ts) pair never satisfies `regression(old, new)`
  (`replica_closedts.go:225-236`); within one lai, `cur_ts` is forward-only.
  Recon claims 1+5 — the engine stands in for the `log.KvExec.Fatalf` at
  `:294-299`.
- **L4 `follower_leq_leaseholder`** (invariant, by L2 L3): per range, every
  follower container's `cur_ts <= ` the leaseholder container's `cur_ts`.
  Inductive through the publish gate: T5 only publishes targets that passed
  `MaybeForwardClosedLocked` (`replica_proposal_buf.go:1000-1015`) and were
  merged into the leader's own cur (`replica_closedts.go:140-142`); T6/T7
  deliver a subset of what was published. Recon claim 2.
- **L5 `stream_consistent`** (invariant, by L3): `r_tracked[n][r]` present ⇒
  the last update the sender published for r named the same (lai, policy);
  tracked shrinks only via explicit `removed` (`sender.go:400-406,432-462`;
  `receiver.go:220-258`).

## 7. Sizing projection

**State count estimate** (exhaustive tier, `NODES=2, RANGES=2, TS_CAP=3, LAI_CAP=2`):
- Container state: 2 replicas × 2 ranges × 2 timestamps × 3 LAI × 3 TS × 3 LAI × 3 TS ≈ 648
- Leaseholder shared: 2 ranges × (LAI 3 + ts 3 + ts 3 + bool 2 + bool 2 + ts 3) ≈ 24
- Sender state: 2 nodes × (tracked 2 × 3 × 3 + lastClosed 2 × 3 + seq 3) ≈ 126
- Receiver state: 2 nodes × 1 stream × (tracked 2 × 3 × 3 + lastClosed 2 × 3 + seq 3) ≈ 126
- Per-message ghost `served`: 2 ranges × 3 ts ≈ 6
- **Total order of 10^3 states** — well below the 100k default.

**Why exhaust first**: With capped containers (next can exceed cur by at most one
LAI step due to T4's known-applied path), and a LAI depth of 2, the container's
two records hold ≤ 9 combinations each, not 81; and the per-policy timestamp
pairs (last_closed in sender/receiver) use only 3 values. The full model with
`NODES<4, RANGES<3, TS_CAP<5, LAI_CAP<3, ROUNDS<4` stays under 1M states.

## 8. Engine commands (to run the model once written)

    # syntax check + exhaust tier
    danger test danger/closedts.dg

    # exhaust with larger bounds (NODES=3, RANGES=2, RS=2, TS=3, LAI=2)
    danger check danger/closedts.dg --model three

    # induction tier — prove all claims for all parameter settings
    DANGER_PROVE_WORK=1000000000 danger prove danger/closedts.dg

    # per-claim iteration — if claim L4 fails, iterate on it
    DANGER_PROVE_WORK=1000000000 danger prove danger/closedts.dg --only L4

    # audit — find claims the model does not cover
    danger audit danger/closedts.dg

## 9. Risks and future work

1. **Msg seqnum wraparound** (`sender.go:353-357`): seqnum resets on stream
   teardown; the model's `r_last_seq` has no bound, so a stream that lives
   beyond 2^64 updates would overflow. In practice restarts re-snapshot, but
   v1 omits that loop.
2. **Stream teardown** (`sender.go:856-1020`, `cleanupStream`): conns fall back
   to snapshot on seq gap; modeling the re-snapshot handshake adds a state
   dimension (`sender.reconnecting`, `receiver.snapshot_expected`) that v1
   defers.
3. **Per-policy buckets**: recon uses 2 policies; the wire protocol supports
   19. Collapsing to two (LAG, LEAD) is correct for the claims, but if future
   analysis needs latency buckets, this abstraction tightens or a new model
   must branch.
4. **Cross-store same-node followers** (`sender.go:420-429`): the real code
   maintains per-store replicas on the same node; the model's static assignment
   `leaseholder[r] = r % NODES` conflates store and node. This mismatch is
   harmless for the claims, but a model of multi-store node-local replication
   would need separate IDs.

---

DESIGN-COMPLETE
