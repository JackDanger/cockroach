# Recon: CockroachDB range leases

Target: pin 11147ab57483aac4bd8bf18193ff0492f409db6, `crdb/` checkout (master == pin, clean).
Primary file: `crdb/pkg/kv/kvserver/replica_range_lease.go` (1705 lines).

## TL;DR model-able surface

- The range lease is ONE replicated state variable (`ReplicaState.Lease`) applied through Raft;
  every acquire/extend/transfer is a Raft command whose safety relies on (a) sequence-number
  compare-and-swap enforced below Raft at apply time (`kvserverbase/forced_error.go:127-240`),
  (b) above-raft and in-raft-proposal-buffer verify passes (`leases/verify.go:80`, `replica_proposal_buf.go:582`),
  (c) interval-disjointness rules baked at construction (`leases/build.go:712-726`, `:220-232`).
- Lease kinds: `LeaseExpiration` (deadline in lease record), `LeaseEpoch` (deadline inherited
  from node liveness record), `LeaseLeader` (deadline = max(MinExpiration, raft LeadSupportUntil
  when term matches)). Type chosen per range in `desiredLeaseType` (`replica_range_lease.go:880-906`).
- Acquisition is leader-only (with narrow exceptions); transfers are cooperative revocations
  under a write latch over the whole range; epoch leases die with their node's liveness epoch.
- The heart of the safety story is an interlocking pair of conditional puts (lease request +
  node liveness heartbeat/epoch-increment) operating on read-then-put values that can go stale —
  the file header calls this out explicitly (`replica_range_lease.go:8-33`).

## 1. Structures and state

### 1.1 The lease record (`roachpb.Lease`) — replicated, one per range
- Fields per lease: `Replica`, `Start`, `Expiration` (expiration type), `MinExpiration`,
  `Epoch` (epoch lease), `Term` (leader lease), `ConceptualExpiration`-equivalents;
  `ProposedTS`; `AcquisitionType` (Request|Transfer); `Sequence`.
  Model shape: `leases/lease.proto` fields consumed via `leases/build.go:316-337` (NextLease per type).
- Applied state lives in `r.shMu.state.Lease` (`replica_proposal.go:469`), guarded by `repl.mu`
  (in-mem) and written via `MakeStateLoader(rec).SetLeaseBlind` (`batcheval/cmd_lease.go:103-105`).

### 1.2 LeaseStatus / LeaseState — the validity calculus
- `leases.Status(...)`: pure function (lease, now, requestTS, minProposedTS, raft status,
  node liveness) -> state in {ERROR, EXPIRED, PROSCRIBED, UNUSABLE, VALID}
  (`leases/status.go:100`, states assigned `status.go:204-213`).
  - epoch lease: liveness record fetched by `lease.Replica.NodeID`; ERROR if missing or
    `l.Epoch < lease.Epoch` (`leases/status.go:113-134`); expiration = max(MinExpiration,
    liveness.Expiration iff epochs match) (`kvserverpb/lease_status.go:33-43`).
  - leader lease: `LeaderSupport{Term: raft.Term, LeadSupportUntil}` for the local holder
    (`leases/status.go:146-193`); expiration = max(MinExpiration, LeadSupportUntil iff
    `lease.Term == support.Term`) (`kvserverpb/lease_status.go:34-48`).
  - Ordering matters and has bitten upstream (issue cited at `leases/status.go:197-199`):
    EXPIRED > PROSCRIBED > UNUSABLE > VALID precedence (`status.go:204-213`).
  - Stasis period: requests within `MaxOffset` of expiration are UNUSABLE (`status.go:61-99`,
    `stasis` computed `status.go:200`); linearizability rationale at `status.go:78-99`.

### 1.3 pendingLeaseRequest — per-replica singleflight state (in `repl.mu`)
- `nextLease` + waiter handle set (`replica_range_lease.go:259-356`);
  `AcquisitionInProgress` = next is local && prev is not (`:280-298`);
  `TransferInProgress` = next is remote (`:301-312`); join semantics `InitOrJoinRequest`
  (`:328-473`); explicit "different request in progress" rejection (`:341-346`).

### 1.4 Node liveness record — epoch-tracking per node
- `Epoch`, `Expiration`, `Draining`, `NodeID`; `IsLive` is timestamp-vs-Expiration
  (`livenesspb/liveness.go:37-49` in upstream liveness package). Stored in the node-liveness
  KV range; conditional-put update loop `heartbeatInternal`, epoch increment `IncrementEpoch`
  — both semaphore-serialized per node. Draining state prevents lease transfers to the
  draining node and triggers lease handoff before the node is removed from the cluster
  (`client_replica_test.go:1831-1910`, `node_liveness_test.go:1057-1154`).

### 1.5 Lock/partition scheme
- `repl.mu` guards lease, pendingLeaseRequest, minLeaseProposedTS, minValidObservedTimestamp;
  `raftMu` serializes application; spanlatches serialize TransferLease against all user
  requests (write latch over every addressable key, `batcheval/cmd_lease_transfer.go:25-54`).
- Node liveness writes take range latches on the liveness span; heartbeats bent through
  the same KV machinery.

## 2. Lease type selection: epoch vs expiration vs leader

- `requiresExpirationLease`: always expiration for ranges at/below the node liveness span
  (avoids circular dependency: acquiring an epoch lease needs liveness KV writes, which need
  the lease) (`replica_range_lease.go:851-857`).
- `ExpirationLeasesOnly` cluster setting + replica-count cap
  (`replica_range_lease.go:84-96`, `:120-134`); `shouldUseExpirationLease` combines both
  (`:862-878`).
- `desiredLeaseType` = Expiration | (Leader if fortification+setting) | Epoch
  (`:880-906`); `SupportFromEnabled` gates leader leases (`replica_store_liveness.go:96-103`,
  fraction setting `:16-31`).
- Construction-time type decision `leaseType` (`leases/build.go:370-410`):
  transfers produce *expiration* leases when `TransferExpirationLeases` (default true,
  `replica_range_lease.go:76-82`) or when the target "prefers leader leases but is not yet
  raft leader" (`build.go:378-410`) — deliberate downgrade so a botched transfer self-expires.
- Durations: lease 6s default, renewal = 50% (`pkg/base/config.go:198-224`), renewal-window
  math `RangeLeaseRenewalDuration` (`base/config.go:827-841`), liveness active=renewal
  fractions (`base/config.go:849-856`), liveness heartbeat tick at
  `threshold - renewal` (`liveness/liveness.go:654`).
- Validation per type (`leases/build.go:735-762`, `:763-786`).

## 3. Acquisition path (on or near the raft leader)

End-to-end chain, each step cited:

1. **Tick/serve trigger** `(*Replica).tick`: computes `leaseStatus`, then `shouldRequestLeaseRLocked`
   (leader-only for EXPIRED (`replica_raft.go:1470-1479`, `replica_range_lease.go:1570-1576`),
   self-only for PROSCRIBED (`:1578-1583`), renewal when within renewal window or wrong type
   (`:1585-1601`)) -> `requestLeaseLocked` bounded by `eagerLeaseAcquisitionLimiter`
   (concurrency setting `replica_range_lease.go:136-149`).
2. **Request-side fast path** `leaseGoodToGoRLocked` four outcomes (request-too-far / INVALID /
   NLHE-redirect / all-good; `replica_range_lease.go:1189-1264`); `checkRequestTime` bounds
   request timestamps to lease-renewal horizon (`:1133-1187`).
3. **Slow path** `redirectOnOrAcquireLeaseForRequest` (`:1325-1440`): wait for in-progress
   transfer (`:1367-1369`), state machine over LeaseState (`:1374-1454`), wait on the joinable
   handle (`:1460-1560`); handles AmbiguousResult (applied via snapshot) and
   LeaseRejectedError-lost-the-race recovery (`:1500-1526`).
4. **Above-raft verify** `InitOrJoinRequest` -> `leases.VerifyAndBuild` (`:369-377`,
   `leases/build.go:297-313`); classification Acquisition/Extension/Transfer/Remote
   (`build.go:153-163`); validation invariants (acquisition only from expired prev lease,
   `build.go:220-232`; liveness-set iff epoch, `:234-242`; expired-flag agreement, `:244-252`).
5. **Safety verify** `leases.Verify` dispatch (`leases/verify.go:80-91`):
   - `verifyAcquisition` (`verify.go:93-226`): follower must not propose a non-extension
     acquisition; exceptions: testing knob `AllowLeaseProposalWhenNotLeader`
     (`replica_range_lease.go:829` settings struct, knob `store.cfg.TestingKnobs.AllowLeaseRequestProposalsWhenNotLeader`),
     single-replica range (`verify.go:111-127`), known-but-ineligible leader
     (`verify.go:160-186`); NLHE redirect to the leader (+ speculative lease hint) otherwise;
     fatalf on perceived-inconsistent raft state (`verify.go:104-107`).
   - `verifyExtension` (`verify.go:228-240`): trivial when lease live; degraded to
     acquisition-check when prev lease expired.
   - `verifyTransfer` (`verify.go:242-336`): reject on target send-queue (RACv2 stats,
     `NewLeaseTransferRejectedBecauseTargetHasSendQueueError`, `leases/errors.go:33-46`)
     or on `raftutil.ReplicaMayNeedSnapshot` (`verify.go:314-335`,
     `raftutil/util.go:127-176`). These are the airtight, under-latches checks; above-raft
     versions are best-effort by design (`replica_range_lease.go:361-377`).
6. **Build** next lease: types at `build.go:316-368` (expiration: now+duration forwarded past
   prev expiration `:488-495`; epoch: liveness record must exist & epoch != 0 `:497-509`;
   leader: term from raft status `:560-576`, MinExpiration = now + FortificationGracePeriod
   forwarded past prev expiration `:511-558` — the MinExpiration is the disaggregated
   safety floor for leader leases, comment `build.go:525-537`). Start-time backdating rules
   `leaseStart` (`build.go:438-486`): extensions may overlap; acquisitions must start AFTER
   `PrevLeaseExpiration` when prev was expiration-based (`:475-481`) or are asserted with
   epoch-increment precondition (`build.go:220-232`).
7. **Proposal** `RequestLeaseRequest`/`TransferLeaseRequest` via `requestLeaseAsync`
   (`replica_range_lease.go:474-546`): bypasses admission control and (for RequestLease) the
   circuit breaker (`:640-668`), heartbeat/epoch increment of node liveness first if demanded
   (`:552-646`).
8. **Below-raft rejection** `propBuf.maybeRejectUnsafeProposalLocked`
   (`replica_proposal_buf.go:582-660`) -> `verifyLeaseRequestSafetyRLocked`
   (`:1167-1204`) -> same `leases.Verify`; on follower-lease-redirect maybe campaigns
   (`shouldCampaignOnLeaseRequestRedirect`, `replica_raft.go:2476-2518`).
9. **Apply-time CAS**: `checkForcedError` rejects a proposal whose `ProposerLeaseSequence`
   != applied lease sequence, or whose `PrevLeaseProposal` timestamp no longer matches
   (`kvserverbase/forced_error.go:127-181`), returns `LeaseRejectedError{Existing,Requested}`
   for lease requests (`:183-200`) or NotLeaseHolderError for normal commands (`:201-216`);
   lease requests target a replica that must still be in the descriptor (`:203-220`).
   2 more gates: `RequestLease` eval checks `CheckCanReceiveLease` (voter/demoting rules,
   `batcheval/cmd_lease_request.go:58-68`, `pkg/roachpb/metadata_replicas.go:545-585`) and
   type-switch revoke-forward (`cmd_lease_request.go:73-96`).
10. **Post-apply** `leasePostApplyLocked` (`replica_proposal.go:346-596`): sequence
    monotonicity fatals (`:348-371`), merge watch + clock-forward (cooperative-transfer
    note `pkg/util/hlc/doc.go` via `:404-412`), `minValidObservedTimestamp` forward
    (`:417-421`), read-summary replay into timestamp cache (`:426-444`), install lease
    (`:465-469`), expiration->epoch/leader upgrade if desired type changed (`:486-500`),
    leader->leaseholder leadership transfer (`:505-510`), leaseholder store registry
    (`:584-587`), preference-violation enqueue (`:560-578`).

### 3.1 Acquisition safety claims (verified in `leases/verify.go`)

- **C1. Leader-only proposal** (with exceptions): When the local replica knows the Raft leader,
  it must be the leader to propose a non-extension lease acquisition (`verify.go:111-127`,
  `:160-186`, `:207-226`). Exceptions: testing knob `AllowLeaseProposalWhenNotLeader`
  (`replica_range_lease.go:829`), single-replica range (`verify.go:111-127`), or leader is
  known but ineligible (`verify.go:160-186`).
- **C2. No interleaved lease conflicts**: `VerifyAndBuild` enforces `PrevLeaseExpired` iff
  `build.go:220-232`; `PrevLeaseNodeLiveness` set only for epoch leases (`:234-242`);
  computed `PrevLeaseExpired` matches provided flag (`:244-252`).
- **C3. Interval disjointness**: `leaseStart` at `build.go:438-486` ensures new lease
  `Start` > `PrevLeaseExpiration` for acquisitions; extensions may overlap per
  `build.go:712-726`.
- **C4. One valid holder at a time**: The sequence-CAS at apply time (`forced_error.go:127-240`)
  and prev-lease-check (`:172-200`) guarantee at most one lease sequence is applied,
  enforcing that only one replica holds a valid lease at any given time.
- **C5. Double-lease prevention (LeaseRequest)**: Same pattern as `LeaseLimitSafe` — the
  proposal buffer check (`replica_proposal_buf.go:582-660`) rejects proposals whose
  `ProposerLeaseSequence` != applied lease sequence or whose `PrevLeaseProposal` timestamp
  no longer matches (`forced_error.go:172-181`, `:196-200`).

## 4. Transfer handoff (cooperative)

- `AdminTransferLease` driver loop (`replica_range_lease.go:952-1097`): must be current
  holder (`:986-989`); target must be `desc.GetReplicaDescriptor(target)` (`:992-995`);
  waits out in-progress extensions (`:997-1010`); retries snapshot/sendqueue rejections
  ~6s backoff (`:1021-1060`); fetches RACv2 `SendStreamStats` BEFORE taking repl.mu
  (lock-order dependency, `:962-967`,`:1024-1039`).
- Transfer flow (per `TransferLease` eval at `batcheval/cmd_lease_transfer.go:38-107`):
  1. Checks `CheckCanReceiveLease` (`:46-52`).
  2. **Revoke** current lease (`cArgs.EvalCtx.RevokeLease(ctx, prevLease.Sequence)`,
     `:63-72`); revocation makes future `leaseStatus` calls return `PROSCRIBED`
     (`replica_range_lease.go:1230-1237`).
  3. **Forward** new lease `Start` to current clock reading (`:74-79`).
  4. Assert `newLease.Sequence > prevLease.Sequence` (`:81-85`).
  5. Evaluate with `evalNewLease` (`:88-92`).
- Interlock with raft leadership (`replica_range_lease.go:952-1097`):
  - `AdminTransferLease` requires the repl to hold the lease currently; it is the
    leaseholder that initiates the handoff, then waits for the target to take over.
  - The transfer is proposed as a Leader lease when desired type is Leader, but during
    the transfer the outgoing holder has already revoked its lease, so the new holder
    must apply the transfer before it can serve — this ensures the transferer and
    transferee never hold overlapping valid leases.
  - Transfer completion implies the new leaseholder will have the raft leadership
    collocated (per the `LeaderLease` type and the `LeaderFollowsLeaseholder` setting),
    but the code does *not* enforce this — it's a consequence of the lease type selection
    (`replica_range_lease.go:880-906`) and post-apply leadership migration
    (`replica_proposal.go:505-510`).

### 4.1 Transfer safety claims

- **T1. Transferer never strands**: `TransferLease` eval revokes the current lease *before*
  evaluating the new lease (`batcheval/cmd_lease_transfer.go:63-72`). If the transfer fails
  after revocation, the outgoing holder attempts to re-acquire via a new `RequestLease`
  (`replica_range_lease.go:1500-1526`). The transferer's old lease is invalidated, but the
  code recovers by requesting a new lease.
- **T2. At most one valid leaseholder**: The same sequence-CAS protection that applies to
  acquisitions (`forced_error.go:127-240`) also governs transfers. The `ProposerLeaseSequence`
  and `PrevLeaseProposal` checks (`:154-200`) ensure the transfer proposal is evaluated under
  the same lease under which it was proposed. If multiple transfers are proposed concurrently,
  only one will succeed.
- **T3. Target must be caught up**: The airtight transfer protection occurs at the proposal
  buffer layer (`replica_proposal_buf.go:582-660`), when the local Raft leader is known.
  `verifyTransfer` (`leases/verify.go:242-336`) rejects if the target has a send queue or
  needs a snapshot (`NewLeaseTransferRejectedBecauseTargetHasSendQueueError`,
  `NewLeaseTransferRejectedBecauseTargetMayNeedSnapshotError`, `leases/errors.go:33-46`,
  `raftutil/util.go:127-176`). These checks prevent transferring to replicas that would
  cause proportional unavailability while catching up.

## 5. Interleaving with node drain (Draining)

- A draining node's liveness record sets `Draining=true` (`livenesspb/liveness.go:37-49`);
  this prevents lease transfers to the draining node (the allocator filters draining nodes,
  and `AdminTransferLease` will eventually fail if the target is draining because its
  liveness record indicates it is no longer live enough to hold a lease).
- `SetDraining` triggerslease transfers *away* from the draining node before it is removed
  from the cluster. Tests verify that a draining store attempts to transfer its leases
  (`client_replica_test.go:1831-1910`).
- The draining state does NOT directly impact lease validity checks in `leases.Status`
  — validity is based on liveness expiration and epoch match, not the Draining flag.
  However, the allocator and transfer logic honor drain state to prevent new leases
  from being assigned to draining nodes.
- Concurrency: lease extension proposals while draining are allowed (the current holder
  must maintain its lease until it finishes draining), but new acquisitions are blocked
  because the node is removed from allocator consideration and the liveness record may
  be marked as not live enough for a new lease.

## 6. Slot recycling and single-lease guarantee

- **S1. At most one valid leaseholder**: Each lease carries a monotonically increasing
  `Sequence` number. The apply-time CAS (`forced_error.go:127-240`) compares the
  `ProposerLeaseSequence` field in the Raft command against the currently applied lease's
  sequence. Only when they match does the proposal proceed. This guarantees that even if
  multiple lease requests are in flight (due to Raft reordering or ambiguous results),
  only one per sequence number can apply. The `PrevLeaseProposal` timestamp check
  (`:172-181`) further prevents reapplication of expired requests.
- **S2. Transfer never strands the range**: As noted in T2, the transfer protocol
  (`batcheval/cmd_lease_transfer.go:63-72`) revokes the current lease before applying
  the new one. If the transfer fails after revocation, the outgoing holder attempts to
  re-acquire. The code path `redirectOnOrAcquireLeaseForRequest` handles
  `LeaseRejectedError` and retries the acquisition (`replica_range_lease.go:1500-1526`).
  This ensures the range always has a leaseholder (eventually).
- **S3. Slot recycling**: The `pendingLeaseRequest` struct holds at most one pending
  request (`nextLease`). `InitOrJoinRequest` either creates a new handle or joins an
  existing one for the same target (`:328-346`). Parallel transfers to different targets
  are rejected explicitly (`:341-346`). Concurrency among different replicas (on the
  same range) is disallowed because all proposals pass through the same per-range Raft
  group.

## 7. Sizing and abstraction notes

- **Range size**: 1 replica (single-replica range tests, `verify.go:111-127` allows
  non-leader lease acquisition), typical production: 3-5 replicas.
- **Replica count**: 2-5 voter replicas per range (production default 3).
- **Epoch**: one per node (node liveness record); epoch increments are per-node, not
  per-range, so epoch-based leases on the same node share epoch semantics.
- **Ticks**: lease status is recomputed on each Raft tick (roughly every 1s); the
  tick path drives eager acquisitions when the lease is EXPIRED or PROSCRIBED
  (`replica_range_lease.go:1570-1601`).
- **Abstraction notes**:
  - The lease is a single replicated state variable managed through the Raft command
    pipeline. The client does not track leases; all coordination happens via Raft.
  - The `leases/` package (`build.go`, `verify.go`, `status.go`) provides pure
    functions over the lease record and external state (liveness, raft status),
    isolating the validity and construction logic from the replica state machine.
  - The `pendingLeaseRequest` implements a singleflight over the per-replica pending
    request queue, deduplicating concurrent requests for the same target.
  - The `MinExpiration` field in epoch/leader leases decouples the harddeadline
    (liveness expiration or raft fortification support) from the softdeadline
    (`Expiration` for expiration leases) used for stasis window calculations.
  - The stasis period (`leases/status.go:61-99`, `stasis` computed `status.go:200`)
  - The stasis period ensures linearizability by disallowing requests close to
    expiration that might fall into the stasis window and observe a lease change.

## 8. Summary of key invariants (verified)

| Invariant | Location | Notes |
|-----------|----------|-------|
| **at most one valid leaseholder** | `forced_error.go:127-240`, `leases/verify.go` | Sequence CAS at apply time + verify checks |
| **transferer never strands** | `batcheval/cmd_lease_transfer.go:63-72`, `replica_range_lease.go:1500-1526` | Revoke before apply; retry on rejection |
| **no interleaved lease conflicts** | `leases/build.go:220-252` | PrevLeaseExpired, liveness-set, computed match |
| **interval disjointness** | `leases/build.go:475-486`, `:712-726` | Acquisitions start > prev expiration; extensions may overlap |
| **leader-only acquisition** | `leases/verify.go:111-226` | With single-replica, testing-knob, ineligible-leader exceptions |

RECON-COMPLETE
