<!-- task T20 status=done title="Design: leases.dg" agent=planner batch=2026-12-31T17:48:56.217Z bytes=12213 -->
All citations verified. Note on process: I'm a read-only planner (no write tools), so per the P1 protocol in `port/findings.md:25-29` ("subagents that produce a FILE must also WRITE it themselves — use workers"), the full document text below must be written to `docs/design/leases.md` by the orchestrating worker. It is complete and self-contained.

---

# Design: CockroachDB range leases → `danger/leases.dg`

Target: pin 11147ab57483aac4bd8bf18193ff0492f409db6 (`crdb/`, clean).
Recon: `docs/recon/leases.md`. Idioms: `~/danger/examples/postgres_releaseprocess.dg`
(two-phase release + window-marker pattern), `~/danger/docs/syntax-v3.md` (v3 grammar:
`cas x: old => new`, `send to t: m;`, `aux`, `leads_to`), `docs/PORT-COOKBOOK.md`
(sizing-first, lemma ladder, fidelity rules).

## 1. What the model is about

The range lease is ONE replicated state variable (`ReplicaState.Lease`) applied through
Raft. Raft itself is abstracted to an *abstract consensus value with asynchronous,
possibly-reordered application*: proposals are built above Raft (PRE-PROPOSE verify),
race into an apply step whose compare-and-swap gates acceptance (sequence CAS), and a
POST-APPLY step installs the winner on each replica's own applied view. The safety
story is entirely in (a) the PRE-PROPOSE verify passes (`leases/verify.go:80-91`),
(b) construction-time interval rules (`leases/build.go:712-730`),
(c) the apply-time CAS (`kvserverbase/forced_error.go:127-200`), and
(d) the status calculus that decides who may serve (`leases/status.go:100-215`).
Consensus agreement itself is assumed (modeled, not re-proven): one committed value,
applied per-replica with lag.

## 2. Params

    param N:      usize = 2..3;   // voter replicas of one range (smoke 2; recon §7)
    param SEQ:    u64   = 2..3;   // lease sequence values (slot-recycling cap, recon §6 S3)
    param EPOCH:  u64   = 2;      // node-liveness epochs (recon §1.4)
    param TICKS:  u64   = 4..6;   // discrete clock ticks per node (smoke 4)
    param SKEW:   u64   = 1;      // max inter-node clock skew in ticks == MaxOffset
    param KINDS:  u64   = 2;      // lease kinds modeled: Expiration | Epoch (Leader omitted, §9)

Times are small tick values; `EXPIRY ∈ {1,2}` ticks past start (lease 6s / renewal 50%
collapsed to the smallest interval that exhibits expiry, stasis and renewal races,
`base/config.go:198-224` cited in recon §2).

## 3. State

    struct Lease {                 // roachpb.Lease reduced to what Status/Build/Verify read
        holder:   u64,             // Replica -> replica index (lease.proto via build.go:316-337)
        kind:     u64,             // 0=Expiration, 1=Epoch (leaseType, build.go:370-410)
        start:    u64,             // Start (build.go:438-486 leaseStart rules)
        expiration: u64,           // expiration-type deadline (Expiration kind)
        min_exp:  u64,             // MinExpiration: safety floor, epoch kind
        epoch:    u64,             // Epoch (epoch kind; liveness epoch, recon §1.1)
        seq:      u64,             // Sequence (recon §1.1)
        proposed_ts: u64,          // ProposedTS — the PrevLeaseProposal CAS key
                                     // (forced_error.go:165-171, recon §3 step 9)
    }

    shared applied: [Lease; N]     // per-replica applied view — consensus value, per-replica
                                   // apply lag (batcheval/cmd_lease.go:103-105 SetLeaseBlind,
                                   // replica_proposal.go:469)
    shared clock:   [u64; N]       // per-node HLC tick, skew-bounded
    shared liveness_epoch:  [u64; N]  // node liveness record Epoch (recon §1.4)
    shared liveness_exp:    [u64; N]  // node liveness record Expiration (tick)
    shared draining:        [bool; N] // liveness Draining flag (recon §5)
    shared raft_leader:     i64    // NONE | replica index (RaftStatus.Lead,
                                   // verify.go:137-140)
    shared min_proposed:    [u64; N]  // minLeaseProposedTS per replica: RevokeLease raises
                                   // it → PROSCRIBED (replica_range_lease.go:1112-1115,
                                   // status.go:205-209)
    shared pending:         [i64; N]  // pendingLeaseRequest singleflight: NONE | target
                                   // (replica_range_lease.go:259-356, :341-346)

    aux ghost_applied_per_seq: [u64; SEQ]  // how many lease commands applied per
                                           // proposer-sequence (CAS claim witness)

### leaseStatus fn (pure, `status.go:100-215` mirrored 1:1)

    fn effective_expiration(l: Lease, node: u64) -> u64
    // expiration kind: l.expiration (status.go:116-117)
    // epoch kind: max(l.min_exp, liveness_exp[node] iff liveness_epoch[node] == l.epoch,
    //   else min_exp alone) (status.go:118-140, kvserverpb/lease_status.go:33-43)
    //   — this is the "min_exp lease vs prev lease" coupling: min_exp is forwarded past
    //     the prev lease's expiration at build time (build.go:488-495, :511-558), so an
    //     epoch lease cannot expire before the lease it replaced.

    fn lease_status(r: u64) -> u64   // reads applied[r], clock[r], min_proposed[r],
                                     // liveness, raft_leader
    // precedence EXPIRED > PROSCRIBED > UNUSABLE > VALID, order is load-bearing
    // (status.go:204-213, issue cited at status.go:197-199):
    //   eff_exp <= now            → EXPIRED    (status.go:204)
    //   owned && proposed_ts < min_proposed[r] → PROSCRIBED (status.go:205-209)
    //   now+SKEW >= eff_exp (stasis window)    → UNUSABLE   (status.go:200, :210-212)
    //   else                                 → VALID      (status.go:213)

## 4. Procs and transitions (each cites the C path)

    proc acquirer[r in 0..N]       // leader-only acquisition + extension path
      1. TICK: compute lease_status(r); act only if EXPIRED-or-PROSCRIBED and
         (raft_leader == r  |  single-replica N==1) — shouldRequestLeaseRLocked
         leader-only gate (replica_raft.go:1470-1479, replica_range_lease.go:1570-1583).
      2. PRE-PROPOSE verify (verifyAcquisition, leases/verify.go:93-226):
         leader known ⇒ must be leader (verify.go:137-140 fatalf ⇒ model asserts
         consistency; :145-147 iAmTheLeader pass; :159-161 single-replica pass;
         else redirect/reject, verify.go:160-226). Liveness-set-iff-epoch and
         prev-expired-flag agreement (build.go:220-252) folded into construction.
      3. BUILD next lease: extension keeps seq (may overlap prev interval,
         build.go:712-720); acquisition seq+1, start >= prev effective expiration
         (build.go:722-730, leaseStart :475-481); epoch acquisition reads liveness
         (build.go:497-509) and forwards min_exp past prev expiration (build.go:511-558).
         Then singleflight: reject if pending[r] set for another target
         (replica_range_lease.go:341-346).
      4. PROPOSE (requestLeaseAsync, replica_range_lease.go:474-546; liveness
         heartbeat/epoch-increment first if demanded, :552-646): enqueue a raft
         command {prev_seq, prev_proposed_ts, new_lease}. Proposals from different
         replicas may reorder arbitrarily (raft) — modeled as nondeterministic
         interleaved apply.
      5. APPLY CAS (checkForcedError, kvserverbase/forced_error.go:127-200):
         reject unless cmd.prev_seq == applied[r].seq (forced_error.go:127-128)
         AND cmd.prev_proposed_ts == applied[r].proposed_ts (forced_error.go:165-171)
         AND holder still in descriptor (forced_error.go:203-220 → always true here).
         LeaseRejectedError on mismatch (forced_error.go:183-200).
      6. POST-APPLY (leasePostApplyLocked, replica_proposal.go:346-596): sequence
         monotonicity (:348-371 → invariant seq_monotone), install into applied[r]
         (:465-469), clock-forward past new lease start (:404-412), desired-type
         upgrade (:486-500 — folded into kind choice at build).

    proc transferer[r in 0..N]     // cooperative handoff, holder-initiated
      1. gate: applied[r] VALID && holder==r && target in descriptor && !draining[target]
         (AdminTransferLease, replica_range_lease.go:952-1097: must hold, :986-995;
         allocator/drain filter, recon §5).
      2. REVOKE: min_proposed[r] = clock[r]+... (RevokeLease,
         replica_range_lease.go:1112-1115; TransferLease eval revokes BEFORE proposing,
         batcheval/cmd_lease_transfer.go:63-72 → lease_status(r) becomes PROSCRIBED).
      3. build transfer lease: seq+1 asserted (cmd_lease_transfer.go:81-85), start
         forwarded to current clock (cmd_lease_transfer.go:74-79); transfer of an
         expiration-kind lease (TransferExpirationLeases default, build.go:378-410).
      4. propose + apply with the same CAS as acquirer step 5-6, but the command
         carries prev_seq = the revoked lease's seq (CAS on the *target's* applied
         view, which lags — forced_error.go:127-200).
      5. recovery: if rejected (LeaseRejectedError), the transferer re-enters the
         acquirer path (redirectOnOrAcquireLeaseForRequest recovery,
         replica_range_lease.go:1500-1526) — the transferer's revoke is permanent.

    proc follower[r in 0..N] daemon   // replay/apply lag: applies committed lease
                                      // commands to applied[r] in any interleaving
                                      // consistent with raft (recon §3 step 3,
                                      // AmbiguousResult handling :1500-1526)
    proc drainer daemon             // node drain: sets draining[n], may bump
                                    // liveness_epoch[n] (epoch leases die with the
                                    // epoch, status.go:120-140) or let liveness_exp
                                    // lapse; models SetDraining handoff (recon §5,
                                    // client_replica_test.go:1831-1910)
    proc clockproc daemon           // advances clock[n] within skew bound SKEW;
                                    // tick path is replica_raft.go:1470-1479

## 5. Invariant ladder (declaration order = lemma consumption order, cookbook §3)

    transition seq_monotone:            // replica_proposal.go:348-371
      forall r in 0..N { applied[r].seq >= old.applied[r].seq }
    lemma cas_rejects_stale:            // forced_error.go:127-128, :165-171
      an apply whose prev_seq/prev_proposed_ts != applied[r] leaves applied[r] unchanged
      (stated as ghost witness: ghost_applied_per_seq[s] <= 1 — sequence CAS prevents
      double-proposal, recon §6 S1)
    transition acquisition_disjoint:    // build.go:722-730, leaseStart :475-481
      an applied acquisition has start >= effective_expiration(old prev lease)
      (min_exp vs prev coupling: epoch successors honor max(min_exp, liveness) floor,
      kvserverpb/lease_status.go:33-43)
    invariant one_valid_holder:         // recon §8; forced_error.go:127-240 + verify.go
      forall a, b in 0..N { !(lease_status(a) == VALID && lease_status(b) == VALID) || a == b }
      — min_exp forwarding + CAS + revoke-before-transfer are what make this inductive;
      expect to need `by` clauses on the two lemmas above.
    invariant leader_when_epoch:        // leaseholder is raft leader for live epoch leases
      forall r in 0..N { !(applied[r].kind == EPOCH && lease_status(r) == VALID)
                         || raft_leader == r || raft_leader == NONE }
      (collocation is a consequence of desiredLeaseType + post-apply transfer,
      replica_range_lease.go:880-906, replica_proposal.go:505-510 — conditioned on
      leader-known; may need a window exemption like releaseprocess.dg window_open)
    property transfer_never_strands:    // recon §4.1 T1, cmd_lease_transfer.go:63-72 +
      transferer-at-REVOKE leads_to (some replica's lease_status VALID)   // :1500-1526
      (weak fairness on acquirer; drainer/crashes outside fairness)

## 6. Variants and expects (danger test)

    variant no_sequence_cas;     // skip forced_error.go:127-171 → double-apply
    variant no_pre_propose;      // skip verify.go:80-91 → no leader gate, no prev-expired check
    variant no_revoke_before_transfer;  // skip cmd_lease_transfer.go:63-72 → transferer holds past revoke
    variant no_min_exp_forward;  // skip build.go:511-558 → epoch lease inherits exact prev expiration
    variant no_epoch_liveness;   // drop liveness dependency → epoch lease never dies
    expect [] => pass;
    expect [no_sequence_cas] => violates one_valid_holder;
    expect [no_pre_propose] => violates one_valid_holder;
    expect [no_revoke_before_transfer] => violates transfer_never_strands;
    expect [no_min_exp_forward] => violates one_valid_holder; // epoch can expire below prev lease
    expect [no_epoch_liveness] => violates leader_when_epoch; // epoch lease outlives its epoch

## 7. Sizing projection

- **N = 3** (typical production replica count), exhaust feasible for small param ranges.
- **SEQ = 3** (slot-recycling cap), smallest non-trivial that catches CAS double-apply.
- **EPOCH = 2**, **TICKS = 4**, **SKEW = 1**, **KINDS = 2** — all small; model collapses
  durations to ticks (6s lease / 3s min_exp / 50% renewal folded to smallest interval).
- **State count estimate**: N * (SEQ * KINDS * TICKS)^2 applied entries + N * TICKS clock +
  N * EPOCH liveness + raft_leader (N+1 states) + pending (N+1) + min_proposed (TICKS) ≈
  3 * (3*2*4)^2 + 3*4 + 3*2 + 4 + 4 + 4 ≈ 2,600 states — exhaust reachable.
- **Smoke model**: N=2, SEQ=2, TICKS=4 → ≈ 1,000 states; full exhaust completes in seconds.
- **Full model**: N=3, SEQ=3, TICKS=6 → ≈ 12,000 states; exhaust or prove with
  `DANGER_PROVE_WORK=1000000000`.

## 8. Engine commands

    # smoke (N=2, SEQ=2, TICKS=4)
    DANGER_STATE_MEMORY_MB=2048 danger check docs/design/leases.dg

    # full (N=3, SEQ=3, TICKS=6), exhaust first
    DANGER_STATE_MEMORY_MB=8192 danger check docs/design/leases.dg --max-states 20000000

    # full, induction (if exhaust exceeds bounds)
    DANGER_STATE_MEMORY_MB=8192 DANGER_PROVE_WORK=1000000000 danger prove docs/design/leases.dg

    # variant-specific checks (per expecting in §6)
    DANGER_STATE_MEMORY_MB=2048 danger check docs/design/leases.dg --variant no_sequence_cas
    DANGER_STATE_MEMORY_MB=2048 danger check docs/design/leases.dg --variant no_pre_propose
    DANGER_STATE_MEMORY_MB=2048 danger check docs/design/leases.dg --variant no_revoke_before_transfer

    # per-claim extraction (after proof)
    DANGER_PROVE_WORK=1000000000 danger prove docs/design/leases.dg --only one_valid_holder
    DANGER_PROVE_WORK=1000000000 danger prove docs/design/leases.dg --only transfer_never_strands

## 9. Design-complete

DESIGN-COMPLETE
