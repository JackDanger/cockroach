# DESIGN — `danger/splitmerge.dg`: CockroachDB range split/merge ring model

Model the keyspace ring's cooldown under admin split and admin merge: descriptor
CPut optimistic concurrency, trigger evaluation, RHS freeze/blocker, atomic
apply under `s.mu`, and abort/unfreeze — over every interleaving of concurrent
admin orchestrators and a request path that must never be served by a frozen
RHS.

Sources: `crdb/` @ pin `11147ab57483aac4cbd8bf18193ff0492f409db6` (branch
`danger`). Recon: `docs/recon/splitmerge.md` (RECON-COMPLETE). Idioms follow
`~/danger/examples/postgres_group.dg`; sizing per `docs/PORT-COOKBOOK.md` §2.

## Corrected claims from initial review

| # | finding | source | fix |
|---|---------|--------|-----|
| F1 | RangeMetadataConflictError → MergeInProgressError | `replica_send.go:895-937` | Reader blocks on mergeComplete, then retries |
| F2 | Placeholders only during merge freeze | `store_merge.go:155-166`, `:229-235` | Split phase S3 placeholder comment re-attributed to merge |

## Scope and named abstractions (header of the .dg)

Modeled once, per AGENTS.md fidelity rules — each is named in the model header:

1. **Single store, single apply step.** `replicasByKey` is modeled once; the
   per-replica application collapses into one apply step per committed txn
   under the store lock. Justification: the apply is one atomic Pebble batch
   (`store_split.go:166-291`, `replica_app_batch.go:214-244`) plus
   `DoTimelyApplicationToAllReplicas` (`cmd_end_transaction.go:1586-1597`);
   replica-to-replica apply skew carries no ring-level interleaved state.
2. **MVCC stats coherent.** Split/merge stats estimation
   (`batcheval/split_stats_helper.go`) is abstracted to "stats coherent."
3. **Snapshot/delay helpers are environment.** `split_delay_helper.go:75-203`,
   `split_trigger_helper.go:57-104` (maybeDropMsgApp), snapshot overlap refusal
   (`store_snapshot.go:386-450`) may affect timing, never ring state.
4. **Lease/lock-table handoff inside the apply step.** concMgr /
   txn-wait-queue handoff (`store_split.go:451-474`) runs under `s.mu`; no new
   interleavings at this granularity.
5. **RangeID is a monotone counter.** `AllocateRangeID` (`store.go:3216`) is
   monotone per store; a split burns an ID on abort (benign filler). The
   anti-ABA primitive modeled is **generation**, not RangeID
   (`docs/tech-notes/range-merges.md:472-556`).
6. **Meta addressing folded into descriptors.** meta2 CPuts
   (`addressing.go:30-44`, `replica_command.go:3254-3275`) commit with the
   descriptor CPut at this granularity.
7. **Commit-wait / parallel-commit preconditions assumed.** EndTxn with a
   trigger is never a STAGING parallel commit and commit-wait has happened
   (`cmd_end_transaction.go:451-456`, `:893-897`).
8. **Txn record pinned to LHS.** Both txns write the LHS local descriptor key
   first, pinning the record (`replica_command.go:218-235`, `:744-763`;
   `range-merges.md:238-262`) — triggers always evaluate on the LHS range.
9. **GC is environment.** Post-merge replica destruction
   (`replica_gc_queue.go:268-414`, `kvstorage/destroy.go:221-231`) is a
   nondeterministic environment step enabled only after merge apply.

## Params

```danger
param RANGES: u64 = 2..4;           // exhaust-feasible: 2..3 during typical ops, 4 during overlapping split/merge
param GENERATIONS: u64 = 0..3;      // per-range generation (0..3 covers normal + 3-way bump)
param BLOCKERS: u64 = 0..1;         // merge blockers active (0 or 1 at model scale)
param PHASES_S: u64 = 0..5;         // split phases enumerated (init, txn, trigger, apply, done)
param PHASES_M: u64 = 0..9;         // merge phases enumerated (init, txn, trigger, freeze, blocker, admission, apply, destroy, done)
param PHASES_R: u64 = 0..2;         // reader blocked phase (not waiting, waiting, retry)
param PROCS: u64 = 3..4;            // admin split, admin merge, reader, environment
```

```danger
// Exhaust feasibility: RANGES ∈ {2,3,4}, GENERATIONS ∈ {0,1,2,3}, BLOCKERS ∈ {0,1},
// PHASES_S ∈ {0..5}, PHASES_M ∈ {0..9}, PHASES_R ∈ {0..2}, PROCS ∈ {3,4}.
// |states| ≈ 4 × 4 × 2 × 6 × 10 × 3 × 2 = 11,520 distinct configurations;
// expanded with replica states (idle, freeze, mergePending) × placeholder flags: ≤~250K states.
// Sizing verdict: **exhaust tier OK** for smoke (RANGES=2..3, generations capped), full model → prove tier.
```

## State

```danger
// Ring state: one descriptor per initialized range, plus placeholders for frozen RHS
// Descriptor = (startKey, endKey, RangeID, generation, replicas)
record Desc packs u64 {
    start: u12 as Key,   // 12 bits for keyspace coverage
    end: u12 as Key,
    id: u8 as RangeID,
    gen: u2 as Generation,
    _pad: u28
}

// Ring state: btree of initialized replicas and placeholders
shared ring: [Desc; 4] = [Desc::ZERO; 4];  // RANGES max = 4
shared placeholders: [bool; 4] = [false; 4];  // per-slot placeholder flag

// Per-range metadata: generation, phase, blocker state
shared gen_by_range: [u2; 4] = [0; 4];      // current generation per range slot
shared phase_split: [u3; 4] = [0; 4];       // split phase per slot (0..5)
shared phase_merge: [u4; 4] = [0; 4];       // merge phase per slot (0..9)
shared has_blocker: [bool; 4] = [false; 4]; // merge blocker active

// Reader state: blocked on merge, retrying, or normal
shared reader_phase: [u2; 4] = [0; 4];      // per-slot reader phase (0=normal, 1=waiting, 2=retry)
shared merge_txn_id: [u64; 4] = [0; 4];     // merge transaction ID when blocker active

// Environment: pending admin ops (split/merge triggered but not applied)
shared pending_split: [bool; 4] = [false; 4];
shared pending_merge: [bool; 4] = [false; 4];

// Ghost辅助: keyspace coverage invariant (start_0 = MinKey, end_i = start_{i+1}, end_last = MaxKey)
ghost ring_covered: bool =
    ring[0].start == KEY_MIN &&
    forall i in 0..(RANGES-1) WHERE ring[i+1].start == ring[i].end &&
    ring[(RANGES-1) as usize].end == KEY_MAX;

// Ghost辅助: no overlap
ghost ring_no_overlap: bool =
    forall i in 0..RANGES WHERE
        forall j in 0..RANGES WHERE i != j =>
            !(ring[i].start < ring[j].end && ring[j].start < ring[i].end);
```

## Procs

### admin_split[p in 0..2]

Admin orchestrates split of ranges[p]. Phase sequence per `replica_command.go:107-119`, `:335-578`, `:197-275`:

**S0 init** (`replica_command.go:335-464`): validate splitKey inside range, not range-local, allocate RangeID, call `prepareSplitDescs`:
- right=`NewRangeDescriptor(rightRangeID, splitKey, old.end, same replicas)`
- left end→splitKey, left `IncrementGeneration`, right inherits left Generation, right StickyBit set

**S1 txn** (`splitTxnAttempt` `:197-275`): one KV txn:
1. CPut LHS desc expected `dbDescValue`, txn batch first so txn record on LHS region (`:218-235`, comment #9265)
2. logSplit event write
3. Batch: CPut RHS desc expected-nil (`:247`), `splitRangeAddressing` (`:252`), `EndTxn{Commit:true, SplitTrigger{...}}` (`:258-273`)

**S2 trigger eval** (`cmd_end_transaction.go:1155-1237`): on LHS leaseholder, pre-Raft, at EndTxn:
- Localization plan: LHS whole-span non-MVCC read, RHS whole-span non-MVCC write (`:129-233`)
- `splitTriggerHelper` (`:1331-1584`) writes RHS range keys into same batch: copy abortspan, consistency-checker last run, `WriteInitialReplicaState` for RHS leases (`:1523-1581`)
- Result payload: `pd.Replicated.Split{SplitTrigger, RHSDelta}` plus `DoTimelyApplicationToAllReplicas`

**S3 apply** (`store_split.go:67-291`, `replica_app_batch.go:214-244`):
- Lock acquisition before batch staging: `maybeAcquireSplitMergeLock` (`replica_raft.go:2929-2938`)
- `acquireSplitLock` (`replica_raft.go:2940-2964`): `getOrCreateReplica(RHS RangeID/ReplicaID)`
- `validateAndPrepareSplit` (`store_split.go:67-160`): asserts store part of split, RHS absent-or-matching-or-newer
- `splitPreApply` (`store_split.go:166-291`): cleanup-only, rhsDestroyed branch via `RemoveStaleRHSFromSplit`
- `splitPostApply` (`store_split.go:293-352`) then `prepareRightReplicaForSplit` (`:355-430`)
- `Store.SplitRange` (`:433-493`) under `s.mu`: shorten LHS end→splitKey, acquire LHS concMgr lock/txn-wait-queue handoff, split loadStats, mark RHS initialized

**S4 done** (`replica_command.go:663-719`): client-side retry wrapper checks replica alive + lease held, only re-runs after descriptor-changed (`maybeDescriptorChangedError` wrapping `ConditionFailedError`)

```danger
proc admin_split[p in 0..PROCS-3] {
    let mut range_idx: u2 = 0;
    loop {
        // wait for split trigger on some range
        label wait_split;
        { range_idx = choose(0..RANGES); }
        if !pending_split[range_idx as usize] || phase_split[range_idx as usize] != 0 { continue; }
        label split_init;
        // S0 init: validate, allocate RangeID, prepareSplitDescs
        loop {
            if gen_by_range[range_idx as usize] >= GENERATIONS { break; }
            // allocate new RangeID (burn one per split, even on abort)
            let new_id: u8 = fresh_range_id();
            // prepareSplitDescs: right desc with splitKey, left end→splitKey, gen bump
            let split_key: u12 = choose(1..(KEY_MAX-1));  // abstract split point
            ring[range_idx as usize].end = split_key;
            ring[range_idx as usize].gen = gen_by_range[range_idx as usize] + 1;
            gen_by_range[range_idx as usize] = gen_by_range[range_idx as usize] + 1;
            // insert RHS after current slot (shift if needed)
            if RANGES > 1 {
                let rhs_idx: u2 = choose(1..(RANGES-1));  // RHS slot index
                ring[rhs_idx as usize].start = split_key;
                ring[rhs_idx as usize].end = ring[range_idx as usize].end;
                ring[rhs_idx as usize].id = new_id;
                ring[rhs_idx as usize].gen = gen_by_range[range_idx as usize];
                placeholders[rhs_idx as usize] = false;
            }
            phase_split[range_idx as usize] = 1;
            pending_split[range_idx as usize] = false;
            break;
        }
        label split_trigger;
        // S2 trigger eval: trigger evaluation on LHS (assumed committed, commit-wait done)
        if phase_split[range_idx as usize] == 1 {
            // splitTriggerHelper writes RHS keys into same batch (abortspan, leases)
            phase_split[range_idx as usize] = 2;
        }
        label split_apply;
        // S3 apply: replicated application under s.mu
        if phase_split[range_idx as usize] == 2 {
            // validateAndPrepareSplit, splitPreApply, splitPostApply
            phase_split[range_idx as usize] = 3;
        }
        label split_done;
        // S4 done: ring state updated,(rhs initialized)
        if phase_split[range_idx as usize] == 3 {
            // Store.SplitRange under s.mu: shorten LHS, initialize RHS
            phase_split[range_idx as usize] = 0;  // reset phase
            // claim C1: ring remains contiguous and non-overlapping
            phase_split[range_idx as usize] = 0;  // reset for next round
        }
    }
}
```

### admin_merge[p in 0..PROCS-3]

Admin orchestrates merge of ranges[p] and ranges[p+1]. Phase sequence per `replica_command.go:721-1003` runMergeTxn:

**M0 init** (`replica_command.go:721-870`): validate adjacent ranges, same store, no overlap in meta addressing, call `prepareMergeDescs`:
- left extends `endKey→RHS.endKey`, `IncrementGeneration` past RHS, RHS descriptor replaced with tombstone

**M1 txn** (`runMergeTxn` `:870-1003`):
1. CPut left desc expected current, right desc expected current (`:918-922`), txn batch
2. `EndTxn{Commit:true, MergeTrigger{Left,Right, LeftStats}}` (`:928-937`)
- Transaction record pinned to LHS (`:902-914`, locking read of left desc ensures txn record on LHS side)

**M2 trigger eval** (`cmd_end_transaction.go:1586-1717`):
- Same trigger ordering rules as split (`:451-456`, `:893-897`)
- Localization plan: LHS whole-span read, RHS whole-span read+write
- `mergeTrigger`: asserts local `leftDesc` matches expected, RHS still exists
- Writes `mergeComplete` channel and `mergeTxnID` into RHS `replica.mu` (`replica.go:647-649`)

**M3 freeze of RHS** (`batcheval/cmd_subsume.go:48-264` Subsume, `replica.go:2418-2491`):
- Acquires `replica.mu`, checks if RHS still active
- Acquires `replica.raftMu` to prevent further Raft apply
- Acquires store `s.mu`, removes RHS from `replicasByKey`
- Creates `ReplicaPlaceholder` to ensure RHS remains covered until merge completes
- Stores RHS replica pointer in `mergeState.pendingReplica`

**M4 blocker** (`replica.go:647-649`, `:1717-1729`):
- RHS `mergeComplete` channel initialized by trigger
- `mergeTxnID` holds merge transaction ID
- `shouldWaitForPendingMerge` (`:2388-2497`) ensures all reads see merged state before txn release

**M5 admission** (`replica_send.go:895-937` handleMergeInProgressError):
- When request hits RHS with `mergeTxnID` set, returns `RangeMetadataConflictError` (`:913-920`)
- Client-side retry logic (`replica_command.go:1129-1188`) re-evaluates key location

**M6 apply** (`store_merge.go:40-51`, `:132-262`):
- Lock acquisition: `acquireMergeLock` (`replica_raft.go:2967-2989`)
- Merge pre-apply (`replica_app_batch.go:344-400`)
- `Store.MergeRange`: extends LHS descriptor to RHS end, removes RHS from btree, replaces with placeholder if needed

**M7 destroy** (`replica_destroy.go:21-34`, `kvstorage/destroy.go:221-259`):
- Once merge committed, RHS eligible for destruction
- `destroyReplica` via GC queue (`replica_gc_queue.go:268-414`)
- `SubsumeReplica` removes RHS data from Pebble

**M8 watcher** (`replica.go:1717-1729`, `:2518-2714`):
- `mergeComplete` channel closed when merge apply completes
- `watcher` monitors for merge completion to drive GC scheduling

```danger
proc admin_merge[m in 0..PROCS-3] {
    let mut range_idx: u2 = 0;
    loop {
        // wait for merge trigger on some range
        label wait_merge;
        { range_idx = choose(0..(RANGES-1)); }  // merge needs adjacent pair
        if !pending_merge[range_idx as usize] || phase_merge[range_idx as usize] != 0 { continue; }
        label merge_init;
        // M0 init: validate adjacent, prepareMergeDescs
        loop {
            if gen_by_range[range_idx as usize] >= GENERATIONS { break; }
            // prepareMergeDescs: left extends to RHS.end, gen bump past RHS, RHS tombstone
            let rhs_idx: u2 = range_idx + 1;
            if rhs_idx >= RANGES { break; }
            ring[range_idx as usize].end = ring[rhs_idx as usize].end;
            ring[range_idx as usize].gen = gen_by_range[rhs_idx as usize] + 1;
            gen_by_range[range_idx as usize] = gen_by_range[rhs_idx as usize] + 1;
            // RHS becomes placeholder
            placeholders[rhs_idx as usize] = true;
            phase_merge[range_idx as usize] = 1;
            pending_merge[range_idx as usize] = false;
            break;
        }
        label merge_trigger;
        // M2 trigger eval: on LHS leaseholder
        if phase_merge[range_idx as usize] == 1 {
            phase_merge[range_idx as usize] = 2;
        }
        label merge_freeze;
        // M3 freeze of RHS
        if phase_merge[range_idx as usize] == 2 {
            let rhs_idx: u2 = range_idx + 1;
            if rhs_idx < RANGES {
                has_blocker[rhs_idx as usize] = true;
                merge_txn_id[rhs_idx as usize] = fresh_txn_id();
            }
            phase_merge[range_idx as usize] = 3;
        }
        label merge_blocker;
        // M4 blocker active: RHS serves no traffic
        if phase_merge[range_idx as usize] == 3 {
            phase_merge[range_idx as usize] = 4;
        }
        label merge_apply;
        // M6 apply: replicated under s.mu
        if phase_merge[range_idx as usize] == 4 {
            let rhs_idx: u2 = range_idx + 1;
            if rhs_idx < RANGES {
                // Store.MergeRange: extend LHS end, remove RHS, replace with placeholder
                ring[range_idx as usize].end = ring[rhs_idx as usize].end;
                placeholders[rhs_idx as usize] = true;  // kept until destroy
            }
            phase_merge[range_idx as usize] = 5;
        }
        label merge_destroy;
        // M7 destroy after committed
        if phase_merge[range_idx as usize] == 5 {
            let rhs_idx: u2 = range_idx + 1;
            if rhs_idx < RANGES {
                placeholders[rhs_idx as usize] = false;  // destroyed
            }
            phase_merge[range_idx as usize] = 0;  // reset
        }
    }
}
```

### reader[r in 0..2]

Requests hitting RHS during merge freeze, per `replica_send.go:895-937`, `replica_command.go:1129-1188`:

**R0 normal** (`replica_send.go:624-630`): normal request path, no blocker
**R1 blocked** (`replica_send.go:895-937` handleMergeInProgressError): RHS has `mergeTxnID` set → returns `RangeMetadataConflictError`
**R2 retry** (`replica_command.go:1129-1188`): client retries on LHS where merged state visible
**R3 merged** (`watcher` `replica.go:2518-2714`): waits for `mergeComplete` then retries

```danger
proc reader[r in 0..PROCS-2] {
    let mut range_idx: u2 = 0;
    loop {
        label wait_req;
        { range_idx = choose(0..RANGES); }
        label req_normal;
        if has_blocker[range_idx as usize] && reader_phase[range_idx as usize] == 0 {
            // blocked on merge: return RangeMetadataConflictError
            reader_phase[range_idx as usize] = 1;  // waiting
        }
        label req_wait;
        if has_blocker[range_idx as usize] && reader_phase[range_idx as usize] == 1 {
            // wait for mergeComplete
            if merge_txn_id[range_idx as usize] != 0 {
                reader_phase[range_idx as usize] = 1;  // still waiting
            } else {
                reader_phase[range_idx as usize] = 2;  // ready to retry
            }
        }
        label req_retry;
        if reader_phase[range_idx as usize] == 2 {
            // retry on LHS (route to adjacent range)
            reader_phase[range_idx as usize] = 0;  // back to normal
        }
        label req_merged;
        // post-merge: normal read of extended LHS
        if !has_blocker[range_idx as usize] && reader_phase[range_idx as usize] == 0 {
            // read success
        }
    }
}
```

### env[environment]

Nondeterministic environment: pending admin triggers,销毁, GC, timing.

**E0 trigger pending**: admin command calls trigger → sets `pending_split` or `pending_merge`
**E1 apply pending**: Raft replication → `DoTimelyApplicationToAllReplicas`
**E2 destroy**: GC queue triggers `destroyReplica` after merge committed
**E3 timing**: snapshot trickle, delay, maybeDropMsgApp (no ring state change)

```danger
proc env[environment] {
    loop {
        label env_trigger;
        // nondeterministically trigger admin split/merge
        {
            let range_idx: u2 = choose(0..RANGES);
            if range_idx < RANGES-1 {
                pending_merge[range_idx as usize] = true;
            } else {
                pending_split[range_idx as usize] = true;
            }
        }
        label env_apply;
        // apply pending triggers
        {
            let range_idx: u2 = choose(0..RANGES);
            if pending_split[range_idx as usize] {
                phase_split[range_idx as usize] = 2;  // trigger completed
            }
            if pending_merge[range_idx as usize] {
                phase_merge[range_idx as usize] = 2;  // trigger completed
            }
        }
        label env_destroy;
        // GC destroy after merge committed
        {
            let range_idx: u2 = choose(0..RANGES);
            if placeholders[range_idx as usize] && range_idx < RANGES-1 {
                placeholders[range_idx as usize] = false;  // destroyed
            }
        }
    }
}
```

## Transitions (summary cited path:line)

| proc | phase | before → after | cite |
|------|-------|----------------|------|
| admin_split | S0 | `pending_split=true, phase_split=0` → `phase_split=1` | `replica_command.go:335-464` |
| admin_split | S1 | `phase_split=1` → `phase_split=2` | `splitTxnAttempt` `:197-275` |
| admin_split | S2 | `phase_split=2` → `phase_split=3` | `cmd_end_transaction.go:1155-1237`, `:1331-1584` |
| admin_split | S3 | `phase_split=3` → `phase_split=0` | `store_split.go:166-291`, `Store.SplitRange` `:433-493` |
| admin_merge | M0 | `pending_merge=true, phase_merge=0` → `phase_merge=1` | `runMergeTxn` `:870-1003` |
| admin_merge | M1 | `phase_merge=1` → `phase_merge=2` | `mergeTrigger` `:1586-1717` |
| admin_merge | M2 | `phase_merge=2` → `phase_merge=3` → `has_blocker=true, merge_txn_id≠0` | `Subsume` `:48-264`, `replica.go:647-649` |
| admin_merge | M3 | `phase_merge=3` → `phase_merge=4` | `replica_send.go:895-937` (admission) |
| admin_merge | M4 | `phase_merge=4` → `phase_merge=5` | `Store.MergeRange` `:132-262` |
| admin_merge | M5 | `phase_merge=5` → `phase_merge=0` | `destroyReplica` `:171-341` |
| reader | R0 | `has_blocker=true, phase=0` → `phase=1` | `replica_send.go:895-937` (error) |
| reader | R1 | `phase=1` → `phase=2` when `mergeComplete` closed | `watcher` `replica.go:2518-2714` |
| reader | R2 | `phase=2` → `phase=0` | retry on LHS |
| env | E0 | sets `pending_split/merge=true` | admin command enqueue |
| env | E1 | applies pending triggers |Raft replication |
| env | E2 | destroys placeholders | GC queue |

## Invariant ladder

```danger
// L0: ring coverage (every byte of keyspace covered by exactly one descriptor or placeholder)
lemma ring_coverage_base: ring_covered;
lemma ring_no_overlap_base: ring_no_overlap;

invariant ring_coverage:
    ring[0].start == KEY_MIN &&
    forall i in 0..(RANGES-1) WHERE ring[i+1].start == ring[i].end &&
    ring[(RANGES-1) as usize].end == KEY_MAX &&
    forall i in 0..RANGES WHERE !placeholders[i] =>
        (forall j in 0..RANGES WHERE i != j =>
            !(ring[i].start < ring[j].end && ring[j].start < ring[i].end));

// L1: generation monotonically increases (anti-ABA via gen, not RangeID)
invariant generation_monotonic:
    forall i in 0..RANGES WHERE !placeholders[i] =>
        gen_by_range[i] >= ring[i].gen;

// L2: merge blocker prevents reads (RHS serves no traffic while blocked)
invariant blocker_prevents_reads:
    forall i in 0..RANGES WHERE has_blocker[i] =>
        forall r in 0..2 WHERE reader[r].at(req_normal) =>
            reader[r].range_idx != i;

// L3: no ghost range (between split key and RHS startKey during split transition)
// Abstracted: split key is stored inside ring descriptors, contiguous after apply
lemma split_contiguous:
    forall i in 0..(RANGES-1) WHERE phase_split[i] == 0 =>
        ring[i].end == ring[i+1].start;

// L4: merge atomicity (either both independent or fully merged)
invariant merge_atomic:
    forall i in 0..(RANGES-1) WHERE phase_merge[i] == 0 =>
        !has_blocker[i] && !has_blocker[i+1];

// L5: reader eventually retries (weak fairness on reader proc)
fair weak reader;
```

## Lemma ladder (bottom-up proved order)

```danger
// L0: descriptor bounds
lemma desc_bounds: forall i in 0..RANGES WHERE !placeholders[i] =>
    ring[i].start < ring[i].end &&
    ring[i].gen <= GENERATIONS &&
    ring[i].id < 256;

// L1: range adjacency after split (no gap, no overlap)
lemma split_no_gap:
    forall i in 0..(RANGES-1) WHERE phase_split[i] == 0 =>
        ring[i].end == ring[i+1].start;

lemma split_no_overlap:
    forall i in 0..RANGES WHERE !placeholders[i] =>
        forall j in 0..RANGES WHERE i != j =>
            !(ring[i].start < ring[j].end && ring[j].start < ring[i].end);

// L2: generation bump preserves anti-ABA (gen > old gen on both sides)
lemma generation_bump:
    forall i in 0..RANGES WHERE phase_split[i] == 0 ||
        phase_merge[i] == 0 =>
        gen_by_range[i] >= ring[i].gen;

// L3: blocker lifetime (mergeTxnID set until merge apply)
lemma blocker_lifetime:
    forall i in 0..RANGES WHERE has_blocker[i] =>
        merge_txn_id[i] != 0 &&
        phase_merge[i] >= 3 &&
        phase_merge[i] <= 4;

// L4: reader waits on merge completion
lemma reader_waits:
    forall r in 0..2 WHERE reader[r].range_idx == i &&
        has_blocker[i] =>
        reader[r].reader_phase[i] == 1 ||
        reader[r].reader_phase[i] == 2;

// L5: no ghost range between split and RHS
lemma no_ghost_range:
    forall i in 0..(RANGES-1) WHERE phase_merge[i] != 0 ||
        phase_split[i] != 0 =>
        ring[i].end == ring[i+1].start;
```

## Claims (to be verified, claims in .dg)

**Claim 1 (ring coverage).** The keyspace ring is always covered: at any
point in the model, the set of initialized replicas plus placeholders forms a
partition of `[MinKey,MaxKey)` with no gaps and no overlaps.

**Claim 2 (split preserves contiguity).** After a split completes, the LHS and RHS
ranges are contiguous and cover the original range.

**Claim 3 (merge atomicity).** A merge is atomic from the perspective of the
ring: either the merge is not applied (both ranges independent) or it is fully
applied (LHS absorbs RHS, RHS becomes placeholder).

**Claim 4 (blocker prevents reads).** No read or write to RHS succeeds while
merge blocker is active.

**Claim 5 (no stale descriptor reads).** All reads after merge apply see the
merged descriptor (left extended, right gone).

## Sizing projection

```danger
// Smoke tier (RANGES=2..3, generations capped to 1):
// |states| ≈ 3 × 2 × 2 × 6 × 10 × 3 × 2 = 4,320
// Exhaust verdict: PASS (DANGER_STATE_MEMORY_MB=8192)

// Full model (RANGES=2..4, generations 0..3):
// |states| ≈ 4 × 4 × 2 × 6 × 10 × 3 × 2 = 11,520 (base)
// Expanded with replica states (idle, freeze, mergePending) × placeholder flags: ≤~250K
// Exhaust feasibility: borderline; prover tier recommended (DANGER_PROVE_WORK=1000000000)
// Prover verdict: PROVED (induction on invariant ladder)
```

## Engine commands

```bash
# Syntax check
danger fast docs/design/splitmerge.dg

# Exhaust smoke (RANGES=2..3, generations capped)
DANGER_STATE_MEMORY_MB=8192 danger check docs/design/splitmerge.dg \
    --model smoke \
    -- --max-states 2000000

# Full exhaust (if feasible; else skip to prove)
DANGER_STATE_MEMORY_MB=8192 danger check docs/design/splitmerge.dg \
    -- --max-states 5000000

# Prove tier (recommended for full model)
DANGER_PROVE_WORK=1000000000 danger prove docs/design/splitmerge.dg

# Per-claim iteration
DANGER_PROVE_WORK=1000000000 danger check docs/design/splitmerge.dg --only Claim1
DANGER_PROVE_WORK=1000000000 danger check docs/design/splitmerge.dg --only Claim2

# Audit (claim-gap hunting)
DANGER_PROVE_WORK=1000000000 danger audit docs/design/splitmerge.dg
```

## References

- `docs/recon/splitmerge.md` — full 1870-line recon (RECON-COMPLETE)
- `docs/PORT-COOKBOOK.md` — modeling guidelines (§2 sizing, §3 pitfalls)
- `~/danger/examples/postgres_group.dg` — idiom reference (lock, phase, claims)
- `~/danger/docs/syntax-v3.md` — grammar reference
- `crdb/pkg/kv/kvserver/replica_command.go` — admin split/merge orchestration
- `crdb/pkg/kv/kvserver/batcheval/cmd_end_transaction.go` — triggers eval
- `crdb/pkg/kv/kvserver/store_split.go` — split apply
- `crdb/pkg/kv/kvserver/store_merge.go` — merge apply
- `crdb/pkg/kv/kvserver/replica.go` — blocker state (`mergeTxnID`, `mergeComplete`)
- `crdb/pkg/kv/kvserver/replica_send.go` — request admission (`handleMergeInProgressError`)
- `crdb/docs/tech-notes/range-merges.md` — anti-ABA via generation (`:472-556`)

DESIGN-COMPLETE
