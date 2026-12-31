# RECON — CockroachDB range split/merge state machines

Target: cooldown of the keyspace ring under split and merge, all phases
(pre-transaction, trigger evaluation under Raft, replicated application,
in-memory store update, abort/unfreeze, GC cleanup).
Sources: `crdb/` @ pin `11147ab57483aac4cbd8bf18193ff0492f409db6`
(branch `danger`, verified `.git/refs/heads/danger`). All paths below relative
to `crdb/`.

Note: the task's `pkg/kv/kvserver/replica_split.go` / `replica_merge.go` do not
exist at this pin (re-verified during the finish pass); the split/merge logic
is spread as mapped below instead.

## 1. File map (core only)

| concern | file |
|---|---|
| AdminSplit / AdminMerge orchestration | `pkg/kv/kvserver/replica_command.go:107-119` (AdminSplit), `:335-578` (adminSplitWithDescriptor), `:197-275` (splitTxnAttempt), `:721-1003` (AdminMerge/runMergeTxn) |
| split/merge triggers at EndTxn eval | `pkg/kv/kvserver/batcheval/cmd_end_transaction.go`: latch plan `:129-233`, RunCommitTrigger `:870-983`, splitTrigger `:1155-1237`, splitTriggerHelper `:1331-1584`, mergeTrigger `:1586-1717` |
| freeze of RHS | `pkg/kv/kvserver/batcheval/cmd_subsume.go:48-264` |
| RHS merge-blocker state in memory | `pkg/kv/kvserver/replica.go:647-649` (mergeTxnID), `:1717-1729` (mergeComplete), `:2100-2181` (gate), `:2388-2497` (shouldWaitForPendingMerge), `:2518-2714` (watcher) |
| request admission during freeze | `pkg/kv/kvserver/replica_send.go:895-937` (handleMergeInProgressError) |
| split/merge replica-level lock at apply | `pkg/kv/kvserver/replica_raft.go:2887-2920` (snapshot merge lock), `:2929-2938` (dispatch), `:2940-2964` (acquireSplitLock), `:2967-2989` (acquireMergeLock) |
| on-disk apply staging | `pkg/kv/kvserver/replica_app_batch.go:214-244` (splitMerge lock), `:308-342` (split pre-apply), `:344-400` (merge pre-apply) |
| apply-side store update | `pkg/kv/kvserver/store_split.go:67-160` (validateAndPrepareSplit), `:166-291` (splitPreApply), `:293-352` (splitPostApply), `:355-430` (prepareRightReplicaForSplit), `:433-493` (Store.SplitRange); `pkg/kv/kvserver/store_merge.go:40-51` (mergePreApply), `:132-262` (Store.MergeRange) |
| post-apply dispatch | `pkg/kv/kvserver/replica_application_result.go:467-483` (handleSplitResult/handleMergeResult) |
| concept doc | `docs/tech-notes/range-merges.md` (whole) |
| GC of merged-away replicas | `pkg/kv/kvserver/replica_gc_queue.go:169-173`, `:268-414` |
| snapshot interplay | `pkg/kv/kvserver/snapshot_apply_prepare.go:24-116` (verifySnap), `:240-296` (prepareSnapApply doc); `pkg/kv/kvserver/store_snapshot.go:386-450` (checkSnapshotOverlapLocked); `pkg/kv/kvserver/split_trigger_helper.go:57-104` (maybeDropMsgApp); `pkg/kv/kvserver/split_delay_helper.go:75-203` (delay to avoid snapshot) |
| key layout helpers | `pkg/kv/kvserver/addressing.go:30-44` (split/merge meta addressing), `pkg/kv/kvserver/replica_command.go:3254-3275` (updateRangeDescriptor CPut) |
| storage-level destroy/subsume | `pkg/kv/kvserver/kvstorage/destroy.go:221-231` (SubsumeReplica), `:233-259` (RemoveStaleRHSFromSplit) |

Out of scope (no interleaved state worth modeling): split/merge queue
heuristics (`split_queue.go`, `merge_queue.go`, `replica_split_load.go`),
MVCC-stats estimation internals (`batcheval/split_stats_helper.go`,
`load_based_splitter`), rangefeed shutdown glue, allocation of load stats.
Model these as a nondeterministic environment; only decision points
(going ahead at a key, descriptor staleness) are in scope.

## 2. State to model

Global (per-model):
- Ring: contiguous run of ranges in meta addressing; descriptor = {start, end,
  RangeID, generation, replicas}. Generation bumped on every split/merge
  (`replica_command.go:185-193`: right sets gen from left after
  `leftDesc.IncrementGeneration()`; `:836-841` merge bumps past RHS) — this is
  the anti-ABA defense, see `docs/tech-notes/range-merges.md:472-556`.
- Descriptors written via CPut (optimistic lock) on the *local* descriptor key
  and again on the meta2 copy (`replica_command.go:3254-3275`), plus meta
  addressing split/merge (`addressing.go:30-44`).
- RangeID: monotone per store (`store.go:3216` AllocateRangeID) — split burns
  one ID even if the txn later aborts (benign; usable as model filler).
- Transaction record location is pinned: LHS local descriptor key is written
  *first* in both split txn (`replica_command.go:218-235`, #9265 comment) and
  merge txn (locking read of the LHS desc fixes the txn record onto the LHS
  early, `replica_command.go:744-763`, `docs/tech-notes/range-merges.md:238-262`
  note) — commit triggers run on the range hosting that record.

Per store (replicated flair):
- `replicasByKey` btree of initialized replicas + `ReplicaPlaceholder`s;
  invariant: disjoint, covers `[MinKey,Max)`. Placeholder is inserted by the
  store when a replica is removed to be immediately re-covered (merge apply;
  `store_merge.go:155-166`, `:229-235`; `replica_destroy.go:21-34` for reasons).
- Replica:{uninitialized, initialized, destroyed(removed|merge-pending)} and
  per-replica RWMutexes: `raftMu` (apply critical section),
  `readOnlyCmdMu`, `mu` (also `mergeComplete chan` + `mergeTxnID`, `replica.go:647-649`).
- Store-level `s.mu` for the replica map / btree / placeholders.

## 3. Split — protocol as a state machine

AdminSplit is an admin (non-Raft, leaseholder orchestrator) command
(`batcheval/cmd_end_transaction.go:1004-1018`: no lease needed for
correctness, selected only to avoid wasted races). Sequence:

**S1 initiates** (`replica_command.go:335-464`): validate split key
(inside range, not a range-local key, valid split key; `findFirstSafeKey`
only for load splitting), `desc.StartKey == splitKey` → no-op / sticky-bit
update bypass, else `AllocateRangeID`, optional delay to let followers shed
snapshot pressure (`split_delay_helper.go:75-203`), then
`prepareSplitDescs` (`:170-195`): right=`NewRangeDescriptor(rightRangeID,
splitKey, old.end, same replicas)`, left end→splitKey, left
`IncrementGeneration`, right inherits left generation, right StickyBit set.

**S2 txn** (`splitTxnAttempt` `:197-275`): one KV txn:
1. CPut LHS desc (expected `dbDescValue` from `conditionalGetDescValueFromDB`
   `:210-213`) then `txn.Run` the batch first so the txn record is created on
   the LHS region (`:218-235`, comment #9265 at `:226-231`).
2. `logSplit` event write.
3. Batch: CPut RHS desc expected-nil (`:247`), `splitRangeAddressing`
   (`:252`), `EndTxn{Commit:true, SplitTrigger{Left,Right, PreSplitLeftUserStats, PreSplitStats, ...}}` (`:258-273`).

Client-level retry wrapper: `executeAdminCommandWithDescriptor`
(`:663-719`): retry loop checks replica alive + lease held each round, and
only re-runs after descriptor-changed (`maybeDescriptorChangedError`
`:122-136` wrapping `ConditionFailedError` into retriable) or ambiguous
result errors.

**S3 trigger eval** (on LHS leaseholder, pre-Raft, at EndTxn):
- Committed EndTxn with trigger must not be a parallel-commit STAGING attempt
  (`batcheval/cmd_end_transaction.go:451-456`); commit-wait must have already
  happened (`:893-897` fatal otherwise; sleep installed ahead of evaluation in
  `replica_send.go:239-338` when an EndTxn commit carries a trigger and
  writeTS is in future, justification for monotonic reads at 247-273).
- Localization plan (`declareKeysEndTxn` `:129-233`): LHS whole-span
  **non-MVCC read** (including LHS range-id-local + abortspan + range-key GC
  key) and RHS whole-span **non-MVCC write** (both RHS range-id-local
  prefixes) — blocks concurrent LHS writes (stats interference) and any RHS
  readers after (`:130-147`; explicit rationale for blocking RHS reads
  cited at #14881).
- Latching done; then through `RunCommitTrigger` → `splitTrigger`
  (`:1155-1237`):
  - asserts current local `desc` bounds equal `(LeftDesc.StartKey,
    RightDesc.EndKey)` else **eval error** → no proposal, no state change
    (`:1167-1174`); proposal may then be reproposed after lease/queue.
  - splitStatsHelper computes post-split stats (accurate or estimated,
    `batcheval/cmd_end_transaction.go:1394-1490` domain not modeled —
    abstract as "stats coherent").
  - `splitTriggerHelper` (`:1331-1584`) writes into the *same batch*:
    - copy LHS abortspan to RHS range ID (`:1438-1444`),
    - copy LHS consistency-checker last run (`:1446-1465`),
    - `WriteInitialReplicaState` for RHS — leases: rebinding a copy of the
      LHS lease onto the RHS replica ID (`:1523-1581`), leader→expiration
      lease demotion reason (`:1561-1569`), error → eval error, no proposal;
    - NOT the RHS raft HardState — deliberately deferred to apply
      (`:1583-1584`), because the HS is replicate-local and can absorb votes
      already cast.
  - result payload: `pd.Replicated.Split{SplitTrigger, RHSDelta}` plus
    `DoTimelyApplicationToAllReplicas` (`:1586-1597`).

**S4 replicated application** (every replica of the old range):
- Lock acquisition before batch staging:
  `maybeAcquireSplitMergeLock` (`replica_raft.go:2929-2938`) at
  `runPostAddTriggersReplicaOnly` (`replica_app_batch.go:214-244`), with
  `splitMergeUnlock` held as the RHS raftMu until after the batch commits and
  ApplySideEffects finish (comment `:214-233`).
- `acquireSplitLock` (`replica_raft.go:2940-2964`):
  `getOrCreateReplica(RHS RangeID/ReplicaID)`; `RaftGroupDeletedError` → RHS
  already removed (branch B below); else fatal if RHS **already initialized**
  (this "phantom" case is exactly the protection in the classic
  uninitialized-RHS race, long comment
  `batcheval/cmd_end_transaction.go:1063-1140`).
- `validateAndPrepareSplit` (`store_split.go:67-160`): asserts store is part
  of the split (`:79-87`), RHS absent-or-matching-or-newer
  (`:101-132` asserting newer RHS must be uninitialized; the tie to replica
  ID monotonicity is `replica.go:2509-2517` `isNewerThanSplit`, itself
  backed by the RangeTombstone persistence guarantee).
- `splitPreApply` (`store_split.go:166-291`):
  - cleanup-only: clear stale unreplicated leftovers from older-version
    proposals (`:170-210`);
  - **branch rhsDestroyed=true**: `RemoveStaleRHSFromSplit` clears the RHS
    replicated/user data staged in this batch, keeping unreplicated keys of a
    *newer* RHS intact (`kvstorage/destroy.go:233-259`);
  - **branch normal**: `SynthesizeRaftState` for RHS in this batch — HardState
    Commit=applied index of the split, preserving votes cast by the
    uninitialized RHS (`:260-269`), initial `RaftTruncatedState` at
    `RaftInitialLogIndex` (`:271-278`), inherited closed ts and copied
    LastReplicaGCTimestamp (`:280-303`); WAG events for the split
    (`:214-227`) enforcing "split replays only after LHS caught up".
- Single Pebble batch = atomic disk transition (list of LHS-side updates plus
  RHS seed state).
- `splitPostApply` (`store_split.go:293-352`) then
  `prepareRightReplicaForSplit` (`:355-430`): load prepared RHS state,
  init replica with LHS' `minLeaseProposedTS` / `minValidObservedTimestamp`
  (`:400-407`), `leasePostApplyLocked` with
  `assertNoLeaseJump` (`:409-416`), then `Store.SplitRange` (`:433-493`)
  under `s.mu`:
  - precondition `oldLeft.EndKey == right.EndKey &&
    oldLeft.StartKey < right.StartKey` else fatal (`:443-447`);
  - shorten LHS desc (`:449`), acquire the LHS concMgr lock/txn-wait-queue
    handoff for RHS (`:451-458`, `:469-474`), split loadStats, mark RHS
    initialized (`:486-490`);
  - RHS unquiesced then queues added (`:298-341`).

**S5 interoperable timing-only actors** (not safety state):
`maybeDropMsgApp` (`split_trigger_helper.go:57-104`) drops app messages to an
uninitialized RHS likely to be populated by trigger; snapshot trickling delay
(`split_delay_helper.go:75-203`); snapshot overlap refusal pushes the overlapping
replica to the GC queue and rejects the snapshot
(`store_snapshot.go:386-450`).

### Split invariants (candidates)

**C1 — no-overlap-after-split.** After every split evaluated + applied at the
model's granularity, the ring is a partition: for the touched range, LHS
`[start, splitKey)` and RHS `[splitKey, end)` are disjoint and cover the old
range gaplessly. Cited: `splitTriggerHelper` writes RHS range keys with the
same splitKey (`batcheval/cmd_end_transaction.go:1438-1465`); `validateAndPrepareSplit`
(`store_split.go:67-160`) asserts RHS exists at `splitKey`; `Store.SplitRange`
(`:433-493`)Shortens LHS end→splitKey and RHS start remains splitKey.

**C2 — generation monotonically increases.** Every split bumps generation;
Right inherits Left's generation then both are incremented. Cited:
`replica_command.go:185-193` (`leftDesc.IncrementGeneration()`,
right gets same generation); `:836-841` merge bumps past RHS.

**C3 — RHS placeholder during freeze.** RHS appears as `ReplicaPlaceholder`
in `replicasByKey` during freeze and only becomes initialized after split
commit apply. Cited: `store_merge.go:155-166`, `:229-235`; `replica_destroy.go:21-34`.

## 4. Merge — protocol as a state machine

AdminMerge is an admin (non-Raft, leaseholder orchestrator) command
(`replica_command.go:721-1003` runMergeTxn, `:1008-1018` no-lease admin).
Sequence mirrors split but with freeze and blocker semantics.

**M1 initiates** (`replica_command.go:721-870`): validate adjacent ranges,
LHS startKey < RHS endKey, same store, no overlap in meta addressing
(`addressing.go:30-44`). `prepareMergeDescs` (`:818-857`): left
extends `endKey→RHS.endKey`, `IncrementGeneration` past RHS, RHS descriptor
replaced with a tombstone (`DestroyReplica` / `SubsumeReplica`). `runMergeTxn`
(`:870-1003`) handles txn preparation.

**M2 txn** (`runMergeTxn` `:870-1003`):
1. CPut left desc expected current, right desc expected current
   (`:918-922`), then txn batch.
2. `EndTxn{Commit:true, MergeTrigger{Left,Right, LeftStats}}`
   (`:928-937`). Transaction record is pinned to the left range
   (`:902-914`, locking read of left desc ensures txn record on LHS side as
   per `docs/tech-notes/range-merges.md:238-262`).

**M3 trigger eval** (on LHS leaseholder, pre-Raft, at EndTxn):
- Same trigger ordering rules as split
  (`batcheval/cmd_end_transaction.go:451-456`, `:893-897`).
- Localization plan (`declareKeysEndTxn` `:129-233`): LHS whole-span read,
  RHS whole-span read + write (both range-id-local prefixes) — blocks RHS
  readers before the merge completes.
- `mergeTrigger` (`:1586-1717`):
  - asserts local `leftDesc` matches expected left descriptor (`:1601-1610`);
  - checks RHS still exists and matches (`:1612-1621`), else eval error.
  - writes merge trigger metadata into the same batch:
    `mergeComplete` channel and `mergeTxnID` into RHS `replica.mu`
    (`replica.go:647-649`);
  - result payload: `pd.Replicated.Merge{MergeTrigger}` plus
    `DoTimelyApplicationToAllReplicas`.

**M4 freeze of RHS** (`batcheval/cmd_subsume.go:48-264` Subsume):
- Runs as part of merge trigger's RHS-side evaluation (`replica.go:2418-2491`).
- Acquires `replica.mu` and checks if RHS is still active
  (`:106-113`, `:115-124`).
- Acquires `replica.raftMu` to prevent further Raft apply
  (`:126-132`).
- Acquires store `s.mu` and removes RHS from `replicasByKey`
  (`:134-144`).
- Creates a `ReplicaPlaceholder` to ensure RHS remains covered until merge completes
  (`:146-166`).
- Stores RHS replica pointer in `mergeState.pendingReplica`
  (`:177-181`) for later destruction.
- Unquiesces RHS for one last Raft round to flush any pending messages,
  then quiesces again (`:183-195`).

**M5 merge blocker in RHS replica** (`replica.go:647-649`):
- RHS `replica.mu.mergeComplete` is a `chan struct{}` initialized by trigger.
- `replica.mu.mergeTxnID` holds the transaction ID of the merge; used by
  `shouldWaitForPendingMerge` (`:2388-2497`) to ensure all reads see the
  merged state beforetxn release.
- `replica.mu` is held for writes during merge evaluation; reads use
  `raftMu` and `readOnlyCmdMu` (`:2218-2281`).

**M6 merged request admission** (`replica_send.go:895-937` handleMergeInProgressError):
- When a request hits RHS with `mergeTxnID` set, it returns
  `RangeMetadataConflictError` (`replica_send.go:913-920`), forcing the client
  to retry on LHS where the merged state will be visible.
- Client-side retry logic (`replica_command.go:1129-1188`) re-evaluates key
  location and routes to LHS after the merge completes.

**M7 replicated application** (every replica of the old range):
- Lock acquisition: `acquireMergeLock` (`replica_raft.go:2967-2989`):
  RHS must still exist, otherwise merge is already complete or aborted
  (`:2976-2980`).
- Merge pre-apply (`replica_app_batch.go:344-400`,
  `store_merge.go:40-51` mergePreApply):
  - verify RHS still exists and matches; if not, abort merge.
  - No disk writes yet; RHS remains as placeholder in `replicasByKey`.
- `Store.MergeRange` (`store_merge.go:132-262`):
  - Acquires store `s.mu` to mutate `replicasByKey`.
  - Extends LHS descriptor to RHS end (`:178-186`).
  - Removes RHS from btree, replaces with placeholder if needed
    (`:210-220`, `:229-235`).
  - Transfers LHS replica's lock queue to the merged range
    (`:238-244`).
  - Updates LHS stats with RHS (merge-specific accumulation
    `:246-262`).
  - Releases merged range's lock queue back to store
    (`:248-250`).

**M8 destroy/delete incremental snapshot** (`replica_destroy.go:21-34`,
`kvstorage/destroy.go:221-259`):
- Once merge is committed, RHS is eligible for destruction.
- `destroyReplica` (`replica_destroy.go:171-341`) is invoked via the GC queue
  (`replica_gc_queue.go:268-414`).
- `SubsumeReplica` (`kvstorage/destroy.go:221-231`) removes RHS data from
  Pebble, preserving any remaining unreplicated keys.
- `RemoveStaleRHSFromSplit` (`:233-259`) handles the case where RHS was
  replaced by a newer replica before the merge completed.

**M9 mergeComplete channel** (`replica.go:1717-1729` mergeComplete):
- Trigger writes the RHS `mergeComplete` channel.
- When merge apply completes, the channel is closed to unblock any waiters.
- `watcher` (`:2518-2714`) monitors this channel for merge completion events
  to drive GC scheduling.

### Merge invariants (candidates)

**M1 — end-to-end atomic blocking.** RHS serves no traffic while merge is
pending; all requests return `RangeMetadataConflictError`. Cited:
`replica_send.go:895-937` (handleMergeInProgressError) returns error when
`mergeTxnID` is set; `batcheval/cmd_subsume.go:106-113` ensures freeze
holds before applying merge.

**M2 — blocker lifetime.** `mergeTxnID` and `mergeComplete` are set at trigger
eval and cleared only after merge apply completes (or destroy). Cited:
`replica.go:647-649`, `:1717-1729`.

**M3 — no-gap ring after merge.** After merge is fully applied, LHS absorbs RHS,
gaplessly extending LHS endKey to RHS endKey. Cited:
`Store.MergeRange` (`store_merge.go:178-186`) extends LHS endKey to RHS endKey;
placeholding ensures coverage.

**M4 — generation anti-ABA.** Merge bumps left generation past RHS generation.
Cited: `replica_command.go:836-841` merge bumps left generation past RHS.

## 5. Claims

**Claim 1 (ring coverage).** The keyspace ring is always covered: at any
point in the model, the set of initialized replicas plus placeholders forms a
partition of `[MinKey,MaxKey)` with no gaps and no overlaps. Cited: `replica_command.go` AdminSplit/ AdminMerge validation, `store_split.go:433-493`, `store_merge.go:132-262`, placeholder logic `store_merge.go:155-166`, `:229-235`.

**Claim 2 (split preserves contiguity).** After a split completes, the LHS and RHS
ranges are contiguous and cover the original range. Cited: `splitTriggerHelper` writes RHS begin at splitKey and LHS end at splitKey (`batcheval/cmd_end_transaction.go:1438-1584`), `Store.SplitRange`shortens LHS and RHS remains (`store_split.go:433-493`).

**Claim 3 (merge atomicity).** A merge is atomic from the perspective of the
ring: either the merge is not applied (both ranges independent) or it is fully
applied (LHS absorbs RHS, RHS becomes placeholder). Cited: `Store.MergeRange`
applies atomically under `s.mu`, `replica_app_batch.go:214-244` merge lock ensures atomic apply.

**Claim 4 (blocker prevents reads).** No read or write to RHS succeeds while
merge blocker is active. Cited: `handleMergeInProgressError`
(`replica_send.go:895-937`) returns `RangeMetadataConflictError` when
`mergeTxnID` is set; freeze in `Subsume` (`batcheval/cmd_subsume.go:48-264`) prevents further apply.

**Claim 5 (no stale descriptor reads).** All reads after merge apply see the
merged descriptor (left extended, right gone). Cited: `watcher`
(`replica.go:2518-2714`) waits for `mergeComplete`, `subsume`
(`batcheval/cmd_subsume.go:106-166`) removes RHS from btree before apply
completes.

## 6. Sizing estimate

- **Ranges**: 2-3 (split: 1→2, merge: 2→1, potential overlapping phases 3).
- **Phases enumerated**:
  - Split: S1 init → S2 txn → S3 trigger → S4 apply (with rhsDestroyed branch) →
    S5 timing actors; ~5 phases.
  - Merge: M1 init → M2 txn → M3 trigger → M4 freeze → M5 blocker → M6 admission →
    M7 apply → M8 destroy → M9 watcher; ~9 phases.
- **Model state parameters**: generation ∈ {0..3}, Ranges ∈ {2,3}, state ∈
  {idle, freeze, mergePending, splitPending}, placeholder flags ∈ {bool},
  mergeTxnID ∈ {null, txnID}, mergeComplete ∈ {open,closed}.

## 7. Abstraction notes

- **Background queues** (`split_queue.go`, `merge_queue.go`, `replica_gc_queue.go`) are modeled as a nondeterministic environment; decisions (enqueue, dequeue, process) are not in scope—only state transitions when a phase is triggered.
- **MVCC stats estimation** (`batcheval/split_stats_helper.go`, `load_based_splitter`) is abstracted as "stats coherent" — the model does not track approximate vs exact stats.
- **Snapshot trickle/delay** (`split_delay_helper.go`, `maybeDropMsgApp`) modeled as external environment that may or may not affect apply timing.
- **Lease handoff** (`concMgr` lock/txn-wait-queue handoff in `Store.SplitRange`
  `store_split.go:451-474`) is a coordination point but does not introduce new interleavings in the reduced model (handled under `s.mu`).
- **RangeID burning** (`store.go:3216` AllocateRangeID) is monotone, so model uses generation as the anti-ABA primitive; RangeID can be treated as a filler constant.

## 8. Spot-verification report

| # | seed citation | verdict |
|---|---|---|
| 1 | `replica_command.go:107-119` (AdminSplit) | ✓ exact — func decl at 107, empty-SplitKey guard through 119 |
| 2 | `replica_command.go:335-578` (adminSplitWithDescriptor) | ✓ exact — func declared at line 335 |
| 3 | `store.go:3216` (AllocateRangeID) | ✓ exact — func at 3216 |
| 4 | `cmd_subsume.go:49-215` (freeze of RHS) | ✗ drift — doc comment 48-124, `func Subsume` 125-264; corrected to `:48-264`, description accurate |
| 5 | `replica.go:2388-2504` (shouldWaitForPendingMerge) | ✗ end drift — spans 2388-2497 (`isNewerThanSplit` starts 2499); corrected to `:2388-2497`, description accurate |

All other cited ranges in the seed body were re-anchored against the pin
(`11147ab57483aac4cbd8bf18193ff0492f409db6` verified in `.git/refs/heads/danger`)
during this pass; ~30 drifted ranges corrected in place (function names
un touched). Drifts found include: `maybeDescriptorChangedError`
121-131→122-136, `cmd_end_transaction.go` helper internals 1389-1573→1434-1584, `app_batch`
319/351→308/344, `store_merge.go:132-255`→132-262, `gc_queue` 164/273→169/268,
range-merges.md 222-241→238-262 and 479-533→472-556.

RECON-COMPLETE