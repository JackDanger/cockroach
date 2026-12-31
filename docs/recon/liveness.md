# Recon: node liveness (kvserver/liveness)

pin: `crdb @ 11147ab57483aac4bd8bf18193ff0492f409db6`
Status: RECON-COMPLETE

## 0. Source map

- `pkg/kv/kvserver/liveness/liveness.go` — `NodeLiveness`: heartbeat loop, heartbeat, increment-epoch, drain/membership updates. (`NodeLiveness` type declared `liveness/liveness.go:268`.)
- `pkg/kv/kvserver/liveness/cache.go` — `Cache`: gossip-fed in-memory map + IsLiveMap. (`cache.go:46`.)
- `pkg/kv/kvserver/liveness/storage.go` — `Storage` interface + `storageImpl` KV writes (`storage.go:26-73`).
- `pkg/kv/kvserver/liveness/livenesspb/liveness.go` — `Liveness.IsLive/Compare`, `NodeVitality` per-usage liveness predicates (`livenesspb/liveness.go:47-53, 382-420`).
- Lease interplay: `pkg/kv/kvserver/leases/{status.go,build.go}`, `kvserver/replica_range_lease.go`, `batcheval/{cmd_lease_request.go,cmd_lease.go}`.

## 1. State

1.1 — KV record (`livenesspb.Liveness`): `node_id, epoch, expiration, draining, membership` (`livenesspb/liveness.proto:13-59`). One row per node under `keys.NodeLivenessPrefix` (`storage.go:46-57`).

1.2 — Per-process locks/sems (`liveness/liveness.go:268-303`):
- `selfSem`, `otherSem` (capacity-1 channels) — serialize self-heartbeats, and drain/membership updates (`sem()` selector `liveness.go:381-386`).
- `heartbeatToken` (capacity-1) — gates the heartbeat loop task (`liveness.go:290-296, 678-685`).
- `onIsLiveMu` — callback registry, guarded (`liveness.go:297-308`).
- `started` atomic — Start-once / no synchronous heartbeats before the loop in test builds (`liveness.go:310, 641-645, 765-772`).

1.3 — `Cache.mu` (`cache.go:47-63`): RWMutex guarding `nodes map[NodeID]Record` and `lastNodeUpdate map[NodeID]UpdateInfo`; `notifyLivenessChanged` fun ptr installed after construction (`cache.go:95-102`) — no circular dependency at lock time.

1.4 — `Record` = proto + `raw` bytes used as the CPut expected value (`liveness.go:312-321`, `LivenessUpdate` `storage.go:64-79`).

1.5 — Store-side: `s.livenessMap atomic.Value` snapshot of `IsLiveMap` (`store_raft.go:786, 1088`) — replaced wholesale, never mutated in place.

## 2. Lock/partition scheme

2.1 — In-process single-writer per record: every mutating path takes `nl.sem(nodeID)`/`selfSem` before reading `old` and after computing `now`: heartbeat `liveness.go:803-809`, drain `liveness.go:496-506`, membership `liveness.go:449-464`, increment-epoch `liveness.go:1010-1019`. Partition: self vs others.

2.2 — Cross-process serialization is the CPut: `Update` writes `b.CPut(key, v, update.oldRaw)` inside a `Require1PC` txn, with `ModifiedSpanTrigger{NodeLivenessSpan}` so the liveness-range leaseholder re-gossips on commit (`storage.go:110-150`); `Create` CPuts against `nil` expected value (`storage.go:182-208`).

2.3 — Reads never hit KV in the hot path: gossip callback feeds `cache.maybeUpdate` (`cache.go:109-118, 145-176`); `handleCondFailed` callbacks feed the cache with the KV-actual value on CAS failure (`liveness.go:869-875, 1150-1178`) — the failed put is the cache invalidation channel.

2.4 — Engine/disk gate: every liveness write first `verifyDiskHealth` — singleflight'd `WriteSyncNoop` on LogEngine (only), all engines concurrently; a stalled disk means liveness loss is *intended* (`liveness.go:1090-1159`).

## 3. Heartbeat/epoch constants

3.1 — Constants: heartbeat interval = `livenessThreshold - renewalDuration`; liveness expires at `now + livenessThreshold` (`liveness.go:653-656, 841-842`). Each tick sets epoch `(per Start) incrementEpoch := true` only for the first heartbeat after process start (`liveness.go:653, 696-700`) — epoch increments once per incarnation, clearing `Draining` (`liveness.go:834-837`).

3.2 — Timestamp discipline inside `heartbeatInternal` (`liveness.go:772-895`):
- `beforeQueueTS` → `minExpiration` captured *before* queuing on sem (`liveness.go:793-796`).
- After queueing, skip if `minExpiration < curLiveness.Expiration` (`liveness.go:817-823`) — redundant-heartbeat elimination without coalescing.
- Fresh `afterQueueTS` read for the new expiration (`liveness.go:841-842`).
- Backward clock guard: `newLiveness.Expiration.Less(oldLiveness.Expiration)` → hard error (`liveness.go:845-848`; comment notes HLC guards hold only within a process lifetime).
- Documented gap: the `errNodeAlreadyLive` success path does *not* guarantee `expiration ≥ callTime + threshold` (TODO comment `liveness.go:792-794, 867-875`).

3.3 — `IsLive` = `now < Expiration`, no max-offset adjustment (comment `livenesspb/liveness.go:35-52`, impl `liveness.go:47-49`). `Compare` orders records by `(Epoch, Expiration)` (`livenesspb/liveness.go:53-64`).

## 4. Fence counter on node join

4.1 — On join, the node ID is allocated and `CreateLivenessRecord` writes an epoch-0 record with no expiration (`server/node.go:2867-2871` → `storage.go:180-208`; bootstrap path `kvserver/store_init.go:70-95`). RAFT reply: leaseEpoch() refuses epoch-0 records (`leases/build.go:497-505`).

4.2 — First heartbeat bumps epoch→1 — this is the fence: all epoch leases held by the previous incarnation (start-time before restart / minLeaseProposedTS) are dead and can never be renewed; the epoch is the only "counter fence" in the record at this pin (no `Fence` field in `liveness.proto:13-59`).

4.3 — Restart-safety across the fence is enforced in *lease* space, not liveness: `Lease` start/sequence + `minLeaseProposedTS` keep post-restart leases (`replica_range_lease.go:1071-1082`), and PROSCRIBED status covers disturbed leases (`leases/status.go:141-150`).

## 5. IsLive map update ordering (concurrency surface)

5.1 — `Cache.maybeUpdate` (`cache.go:145-176`): lock; `livenessChanged(old, new)` decides replacement (`cache.go:178-204`): replace iff `Compare(new) > 0`, or epoch+expiration equal but `Draining`/`Membership`/`raw` changed; then `notifyFn(old,new)` is invoked **after unlock**.

5.2 — `cacheUpdated` (`liveness.go:552-576`): fires IsLiveCallbacks on the not-live→live transition computed against `nl.clock.Now()`, plus decommissioning/decommissioned hooks.

5.3 — Store snapshot: `Store.updateLivenessMap` copies `GetIsLiveMap()` into a fresh map and *overrides* `IsLive=false` entries with `ConnHealth` (a different liveness source, with documented false negatives/positives) before atomic Store (`store_raft.go:1068-1088`); refreshed every tick loop iteration (`store_raft.go:995-999`) and in `nodeIsLiveCallback` (`store_raft.go:838-842`).

5.4 — Ordering races named in code: `nodeIsLiveCallback` vs `processTick` may see the previous map snapshot; benign because "we expect the newly live node to eventually unquiesce the range" (`store_raft.go:824-833`). Callbacks batched through a stale copy (`liveness.go:762-770 → 552-576`) and from `notifyIsAliveCallbacks` re-scanning the whole cache at callback-fire time (`liveness.go:1122-1130`).

5.5 — Latent bug (candidate F-finding): `Cache.checkForStaleEntries` (`cache.go:338-348`) sets `l.lastUnavailableTime = now` on a **loop copy** of `UpdateInfo` and never writes back to `c.mu.lastNodeUpdate` — the suspect window marking is a no-op; `descUnavailableTime` fed to vitality is a local change only (`cache.go:251-253, 239-260; cache.go:44-50`). (Present at pin; also means the `lastUpdateTime` staleness path never flips a node to dead-by-descriptor via that function.)

## 6. Concurrent heartbeat races

6.1 — Loop vs synchronous `Heartbeat`: both funnel into `heartbeatInternal` (`liveness.go:742-756`); coalesced by sem + `minExpiration` skip, so a thundering herd collapses to one write (`liveness.go:793-823`). Synchronous heartbeats are (rarely) external — lease-promotion path at `replica_range_lease.go:562-587`.

6.2 — Two heartbeats of the *same* node racing cross-process: each CPuts with its own `oldRaw`; exactly one matches; the loser gets `handleCondFailed(actual)`, refreshes cache, and — if actual is still live and it wasn't incrementing epoch — returns `errNodeAlreadyLive` (counted as success: `liveness.go:866-880`) (TODO(bdarnell) that this is also returned when actual expired in flight: `liveness.go:857-864`). Else `ErrEpochIncremented` (`liveness.go:127-129, 876`), retried by the loop (`liveness.go:682-689`, `Start` loop overall `liveness.go:633-711`).

6.3 — IncrementEpoch vs resurrecting node: pre-check `!IsLive(now)` (`liveness.go:1014-1024`) is advisory (racy); CAS is the real arbiter — `actual.Epoch > expected` → `ErrEpochAlreadyIncremented` (backlog scenario documented `liveness.go:1001-1010`); `actual.Epoch <` → hard error (unreachable by protocol); equal-epoch mismatch → `ErrEpochCondFailed{expected, actual}` (`liveness.go:1036-1048`) — "is the node still live?" (`liveness.go:84-95`).

6.4 — Membership/drain vs epoch race: `SetMembershipStatus` serializes with `sem(nodeID)`; the comment cites the historical stuck-decommissioning bug #17995 as the reason `errChangeMembershipStatusFailed` is retried (`liveness.go:440-494`). Failed CAS preserves the stale cache at `SetDraining` (`liveness.go:520-530`).

## 7. Lease claiming against liveness

7.1 — Status evaluation: for `LeaseEpoch`, `leases.Status` reads the *cache*: `!ok || cache.Epoch < lease.Epoch` → `LeaseState_ERROR` (cannot serve; redirect instead of re-acquire — `leases/status.go:118-141`); expiration of a matched-epoch lease is indirect (from liveness expiration, `kvserverpb/lease_status.go:26-40`).

7.2 — Claim construction: `OpenLease`→ epoch lease requires `GetLiveness(nextHolder).Epoch != 0` (`leases/build.go:497-505`); safety: `Acquisition() && !PrevLeaseExpired` is an assertion failure — the caller must guarantee start > prev end (`leases/build.go:193-208`).

7.3 — Obligations before proposing (built by `nodeLivenessManipulation`, executed at `replica_range_lease.go:601-652`):
- Extension with expired epoch lease → self-heartbeat first (`leases/build.go:643-651`).
- Acquisition replacing an expired epoch lease → increment prev holder's epoch via `IncrementEpoch` — pre-conditioned on the exact cached record, gated on claimant being live itself (`leases/build.go:655-668`); the CPut failing ⇒ NotLeaseHolderError, never a lease proposal (`replica_range_lease.go:647-652`).

## 8. Candidate model claims

All claims cite `path:line`.

**C1 (epoch fences expire old leases).** Once a node's epoch is incremented (from `e` to `e+1`) and that record is visible in the cache, no lease with epoch `e` can be valid after `t_end`, where `t_end` is the earlier of:
- the expiration timestamp of the epoch-`e` record persisted in KV at increment time,
- the epoch-`e` record's expiration timestamp as of the successful `IncrementEpoch` CPut (`liveness.go:1036-1048`, `storage.go:102-112`).

*Citation*: `leases/build.go:497-505` (epoch-0 rejected), `replica_range_lease.go:1071-1082` (minLeaseProposedTS fence), `livenesspb/liveness.go:53-64` ( Compare ordering).

**C2 (at most one epoch valid per node incarnation).** For a given node, there is at most one epoch value `e` such that a liveness record `(e, exp)` with `exp > now` exists in the cache. Epoch increments are serialized by the CPut CAS (`storage.go:81-95`); concurrent increment attempts yield `ErrEpochAlreadyIncremented` or `ErrEpochCondFailed`, both indicating the expected record is no longer current (`liveness.go:1036-1048`).

*Citation*: `storage.go:81-95` (CPut CAS), `liveness.go:1036-1048` (increment CAS handlers), `liveness.go:1010-1019` (semaphore serialization).

**C3 (cache never shows future rows).** A `Record` in `cache.nodes` is always older than or equal (by HLC timestamp) to the KV row it was derived from. Gossip updates are applied by `maybeUpdate` only when `livenessChanged` returns true, which requires `Compare(new) > 0`; for equal `(epoch, expiration)`, only changes to `Draining`, `Membership`, or `raw` bytes trigger replacement (`cache.go:145-176, 178-204`).

*Citation*: `cache.go:145-176`, `cache.go:178-204` (`livenessChanged`), `livenesspb/liveness.go:53-64` (`Compare`).

**C4 (stale-expiration zombie heartbeat cannot resurrect a node).** A heartbeat from a node whose cached record has epoch `e` whose expiration is in the past (`exp < now`) cannot succeed unless the CAS sees an equally-stale expected value (`oldRaw`). If the record has been increment_epoch'd to `e+1` by another node, the heartbeat CAS fails with `ErrEpochIncremented` (`liveness.go:876`). If a concurrent heartbeat with a newer `oldRaw` wins first, the loser's `handleCondFailed` updates the cache to the *latest* live record, not the stale one attempted (`liveness.go:869-875`).

*Citation*: `liveness.go:857-864` (`errNodeAlreadyLive` logic), `liveness.go:869-875` (`handleCondFailed` cache refresh), `liveness.go:127-129` (`ErrEpochIncremented`), `liveness.go:866-880` (failure handling).

## 9. Sizing estimates

**Full-fidelity** (prove tier):  
- `nodes ∈ [1..N]`, `epochs ∈ [0..N·E_max]` (E_max = max concurrent increment backlog per node),  
- ticks = epoch increments + heartbeats (up to `O(N·E_max)`),  
- state ≤ `N × (E_max+1)` (one per node-incarnation).  

**Exhaust-tier candidates** (abstraction notes):  
- *Model A (single node)*: 1 node, epochs ∈ [0..2], ticks ∈ [0..3] — captures self-heartbeat vs increment race.  
- *Model B (two nodes)*: 2 nodes, epochs ∈ [0..2], ticks ∈ [0..4] — captures cross-node heartbeat races & increment fencing.  

**Abstraction notes**  
- Epoch increment is the only *write* that changes epoch; heartbeats only forward expiration. Model by splitting epoch increments into a distinct transition class.  
- Cache replacement is a deterministic *Compare* on `(epoch, expiration)`; model by ordering edges on `(epoch, expiration)` tuple.  
- Gossip delivery ordering is asynchronous but delivery is monotonic per key; model by allowing interleaving of `maybeUpdate` per node independently.  
- The `checkForStaleEntries` bug (C5 below) does not affect liveness semantics but does break the suspect_descriptor path; either omit or model as a debug path with no impact on C1–C4.

## 10. Latent bug (engineering hand-off candidate)

**C5 (stale-expiration descriptor marking).** `Cache.checkForStaleEntries` (`cache.go:338-348`) iterates over a **copy** of `UpdateInfo` values and writes `lastUnavailableTime` only to the local copy; the map entry in `c.mu.lastNodeUpdate` is never updated. This makes the suspect window logic (`descUnavailableTime`) a no-op; nodes never become dead-by-descriptor via this path (`cache.go:251-253, 239-260`).  

*Citation*: `cache.go:338-348` (loop copy mutation), `cache.go:44-50` (map type), `livenesspb/liveness.go:396-419, 528-555` (vitality consumers).  

**Recommendation**: Fix in upstream by storing back `l` to the map; or, for the model, treat `lastUnavailableTime` as always zero (omit this path) since it has no observable effect on C1–C4.
