# Valkey drift check — failover (replica election + manual failover + slot fences)

**status:** drift-check-complete · **subsystem:** failover · **model:** `danger/redis_failover.dg`
**recon of record:** `docs/recon/failover.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`, unstable/8.x lineage, verified by `git log -1` in `/home/termag/termag/projects/redis/redis`)
**drift target:** valkey @ `cd9f4b3eaea82038df1914373461ef10e7d15afd` ("Skip the redundant delete in GETDEL when the key does not exist (#5089)", verified by `git log -1` in `/home/termag/termag/projects/redis/valkey`)
**lineage note:** valkey forked from redis 7.2, so the drift below is *two* moves at once: (a) 7.2→8.x redis changes the recon absorbed (ASM, dict→hashtable, etc.) are mostly *absent* in valkey, and (b) valkey's own changes (FAILOVER_AUTH_NACK, slot-migration overhaul, shard ids, renames). Every valkey line cite below was verified against the pinned checkout.

## 1. FILE MAP

| recon-cited redis file | redis lines | valkey file | valkey lines | drift |
|---|---|---|---|---|
| `src/cluster_legacy.c` | 6906 | `src/cluster_legacy.c` (same name) | 9918 | very large: slave→replica / master→primary rename throughout; new FAILOVER_AUTH_NACK protocol; slot fences rewritten for shard-aware slot migration; SETSLOT split into parse (`clusterParseSetSlotCommand`, 8665) + replicated execute (`clusterCommandSetSlot`, 8786); `CLUSTER MIGRATESLOTS` handler lives in the new sibling |
| `src/cluster_legacy.h` | 386 | `src/cluster_legacy.h` (same name) | 611 | large: `clusterState`/`_clusterNode` kept (state fields mapped in §2.0); `importing_slots_from`/`migrating_slots_to` are now `dict*` (h:540-541), not arrays; new `voterElectionState` enum (h:146-153) + `voter_election_state` field (h:515); new msg type `CLUSTERMSG_TYPE_FAILOVER_AUTH_NACK` (h:174); `slaveof` field renamed `replicaof` (wire offset static_assert h:406) |
| `src/networking.c` (pause machinery) | 6272 | `src/networking.c` (same name) | 7532 | moderate; pause functions moved but semantically identical (§2, C5) |
| `src/server.c` (cron pause expiry) | 8851 | `src/server.c` (same name) | 8671 | small for this subsystem; `updatePausedActions()` callsite now server.c:1784 |
| — (not cited by recon) | — | **new sibling** `src/cluster_migrateslots.c` (2964) + `.h` | — | valkey's atomic slot-migration job machine; the analog of redis's `src/cluster_asm.c` (4223 lines) that recon §7.6 modeled away. Intersects failover at `clusterSlotFailoverGranted` (1362) and the import fence removal (§2, C6) |
| — (not cited by recon) | — | **new sibling** `src/cluster.c` (1869) + `src/cluster.h` (166) | — | thin dispatch layer; `clusterNodeIsVotingPrimary` lives in cluster_legacy.c:168, declared cluster.h:108 |
| `src/iothread.c` (not cited by recon) | — | renamed → `src/io_threads.c` (1372) | — | rename only; no failover surface |
| `src/dict.c` (not cited by recon) | — | split → `src/hashtable.c` (2732) + `src/dict.h` | — | valkey keeps the `dict` API name in cluster code (`dictFind(server.cluster->importing_slots_from, …)` cluster_legacy.c:385); storage engine renamed. No failover-surface impact |
| — (not cited by recon) | — | **new sibling** `src/lrulfu.c` | — | eviction policy; no failover surface |

## 2. SEMANTIC DELTAS (claim by claim)

### 2.0 State-field map (recon §1 table) — all fields survive, renamed

`clusterState` fields (valkey `cluster_legacy.h`): `currentEpoch` h:532 · `migrating_slots_to`/`importing_slots_from` (now `dict*`) h:540-541 · `slots[]` h:542 · `failover_auth_time/count/sent/rank/epoch` h:547-552 (+ new `failover_failed_primary_rank`) · `mf_end` h:556 · `mf_slave`→**`mf_replica`** h:559 · `mf_master_offset`→**`mf_primary_offset`** h:561 · `mf_can_start` h:563 · `lastVoteEpoch` h:566 · `owner_not_claiming_slot` h:592. `clusterNode.configEpoch` h:476, `slots` h:477, **new `voter_election_state`** h:515. `clusterMsg` wire offsets unchanged: static_asserts h:401-414 (`currentEpoch` 16, `configEpoch` 24, `offset` 32, `sender` 40, `myslots` 80, `slaveof`→`replicaof` 2128, `mflags` 2253; `FLAG0_PAUSED`/`FLAG0_FORCEACK` h:421-423). Function renames: `clusterHandleSlaveFailover`→`clusterHandleReplicaFailover` (6528) · `clusterFailoverReplaceYourMaster`→`clusterFailoverReplaceYourPrimary` (6476) · `clusterSetNodeAsMaster`→`clusterSetNodeAsPrimary` (3297) · `clusterHandleSlaveMigration`→`clusterHandleReplicaMigration` (6799) · `replicationGetSlaveOffset`→`replicationGetReplicaOffset`.

### C1 ElectionSafe — STILL VALID (mechanism intact, line cites re-mapped)

Load path in valkey: voter eligibility `clusterNodeIsVotingPrimary` (cluster_legacy.c:168-171: primary && numslots>0); once-per-epoch vote guard `lastVoteEpoch == currentEpoch → deny` (6124-6129, now *also sends a NACK*), set only at grant (6182); ACK counted only from a voting primary with `sender_current_epoch >= failover_auth_epoch` (4965-4972); quorum `size/2+1` (`needed_quorum`, 6533; win test 6752). Two winners in one epoch still need two intersecting quorums ⇒ ≥1 double voter, denied by 6124. **Claim holds; no model change.**

### C2 / C2′ AuthCountIntegrity — CHANGED (valkey added receiver-side dedup + NACK; the model's B1 falsification is FIXED upstream)

Recon's load-bearing fact "no per-sender dedup at the receiver (redis 3541-3547)" is **no longer true in valkey**: `clusterProcessFailoverAuthAck` (6204-6220) drops ACKs from any sender whose `voter_election_state` is already `VOTER_ACKED`/`VOTER_NACKED` (6211-6213), so a duplicated ACK letter from one voter increments `failover_auth_count` **at most once per election** (state reset per new request, `clusterResetFailoverAuthResponses` 6192-6201, called at 6744). Additionally a new `FAILOVER_AUTH_NACK` message (type 11, h:174; payload echoes the rejected request's epoch, h:209-215) implements fast-fail: `clusterProcessFailoverAuthNack` (6242-6273) + `clusterFailoverAbortIfQuorumUnreachable` (6275-6304) reset the election early (valkey commits f2c1c5e9d, 2c1e7d25b). NACKs never grant votes, so ElectionSafe is untouched.
**Model claim status:** the model's C2 (falsified as B1 under redis: duplicate-letter inflation) is a claim about redis@2c5cf6d and stays in the file as such; **against valkey the B1 mechanism no longer exists** — the once-per-(voter,epoch) guarantee is now receiver-side, not transport-dependent. Not a "claim now false" case (the opposite); no model fix required. A valkey-faithful remodel would move the dedup into `tally_ack` (cites 6204-6220) — named follow-up, not done here.

### C3 WinnerEpoch — STILL VALID

Winner sets `configEpoch = failover_auth_epoch` when smaller (6758-6761); election start is a fresh `currentEpoch++` (6739-6741, plus a debug-only fixed-epoch hook 6735-6738); peer adoption is still adopt-max (4418-4425); the slot-epoch guard still denies candidates whose `requestConfigEpoch` is below any claimed slot's owner epoch (6146-6178, now also sends UPDATE + NACK 6173-6175). **Claim holds; no model change.**

### C4 / C4c MFOffsetGate — STILL VALID as modeled (mechanism unchanged; B2 staleness window also unchanged)

Master side: MFSTART handler resets state, arms `mf_end = now + cluster_mf_timeout`, `mf_replica`, and pauses writes via `pauseActions(PAUSE_DURING_FAILOVER, now + cluster_mf_timeout * CLUSTER_MF_PAUSE_MULT, PAUSE_ACTIONS_CLIENT_WRITE_SET)` (4991-5016, pause at 5008-5009; `CLUSTER_MF_PAUSE_MULT`=2 h:16; timeout is now the *config* `cluster-manual-failover-timeout`, default 5000ms, config.c:3740 — redis had the `CLUSTER_MF_TIMEOUT` macro). PAUSED flag on outgoing packets while `mf_end` (5508); offset fill 5501-5506. Replica side: accepts `mf_primary_offset` only from a PAUSED-flagged packet from its primary, and only while `mf_primary_offset == -1` (4448-4457) — **the round/epoch guard is still absent**, so the model's B2 finding (stale PAUSED packet from an earlier round arms `mf_can_start` against an old offset) describes valkey identically. Arm: `clusterHandleManualFailover` 6958-6979 → `manualFailoverCanStart` 6910-6928 (equality test 6968). Driver: `CLUSTER FAILOVER` 9227-9301 (FORCE→`manualFailoverCanStart` 9290; TAKEOVER→bump+promote 9273-9279; plain→`clusterSendMFStart` 9296). **Claims C4 (broken, design form) / C4c (holds, code-true form) unchanged; no model change.**

### C5 MFBoundedPause — STILL VALID

Every exit is message-free: `resetManualFailover` unpauses master-side (6936-6947, unpause 6940), called on timeout (`manualFailoverCheckTimeout` 6949-6954, cron callsite 7286), on promotion (6510), and on re-arm (5005, 9269); wall-clock expiry is unchanged in `updatePausedActions` (networking.c:7109-7127), driven from `serverCron` (server.c:1784); `pauseActions` keeps end=max(end,new) (networking.c:7174-7191), `unpauseActions` 7193-7197. **Claim holds; no model change.**

### C6 ImportFence — **CHANGED: FALSE of valkey@cd9f4b3 (fence deliberately removed)**

Recon's claim "an `importing_slots_from[j]` slot is never rebound by bus messages (redis 2485)" is **removed in valkey**: `clusterUpdateSlotsConfigWith` (3352) rebinds an importing slot whenever `isSlotUnclaimed(j) || slots[j]->configEpoch < senderConfigEpoch || clusterSlotFailoverGranted(j, sender)` (3411-3413) — there is **no importing-slot `continue`** (removed by valkey PR #445 "Slot migration improvement", 6e7af9471; the fence it replaced was added in a3755ae9e). New behavior, two bus-driven paths that write `slots[j]` while an import is armed:
1. **Rebind with import fix-up** (3466-3499): if the slot was being imported from `in ≠ sender`, the import source *follows* the new owner when sender is in the import source's shard (`setImportingSlotSource(j, sender)`, 3466-3477) and is *cleared* on a cross-shard claim (3480-3491); the rebind itself is still `clusterDelSlot`+`clusterAddSlot` in one step (3493-3495). Motivation: a failover in the migration source shard must not freeze the import.
2. **Import-source-vanished takeover** (3545-3579): if the import source stops claiming the slot, a primary clears its importing state and, if it doesn't own the slot, *claims it itself* (`clusterDelSlot`/`clusterAddSlot(myself)` 3565-3566) and bumps `configEpoch` without consensus (3567) — coverage healing for a primary crash mid-finalization.

**Model claim status:** C6 is a true property of redis@2c5cf6d (verified in the `fence` model) and is **false as a statement about valkey**. Model fix applied (header scope note at the claim; the invariant is re-scoped to the redis pin — the model deliberately keeps redis semantics because the valkey replacement property needs shard identity, which the model abstracts away, §A5). The valkey-true replacement property to model in a follow-up: **ImportFollowsOwner** — a bus rebind of an importing slot carries `importing_slots_from[j]` to the claimant iff claimant is in the old source's shard, else clears it; plus SingleOwner/atomic del-add still hold (3493-3495). `CLUSTER SETSLOT STABLE/NODE` remains an admin close of the import state (STABLE 8885-8888; NODE 8889-8961, self-assignment clear+bump 8938-8958), now *replicated to replicas before execution* (`clusterCommandSetSlot` 8786-8884 — new blocking replication step, 8822-8871).

### C7 EpochNoRegress — STILL VALID within model scope (one new exception, outside scope)

Bus rebind still requires `slots[j]->configEpoch < senderConfigEpoch` (3412), peer `configEpoch` adoption is max-only (4421-4425), UPDATE messages with `n->configEpoch >= reportedConfigEpoch` are dropped (5024). **New exception:** `clusterSlotFailoverGranted(j, sender)` (3413; defined cluster_migrateslots.c:1362-1378) lets a migration *target* claim a slot with `configEpoch ≤` the owner's — a deliberate epoch-rule bypass that only exists while a `CLUSTER MIGRATESLOTS` export job is in `SLOT_EXPORT_FAILOVER_GRANTED` state. That job machine is the slot-migration subsystem (recon §7.6 analog; own wave, modeled away). Within the model's scope (legacy SETSLOT migration only, no migration jobs) the exception is unreachable and **C7 stands; no model change.**

### C8 MigrationSafety — STILL VALID

`clusterHandleReplicaMigration` (6799-6868): cluster-state-ok gate (6812), barrier `ok_replicas <= cluster_migration_barrier → return` (6814-6818), orphaned+`MIGRATE_TO`+`numslots > 0` target (6820-6852), smallest-id candidacy (6854-6860), `CLUSTER_REPLICA_MIGRATION_DELAY` gate + `clusterSetPrimary(target,1,1)` (6862-6868); cron gate `orphaned_primaries && max_replicas >= 2` (7296-7298). Migration still never moves slots. **Claim holds; no model change.**

### Cross-cutting deltas (no claim impact, model-affecting behaviors to note)

- **Election reset on equal/higher epoch claim no longer skips manual failovers.** Redis@2c5cf6d guards the reset with `mf_end == 0` (redis cluster_legacy.c:3095-3108, "Don't reset a manual failover"). Valkey's reset (4426-4446) has **no `mf_end` guard** — a PAUSED-window PONG from a fresh winner now aborts an in-flight MF election. Safety-neutral for every claim (the reset only reschedules; vote-once and quorum are untouched), but the model's `handle_pingpong` still encodes the redis guard. Documented here; remodel optional (the MF claims C4/C4c/C5 do not depend on it).
- **FORCEACK is broader:** automatic failovers may set FORCEACK when the candidate is the best-ranked replica and the FAIL is fresh (`clusterRequestFailoverAuth` 5990-6016, esp. 6007-6012). The voter side already treats FORCEACK as a bit; claim-neutral.
- **`clusterBumpConfigEpochWithoutConsensus`** is valkey 2667-2694 (still refuses when already maximal); **collision resolution** 2744-2760 (smaller-id bumps — termination argument unchanged); adopt-max 4418-4420; **`clusterUpdateState`** also runs the NACK quorum-unreachable abort (6275-6304, dispatched via CLUSTER_TODO_UPDATE_STATE).
- **beforeSleep/cron shape preserved:** `clusterBeforeSleep` 7309-7340 (MANUALFAILOVER→`clusterHandleManualFailover`+`clusterHandleReplicaFailover`; FAILOVER→`clusterHandleReplicaFailover`), cron tail: `manualFailoverCheckTimeout` 7286, `clusterHandleManualFailover` 7289, `clusterHandleReplicaFailover` 7290. A new `CLUSTER_TODO_HANDLE_SLOT_MIGRATION` bit runs the migration-job cron (7337-7339) — slot-migration subsystem.
- **New node flag** `CLUSTER_NODE_MY_PRIMARY_FAIL` gossiped in ping extensions (4393-4401) feeds `myselfIsBestRankedReplica` (174-…) — timing only, modeled away per recon §7.1.

## 3. Model header note (applied to `danger/redis_failover.dg`)

- Pin comment updated to `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd`, keeping the `redis @ 2c5cf6d…` provenance line and a pointer to this document.
- **Renamed-path check:** the header citation list names only `src/cluster_legacy.c`, `src/cluster_legacy.h`, `src/networking.c`, `src/server.c` — none of these was renamed in valkey. Neither `iothread.c` (→ `io_threads.c`) nor `dict.c` (→ `hashtable.c`) appears anywhere in the model header (verified by grep), so no path renames were needed.
- **Citation policy:** per instructions, line numbers in the header were *not* renumbered; they remain `(redis@2c5cf6d line)` cites, with the valkey line map living in §2 of this document. The claims-list entries for C6 (fence removed — claim false of valkey, re-scoped to the redis pin) and C2 (receiver dedup added — B1 mechanism gone upstream) carry valkey `path:line` cites.
- At the time this note was written, no transitions, claims, or params were changed; header edits were comment-only, so the verified ladder and every recorded verdict row were untouched.
- **Superseded (repair L5, review failover):** the model has since gained the `acked_f` receiver-side ACK dedup arm (`VK_DEDUP`, valkey cluster_legacy.c:6204-6220), the provenance variant `vk_dedup0`, the `expect [] => violates MFOffsetGate` row (B2), and the repair-lane claims recorded in `port/logs/failover-repair-summary.md`. The semantic map in SS2 above remains accurate against the pinned valkey tree; only this model-status note is stale.

VALKEY-DRIFT-COMPLETE
