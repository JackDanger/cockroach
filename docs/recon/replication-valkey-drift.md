# Valkey drift check: replication

Target pin: valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd (`valkey/` checkout,
clean). Recon of record: `docs/recon/replication.md` (redis @
2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0, claims C1-C9, gaps G1-G4). Model:
`danger/redis_replication.dg`.

**Verdict up front: every recon claim C1-C9 still holds on the valkey pin. No
model fix is required.** All drift is (a) wholesale renames
(`master`→`primary`, `slave`→`replica`, `master_repl_offset`→`primary_repl_offset`,
client replication fields moved into `ClientReplicationData *repl_data`,
`server.h:1360-1396`, pointer `server.h:1476`), (b) structural refactors that
preserve the cited invariants (`replBufWriter` inlined into
`feedReplicationBuffer`; `syncWithMaster` split into per-state handlers), and
(c) new valkey subsystems that must be *named as modeled-away* but do not
falsify any claim (dual-channel replication, reply blocking, forkless sync,
slot-import feeds, replica RDB-save bio thread). Details per claim below.

## 1. FILE MAP

Every file the recon cites, its valkey file, and drift size (redis lines →
valkey lines):

| Redis file (recon-cited) | Redis lines | Valkey file | Valkey lines | Drift |
|---|---|---|---|---|
| `src/replication.c` | 5667 | `valkey/src/replication.c` | 6685 | +1018: dual-channel, compression, forkless sync, slot-import feed, `replBufWriter` inlined, cohort full-sync |
| `src/server.h` | 5220 | `valkey/src/server.h` | 4777 | restructured: client repl fields → `ClientReplicationData`; `master_*`→`primary_*`; dual-channel enums; `replDataBuf` |
| `src/networking.c` | 6272 | `valkey/src/networking.c` | 7533 | `reploff_next`→`qb_applied`; reploff stamping moved to `commandProcessed`; replica write offload (`advanceReplicaReplBufferCursor`) |
| `src/server.c` | 8851 | `valkey/src/server.c` | 8672 | propagation funnel intact; GETACK gate pause-aware; shutdown GETACK catch-up; fsynced latch moved |
| `src/blocked.c` | 854 | `valkey/src/blocked.c` | 1076 | `handleBlockedClientsTimeout` moved out to `timeout.c`; WAIT call site intact |
| `src/aof.c` | 4199 | `valkey/src/aof.c` | 4553 | AOF write+fsync offloaded to bio thread; more `fsynced_reploff_pending` stores |
| `src/t_stream.c` | 7115 | `valkey/src/t_stream.c` | 4613 | alsoPropagate glue sites moved, one added (XDEL) |
| `src/bio.c` | 460 | `valkey/src/bio.c` | 486 | +`BIO_RDB_SAVE` (replica RDB disk save); +offloaded AOF write+fsync job writing `fsynced_reploff_pending` (`bio.c:333`, `bio.c:408`) |
| `src/timeout.c` | 194 | `valkey/src/timeout.c` | 194 | owns `handleBlockedClientsTimeout` (`timeout.c:130`) |

Renames named in the brief, and their relevance to this recon:

- `src/iothread.c` (1105) → `valkey/src/io_threads.c` (1373). Not cited by the
  recon by filename; the recon's io-thread cites go through `networking.c` /
  `server.h`. Valkey's io-thread model is *stricter* for replication:
  primary/replica link reads are never offloaded (`io_threads.c:711-716`), so
  the redis-pin `io_read_reploff` duplication is simply gone.
- `src/dict.c` (4185) → `valkey/src/hashtable.c` (2733). Not on the
  replication path: the backlog block index is still a `rax`
  (`server.h:1179`, `replication.c:429`).

New sibling files with a replication surface:

- `valkey/src/cluster_migrateslots.c` — slot-migration (ASM) stream import;
  feeds the replication buffer via `replicationFeedStreamFromSlotImport`
  (`replication.c:1080-1097`) and advances `read_reploff`
  (`cluster_migrateslots.c:1079`). Recon §5.9 already excluded ASM as a
  separate subsystem; the exclusion now must also name this feed.
- `valkey/src/reply_blocking.c` (1361, NEW) — reply blocking: replica sends
  are capped at the AOF-durable offset (`getReplicationSendLimit`,
  `replication.c:619-656`; reads `fsynced_reploff_pending`,
  `reply_blocking.c:65-73`). A new consumer of the fsynced lattice.
- `valkey/src/lrulfu.c` — eviction (LFU); no replication surface.

Global identifier renames (mechanical, everywhere): `master`→`primary`,
`slave`→`replica`, `master_repl_offset`→`primary_repl_offset`
(`server.h:2354`), `masterhost`→`primary_host`, `cached_master`→`cached_primary`
(`server.h:2415`), `master_replid`→`primary_replid` (`server.h:2450`),
`SLAVE_STATE_*`→`REPLICA_STATE_*` (`server.h:462-468`),
`replicationFeedSlaves`→`replicationFeedReplicas` (`replication.c:940`),
`replicationFeedStreamFromMasterStream`→`replicationFeedStreamFromPrimaryStream`
(`replication.c:1051`), `replicationSetupSlaveForFullResync`→
`replicationSetupReplicaForFullResync` (`replication.c:1233`),
`masterTryPartialResynchronization`→`primaryTryPartialResynchronization`
(`replication.c:1261`), `updateSlavesWaitingBgsave`→`updateReplicasWaitingBgsave`
(`replication.c:2593`), `sendBulkToSlave`→`sendBulkToReplica`
(`replication.c:2285`), `replicationAttachToNewMaster`→
`replicationAttachToNewPrimary` (`replication.c:2876`),
`replicationSetMaster`/`replicationUnsetMaster`→`replicationSetPrimary`
(`replication.c:5301`)/`replicationUnsetPrimary` (`replication.c:5378`),
`replicationCacheMaster(UsingMyself)`→`replicationCachePrimary(UsingMyself)`
(`replication.c:5658`, `5717`), `replicationResurrectCachedMaster`→
`replicationResurrectCachedPrimary` (`replication.c:5777`),
`slaveIsInHandshakeState`→`replicaIsInHandshakeState` (`replication.c:2729-2731`),
`get_ack_from_slaves`→`get_ack_from_replicas`.

## 2. SEMANTIC DELTAS

### Structural items (recon §1)

- **Offset lattice — VALID.** `replid`/`replid2`/`primary_repl_offset`/
  `second_replid_offset` at `server.h:2352-2355`; `repl_last_flush_offset` is
  **REMOVED** (no valkey equivalent; its flush-marker role is superseded by the
  reply-blocking durable send limit). No claim cites it.
- **Replica-side PSYNC mirrors — VALID (+1 field).** `primary_replid` /
  `primary_initial_offset` at `server.h:2450-2451`, copied into the primary
  client by `replicationCreatePrimaryClientWithHandler`
  (`replication.c:2761-2790`, reploff/read_reploff/replid at 2783-2786). New
  field `primary_initial_offset_in_rdb` (`server.h:2452`) carries the forkless
  sync offset via RDB aux (see "new behaviors" below).
- **Per-client offsets — VALID, relocated.** All in `ClientReplicationData`
  (`server.h:1360-1396`): `read_reploff`:1367, `reploff`:1368,
  `repl_applied`:1369, `repl_ack_off`:1371, `repl_aof_off`:1372,
  `repl_ack_time`:1373, `psync_initial_offset` ~1375-1378,
  `ref_repl_buf_node`:1389, `ref_block_pos` ~1391,
  `repl_start_cmd_stream_on_ack`:1362. Lazily allocated
  (`initClientReplicationData`, `replication.c:1855-1858`).
  - **`io_read_reploff` — GONE.** Valkey never offloads primary/replica link
    reads (`io_threads.c:711-716`); offset-critical reads are main-thread by
    construction. This *strengthens* the model's A11 abstraction.
  - **`reploff_next` — GONE**, replaced by `qb_applied` (`server.h:1454-1458`):
    `reploff = read_reploff - sdslen(querybuf) + qb_applied` computed in
    `commandProcessed` (`networking.c:4514`), with a NEW strict-advance assert
    `serverAssert(reploff > prev_offset)` (`networking.c:4518-4523`).
- **`woff` — VALID.** `server.h:1465`, set after propagation at
  `server.c:4555`.
- **Shared buffer / backlog — VALID.** `replBufBlock {refcount, id,
  repl_offset, size, used, buf[]}` at `server.h:987-993`;
  `server.repl_buffer_blocks`/`repl_buffer_mem` at `server.h:2397-2399`;
  `replBacklog {ref_repl_buf_node, unindexed_count, blocks_index, histlen,
  offset}` at `server.h:1174-1184`.
- **`replBufWriter` — INLINED (CHANGED structurally, semantics preserved).**
  Begin/AllocBlock/End are gone as a type; the whole protocol lives in
  `feedReplicationBuffer` (`replication.c:792-930`): joint
  `primary_repl_offset += copy; histlen += copy` bump (819-820 and 850-851),
  new block stamped `repl_offset = primary_repl_offset + 1` (837), replica ref
  install (~863-869), backlog ref install with empty-buffer assert (~877-880),
  trim call (889-892).
- **Brief-name deltas from the recon, re-based:** `"ack"` branch of
  `replconfCommand` → `replication.c:1970` (monotone store at 2035);
  `createReplicationBacklog` → `replication.c:382-393`
  (`offset = primary_repl_offset + 1`, `histlen = 0` at 392);
  `replicationFeedStreamFromMasterStream` →
  `replicationFeedStreamFromPrimaryStream` (`replication.c:1051-1064`).

### C1 — offset monotonicity per replid epoch: **VALID (holds verbatim)**

Every `primary_repl_offset` assignment is one of: feed bumps
(`replication.c:819-820`, `850-851`), ghost `+1` (`replication.c:958` in
`replicationFeedReplicas`; new twin at `1097` in
`replicationFeedStreamFromSlotImport`), full-sync install adoption
(`replication.c:3012-3013` via `replicaAfterLoadPrimaryRDB` 3031-3074),
rebase (`rebaseReplicationBuffer`, `replication.c:441`).
CHANGED detail: the redis-pin proxied-stream ghost (recon's
`replication.c:818-824` cite, an ASM-only path) has **no valkey equivalent** —
`replicationFeedStreamFromPrimaryStream` (`1051-1064`) returns without bumping
when there is no backlog. The ghost set shrank; the model's ghost arm still
covers every remaining site. The new per-command strict-advance assert
(`networking.c:4518-4523`) strengthens the replica-side half of C1.

### C2 — backlog window consistency: **VALID (holds verbatim)**

Create sets `offset = primary_repl_offset + 1`, `histlen = 0`
(`replication.c:392`); feed bumps both together (`819-820`, `850-851`); trim
recomputes `offset = primary_repl_offset - histlen + 1`
(`replication.c:760`).

### C3 — no byte loss under a live pin: **VALID (holds; one assert grew a term)**

`incrementalTrimReplicationBacklog` (`replication.c:714`, now takes
`max_blocks`): same three gates — one-block floor (723-724, via the
`first == ref_repl_buf_node` assert and next-block handover),
`refcount == 1` sole-referrer gate (731), coverage bound
`histlen - size <= repl_backlog_size` break (735); head drop + ref handover
(738-747); offset recompute (760). `freeReplicationBacklog` (406) keeps its
asserts; `freeReplicaReferencedReplBuffer` (764) unchanged in shape.
CHANGED detail: the cron sanity assert grew a term for the NEW second pin
population — `refcount <= replicas + 1 + raxSize(replicas_waiting_psync)`
(`replication.c:6355-6359`). `replicas_waiting_psync` is a rax of dual-channel
rdb-clients holding backlog-tail pins (`addRdbReplicaToPsyncWait`,
`replication.c:499-520`; backfill on new heads 522-541, wired into the feed at
853-855). The model's `pin_count_bounded` (backlog + REPLICAS) still holds for
the modeled subset because dual-channel is abstracted away (below); the
docstring should name this population.

### C4 — PSYNC acceptance soundness: **VALID (holds)**

`primaryTryPartialResynchronization` (`replication.c:1261`): replid gate
(current id, or replid2 with `psync_offset <= second_replid_offset`)
1274-1275; backlog window gate `backlog->offset <= psync_offset <=
backlog->offset + histlen` (boundary `==` included, per G1) 1296-1298; accept
marks the replica ONLINE (1332) — or the NEW `REPLICA_STATE_BG_RDB_LOAD` when
an associated dual-channel rdb client exists (1329-1331) — sends `+CONTINUE`
(1340-1344), then pins via `addReplyReplicationBacklog` (call at 1361; pin
install: `refcount++`, `ref_repl_buf_node`, `ref_block_pos` at
`replication.c:1202-1204`, with the `histlen == 0` early return at 1151-1154).
A `BG_RDB_LOAD` replica is fed the live stream like an ONLINE one
(`isReplicaReadyForReplData`, `networking.c:280-282`) and flips ONLINE on its
first ACK (`replication.c:2044-2056`, `replicaPutOnline` recognizes the
already-live stream at 2177-2179). CHANGED detail (protocol, not claim):
redis-pin's `+RDBCHANNELSYNC <clientid>` became `+DUALCHANNELSYNC`
(`replication.c:1703-1716`), and the rdb-channel replstates
(`WAIT_RDB_CHANNEL`, `SEND_BULK_AND_STREAM`) became the single state
`REPLICA_STATE_BG_RDB_LOAD = 11` (`server.h:468`). G1 note: the empty-window
boundary accept is further softened by the `histlen == 0` early return, but
the boundary itself should stay in the model.

### C5 — ACK monotonicity: **VALID (holds)**

Master side: `replconfCommand` `"ack"` branch stores monotone-max
(`replication.c:2035`; FACK same at 2038; `repl_ack_time` 2040). **G2
unchanged**: the whole branch (2033-2058) never bounds
`repl_ack_off <= primary_repl_offset`. Replica side: `replicationSendAck`
(`replication.c:5616-5635`) reports applied `reploff` (5625) and
`FACK fsynced_reploff` (5626-5629). Apply path: `commandProcessed`
(`networking.c:4492`, stamp at 4514) feeds exactly the applied bytes verbatim
to sub-replicas/backlog (`replicationFeedStreamFromPrimaryStream` call,
4529-4541); the querybuf is trimmed by `repl_applied`, not `qb_pos`
(`beforeNextClient`, `networking.c:2674-2697`). The new
`serverAssert(reploff > prev_offset)` (`networking.c:4518-4523`) hardens the
`ack <= applied <= read` chain.

### C6 — WAIT/WAITAOF soundness: **VALID (holds); one recon sentence needs revising**

Counting: `replicationCountAcksByOffset` (`replication.c:5903-5917`) /
`...AOFAcksByOffset` (5920-5934), ONLINE-gated. Unblock:
`processClientsWaitingReplicas` (`replication.c:6030-6110`) — memoization
guard now split into WAIT/WAITAOF twins, same two-sided `>=` condition
(6058-6063), WAITAOF local gate `fsynced_reploff >= reploffset` re-checked per
client (6082-6083). Called from `blockedBeforeSleep` (`blocked.c:1041`);
timeout path `handleBlockedClientsTimeout` (`timeout.c:130`, call site
`blocked.c:1037`). `woff <= primary_repl_offset` by construction
(`server.c:4555`). GETACK fanout: `replicationRequestAckFromReplicas` sets
`get_ack_from_replicas` (`replication.c:5887-5890`, called by `waitCommand`
5971 / `waitaofCommand` 6018); beforeSleep broadcasts through the propagation
path — advancing `primary_repl_offset`/backlog — via `sendGetackToReplicas`
(`server.c:1927-1932`), **gated on `!isPausedActionsWithUpdate(PAUSE_ACTION_
REPLICA)` (`server.c:2061-2065`)**.
- **Recon §3.3 correction (not a claim change):** the recon said "pause
  suppresses PING but not GETACK". On both pins the beforeSleep GETACK
  broadcast *is* pause-suppressed (`server.c:2061`; redis pin had the same
  gate). The surviving race windows are: a GETACK issued *before* the pause,
  and the deferred flag firing on the first unpaused turn. The failover
  equality analysis itself is unchanged: `updateFailoverStatus`
  (`replication.c:6628`) still requires exact
  `repl_ack_off == primary_repl_offset` (6660, 6677), pause is
  `pauseActions(PAUSE_DURING_FAILOVER, ...)` in `failoverCommand`
  (`replication.c:6616-6618`), and PING suppression during pause is intact
  (`replication.c:6233-6244`).
- fsynced lattice: `-1` sentinel (`aof.c:1268`; init `server.c:3170`); main-
  thread latch in beforeSleep (`server.c:2101-2107`) and the AOF-wait flush
  path (`aof.c:4514-4516`). CHANGED mechanism: the bio-thread store now also
  comes from valkey's offloaded AOF write+fsync job (`bio.c:333`,
  `bioProcessAofFlushOffload`) in addition to the plain fsync job
  (`bio.c:408`); main-thread stores at `aof.c:1429-1431`, `1974`, `2212`,
  `4213-4220`. Same cross-thread pattern: atomic store of a
  `primary_repl_offset` snapshot, latched by the event loop — the model's
  `bio_pend` arm covers both. New reader: reply blocking
  (`reply_blocking.c:65-73`).

### C7 — replica handshake liveness + progress: **VALID (holds, two annotations)**

Enum `server.h:410-428` (ordered-range markers at 414/425) gained two states
inside the ordered handshake block: `REPL_STATE_RECEIVE_VERSION_REPLY` (421)
and `REPL_STATE_RECEIVE_NODEID_REPLY` (422, cluster-only,
`replication.c:5004-5012`). The monolithic `syncWithMaster` split into
`syncWithPrimary` (`replication.c:4929-5277`) + per-state handlers
(4595-4837); same one-event-loop-turn-per-state shape. Error funnel:
`syncWithPrimaryHandleError` (4839-4848) → `REPL_STATE_CONNECT`. Abort:
`cancelReplicationHandshake` (5259-5298, additionally drains `BIO_RDB_SAVE`
and dual-channel state, 5260-5272). Cron timeouts: `replication.c:6120-6165`
(cancel at 6133, 6163). Bulk transfer split into
`tryReadBulkPayloadMetadata` (2900), `replicaReceiveRDBFromPrimaryToMemory`
(3295), `...ToDisk` (3408), `replicaLoadPrimaryRDBFromSocket` (3075),
`...FromDisk` (3200) — with the disk save optionally on a NEW bio thread
(`BIO_RDB_SAVE`, `bio.c:259/420`; `REPL_BIO_DISK_SAVE_STATE_*`,
`server.h:445-450`).
Annotation (a): the two new handshake states are inside the ordered range, so
`replicaIsInHandshakeState` (2729-2731) covers them — the collapsed
HANDSHAKE state of the model still stands.
Annotation (b): on socket full-sync install valkey sets `REPL_STATE_CONNECTED`
(3046) *before* adopting replid/offset and clearing replid2 (3069 →
3012-3019) — redis adopted first. Same event-loop turn, no yield between; a
synchronous module event (`PRIMARY_LINK_UP`, 3064) fires in between. At turn
granularity C7's safety half (and C9) remain true.

### C8 — replid chain selection-offset property: **VALID (holds)**

`shiftReplicationId` (`replication.c:2710`): `second_replid_offset =
primary_repl_offset + 1` (2719), new random id (2720); called from
`replicationUnsetPrimary` (5378; shift at 5403, `disconnectReplicas` at 5408).
`clearReplicationId2` sets replid2='0', `second_replid_offset = -1`
(2699-2702). G4 confirmed: both setters use `mro+1` — promotion (2719) and
replica-side `+CONTINUE` new-id adoption (4424-4425, sub-replicas disconnected
at 4433, cached primary resurrected at 4439). First-backlog create rotates id
in the full-resync path (`replication.c:1758-1760`, inside `syncCommand`);
cron idle free rotates + clears (6313-6340, rotation at 6333-6335) with the
same 4-step stale-replid defense comment. Failover: exact-equality catch-up
(`updateFailoverStatus` 6628; equality at 6660, 6677), writes paused
(`failoverCommand` 6616-6618), PING suppressed (6233-6244), promotion via
PSYNC FAILOVER in `syncCommand` (~1625-1632, `replicationUnsetPrimary` at
1631) / replica side `replicaSendPsyncCommand` FAILOVER arg (4273-4300,
check at 4306). The C5/C8 asymmetry note (no ack upper bound → WAIT relies on
honest replicas, failover equality safe) is unchanged (G2 above).

### C9 — full-sync install atomicity: **VALID (holds at turn granularity, re-sequenced)**

Sub-replicas force-disconnected and backlog freed before new data:
`replicationAttachToNewPrimary` (`replication.c:2876`, backlog free at 2883).
Install: `replicaAfterLoadPrimaryRDB` (`replication.c:3031-3074`) — primary
client created (3044), `REPL_STATE_CONNECTED` set (3046), then
`replicaSetupAfterRdbLoad` adopts `replid`/`primary_repl_offset`
(3012-3013), `clearReplicationId2` (3019), backlog created (3025).
CHANGED sequencing (claim-preserving): redis adopted replid/offset *before*
CONNECTED; valkey does CONNECTED first within the same turn (module event
3064 between — see C7 annotation b). Dual-channel completes differently:
`dualChannelSyncSuccess` (`replication.c:4192-4221`) sets up replid/offset
*before* draining `pending_repl_data` into the DB, so buffered post-snapshot
bytes land in the new epoch — the same install-then-apply ordering the model
already has.

### Gaps G1-G4 remapped

- **G1** (empty-range boundary accept): window gate `replication.c:1296-1298`
  (boundary `==` included); `histlen == 0` early return at 1151-1154. Keep the
  boundary in the model.
- **G2** (no `repl_ack_off <= primary_repl_offset` bound): unchanged,
  `replication.c:2033-2058`. Model header's byzantine exclusion still applies.
- **G3** (ghost `+1` offsets): present at `replication.c:958`
  (`replicationFeedReplicas`) and NEW twin `1097` (slot-import feed); the
  proxied-stream ghost of the redis pin is gone (`1051-1064` is a no-op
  without a backlog). The model's ghost arm covers the remaining sites.
- **G4** (two `second_replid_offset = mro+1` setters): `replication.c:2719`
  (promotion) and `replication.c:4425` (`+CONTINUE` new id). Both in.

### New valkey behaviors to name as modeled-away (none falsifies a claim)

1. **Dual-channel replication** (replaces the redis-pin rdb-channel subsystem
   wholesale): `+DUALCHANNELSYNC` (`replication.c:1703-1716`),
   `REPLICA_STATE_BG_RDB_LOAD` (`server.h:468`),
   `repl_rdb_channel_state` enum (`server.h:434-443`),
   `dualChannelFullSyncWithPrimary` (`replication.c:3937-3997`) + per-state
   handlers (3776-3935), `$ENDOFF` advertisement
   (`sendCurrentOffsetToReplica`, 3734-3748), local buffering into
   `server.pending_repl_data` (`replDataBuf`, `server.h:1186-1191`/2365;
   `bufferReplData`, 4049-4111), drain under `blockingOperationStarts/Ends`
   with `processEventsWhileBlocked` yields (`streamReplDataBufToDb`,
   4122-4191; yields via 4009-4025), disconnection detection
   (`primaryConnBrokenWhileStreaming`, 4113-4121 — replaces the redis
   `repl_num_master_disconnection` counter), abort/deferred cleanup
   (`replicationAbortDualChannelSyncTransfer`, 3707-3733), completion
   (`dualChannelSyncSuccess`, 4192-4221). Recon §3.7's interleaving point
   survives under these names. The `replicas_waiting_psync` pin population
   (C3 note) belongs to this item.
2. **Reply blocking**: replica sends capped at the AOF-durable offset
   (`getReplicationSendLimit`, `replication.c:619-656`;
   `reply_blocking.c:65-73`). Only *restricts* what replicas are served —
   strengthens `served_is_prefix`; not modeled.
3. **Forkless sync**: `+FULLRESYNC <replid> -1`, offset arrives in the RDB
   aux field (`primary_initial_offset_in_rdb`, `server.h:2452`; check
   `replication.c:2982-2992`, adopt 3041-3043). Same (replid, offset)
   adoption, different transport.
4. **Replication stream compression** (lz4/zstd negotiation,
   `replicaEnableCompressionIfNegotiated`, `replication.c:1354-1358`) —
   content, not interleaved state.
5. **Slot-import stream feed** (`replicationFeedStreamFromSlotImport`,
   `replication.c:1080-1097`; `cluster_migrateslots.c:1079`) — cluster-ASM
   subsystem, already excluded per recon §5.9; now also carries a ghost site.
6. **Replica RDB disk save on a bio thread** (`BIO_RDB_SAVE`, `bio.c:259/420`)
   — a new yield surface inside full sync; collapses into recon §5.5's
   "full sync completes or fails".
7. **Replica write offload to io threads** (`postWriteToReplica` →
   `advanceReplicaReplBufferCursor`, `networking.c:2774-2838`, called from
   `postWriteToClient` 3623-3631; io threads write only up to a dispatch-time
   snapshot, `io_threads.c:776-778`, `networking.c:7479-7490`). No
   replication metadata mutates off the main thread — reads are never
   offloaded at all (`io_threads.c:711-716`).
8. **Shutdown GETACK catch-up** (`server.c:5290`) — additive; same
   propagation-path broadcast as the beforeSleep one.
9. **New handshake states** VERSION/NODEID (`server.h:421-422`) — collapse
   into the model's HANDSHAKE per recon §5.8.

### Conclusion for the model

No claim C1-C9 is falsified by valkey behavior at this pin; **no model fix
required**. The model header is re-pinned to valkey (§3 below); items 1-9
above are the delta to add to the model's "modeled away" list when the model
next changes for another reason. The one doc-level correction is the recon
§3.3 GETACK/pause sentence (C6 note above) — a recon-text fix, not a model
fix.

## 3. Model header note

`danger/redis_replication.dg` header updated: target pin changed to
`valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd`, with the
`redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` provenance note kept. All
`file:line` citations in the header are marked as redis@2c5cf6d lines (their
valkey equivalents are mapped in §2 above); no cited path was renamed between
the pins — `iothread.c`→`io_threads.c` and `dict.c`→`hashtable.c` do not occur
in the header citation list. The one cite re-verified verbatim against the
valkey pin is `bio.c:333` (bio-thread store of `fsynced_reploff_pending`,
same line in both pins — marked "valkey-verified" in the header).

VALKEY-DRIFT-COMPLETE
