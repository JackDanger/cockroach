# Recon: Redis replication — PSYNC offsets, backlog, full sync, ACKs, replid epochs

Target: pin 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0 (`redis/` checkout, clean).
Primary files: `redis/src/replication.c` (5667 lines), `redis/src/server.h`
(repl structs + client fields), `redis/src/networking.c` (stream apply/offset
accounting), `redis/src/server.c` (propagation + GETACK broadcast + woff),
`redis/src/blocked.c`, `redis/src/aof.c` (fsynced_reploff), `redis/src/t_stream.c`
(propagation glue only).

Brief-name deltas at this pin (brief cites older names):
- `processRUReply` does not exist; REPLCONF ACK processing is the `"ack"` branch
  of `replconfCommand` (`replication.c:1558-1595`).
- `replicationReserveReplicationBacklog` does not exist; the backlog is created by
  `createReplicationBacklog` (`replication.c:286-298`) and is one consumer of the
  shared `repl_buffer_blocks` list (`server.h:1507-1526` comment).
- `replicationFeedSlavesFromMasterStream` is named
  `replicationFeedStreamFromMasterStream` (`replication.c:808-826`).

## TL;DR model-able surface

- One linear byte stream per replication history. The history is named by
  `server.replid`; position in it is `server.master_repl_offset`
  (`server.h:2582-2584`). Bytes live once in a global block list
  (`server.repl_buffer_blocks`, `server.h:2616-2618`) shared between the PSYNC
  backlog and per-replica consumption positions; sharing is via per-block
  `refcount` pins (`server.h:1262-1271`).
- The concurrency that matters is **cooperative event-loop interleaving**:
  command propagation, backlog trim, PSYNC acceptance, ACK processing, WAIT
  unblocking, failover detection and the replica handshake state machine are
  separate event-loop turns mutating shared offset/backlog/replid state. One
  datum is genuinely cross-thread: `fsynced_reploff_pending` is written by the
  AOF bio-fsync thread and latched by the main thread (`server.h:2586-2590`,
  `aof.c:1659`, `aof.c:4136-4138`, `server.c:2115-2123`).
- Epoch changes (full resync, promotion, `+CONTINUE` with new id, idle-backlog
  free) rewrite the (replid, offset) lattice — every claim about offsets must be
  stated per replid epoch.

## 1. Structures and state

### 1.1 The replication offset lattice (per instance)

- `server.replid` / `server.replid2` — current and inherited replication IDs
  (`server.h:2582-2583`); `server.master_repl_offset` — current offset
  (`server.h:2584`); `server.second_replid_offset` — replid2 valid only for
  PSYNC offsets `<=` this (`server.h:2585`).
- `server.repl_last_flush_offset` — master_repl_offset at last replica flush,
  reset when the offset jumps (`server.h:2595`, `replication.c:2782`).
- Replica-side mirrors: `server.master_replid` + `server.master_initial_offset`
  hold the in-progress PSYNC result (`server.h:2654-2658`); on success they are
  copied into the master client (`replication.c:2262-2269`).
- Master client offsets (the replica's progress): `client.read_reploff` (bytes
  read from socket, `server.h:1671`), `client.io_read_reploff` (IO-thread copy,
  `server.h:1672-1674`), `client.reploff` (bytes **applied**,
  `server.h:1675`), `client.reploff_next` (end offset of the pending command,
  `server.h:1676`), `client.repl_applied` (bytes of querybuf already proxied
  downstream, `server.h:1677`). Per-pending-command `reploff` is computed as
  `read_reploff - sdslen(querybuf) + qb_pos` (`networking.c:3949-3951`).
- Replica client state on the master: `client.repl_ack_off` / `repl_aof_off` /
  `repl_ack_time` (`server.h:1678-1680`), `client.woff` — offset right after the
  client's last propagated write (`server.h:1697`, set at `server.c:4544-4546`),
  `client.psync_initial_offset` (`server.h:1685-1687`).
- AOF durability lattice: `fsynced_reploff_pending` (atomic, written by bio
  fsync thread, `server.h:2586-2588`, set at `aof.c:1474`, `aof.c:1659`,
  `aof.c:3393`) latched into `server.fsynced_reploff` in beforeSleep
  (`server.c:2110-2123`) and in the AOF-wait flush path (`aof.c:4136-4138`).
  `fsynced_reploff == -1` means "AOF off / not meaningful" (`aof.c:1302`,
  `server.c:3103`).

### 1.2 The shared replication buffer and the backlog

- `replBufBlock`: `{refcount, id, repl_offset (first byte offset), size, used,
  buf[]}` (`server.h:1262-1271`). Blocks are appended to
  `server.repl_buffer_blocks` (`server.h:2617-2618`);
  `server.repl_buffer_mem` tracks memory (`server.h:2616`).
- `replBacklog` = `{ref_repl_buf_node (first referenced block),
  unindexed_count, blocks_index (rax: block repl_offset -> listNode), histlen,
  offset (master offset of first byte in backlog)}` (`server.h:1516-1526`).
  The backlog is *not separate memory* — it is one consumer of the shared block
  list (`server.h:1507-1515` comment).
- Per-replica consumption position: `client.ref_repl_buf_node` +
  `client.ref_block_pos`; only the *first* referenced block's `refcount` is
  incremented (`replication.c:630-635`, `replication.c:937-940`).
- Writer protocol `replBufWriter` (`replication.c:500-508`): `Begin` caches the
  tail (`replication.c:511-526`), `AllocBlock` stamps each new block with
  `repl_offset = master_repl_offset + total_len + 1` (`replication.c:539`) and
  updates the rax index (`replication.c:548`), `End` does all bookkeeping
  (`replication.c:607-656`): `master_repl_offset += total_len` and
  `histlen += total_len` together (`replication.c:617-618`), installs replica
  references (`replication.c:623-637`), installs the backlog reference when the
  backlog had none, asserting the buffer was empty (`replication.c:639-648`),
  then trims (`replication.c:649-655`).

### 1.3 Backlog window and trim

- Invariant the code maintains: whenever `server.repl_backlog != NULL`,
  `repl_backlog->offset + repl_backlog->histlen == master_repl_offset + 1`.
  Witnesses: create sets `offset = master_repl_offset+1, histlen = 0`
  (`replication.c:296-297`); feed bumps `histlen` and `master_repl_offset`
  together (`replication.c:617-618`); trim recomputes
  `offset = master_repl_offset - histlen + 1` (`replication.c:477-478`).
- `incrementalTrimReplicationBacklog` (`replication.c:426-479`): trims the head
  block only while `histlen > repl_backlog_size`, only if the block's
  `refcount == 1` (backlog is the sole referrer — replica pins block trimming,
  `replication.c:445-447`), only if at least one block remains
  (`replication.c:439-440`), and only if the window would still cover
  `repl_backlog_size` after the drop (`replication.c:449-452`).
- `freeReplicationBacklog` asserts the backlog holds the *last* reference of
  its head block (`refcount == 1`, `replication.c:317-322`) and is only called
  with zero slaves (`replication.c:312`).
- `freeReplicaReferencedReplBuffer` drops a replica's pin and opportunistically
  trims (`replication.c:482-495`).
- The `+1` ghost offsets: when there is no backlog and no slave, a propagated
  command still bumps `master_repl_offset += 1` without bytes
  (`replicationFeedSlaves`, `replication.c:694-703`; the proxied-stream
  equivalent `replication.c:818-824`) — offset accounting for AOF-fsync
  tracking, deliberately decoupled from the byte stream.

### 1.4 Replica client state machine (master side, `client.replstate`)

`SLAVE_STATE_WAIT_BGSAVE_START`(6) → `WAIT_BGSAVE_END`(7) → `SEND_BULK`(8) →
`ONLINE`(9); plus `RDB_TRANSMITTED`(10), `WAIT_RDB_CHANNEL`(11),
`SEND_BULK_AND_STREAM`(12) (`server.h:628-637`).
- Assignment points: `syncCommand` full-sync path sets `WAIT_BGSAVE_START`
  (`replication.c:1362-1367`); rdb-channel main channel gets
  `WAIT_RDB_CHANNEL` (`replication.c:1327-1349`);
  `replicationSetupSlaveForFullResync` sets `WAIT_BGSAVE_END` and remembers the
  offset (`replication.c:968-986`); `updateSlavesWaitingBgsave` → `SEND_BULK`
  (disk, `replication.c:2104-2122`) or ONLINE-via-ACK (socket,
  `replication.c:2082-2102`); `sendBulkToSlave` completion →
  `replicaPutOnline` (`replication.c:1880-1886`); `replicaPutOnline` sets
  `ONLINE` (`replication.c:1710-1735`); PSYNC accept sets ONLINE directly
  (`replication.c:1083-1089`).
- `repl_start_cmd_stream_on_ack` defers the write handler until the first ACK
  after a diskless transfer (`server.h:1666`, set `replication.c:2102`, consumed
  `replication.c:1586-1587`, `replication.c:1747-1756`).

### 1.5 Replica state machine (replica side, `server.repl_state`)

Enum `server.h:572-592`: `NONE, CONNECT, CONNECTING, RECEIVE_PING_REPLY,
SEND_HANDSHAKE, RECEIVE_AUTH_REPLY, RECEIVE_PORT_REPLY, RECEIVE_IP_REPLY,
RECEIVE_REQ_REPLY, RECEIVE_CLIENT_COMP, RECEIVE_CAPA_REPLY, SEND_PSYNC,
RECEIVE_PSYNC_REPLY` (handshake states *must be ordered*, `server.h:577-590`;
`slaveIsInHandshakeState`, `replication.c:2194-2198`), then `TRANSFER`,
`CONNECTED`.
- Driver: `syncWithMaster` (`replication.c:3165-3567`), one event-loop turn per
  state, synchronous line reads (`receiveSynchronousResponse`,
  `replication.c:2828-2839`). Error paths converge on
  `REPL_STATE_CONNECT` (`replication.c:3546-3560`).
- Bulk transfer: `readSyncBulkPayload` (`replication.c:2340-2826`), EOF-mark or
  counted bulk; on completion installs the master client, sets
  `REPL_STATE_CONNECTED`, adopts master replid/offset, clears replid2
  (`replication.c:2767-2793`).
- Abort: `cancelReplicationHandshake` (`replication.c:3623-3650`) →
  `REPL_STATE_CONNECT`; timeouts in `replicationCron` (`replication.c:5154-5170`).
- RDB-channel sub-state: `server.repl_rdb_ch_state` (`server.h:595-602`) and
  `server.repl_main_ch_state` bitflags (`server.h:605-608`); driver
  `rdbChannelFullSyncWithMaster` (`replication.c:4052-4111`), buffer-drain
  pacing in `rdbChannelBufferReplData` (`replication.c:4248-4264`), streaming
  apply in `rdbChannelStreamReplDataToDb` (`replication.c:4421-4480`) with
  disconnection detection via `repl_num_master_disconnection`
  (`replication.c:4407-4419`), abort/deferred-cleanup in `rdbChannelAbort`
  (`replication.c:4492-4551`).

### 1.6 Cached master (PSYNC reconnection)

- `replicationCacheMaster` parks the old master client on disconnect, resetting
  querybuf/`repl_applied`/`read_reploff = reploff` (`replication.c:4719-4776`).
- `slaveTryPartialResynchronization` offers `cached_master->replid` and
  `reploff+1` (`replication.c:2986-2990`).
- `+CONTINUE`: if the master advertises a *new* replid, old id becomes replid2
  with `second_replid_offset = master_repl_offset+1`, primary id updated,
  sub-slaves disconnected (`replication.c:3077-3101`); then
  `replicationResurrectCachedMaster` (`replication.c:4820-4864`) → CONNECTED.
- `replicationCacheMasterUsingMyself` synthesizes a cached master from our own
  replid/offset when demoting master→replica (`replication.c:4778-4803`, called
  from `replicationSetMaster`, `replication.c:3683-3687`).
- Full resync discards the cache (`replicationAttachToNewMaster`,
  `replication.c:2314-2327`).

### 1.7 Lock/partition scheme

- No locks: all of the above runs on the main event-loop thread. Mutual
  exclusion is by event-loop turn atomicity; interleaving points are exactly
  the places the code yields: `processEventsWhileBlocked` inside
  RDB load / emptyData callbacks (`replication.c:2221-2226`,
  `replication.c:4342-4347`), `blockingOperationStarts/Ends` around buffer
  streaming (`replication.c:4285`, `replication.c:4358`), beforeSleep phases
  (`server.c:1996+`), cron (`replicationCron`, `replication.c:5147`).
- IO threads: replica clients may parse in IO threads; `read_reploff` vs
  `io_read_reploff` (`server.h:1671-1674`, `networking.c:3949-3951`,
  `networking.c:4191-4194`) and `keepClientInMainThread` during SYNC
  (`replication.c:1375-1377`) keep offset-critical transitions on the main
  thread. The only *shared-mutable* cross-thread datum is
  `fsynced_reploff_pending` (`redisAtomic`, `server.h:2586`) — bio fsync thread
  writes (`aof.c:1659`, `aof.c:3393`), main thread latches
  (`server.c:2115-2118`, `aof.c:4136-4138`).
- Master/slave partition: one top-level stream author
  (`replicationFeedSlaves` early-returns when `server.masterhost != NULL`,
  `replication.c:683-688`); chained replicas proxy the identical stream
  (`replicationFeedStreamFromMasterStream`, `replication.c:808-826`), which is
  why a replica may advertise its master's replid.

## 2. Acquire/release/conflict paths

### 2.1 Command → stream (primary)

`call()` propagates via `propagatePendingCommands` (`server.c:4070-4117`) →
`propagateNow` (`server.c:3865`) → `replicationFeedSlaves`
(`replication.c:673-771`): prepare replica write handlers first
(`prepareReplicasToWrite`, `replication.c:405-424` — must run before feeding so
`clientHasPendingReplies` sees the shared buffer, `replication.c:404-408`
comment), emit SELECT on db change (`replication.c:719-751`), then
`replBufWriter*`. `c->woff` updated after propagation (`server.c:4544-4546`).
`t_stream.c` propagation glue is only `alsoPropagate(...,PROPAGATE_AOF|PROPAGATE_REPL)`
call-sites emitting deterministic rewrite commands: XCLAIM copy-free
(`t_stream.c:2149`), XACK (`t_stream.c:2160`), XGROUP SETID ENTRIESREAD
(`t_stream.c:2214`), XGROUP CREATECONSUMER (`t_stream.c:2239`) — they enter the
same `propagateNow` funnel; no independent state.

### 2.2 Master stream → replica apply → sub-replicas (chained)

`processInputBuffer` parses from the master client querybuf, stamping each
pending command with `reploff` (`networking.c:3949-3951`);
`commandProcessed` sets `c->reploff = c->reploff_next` and computes
`applied = reploff - prev_offset`, feeding exactly those bytes verbatim to
sub-replicas/backlog (`networking.c:3666-3702`, call at
`networking.c:3695`); the master querybuf is trimmed by `repl_applied`, not
`qb_pos` (`networking.c:4029-4046`). The replica's ACK reports `reploff`
(applied, not read) (`replicationSendAck`, `replication.c:4678-4695`).
Conflict: pause/BUSY can defer application while reads continue — modeled as
read/apply lag, exactly the `read_reploff ≥ reploff` gap.

### 2.3 PSYNC accept/reject (master)

`syncCommand` (`replication.c:1230-1486`) → `masterTryPartialResynchronization`
(`replication.c:1028-1144`):
- replid gate: accept if `master_replid == replid`, or `== replid2` AND
  `psync_offset <= second_replid_offset` (`replication.c:1044-1067`).
- window gate: reject unless backlog exists and
  `backlog->offset <= psync_offset <= backlog->offset + histlen`
  (`replication.c:1070-1081`).
- accept: mark slave ONLINE, `+CONTINUE <replid>`, then
  `addReplyReplicationBacklog` (`replication.c:1083-1126`) which pins the block
  containing `psync_offset` and sets the replica's consumption position
  (`replication.c:875-945`).
- reject → full resync path (BGSAVE attach/start, `replication.c:1362-1485`),
  or rdb-channel path (`+RDBCHANNELSYNC <clientid>`, `replication.c:1327-1349`).
- PSYNC FAILOVER sub-command: a replica asking with our replid promotes us
  (`replication.c:1235-1258`).

### 2.4 Full sync (replica side) — stale-data window

`REPL_STATE_TRANSFER` → `readSyncBulkPayload`. Serving during sync is
config-gated: `repl_serve_stale_data` (`server.h:2640`) — by default the old
dataset IS served until the new one is installed; only with
`repl-diskless-load=swapdb` + unchanged replid is loading async while serving
the *same-history* old db (`replication.c:2537-2551` comment). Dataset swap is
atomic per event-loop turn: `emptyData` + `rdbLoadRioWithLoadingCtx` or
`swapMainDbWithTempDb` (`replication.c:2553-2622`); sub-replicas are force-
disconnected and the backlog freed before applying the new master's data
(`replicationAttachToNewMaster`, `replication.c:2314-2327`). Final install:
`replid = master->replid`, `master_repl_offset = master->reploff`,
`repl_last_flush_offset` reset, `clearReplicationId2`, backlog created
(`replication.c:2776-2793`).

### 2.5 Epoch transitions (replid chain)

- `changeReplicationId` (`replication.c:2144-2150`), `clearReplicationId2`
  (sets replid2 = '0', second_replid_offset = -1, `replication.c:2152-2160`),
  `shiftReplicationId` (promotion: replid2 = old replid,
  `second_replid_offset = master_repl_offset+1`, new random replid,
  `replication.c:2163-2178`; called from `replicationUnsetMaster`,
  `replication.c:3735-3740`).
- First-backlog / idle-free both rotate replid + clear id2
  (`createReplicationBacklogIfNeeded`, `replication.c:388-401`; cron idle free,
  `replication.c:5276-5303` — the 4-step stale-replid scenario in the comment
  `replication.c:5284-5299` is the documented bug class this defends).
- Replica-side new-id on `+CONTINUE` (`replication.c:3077-3101`) — sub-slaves
  disconnected so they re-PSYNC against the new chain.

### 2.6 ACKs, WAIT/WAITAOF, failover detection

- Replica → master: `REPLCONF ACK <off> [FACK <aof>]`; master stores
  monotonically (`if (offset > c->repl_ack_off) c->repl_ack_off = offset`,
  `replication.c:1567-1568`; same for `repl_aof_off`, `replication.c:1572-1573`).
  **No upper-bound check** against `master_repl_offset` — the master trusts the
  ack. Replica side sends applied `reploff` and `fsynced_reploff`
  (`replication.c:4678-4695`).
- GETACK fanout: `waitCommand`/`waitaofCommand` set `get_ack_from_slaves`
  (`replication.c:4924-4926`); beforeSleep broadcasts one
  `REPLCONF GETACK` through the propagation path (so it also advances
  `master_repl_offset`/backlog) (`server.c:2075-2078`,
  `sendGetackToReplicas`, `server.c:1971-1977`).
- `replicationCountAcksByOffset` / `...AOFAcksByOffset` count ONLINE replicas
  with `repl_ack_off >= offset` / `repl_aof_off >= offset`
  (`replication.c:4930-4961`); `processClientsWaitingReplicas`
  (`replication.c:5051-5130`) unblocks WAIT/WAITAOF, with the last-offset
  memoization sound only because the reuse condition checks both
  `last_offset >= c->bstate.reploffset` AND `last_numreplicas >=
  c->bstate.numreplicas` (`replication.c:5072-5081`). Called from
  `blockedBeforeSleep` (`blocked.c:835-837`); WAITAOF also wakes on fsynced
  change (`server.c:2120-2123`).
- Coordinated failover: pause writes (`replication.c:5554-5557`), wait until
  some replica's `repl_ack_off == master_repl_offset`
  (`updateFailoverStatus`, `replication.c:5605-5670`, equality checks at
  `5640`, `5658`); cron suppresses PING during pause precisely so offsets stay
  comparable (`replication.c:5193-5206`). PSYNC FAILOVER completes the
  promotion on the target (`replication.c:1235-1258`,
  `slaveTryPartialResynchronization` FAILOVER arg `replication.c:2998-3002`).

## 3. Interleaving points where model-able state crosses

1. **Feed vs trim**: a replica's pin install (`replBufWriterEnd`,
   `replication.c:623-637`) and the trim (`replication.c:649-655`) are the same
   turn *for new data*, but `freeReplicaReferencedReplBuffer`
   (`replication.c:482-495`) and disconnect (`freeClient`) are separate turns —
   a slow replica can hold the head block pinned across arbitrarily many feeds
   (backlog grows past `repl_backlog_size`, by design, `replication.c:432-437`).
2. **PSYNC accept vs trim**: the window check (`replication.c:1070-1081`) and
   the block pin (`addReplyReplicationBacklog`, `replication.c:928-940`) are one
   turn; but between a replica's disconnect and its PSYNC retry, trims may move
   `backlog->offset` past its offset → full resync. Claim-shaped: accepted ⇒
   byte range `[psync_offset, master_repl_offset]` contiguous in buffer.
3. **ACK vs failover equality**: `repl_ack_off` update (`replication.c:1567-1568`)
   vs `updateFailoverStatus` equality (`replication.c:5640`, `5658`) vs
   GETACK-induced offset bump (`server.c:1971-1977` — GETACK itself feeds the
   stream). A GETACK issued *after* the ack could make equality unreachable;
   pause suppresses PING (`replication.c:5196-5206`) but not GETACK — the ack
   for the GETACK catches up to the post-GETACK offset, so equality is restored;
   still, this is the tightest race in the subsystem.
4. **ACK vs WAIT unblock**: `processClientsWaitingReplicas` runs in
   beforeSleep (`blocked.c:835-837`), ACKs arrive in read turns; timeout unblock
   is `handleBlockedClientsTimeout` (`blocked.c:828`) — reply value vs
   unblock-time race is intentional (returns count at unblock time).
5. **fsynced_reploff latch**: bio thread store (`aof.c:1659`) vs main-thread
   latch (`server.c:2115-2118`) vs WAITAOF check (`replication.c:5008-5010`) —
   genuine data race mediated by `redisAtomic`; monotone by construction
   (`fsynced_reploff_pending` only set to `master_repl_offset` snapshots,
   `aof.c:1474`, `aof.c:1659`).
6. **Epoch switch vs in-flight sub-replica stream**: `shiftReplicationId`
   (`replication.c:3735-3740`) + `disconnectSlaves` (`replication.c:3741-3745`)
   vs a sub-replica mid-PSYNC with the old replid — bounded by
   `second_replid_offset` (`replication.c:1044-1050`).
7. **Replica apply vs rdb-channel streaming**: `processEventsWhileBlocked`
   yields inside `replDataBufStreamToDb` (`replication.c:4342-4347`) let a
   `REPLICAOF`/`CLIENT KILL` free the master client mid-drain; detected via the
   disconnection counter (`replication.c:4407-4419`) and deferred cleanup
   (`rdbChannelAbort`, `replication.c:4492-4551`).
8. **Full-sync install vs sub-replicas**: `replicationAttachToNewMaster`
   (`replication.c:2314-2327`) disconnects sub-slaves and frees the backlog
   *before* the new dataset is installed — a sub-replica PSYNC racing the window
   gets a full resync, never stale bytes.
9. **Backoff state vs command processing**: replica in `REPL_STATE_TRANSFER`
   still processes client reads (stale-data window, §2.4) — interleaving of
   "dataset served" with "dataset being replaced" is the liveness surface.

## 4. Candidate claims (each with cites; sized in §6)

- **C1. Offset monotonicity (per replid epoch)**: within one replid epoch,
  `server.master_repl_offset` never decreases; every update is `+= len` of bytes
  actually fed (`replication.c:617`) or the documented `+1` ghost
  (`replication.c:699`, `replication.c:823`). The only assignments are epoch
  boundaries: full-sync install (`replication.c:2780`) and rebase on restart
  (`rebaseReplicationBuffer`, `replication.c:350-362`).
- **C2. Backlog window consistency**: `repl_backlog != NULL ⟹
  repl_backlog->offset + repl_backlog->histlen == master_repl_offset + 1`
  (`replication.c:296-297`, `617-618`, `477-478`).
- **C3. No byte loss under a live pin**: a block whose `refcount > 1` is never
  trimmed/freed; a replica's referenced byte range
  `[ref block repl_offset + ref_block_pos, master_repl_offset]` is always
  present in `repl_buffer_blocks` (`replication.c:445-447`, `630-635`,
  `317-322`, cron sanity assert `replication.c:5308-5315`). And:
  `backlog->offset` never overtakes `master_repl_offset - histlen + 1`
  (trim bound `replication.c:449-452`).
- **C4. PSYNC acceptance soundness**: accept ⟹ (replid matches current, or
  matches replid2 with `psync_offset <= second_replid_offset`)
  (`replication.c:1044-1067`) AND `backlog->offset <= psync_offset <=
  backlog->offset + histlen` (`replication.c:1070-1081`); accepted replicas are
  fed exactly the contiguous byte range from `psync_offset`
  (`addReplyReplicationBacklog`, `replication.c:875-945`).
- **C5. ACK monotonicity**: per replica, `repl_ack_off` and `repl_aof_off` are
  non-decreasing (`replication.c:1567-1568`, `1572-1573`); replica-side, an ACK
  never reports more than applied: `ack_off <= master->reploff <=
  read_reploff` (`replication.c:4678-4695`, `networking.c:3682-3683`,
  `3949-3951`). (Protocol-level gap: the master never checks
  `repl_ack_off <= master_repl_offset` — see C8 note.)
- **C6. WAIT/WAITAOF soundness**: WAIT unblock with reply `k` for offset O ⟹
  at least `k` ONLINE replicas have `repl_ack_off >= O`
  (`replication.c:4930-4944`, `5051-5130`, memoization guard `5072-5081`);
  WAITAOF local reply ⟹ `fsynced_reploff >= O`
  (`replication.c:5103-5105`, latch `server.c:2115-2118`);
  `woff <= master_repl_offset` always (`server.c:4544-4546`).
- **C7. Replica handshake liveness + progress**: from any `REPL_STATE_*`
  handshake state, the replica eventually reaches `CONNECTED` or returns to
  `CONNECT` (retry) — every state has an exit (`syncWithMaster`
  `replication.c:3165-3567`, error funnel `3546-3560`,
  `cancelReplicationHandshake` `3623-3650`, cron timeouts `5154-5170`).
  Safety half: `repl_state == CONNECTED ⟹` dataset installed is a prefix of the
  master's history at `master->reploff` (`replication.c:2767-2793`).
- **C8. Replid chain selection-offset property**: after promotion
  (`shiftReplicationId`, `replication.c:2163-2178`), any PSYNC accepted under
  replid2 serves only offsets `<= second_replid_offset = promotion offset + 1`
  (`replication.c:1044-1050`); the bytes so served are identical to the old
  history's prefix (the property Sentinel/cluster failover selection relies on:
  a replica with higher `(replid, offset)` in the same chain never loses
  committed writes). Note the asymmetry with C5: `updateFailoverStatus`
  requires exact equality `repl_ack_off == master_repl_offset`
  (`replication.c:5640`, `5658`), so an ack *beyond* the offset (possible only
  via a buggy replica, since master doesn't bound-check ACKs,
  `replication.c:1563-1574`) can never spuriously trigger failover — but it
  *can* spuriously satisfy WAIT (C6 relies on replica honesty; audit gap G2).
- **C9. Full-sync install atomicity**: `repl_state` becomes `CONNECTED` only
  after `replid/master_repl_offset` are adopted from the new master and replid2
  cleared (`replication.c:2776-2793`); no state reachable where the new
  dataset is served with the old replid/offset (sub-slave force-disconnect
  precedes install, `replication.c:2314-2327`).

## 5. What is modeled away (each omission named)

1. **Byte content of the stream** — only lengths/offsets are modeled; RESP
   framing, SELECT re-emission (`replication.c:719-751`), and command rewrite
   details (`t_stream.c:2149-2239`) are content, not interleaved state.
2. **Block layout, rax index, memory accounting** — `repl_buffer_blocks` is
   modeled as an abstract `[offset, offset+len)` segment list; `blocks_index`
   (`replication.c:336-348`), `repl_buffer_mem`, block-size heuristics
   (`replication.c:531-541`) are perf-only. The rax search
   (`addReplyReplicationBacklog`, `replication.c:898-928`) is assumed to find
   the right block (a search-structure bug is out of scope).
3. **IO-thread read offload** — `io_read_reploff` duplication
   (`server.h:1672-1674`) and client migration between threads
   (`keepClientInMainThread`, `replication.c:1375-1377`) collapse to "the
   replica reads FIFO bytes"; parse ordering is preserved, threading is not
   modeled.
4. **The bio fsync thread** — modeled as a nondeterministic monotone
   `fsync_pending` latch event; thread scheduling, `appendfsync` policy
   (`aof.c:1414-1474`) and atomic memory ordering are not modeled.
5. **RDB byte transfer / diskless EOF-mark mechanics** — `repl_transfer_size`,
   `eofmark` matching (`replication.c:2385-2413`), temp files, fsync pacing
   (`replication.c:2481-2490`) are I/O; modeled as "full sync completes with
   (replid, offset) advertised in +FULLRESYNC, or fails".
6. **Timing and timeouts** — `repl_timeout`, `repl_ping_slave_period`,
   `repl_backlog_time_limit`, unixtime-based lag (`refreshGoodSlavesCount`,
   `replication.c:4867-4885`) collapse to nondeterministic timeout/abort events.
7. **Cron pacing, PING/newline keepalives** — except where PING would alter
   offsets (suppressed during failover pause, `replication.c:5196-5206`, which
   IS modeled as "no offset advance while paused").
8. **Compression negotiation, TLS, ACL/auth handshake steps** — handshake
   states for AUTH/PORT/IP/CAPA collapse into a generic "handshake progress"
   chain; no model-able shared state (`replication.c:3214-3417`).
9. **ASM slot-migration flags & slots snapshot** (`CLIENT_ASM_MIGRATING`,
   `SLAVE_REQ_SLOTS_SNAPSHOT`, `canFeedReplicaReplBuffer`,
   `replication.c:371-385`) — cluster-ASM subsystem, separate recon.
10. **MONITOR, hotkey stats, module events, clusterSlotStats** — observers, no
    state feeding back into replication (`replication.c:827-873`,
    `replication.c:610-615`).
11. **min-replicas-to-write gating** (`checkGoodReplicasStatus`,
    `replication.c:4887-4892`) — a write admission check on top of
    `repl_ack_time`; timing-based, modeled away with timeouts.
12. **`copyReplicaOutputBuffer`** (attaching a late slave to an in-flight
    BGSAVE, `networking.c:1652`, `replication.c:1406-1408`) — byte copying;
    modeled as "the late replica joins at `psync_initial_offset`".
13. **Multiple DBs / SELECT state** (`slaveseldb`) — single-DB model; the
    SELECT-invariant is content (item 1).
14. **Client teardown ordering** (`CLIENT_CLOSE_ASAP`, `freeClientAsync`,
    output-buffer limits, `closeClientOnOutputBufferLimitReached`,
    `replication.c:636`) — collapsed to "replica may disconnect at any yield".
15. **`repl_debug_pause` test hooks** (`server.h:610-614`) — not modeled.

## 6. Sizing estimate (exhaust vs prove)

Domains after abstraction: offsets `0..MAXOFF`, histlen `0..MAXHIST`, replid
epochs `0..EPOCHS-1` (replid identity reduced to epoch index;
`second_replid_offset` bounded by MAXOFF), replica replstate ~6 values,
handshake states collapsed to ~5 (NONE/CONNECT group, HANDSHAKE, TRANSFER,
CONNECTED, plus rdb-channel flag), per-replica ack `0..MAXOFF`.

- **Smoke** (gate: `--max-states 250000`): REPLICAS=1 (plus 1 optional
  sub-replica for C3), MAXOFF=4, MAXHIST=2, EPOCHS=2.
  master lattice ≈ 5·3·2·5 ≈ 150; replica ≈ 5·5·5 ≈ 125; sub-replica pin ≈ 5·3;
  product ≈ 150·125·15 ≈ 2.8·10^5 with handshake/flag bits pushing toward
  ~10^6 raw — after reachability pruning (most combinations unreachable, e.g.
  ack ≤ offset ≤ MAXOFF) expect **~2·10^4 reachable states**: exhaust-feasible
  smoke. Matches the brief's ~20k target.
- **Full**: REPLICAS=2, MAXOFF=8, MAXHIST=4, EPOCHS=3:
  master ≈ 9·5·3·9 ≈ 1.2·10^3; per replica ≈ 5·9·9 ≈ 4·10^2; product
  ≈ 1.2·10^3·(4·10^2)^2 ≈ 1.9·10^7 raw before handshake-state and
  fsync-latch factors (×~10) ⇒ **>2^21 (2·10^6) and plausibly >2^24: prove
  tier. NO-GO for full exhaust** (brief concurs: offset lattice is prove-tier).
- **Tier recommendation**: smoke exhaust per claim with `--only` during
  authoring; C1/C2/C3/C5 likely exhaust even at full params if the design
  prunes the handshake proc; C4/C6/C8 (offset-lattice cross-products) go
  straight to `DANGER_PROVE_WORK=1000000000 danger prove`; C7 liveness via
  `leads_to` at smoke params.

## 7. Audit-gap notes for the design (things the claim set above does NOT cover)

- **G1**: `addReplyReplicationBacklog` with `psync_offset == backlog->offset +
  histlen` (empty range accept, `replication.c:1073-1081`): the block search
  (`replication.c:928-934`) asserts a node exists; boundary accept with empty
  result is unexamined by C4 — design should include the boundary.
- **G2**: master never validates `repl_ack_off <= master_repl_offset`
  (`replication.c:1563-1574`) — C6 is conditioned on honest replicas; a
  byzantine replica can satisfy WAIT early. Name it in the model header.
- **G3**: `replicationFeedSlaves` `+1` ghost offsets (`replication.c:699`)
  advance the offset without bytes — a replica PSYNCing exactly at a ghost
  offset boundary after backlog recreation: covered by C2 only if the model
  includes ghost bumps; include.
- **G4**: `second_replid_offset` on the replica-side `+CONTINUE` new-id path
  uses `master_repl_offset+1` *before* any new-history bytes arrive
  (`replication.c:3108-3110`) — same +1 convention as `shiftReplicationId`
  (`replication.c:2172`); C8 must accept both setters.

RECON-COMPLETE
