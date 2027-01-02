# Design — Redis Cluster failover: election + manual failover + slot fences (`danger/redis_failover.dg`)

**status:** design-complete · **target:** `danger/redis_failover.dg` · **recon:** `docs/recon/failover.md` (RECON-COMPLETE)
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` — `src/cluster_legacy.c`, `src/cluster_legacy.h`, `src/networking.c` (pause machinery), `src/server.c` (cron pause expiry)

## 0. Scope and named abstractions (read before the model)

Modeled: replica election (campaign, vote grant, tally, promotion),
manual failover (MFSTART → pause → offset gate → forced election),
slot fences (importing/migrating, SETSLOT close, bus rebind epoch guard),
replica migration to orphaned masters, epoch machinery (adopt-max,
collision resolution), replica offset catch-up as a bounded counter.

Named abstractions (each is a deviation from source, with the reason):

1. **Wall clock → nondeterministic timer edges.** Election rank delays
   (`cluster_legacy.c:4671-4680`), retry/timeout windows (`4606-4610`,
   `4665`, `4741`), the 2×node-timeout re-vote rate limit (`4363-4377`),
   migration delay (`4885`), and the MF timeout (`4945-4950`) are replaced
   by always-enabled "timer fired" arms. Safety claims do not depend on
   their values; the MF pause bound is claimed as a liveness under fair
   ticks, not as milliseconds (recon §7.1).
2. **FAIL detection folded.** Gossip/PFAIL machinery (recon §7.2) becomes a
   nondeterministic `mark_failed`/`clear_failed` driver on the old master
   in each node's view. The vote condition reads `nodeFailed(master)`
   (`cluster_legacy.c:4337`) directly.
3. **Replication stream → bounded counter.** `repl_offset ∈ 0..OFFSET_CAP`;
   a `master_write` step increments the master's offset when not paused
   (pause: `networking.c:5838-5851`; checked `3560-3562`), a
   `replica_catchup` step moves the replica's offset toward the master's
   (`replicationGetSlaveOffset()` compared at `4964`).
4. **16384 slots → SLOTS ∈ {1,2}.** `hdr->myslots` becomes a bitmap of
   SLOTS bits. The slot-epoch guard loop (`4371-4389`) iterates the bitmap.
5. **Node names → indices.** Id ordering used only by collision
   resolution (`1825-1848`) and migration candidacy (`4841-4860`).
6. **Duplicating mailbox kept, and load-bearing.** The receiver counts
   ACKs without dedup (`3541-3547`); C2 probes exactly this. The voter's
   once-per-epoch gate (`4325`, `4392`) is what must save it.
7. **Single-flight election throttle.** `failover_auth_sent` (`4747-4754`)
   bounds AUTH_REQUESTs to one per election attempt per replica, exactly
   as the source; identical re-sends add no new sent/received facts beyond
   what the duplicating discipline already explores.
8. **TAKEOVER / bump-without-consensus are variants, not smoke.**
   `CLUSTER FAILOVER TAKEOVER` (`6680-6686`) and
   `clusterBumpConfigEpochWithoutConsensus` (`1758-1777`) deliberately
   violate consensus epochs (documented `1741-1756`); they appear only in
   variant `takeover`, expected to falsify WinnerEpoch (recon §7.7).
9. **ASM, UPDATE-cure, owner_not_claiming_slot, persistence/crash**
   modeled away per recon §7 items 6, 8, 9, 10. Crash-restart of
   `currentEpoch/lastVoteEpoch` is a named follow-up: that is where
   vote-once-per-epoch durability would break.
10. **beforeSleep coalescing folded into immediate steps.**
    `clusterDoBeforeSleep(CLUSTER_TODO_HANDLE_*)` (`5290-5292`, dispatch
    `5262-5273`) defers work to the next loop iteration; the model runs
    the handler as its own transition, which is a superset of the same
    interleavings (the deferral never *orders* two handlers into one
    atomic step).

Out of scope (recon §7): ASM task machine, TAKEOVER in smoke, gossip
detection internals, pub/sub + module messages, keyspace contents,
persistence and crash-restart, MEET/forget/blacklist membership churn,
event-loop/parsers/I/O glue.

## 1. Params

    param MASTERS:   usize = 2;   // voting masters serving slots; quorum = size/2 + 1
    param REPLICAS:  usize = 2;   // replicas of master 0; replica 0..R-1
    param SLOTS:     usize = 1;   // slots owned by master 0 at init
    param EPOCH_CAP: u64 = 2;     // max epoch any node may reach
    param OFFSET_CAP: u64 = 1;    // replication offsets 0..OFFSET_CAP
    param MF:        u64 = 1;     // 1 = manual-failover transitions enabled
    param TAKEOVER:  u64 = 0;     // 1 = enable TAKEOVER + bump-without-consensus (variant)

Model blocks:

    model           { MASTERS = 2; REPLICAS = 2; SLOTS = 1; EPOCH_CAP = 2; OFFSET_CAP = 1; MF = 1; TAKEOVER = 0;
        constraint MASTERS == 2; constraint REPLICAS <= 2; constraint SLOTS <= 2; constraint EPOCH_CAP <= 3; constraint OFFSET_CAP <= 2; }
    model smoke_mf  { ...same, MF = 1, REPLICAS = 1 ... }   // MF claims at minimal size
    model fence     { SLOTS = 2, REPLICAS = 1, MF = 0 ... }  // importing fence + SETSLOT close races
    model takeover  { TAKEOVER = 1, MF = 0, REPLICAS = 1 ... } // expected: WinnerEpoch falsified
    model audit     { MASTERS = 2; REPLICAS = 2; SLOTS = 1; EPOCH_CAP = 2; OFFSET_CAP = 1; MF = 1; TAKEOVER = 0; ... }

`MASTERS` is pinned to 2 by constraint in every exhaust model block:
quorum arithmetic (`size/2+1 = 2`, `cluster_legacy.c:4594`) and the lemma
ladder are written for q = 2. MASTERS = 3 (quorum still 2, one abstaining
voter) is the first projection step and is **prove-tier only** (§6).

## 2. State

One machine per node, ids 0..NODES-1 (NODES = MASTERS + REPLICAS;
ids 0..MASTERS-1 are masters, master 0 initially owns all SLOTS slots;
ids MASTERS..NODES-1 are replicas of master 0), with the bus discipline of
the brief (lossy + unordered + duplicating):

    machine node[n in 0..NODES] daemon mailbox<Msg, reply Msg>(unordered, lossy, duplicating) { ... }

### 2.1 Cluster-node view (per node, about itself and peers)

| model var | source | citation |
|---|---|---|
| `role: u64` (MASTER=0, REPLICA=1) | `n->flags & CLUSTER_NODE_MASTER` | `cluster_legacy.h:300`; promotion `cluster_legacy.c:4556` |
| `slaveof: u64` (0 = none, else id+1) | `n->slaveof` | `cluster_legacy.h:307-311`; set on promotion `4557`, migration `4890`, demote `2571` |
| `cur_epoch: u64` (0..EPOCH_CAP) | `clusterState.currentEpoch` | `cluster_legacy.h:334`; adopt-max `3082-3084`; bump `4748`, `1764`, `1832` |
| `my_epoch: u64` (own configEpoch) | `clusterNode.configEpoch` (myself) | winner set `4766-4773`; collision bump `1832-1834`; takeover bump `1764-1766` |
| `peer_epoch: [u64; NODES]` (view of each peer's configEpoch) | `clusterNode.configEpoch` (peers) | max-only adoption `3086-3089` |
| `peer_failed: [bool; NODES]` (view) | `n->flags & CLUSTER_NODE_FAIL` | set by FAIL msg `3485-3505`; tested `4337`, `4625` |
| `slot_owner: [u64; SLOTS]` (0 = unclaimed, else id+1) | `clusterState.slots[]` | `cluster_legacy.h:339`; del/add `5410-5420`/`5395-5407`; rebind `2514-2515` |
| `slot_epoch: [u64; SLOTS]` (owner's configEpoch in local view) | `slots[j]->configEpoch` | guard `2491-2492`, vote guard `4374-4382` |
| `importing: [u64; SLOTS]` (0 = none, else id+1) | `importing_slots_from[]` | `cluster_legacy.h:338`; set `6465`; fence `2485`; cleared `6468`, `6544` |
| `migrating: [u64; SLOTS]` (0 = none, else id+1) | `migrating_slots_to[]` | `cluster_legacy.h:337`; set `6448`; cleared `6469`, `6490-6492` |

### 2.2 Election state (per node)

| model var | source | citation |
|---|---|---|
| `last_vote_epoch: u64` | `clusterState.lastVoteEpoch` | `cluster_legacy.h:363`; once-per-epoch guard `4325-4331`; set `4392` |
| `fa_time_armed: bool` (delay elapsed ⇔ timer edge) | `failover_auth_time` | schedule `4665-4684`; wait `4735-4738`; expiry `4741-4743` |
| `fa_sent: bool` | `failover_auth_sent` | `4753`; reset `4670` |
| `fa_epoch: u64` | `failover_auth_epoch` | `4749`; ACK gate `3542` |
| `fa_count: u64` (0..MASTERS+1; +1 exposes duplicate-ACK inflation) | `failover_auth_count` | `3544`; win test `4761`; reset `4670` |
| `fa_retry_armed: bool` | `auth_age > auth_retry_time` arm | `4665` |

### 2.3 Manual failover + pause state (per node)

| model var | source | citation |
|---|---|---|
| `mf_end_armed: bool` (timer edge fires = timeout) | `mf_end` | `cluster_legacy.h:357`; set `3558`, `6675`; timeout `4945-4950`; cleared `4938` |
| `mf_slave: u64` (0 = none, else id+1; master side) | `mf_slave` | `3559`; cleared `4940`; cron re-ping `5179-5186` |
| `mf_master_offset: u64` (0 = unknown sentinel, else offset+1) | `mf_master_offset` | learned `3116-3127`; init -1 `4941`; gate `4964` |
| `mf_can_start: bool` | `mf_can_start` | armed `4967`; FORCE path `6690`; cleared `4939` |
| `paused: bool` (write pause for PAUSE_DURING_FAILOVER) | `client_pause_per_purpose[PAUSE_DURING_FAILOVER].end` | set `3560-3562`; expiry `networking.c:5769-5787`; unpause `4936`; success `4562` |
| `offset: u64` (0..OFFSET_CAP) | `master_repl_offset` / `replicationGetSlaveOffset()` | fill `3891-3894`; learn `3112-3113`; compare `4964` |
| `paused_offset: u64` (offset advertised under PAUSED flag) | `hdr->offset` with `FLAG0_PAUSED` | flag `3898-3899`; accept `3116-3120` |

### 2.4 Network messages

    enum Msg {
        AuthReq  { cur_epoch: u64, cfg_epoch: u64, from_id: u64, slots_bm: u64, force: bool }, // cluster_legacy.c:4256-4271; header fields cluster_legacy.h:224-260; FORCEACK 4267-4268
        AuthAck  { cur_epoch: u64, from_id: u64 },                    // 4275-4283; counted 3541-3547
        MFStart  { from_id: u64 },                                    // 4286-4294; handled 3549-3570
        PingPong { cur_epoch: u64, cfg_epoch: u64, from_id: u64,
                   slots_bm: u64, offset: u64, paused: bool },        // header fill 3886-3899; receive 3070-3113, 3427-3428
        Update   { cfg_epoch: u64, about_id: u64, slots_bm: u64 },    // handled 3572-3591
    }

Heartbeat/gossip pings fold into `PingPong`; the FAIL message folds into
the `mark_failed` driver (A2). Sender identity travels as `from_id`
payload (unordered mailboxes forget senders — same idiom as the raft
design, A7 there).

## 3. Procs (per-node state machine with message I/O)

One `node[n]` machine per node. Every transition is one atomic step
(single-threaded event loop; recon §2). Citations are
`src/cluster_legacy.c` unless noted.

### 3.1 Timer edges (nondeterministic, always enabled)

    t_election_delay {  // rank-delay elapsed or attempt expired
        // cluster_legacy.c:4735-4743 (wait/expiry), 4665-4684 (reschedule)
        if role != REPLICA || slaveof == 0 || !peer_failed[slaveof-1] { skip }
        if fa_sent && fa_retry_armed { fa_sent = false; fa_count = 0; fa_retry_armed = false }  // retry: 4665-4670
        else if !fa_time_armed { fa_time_armed = true }   // schedule arm 4665-4684
    }

    t_mf_timeout {  // manualFailoverCheckTimeout
        // cluster_legacy.c:4945-4950 (called from clusterCron 5230)
        if !mf_end_armed { skip }
        // resetManualFailover: 4932-4942 (master side unpauses: 4936)
        if mf_slave != 0 { paused = false }
        mf_end_armed = false; mf_can_start = false; mf_slave = 0; mf_master_offset = 0
    }

    t_pause_expiry {  // updatePausedActions wall-clock expiry
        // networking.c:5769-5787, invoked from serverCron server.c:1818
        if !paused { skip }
        paused = false   // pause end-time reached; independent of mf state
    }

### 3.2 Failure driver (A2)

    mark_failed   { if role != MASTER { skip } peer_failed[n] = true }   // models FAIL msg 3485-3505 arriving at peers
    clear_failed  { if role != MASTER { skip } peer_failed[n] = false }  // PFAIL clear / healing

(Realized per-viewer: each node has `peer_failed[]`; the driver flips one
(viewer, subject) pair per step — gossip propagation is lossy like the bus.)

### 3.3 Replication offset steps (A3)

    master_write {
        // writes accepted ⇔ not paused (pauseActions 3560-3562 blocks CLIENT_WRITE set,
        // networking.c:5838-5851)
        if role != MASTER || paused || offset >= OFFSET_CAP { skip }
        offset = offset + 1
    }

    replica_catchup {
        // replicationGetSlaveOffset() advances toward master offset; compared at 4964
        if role != REPLICA || slaveof == 0 { skip }
        if offset < node[slaveof-1].offset { offset = offset + 1 }
    }

### 3.4 Election start (replica)

    start_election {
        // clusterHandleSlaveFailover preconditions + request: 4622-4632, 4735-4754
        if role != REPLICA || slaveof == 0 { skip }
        let manual = mf_end_armed && mf_can_start          // 4596-4598
        if !peer_failed[slaveof-1] && !manual { skip }      // 4625
        if node[slaveof-1].numslots_equiv == 0 { skip }     // 4628: master must serve slots (SLOTS ≥ 1 owned)
        if !fa_time_armed || fa_sent { skip }               // 4735, 4747
        if cur_epoch >= EPOCH_CAP { skip }                  // model bound on 4748
        cur_epoch = cur_epoch + 1                           // 4748
        fa_epoch = cur_epoch                                // 4749
        for p in 0..NODES-1 {
            if p != n {
                send AuthReq { cur_epoch, cfg_epoch = my_epoch, from_id = n+1,
                               slots_bm = claimed slots bitmap (my master's slots),
                               force = mf_end_armed }        // 4267-4268, 4752
            }
        }
        fa_sent = true                                      // 4753
    }

### 3.5 Vote grant (master receives AuthReq)

    grant_vote {
        // clusterSendFailoverAuthIfNeeded: 4297-4402 (dispatched 3533-3535)
        if role != MASTER || owns_no_slots { skip }                       // 4311
        // receive-side epoch adoption first: 3082-3084
        if msg.cur_epoch > cur_epoch { cur_epoch = msg.cur_epoch }
        if msg.cfg_epoch > peer_epoch[msg.from_id-1] { peer_epoch[msg.from_id-1] = msg.cfg_epoch }  // 3086-3089
        if msg.cur_epoch < cur_epoch { skip }                             // 4315-4323 (deny)
        if last_vote_epoch == cur_epoch { skip }                          // 4325-4331 (once per epoch)
        let m = peer_master_of(msg.from_id)                               // candidate must be a replica 4335
        if m == 0 { skip }
        if !peer_failed[m-1] && !msg.force { skip }                       // 4337 (FORCEACK bypass)
        // slot-epoch guard 4371-4389: deny if any claimed slot is owned by a higher epoch
        for j in 0..SLOTS-1 {
            if bit(msg.slots_bm, j) && slot_owner[j] != 0 && slot_epoch[j] > msg.cfg_epoch { skip }
        }
        last_vote_epoch = cur_epoch                                       // 4392
        send AuthAck { cur_epoch, from_id = n+1 }                         // 4395 → 4275-4283
    }

(The 2×node-timeout re-vote rate limit `4363-4377` is folded into timer
nondeterminism per A1: it can only delay a grant, never change its
conditions.)

### 3.6 Tally + promotion (replica receives AuthAck)

    tally_ack {
        // ACK receive: 3536-3548 — NO per-sender dedup (load-bearing, C2)
        if role != REPLICA || !fa_sent { skip }
        let s = msg.from_id - 1
        if node[s].role != MASTER || node[s].owns_no_slots { skip }       // 3541
        if msg.cur_epoch > cur_epoch { cur_epoch = msg.cur_epoch }        // 3082-3084
        if cur_epoch < fa_epoch { skip }                                  // 3542 (senderCurrentEpoch ≥ fa_epoch)
        fa_count = fa_count + 1                                           // 3544
    }

    promote {
        // quorum check + clusterFailoverReplaceYourMaster: 4761-4776, 4549-4570
        if role != REPLICA || !fa_sent { skip }
        if fa_count < MASTERS/2 + 1 { skip }                              // 4594, 4761 (size = MASTERS)
        if my_epoch < fa_epoch { my_epoch = fa_epoch }                    // 4766-4773
        let m = slaveof - 1
        role = MASTER; slaveof = 0                                        // 4556-4557
        for j in 0..SLOTS-1 {
            if slot_owner[j] == m+1 {                                     // covers check 4560-4564
                slot_owner[j] = n+1; slot_epoch[j] = my_epoch             // clusterDelSlot+clusterAddSlot 5410/5395
            }
        }
        reset_mf()                                                        // 4576 → 4932-4942
        fa_sent = false; fa_count = 0; fa_time_armed = false
    }

### 3.7 Election reset on claimed epoch (PING/PONG receive)

    handle_pingpong {
        // receive-side header processing 3070-3113; slot updates 3427-3428; mf offset learn 3116-3127
        if msg.cur_epoch > cur_epoch { cur_epoch = msg.cur_epoch }        // 3082-3084
        if msg.cfg_epoch > peer_epoch[msg.from_id-1] {                    // 3086-3089
            peer_epoch[msg.from_id-1] = msg.cfg_epoch
            // election reset: 3095-3108 (skipped when mf_end_armed, 3098)
            if msg.from_id-1 is master && fa_sent && !mf_end_armed &&
               msg.cfg_epoch >= fa_epoch {
                fa_time_armed = false; fa_sent = false; fa_count = 0      // retry later 3108
            }
        }
        // collision resolution: 3477-3479 → 1825-1848 (smaller id stays; larger id bumps)
        if role == MASTER && msg.from_id-1 is master && msg.cfg_epoch == my_epoch &&
           msg.from_id-1 < n && cur_epoch < EPOCH_CAP {
            cur_epoch = cur_epoch + 1; my_epoch = cur_epoch               // 1832-1834
        }
        // slot config update (only for masters, dirty bitmap): 3427-3428 → 2441-2515
        if node[msg.from_id-1].role == MASTER {
            for j in 0..SLOTS-1 {
                if bit(msg.slots_bm, j) {
                    if slot_owner[j] == msg.from_id { skip }              // 2477-2480
                    if importing[j] != 0 { skip }                         // 2485 IMPORT FENCE
                    if slot_owner[j] == 0 || slot_epoch[j] < msg.cfg_epoch {  // 2491-2492
                        slot_owner[j] = msg.from_id; slot_epoch[j] = msg.cfg_epoch  // 2514-2515
                        // demote-to-replica if curmaster lost all slots: 2565-2576
                        if slaveof != 0 && slot_owner[*] never == slaveof { slaveof = msg.from_id }
                    }
                }
            }
        }
        // manual-failover offset learn (replica side): 3116-3127
        if role == REPLICA && mf_end_armed && msg.from_id == slaveof &&
           msg.paused && mf_master_offset == 0 {
            mf_master_offset = msg.offset + 1                             // store offset+1; 0 = unknown
        }
    }

### 3.8 Manual failover (CLUSTER FAILOVER + MFSTART)

    cluster_failover_cmd {  // admin command on a replica
        // 6641-6695 (plain + FORCE; TAKEOVER only when TAKEOVER=1)
        if role != REPLICA || slaveof == 0 { skip }                       // 6656-6663
        if MF == 0 { skip }
        reset_mf()                                                        // 6671
        mf_end_armed = true                                               // 6675
        if TAKEOVER == 1 && takeover_choice {                             // 6680-6686 (variant)
            bump_without_consensus()                                      // 1758-1777
            promote_takeover()                                            // claims master's slots directly
        } else if force_choice { mf_can_start = true }                    // 6688-6691 (FORCE)
        else { send MFStart { from_id = n+1 } to slaveof-1 }              // 6693 → 4286-4294
        if fa_time_armed && !fa_sent { fa_time_armed = false }            // 6674-6675 (skip auto delay)
    }

    handle_mfstart {  // master side
        // 3549-3570
        if role != MASTER || msg.from_id-1 is not my replica { skip }     // 3551-3552
        reset_mf()                                                        // 3557
        mf_end_armed = true; mf_slave = msg.from_id                       // 3558-3559
        paused = true                                                     // 3560-3562 (PAUSE_ACTIONS_CLIENT_WRITE_SET)
        // reply ping carrying paused offset: 3570; flag on all outgoing 3898-3899
        paused_offset = offset
        send PingPong { cur_epoch, cfg_epoch = my_epoch, from_id = n+1,
                        slots_bm = my slots, offset, paused = true }
    }

    mf_progress {  // clusterHandleManualFailover (replica side)
        // 4954-4974 (via clusterCron 5233 or beforeSleep 5262-5268)
        if role != REPLICA || !mf_end_armed || mf_can_start { skip }      // 4957-4960
        if mf_master_offset == 0 { skip }                                 // 4962 (wait for offset)
        if mf_master_offset - 1 == offset {                               // 4964 (offsets match)
            mf_can_start = true                                           // 4967 → election with FORCEACK
        }
    }

    // reset_mf(): 4932-4942 — if mf_slave != 0 { paused = false }; clear all four fields

### 3.9 SETSLOT (admin, masters only)

    setslot_migrating {  // 6435-6448
        if role != MASTER || slot_owner[j] != n+1 { skip }                // 6435-6439
        migrating[j] = target+1                                           // 6448
    }
    setslot_importing {  // 6450-6465
        if role != MASTER || slot_owner[j] == n+1 { skip }                // 6450-6455
        importing[j] = target+1                                           // 6465
    }
    setslot_stable    { importing[j] = 0; migrating[j] = 0 }              // 6467-6470
    setslot_node {  // 6472-6547
        if role != MASTER { skip }
        if slot_owner[j] == n+1 && target != n && has_keys(j) { skip }    // 6481-6488
        if !has_keys(j) { migrating[j] = 0 }                              // 6490-6492
        slot_owner[j] = target+1; slot_epoch[j] = peer_epoch[target]      // 6495-6496
        if n gave away last slot { slaveof = target+1; role = REPLICA }   // 6498-6512
        if target == n && importing[j] != 0 {
            bump_without_consensus()                                      // 6533, 1758-1777 (TAKEOVER param gates)
            importing[j] = 0                                              // 6544
        }
    }

`has_keys(j)` is a nondeterministic boolean driver (keyspace contents are
modeled away, recon §7.12); the fence claims do not depend on its value,
the NODE-close claim explores both arms.

### 3.10 Replica migration

    migrate_replica {
        // clusterHandleSlaveMigration: 4809-4895 (callsite gates 5241-5243)
        if role != REPLICA || slaveof == 0 { skip }
        // barrier: my master keeps ≥ migration-barrier working replicas — 4823-4827
        // (param BARRIER folded: require ≥ 1 other non-failed replica of my master)
        let ok_siblings = count(p: node[p].slaveof == slaveof && p != n && !peer_failed[p])
        if ok_siblings < 1 { skip }
        // target: master with numslots > 0, orphaned (no non-failed replica), MIGRATE_TO — 4841-4863
        // candidacy: smallest id among replicas of max-slave masters — 4841-4860 (folded: any eligible)
        slaveof = target+1                                                // 4890
    }

### 3.11 Transitions cited `path:line` (all `src/cluster_legacy.c` unless noted)

| transition | source |
|---|---|
| `t_election_delay` | `4735-4743`, `4665-4684`, `4687-4713` (folded) |
| `t_mf_timeout` | `4945-4950` (cron `5230`); reset `4932-4942` |
| `t_pause_expiry` | `networking.c:5769-5787`; invoked `server.c:1818` |
| `mark_failed/clear_failed` | FAIL msg `3485-3505`; tested `4337`, `4625` |
| `master_write` | pause blocks writes `3560-3562`, `networking.c:5838-5851`; offset `3891-3894` |
| `replica_catchup` | `replicationGetSlaveOffset()` vs master offset `4964` |
| `start_election` | preconditions `4622-4632`; wait `4735-4743`; request `4746-4758`; broadcast `4256-4271` |
| `grant_vote` | `4297-4402` (dispatch `3533-3535`); epoch adopt `3082-3089` |
| `tally_ack` | `3536-3548` (no dedup at `3544`) |
| `promote` | `4761-4776`; `4549-4570` |
| `handle_pingpong` | `3070-3113`; `3095-3108`; `3116-3127`; `3427-3428`; `2441-2515`; `3477-3479`→`1825-1848` |
| `cluster_failover_cmd` | `6641-6695` |
| `handle_mfstart` | `3549-3570`; pause `networking.c:5838-5851`; flag `3898-3899` |
| `mf_progress` | `4954-4974`; via `5233` or `5262-5268` |
| `setslot_*` | `6398-6549` |
| `migrate_replica` | `4809-4895`; gates `5241-5243` |

## 4. Invariant ladder (bottom-up — declared lowest lemma first)

All claims are stated over reachable states across all interleavings of
the procs in §3. Claim names match recon §8 C1-C8.

### 4.1 L1 EpochMonotone (bottom lemma)

    invariant EpochMonotone {
        // per node: cur_epoch and my_epoch never decrease between steps;
        // slot_epoch[j] never decreases while slot_owner[j] is unchanged
        cur_epoch' >= cur_epoch ∧ my_epoch' >= my_epoch
    }

Proof plan: adopt-max at receive (`3082-3089`), bump-only writes (`4748`,
`1764`, `1832`); rebind guard requires strict increase (`2491-2492`).
Inductive alone; the ladder's workhorse premise.

### 4.2 L2 VoteOncePerEpoch

    invariant VoteOncePerEpoch {
        // a master sends AuthAck with cur_epoch = e at most once per e
        // (last_vote_epoch == cur_epoch blocks a second grant: 4325-4331, set 4392)
        ∀ m masters: sent_AuthAck(m, e) ≤ 1 per epoch e
    }

Proof plan: direct from the guard; needed by C2/C1. (Auxiliary message
counting fact; if the engine refuses sent-counting claims, restate as a
shadow per-(master,epoch) "granted" bit and claim the bit flips at most
once — same pattern as the raft `votes` bitmap.)

### 4.3 L3 SlotEpochGuard

    invariant SlotEpochGuard {
        // a grant for epoch e implies: for every claimed slot j, the voter's
        // slot_epoch[j] ≤ candidate cfg_epoch at grant time
        // 4371-4389
    }

Proof plan: loop guard `4374-4382` denies otherwise; premise for C3.

### 4.4 C6 ImportFence

    invariant ImportFence {
        // importing[j] != 0 ⇒ slot_owner[j] unchanged by handle_pingpong/Update
        importing[j] != 0 ∧ handle_pingpong ⇒ slot_owner'[j] == slot_owner[j]
    }

Proof plan: fence `2485` is the only bus writer path that skips; local
writers (SETSLOT `6495-6496`, promote `4560-4564`) are named transitions
checked separately. Sized tiny (§6).

### 4.5 C7 EpochNoRegress (slot-owner epochs)

    invariant EpochNoRegress {
        // for each slot j, the sequence of (owner, epoch) bindings has
        // strictly increasing epochs whenever the owner changes via bus paths
        bus_rebind(j) ⇒ slot_epoch'[j] > slot_epoch[j]
    }

Proof plan: `2491-2492` strict guard + L1; UPDATE drop `3581`;
SETSLOT-NODE close uses bump (`6533`, `1758-1777`) — expected to hold in
smoke (TAKEOVER=0), falsified in variant `takeover` (§5).

### 4.6 C4 MFOffsetGate

    invariant MFOffsetGate {
        // mf_can_start transitions false→true only when replica offset ≥ the
        // offset the master advertised under the PAUSED flag
        mf_can_start' ∧ !mf_can_start ⇒ offset >= paused_offset_of(slaveof)
    }

Proof plan: master pauses before any PAUSED packet leaves (`3560-3562`
before `3898-3899`, and `master_write` requires `!paused`); replica
accepts only PAUSED offsets (`3116-3120`) and starts only on equality
(`4964`). Note: the guard is `==`, so with OFFSET_CAP = 1 the claim as
stated (≥) is exactly what the model checks; a stale lower offset never
satisfies equality.

### 4.7 C5 MFBoundedPause (liveness, fair ticks)

    claim MFBoundedPause {
        // master paused for MF ⟹ eventually unpaused, with no message dependency
        paused ⟹ leads_to(!paused)   under fair t_mf_timeout / t_pause_expiry
    }

Proof plan: three independent exits — success reset (`4576`), MF timeout
(`4945-4950`), wall-clock pause expiry (`networking.c:5769-5787`); none
waits on a letter. Safety shadow (for the exhaust tier, which checks no
liveness): `paused ⇒ mf_end_armed ∨ paused_recently` — every pause is
entered only via `handle_mfstart` (`3560-3562`) and always with the timer
armed.

### 4.8 C2 AuthCountIntegrity

    invariant AuthCountIntegrity {
        // fa_count ≤ number of distinct masters whose granted bit for fa_epoch is set
        fa_count <= |{ m : granted[m][fa_epoch] }|
    }

Proof plan: THIS IS THE EXPECTED FIRST COUNTEREXAMPLE CANDIDATE. The
receiver increments without dedup (`3541-3547`) and the mailbox is
duplicating, so a duplicated AuthAck inflates `fa_count`. If falsified,
the repair is the shadow-bit restatement: `fa_count ≤ popcount(votes)`
requires the model to carry the voter bitmap as ghost state *and* the
claim to be reinterpreted as C2′ below; a real engine finding is recorded
as an F-series hand-off (cookbook §3). Either outcome is a named result,
never a silent weakening.

    invariant AuthCountIntegrityPrime {   // C2′ — the safety-relevant form
        // fa_count ≥ quorum ⇒ ≥ quorum distinct masters granted fa_epoch
        fa_count >= MASTERS/2 + 1 ⇒ |{ m : granted[m][fa_epoch] }| >= MASTERS/2 + 1
    }

C2′ is what C1 actually needs; it holds iff duplicate ACKs from one voter
cannot push count to quorum without quorum distinct grants — i.e. iff
quorum > (duplicates from a single voter). At MASTERS=2, quorum=2, one
duplicated ACK = count 2 from ONE grant ⇒ **C2′ is expected FALSE at
smoke parameters**, and the recon-sized question becomes whether the
resulting promotion violates C1. This is the model's central finding
candidate; the design deliberately keeps MASTERS=2 smoke to surface it,
with MASTERS=3 (quorum 2, two distinct voters needed... one duplicated
ACK from one voter + one from another = quorum met legitimately —
still falsifiable only if a single voter's duplicates reach 2 = quorum)
as the prove-tier projection.

### 4.9 C3 WinnerEpoch

    invariant WinnerEpoch {
        // at promotion, winner's new my_epoch (= fa_epoch) > losing master's
        // configEpoch as known to any voter that granted
        promoted(e) ⇒ ∀ granted m: peer_epoch_m[loser] < e
    }

Proof plan: L3 (slot guard `4371-4389`: each voter's slot_epoch ≤
candidate cfg_epoch at grant; the loser owned the slots so its epoch ≤
candidate's advertised cfg_epoch ≤ e−1 by L1 since e = ++cur_epoch,
`4748-4749`) + quorum intersection + L2.

### 4.10 C1 ElectionSafe (top)

    invariant ElectionSafe {
        // at most one promotion per fa_epoch
        promoted(n1, e) ∧ promoted(n2, e) ⇒ n1 == n2
    }

Proof plan: L2 (≤1 grant per voter per epoch) + C2′ (quorum count ⟹
quorum distinct grants) + quorum intersection (`4594`, `4761`: q =
MASTERS/2+1; two quorums share ≥1 voter, which granted ≤1 of them).
**Expected verdict at smoke: FALSE unless C2′ holds** — see §4.8; the
ladder is declared so the run reports exactly which rung fails.

### 4.11 C8 MigrationSafety

    invariant MigrationSafety {
        // migrate_replica fires only to a master owning ≥1 slot with no
        // non-failed replica, leaving ≥1 non-failed sibling behind
        migrate_replica(n, t) ⇒ owns_slot(t) ∧ orphaned(t) ∧ ok_siblings(n) >= 1
    }

Proof plan: gates `4823-4827`, `4841-4863`, `4885-4890` checked in the
transition itself — a guard-conformance claim, exhaust-tier.

### 4.12 Ladder order (declaration order = consumption order, cookbook §3)

L1 EpochMonotone → L2 VoteOncePerEpoch → L3 SlotEpochGuard → C6
ImportFence → C7 EpochNoRegress → C4 MFOffsetGate → C5 MFBoundedPause
(shadow safety form) → C2 AuthCountIntegrity → C2′ → C3 WinnerEpoch → C1
ElectionSafe → C8 MigrationSafety.

## 5. Variants with expected verdicts

| variant | delta | expected verdict | why |
|---|---|---|---|
| `smoke` (default) | MASTERS=2, REPLICAS=2, SLOTS=1, EPOCH_CAP=2, OFFSET_CAP=1, MF=1, TAKEOVER=0 | C2/C2′ **falsified** by duplicate ACK (quorum=2 reachable from one voter's duplicated grant); C1 falsified only if the inflated count produces a *second* promotion in one epoch — the ladder shows which rung breaks | recon §3, §8; receiver has no dedup `3541-3547` |
| `smoke_mf` | REPLICAS=1, MF=1 | C4, C5 hold; MFOffsetGate survives stale non-PAUSED packets because of the PAUSED accept gate `3116-3120` | recon §4 |
| `fence` | SLOTS=2, REPLICAS=1, MF=0 | C6, C7 hold; SETSLOT-NODE close under concurrent bus update | recon §5 |
| `takeover` | TAKEOVER=1, MF=0, REPLICAS=1 | C7/C3 **falsified**: bump-without-consensus (`1758-1777`) can collide epochs; collision resolution (`1825-1848`) restores uniqueness eventually but not monotonicity of slot ownership | documented violation `1741-1756` |
| `three_masters` (prove-only) | MASTERS=3, REPLICAS=2 | C2′ holds only if duplicates from one voter < quorum (2): one voter's dup ACK = count 2 = quorum ⇒ **still falsified** unless the voter bitmap ghost is added; with the ghost restatement C1 holds | quorum arithmetic `4594` |
| `no_dup` (diagnostic) | mailbox (unordered, lossy) — no duplicating | C2, C1 hold | isolates the duplicate-ACK mechanism for the F-series hand-off |

A falsified rung in `smoke` is a *result*: it produces either a model fix
(restate with ghost bitmap), a doc fix (claim C2 vs C2′), or a named
engine/model hand-off in `port/findings.md` — never a silent weakening
(cookbook §3, AGENTS.md "in the small").

## 6. Sizing estimate

Per-field domain product, smoke (MASTERS=2, REPLICAS=2, SLOTS=1,
EPOCH_CAP=2, OFFSET_CAP=1):

- Per master: role fixed · peer_failed 2^2 · cur_epoch 3 · my_epoch 3 ·
  last_vote_epoch 3 · peer_epoch 3^3 · slot_owner/slot_epoch 2·3 ·
  importing/migrating 3·3 · paused/paused_offset/mf fields 2·2·2·3 ≈ 2^15.7
  each → 2^31.4 for two.
- Per replica: mf (3·2·3·2) · auth (2·2·4·3·2) · offset 2 · slaveof 2 ≈
  2^9.9 each → 2^19.8 for two.
- Letters: single-flight AUTH_REQ per replica per epoch (`fa_sent`,
  A7) ≤ 2·2, ACK per (voter, epoch) ≤ 2·2 with duplicates bounded by the
  mailbox discipline, PingPong throttled to changed-content sends ≈ 2^10.
- Raw product ≈ 2^61; reachability prunes hard (one election per epoch,
  vote-once, single slot). **Expected reachable ≈ 10^5-4·10^5** — matches
  the brief's ~100k at `--max-states 400000`. Smoke = **exhaust tier**.
- MASTERS=3 or EPOCH_CAP=3 multiplies the election cross-product past
  2^21 ⇒ **prove tier** (`docs/PORT-COOKBOOK.md` §2), run per-claim with
  `--only` down the ladder.
- `fence` (SLOTS=2, MF=0) ≈ 2^12-2^14 reachable — exhaust.
- `takeover` ≈ 2^15 reachable — exhaust; falsification expected fast.

Engine commands (from the brief + cookbook):

    bash port/run-model.sh failover -- --max-states 400000            # exhaust smoke
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
        ./target/release/danger prove danger/redis_failover.dg        # prove tier
    nice -n 10 danger fast danger/redis_failover.dg                   # syntax turns
    nice -n 10 ./target/release/danger prove --only VoteOncePerEpoch \
        danger/redis_failover.dg                                      # per-claim iteration

`--max-states` goes after `--`; the ladder proves in declaration order
(§4.12); seed facts land as `danger/redis_failover.proof` (cookbook §3).

## 7. Aux / ghost vars table

| aux | type | purpose |
|---|---|---|
| `granted[m][e]` | ghost bit per (master, epoch ≤ EPOCH_CAP) | voter-side grant record for L2/C2/C2′ restatement (`4325`, `4392`) |
| `promoted_epoch[n]` | ghost u64 | epoch of each node's last promotion (`4766-4773`) for C1/C3 statements |
| `paused_offset_of[m]` | ghost u64 | master's offset at pause entry (`3560-3562`, `3891-3894`) for C4 |
| `ok_siblings` | derived | count of non-failed replicas of my master (`4823-4827`) for C8 |
| `owns_no_slots` | derived | `numslots == 0` (`3541`, `4311`) |
| `has_keys(j)` | nondet driver | keyspace presence (`6485`, `6490`) — keyspace modeled away (recon §7.12) |

## 8. References

- Recon: `docs/recon/failover.md` (RECON-COMPLETE) — all citations verified against the pinned tree
- Brief: `port/briefs/failover.txt`
- Cookbook: `docs/PORT-COOKBOOK.md` §1-§5
- Worked example (idioms: mailbox discipline, lemma ladder, ghost bitmaps): `danger/cockroach_raft.dg`, `docs/design/raft.md`
- Engine docs: `~/danger/docs/syntax.md`, `~/danger/docs/cli.md`

DESIGN-COMPLETE
