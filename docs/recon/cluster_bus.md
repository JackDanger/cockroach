# Recon — Redis Cluster bus: gossip epochs, PFAIL→FAIL quorum, slot-ownership epoch safety

**status:** recon-complete · **target:** cluster_bus · **model target:** `danger/redis_cluster_bus.dg`
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git log -1` in the checkout)
**scope:** `src/cluster_legacy.c` (bus ping/pong, gossip, votes, PFAIL/FAIL, UPDATE), `src/cluster_legacy.h` (clusterNode/clusterState/wire structs), `src/cluster.h` (exported API), `src/cluster.c` (bus glue only). Slot **migration** state machines (legacy MIGRATE/IMPORT, ASM), manual-failover offset machinery, and the failover election *data-freshness* rules are **named out of scope** (failover brief) — this recon covers bus-level epoch/quorum/slot-ownership safety only.

## Summary bullets

- There are **no locks**: every Redis node runs the cluster bus on its single-threaded event loop (`clusterCron` 10×/s at `cluster_legacy.c:5044`, packet handlers at `cluster_legacy.c:2881`). All model-able interleaved state crosses between **nodes** via the bus wire protocol (`clusterMsg`, `cluster_legacy.h:194-229`) — the concurrency surface is asynchronous message passing, not shared memory.
- Two epochs drive everything: `clusterState.currentEpoch` (node-local logical clock, only ever ratchets up on receive `cluster_legacy.c:3084-3085` or local bump `cluster_legacy.c:1764,1832,4757`) and per-master `clusterNode.configEpoch` (the slot-ownership version). Slot rebind happens **only under a strictly greater configEpoch** (`cluster_legacy.c:2491-2492`) — this is the single load-bearing guard for ownership safety.
- PFAIL→FAIL is a weak quorum: PFAIL is a local timeout (`cluster_legacy.c:5184-5199`); FAIL requires ≥ `size/2+1` master failure-reports counted in `markNodeAsFailingIfNeeded` (`cluster_legacy.c:1943-1973`), then a FAIL broadcast (`cluster_legacy.c:4140-4153`) that sets FAIL unconditionally at receivers (`cluster_legacy.c:3391-3413`).
- Elections are epoch-scoped: a replica bumps `currentEpoch` to start (`cluster_legacy.c:4756-4758`), masters vote at most once per epoch (`cluster_legacy.c:4338-4344,4393`), and only if the candidate's configEpoch covers every claimed slot's current owner epoch (`cluster_legacy.c:4370-4385`). The winner sets `configEpoch = failover_auth_epoch` and claims the slots (`cluster_legacy.c:4770-4790`).
- Model surface: 3–5 nodes (2–3 masters + 1 replica), 1–2 slots, config epochs as bounded u16 (smoke CAP 2–3), mailbox `unordered, lossy, duplicating`; ~100k-state exhaust smoke, prove tier for unbounded epoch chains.

## 1. Concurrency model (lock/partition scheme)

Redis's cluster bus has **no intra-process locking to model**: `clusterCron` (`cluster_legacy.c:5044`), `clusterBeforeSleep` (`cluster_legacy.c:5255-5292`), `clusterReadHandler`/`clusterProcessPacket` (`cluster_legacy.c:3708,2881`) all run on the main event loop, so every state mutation below is atomic with respect to a single node. The "partition scheme" is the node set itself: `clusterState.nodes` dict (`cluster_legacy.h:314`) holding one `clusterNode` view per known peer, and the interleaving points are exactly:

1. **Packet receive** — `clusterProcessPacket` (`cluster_legacy.c:2881-3612`), one handler per `CLUSTERMSG_TYPE_*` (`cluster_legacy.h:84-96`).
2. **Cron tick** — `clusterCron` (`cluster_legacy.c:5044-5253`): reconnect, ping scheduling, PFAIL marking, failover driving.
3. **Before-sleep batch** — `clusterBeforeSleep` (`cluster_legacy.c:5255-5292`): deferred failover handling, state update, config save, PONG broadcast, driven by `clusterDoBeforeSleep` flags (`cluster_legacy.c:5300-5302`, flag defs `cluster_legacy.h:42-47`).
4. **Admin/driver commands** — `clusterCommandSpecial` (`cluster_legacy.c:6297+`): SETSLOT/BUMPEPOCH/FAILOVER — modeled as nondeterministic environment transitions or excluded (per claim).

The wire is TCP per node-pair (`clusterLink`, `cluster_legacy.h:49-62`) but the protocol tolerates loss/reorder by design (reconnect at `cluster_legacy.c:5128-5142`, re-ping at `cluster_legacy.c:5144-5154`); the model uses an `unordered, lossy, duplicating` mailbox per pair, which subsumes link drops, reconnects, and retransmits.

## 2. Structures (model state ↔ C correspondents)

### 2.1 Per-node persistent-ish view (`clusterNode`, `cluster_legacy.h:264-302`)

| model field | source field | cited |
|---|---|---|
| `is_master`, `slaveof` | `flags & CLUSTER_NODE_MASTER/SLAVE`, `slaveof` | flag defs `cluster_legacy.h:67-78`; role flip `cluster_legacy.c:2413-2427,3295-3365` |
| `cfg_epoch` | `configEpoch` (uint64) | `cluster_legacy.h:271`; adopted only if greater `cluster_legacy.c:3087-3088`; set on election win `cluster_legacy.c:4771-4777` |
| `owner[S]` / per-node slots bitmap | `slots[CLUSTER_SLOTS/8]`, `numslots` | `cluster_legacy.h:272-274`; set/clear via `clusterNodeSetSlotBit/ClearSlotBit` `cluster_legacy.c:5342-5375` |
| `pfail[m]`, `fail[m]` (view of peer m) | `flags & CLUSTER_NODE_PFAIL/FAIL` on the peer's clusterNode | defs `cluster_legacy.h:69-70`; macros `cluster_legacy.h:90-91` |
| `reports[m] ⊆ masters` | `fail_reports` list of `clusterNodeFailReport{node,time}` | `cluster_legacy.h:101-105`; add `cluster_legacy.c:1415-1443`; expiry cleanup `cluster_legacy.c:1445-1469` (TTL `2*node_timeout`, `cluster_legacy.h:28`) |
| `ping_outstanding[m]`, `pong_age[m]` | `ping_sent`, `pong_received`, `data_received` | `cluster_legacy.h:283-285`; ping send `cluster_legacy.c:3996`; pong recv `cluster_legacy.c:3262-3264` |
| `voted_recently[master]` | `voted_time` on master node | `cluster_legacy.h:287`; guard `cluster_legacy.c:4363-4371`; set `cluster_legacy.c:4394` |

### 2.2 Node-local cluster state (`clusterState`, `cluster_legacy.h:304-360`)

| model field | source field | cited |
|---|---|---|
| `cur_epoch` | `currentEpoch` | `cluster_legacy.h:306`; ratchet on receive `cluster_legacy.c:3084-3085`; bumps `cluster_legacy.c:1764,1832,4757`; persisted `cluster_legacy.c:697-699`; load floor `cluster_legacy.c:657-664` |
| `last_vote_epoch` | `lastVoteEpoch` | `cluster_legacy.h:351`; guard `cluster_legacy.c:4338`; set `cluster_legacy.c:4393`; persisted `cluster_legacy.c:697-699` |
| `slots_owner[S] → node\|NONE` (+ owner epoch via owner node's `cfg_epoch`) | `slots[CLUSTER_SLOTS]` pointers | `cluster_legacy.h:318`; `clusterAddSlot/clusterDelSlot` `cluster_legacy.c:5395-5425`; rebind `cluster_legacy.c:2512-2513` |
| `owner_not_claiming[S]` bit | `owner_not_claiming_slot` bitmap | `cluster_legacy.h:356-360`; set `cluster_legacy.c:2530`; consulted by `isSlotUnclaimed` `cluster_legacy.c:118-120`; masked out of UPDATE `cluster_legacy.c:4169-4172` |
| election state: `auth_epoch`, `auth_granters`, `auth_sent` | `failover_auth_epoch`, `failover_auth_count`, `failover_auth_sent` | `cluster_legacy.h:343-347`; start `cluster_legacy.c:4756-4768`; ACK count `cluster_legacy.c:3416-3429`; win `cluster_legacy.c:4770-4790` |
| `size` (masters with slots) | `size` | `cluster_legacy.h:308`; recomputed `cluster_legacy.c:5517-5533`; quorum `size/2+1` `cluster_legacy.c:1945,4595,5539` |

### 2.3 Wire messages (`clusterMsg`, `cluster_legacy.h:194-229`; layout asserts `:236-258`)

Model payload per type (only fields the claims read):

- **PING/PONG/MEET** (`CLUSTERMSG_TYPE_PING/PONG/MEET`, `cluster_legacy.h:84-86`): header `currentEpoch`, `configEpoch`, `sender`, `myslots` bitmap, `slaveof`, `flags` (`cluster_legacy.h:203-228`); gossip entries `clusterMsgDataGossip{nodename, ping_sent, pong_received, flags}` (`cluster_legacy.h:117-127`) — only the per-node PFAIL/FAIL bits matter to the claims. Built by `clusterBuildMessageHdr` (`cluster_legacy.c:3840-3906`: slots/epochs at `:3884-3900`) and `clusterSetGossipEntry` (`cluster_legacy.c:3908-3927`); sent by `clusterSendPing` (`cluster_legacy.c:3929-4079`).
- **FAIL** (`cluster_legacy.h:87`): `clusterMsgDataFail{nodename}` (`cluster_legacy.h:129-131`); sent by `clusterSendFail` (`cluster_legacy.c:4140-4153`).
- **UPDATE** (`cluster_legacy.h:92`): `clusterMsgDataUpdate{configEpoch, nodename, slots}` (`cluster_legacy.h:134-138`); sent by `clusterSendUpdate` (`cluster_legacy.c:4155-4176`, masking `owner_not_claiming_slot` at `:4169-4172`).
- **FAILOVER_AUTH_REQUEST / ACK** (`cluster_legacy.h:90-91`): header-only (`cluster_legacy.c:3021-3024`); sent by `clusterRequestFailoverAuth` (`cluster_legacy.c:4262-4273`) / `clusterSendFailoverAuth` (`cluster_legacy.c:4275-4284`).

PUBLISH/PUBLISHSHARD (`cluster_legacy.c:3406-3427`), MODULE (`:3575-3585`), MFSTART (`:3431-3453`), ping extensions (hostname/shard-id/secret, `cluster_legacy.c:2779-2850`) carry no epoch/quorum/slot state for these claims — modeled away (§9).

## 3. Interleaving points (acquire/release/conflict paths)

"Acquire/release" here = epoch-guarded state adoptions. Every path that mutates model state, with its guard:

1. **Any packet receive: epoch ratchet.** `clusterProcessPacket` adopts `currentEpoch = max(mine, hdr.currentEpoch)` (`cluster_legacy.c:3081-3085`) and adopts the sender's `configEpoch` only if strictly greater (`cluster_legacy.c:3086-3088`), with an election-reset side effect (`:3090-3106`).
2. **PONG receive: liveness bookkeeping.** Clears `ping_sent`, sets `pong_received`, clears PFAIL directly, or routes FAIL through `clearNodeFailureIfNeeded` (`cluster_legacy.c:3262-3282`; clearer `cluster_legacy.c:1975-2008`).
3. **Role flip on header conflict.** Slave→master via `clusterSetNodeAsMaster` (`cluster_legacy.c:2413-2427`); master→slave demotion arm (`cluster_legacy.c:3295-3365`) with a **stale-packet drop**: if the remembered `sender->configEpoch > senderConfigEpoch` the rest of the packet is ignored (`cluster_legacy.c:3303-3317`); otherwise `clusterMoveNodeSlots` hands the slots to the new master and stamps `master->configEpoch = senderConfigEpoch` (`cluster_legacy.c:3319-3321`).
4. **Slot rebind (the conflict path).** `clusterUpdateSlotsConfigWith` (`cluster_legacy.c:2441-2618`): per slot, rebind to the claimant iff `isSlotUnclaimed(j)` (`cluster_legacy.c:118-120`) **or** `slots[j]->configEpoch < senderConfigEpoch` (`cluster_legacy.c:2491-2492`); skipped while importing (`:2481`); `owner_not_claiming_slot` set when the current owner stops claiming (`:2519-2531`); demotes self/own-master to replica when the last slot is lost (`:2562-2604`).
5. **UPDATE repair.** When a peer claims a slot our config serves under a *greater* epoch, we send it an UPDATE (`cluster_legacy.c:3438-3463`); UPDATE receive drops stale (`n->configEpoch >= reportedConfigEpoch` → return, `cluster_legacy.c:3555`), else adopts epoch + slots via `clusterUpdateSlotsConfigWith` (`cluster_legacy.c:3557-3573`).
6. **Epoch collision resolution.** Two masters advertising equal configEpoch: the one with the lexicographically smaller node ID... rather the *receiver* bumps iff its ID is smaller than the sender's (`cluster_legacy.c:3466-3472` → `clusterHandleConfigEpochCollision` `cluster_legacy.c:1825-1846`, `currentEpoch++; myself->configEpoch = currentEpoch` at `:1832-1833`).
7. **Unilateral epoch bump.** `clusterBumpConfigEpochWithoutConsensus` (`cluster_legacy.c:1758-1781`): `currentEpoch++; configEpoch = currentEpoch` iff not already the max (`clusterGetMaxEpoch` `cluster_legacy.c:1714-1730`). Callers: SETSLOT NODE import-close (`cluster_legacy.c:6526-6536`), CLUSTER BUMPEPOCH (`:6549-6556`), CLUSTER FAILOVER TAKEOVER (`:6681-6684`), ASM takeover (`:6885-6895`).
8. **Failure detection.** Cron marks PFAIL on ping/data silence > `cluster_node_timeout` (`cluster_legacy.c:5176-5199`, single-master shortcut `:5191-5194`); gossip from a **master** sender adds/removes failure reports (`cluster_legacy.c:2239-2257`) and calls `markNodeAsFailingIfNeeded` (`cluster_legacy.c:1943-1973`: needs PFAIL locally, counts reports + self if master, threshold `size/2+1` at `:1945`, sets FAIL and broadcasts at `:1963-1969`). FAIL message arm sets FAIL unconditionally for known non-self nodes (`cluster_legacy.c:3391-3413`).
9. **Election.** Start: `currentEpoch++; failover_auth_epoch = currentEpoch` + broadcast (`cluster_legacy.c:4756-4768`). Grant: `clusterSendFailoverAuthIfNeeded` (`cluster_legacy.c:4297-4410`) — voter must be a master with slots (`:4314`), `requestCurrentEpoch >= currentEpoch` (`:4328`), not already voted this epoch (`:4338-4344`), candidate's master FAIL (or FORCEACK, `:4351-4361`), per-master vote-rate guard (`:4363-4371`), and the **slot-epoch guard** (`:4373-4385`). Grant records `lastVoteEpoch = currentEpoch` + `voted_time` (`:4393-4394`). ACK counting (`cluster_legacy.c:3416-3429`); win at quorum → `configEpoch = failover_auth_epoch`, claim master's slots (`cluster_legacy.c:4770-4790` → `clusterFailoverReplaceYourMaster` `:4549-4585`).
10. **Cron drivers.** Random 1/s ping (`cluster_legacy.c:5086-5101`), per-node ping interval `node_timeout/2` (`:5144-5154`), link reconnect on half-timeout silence (`:5128-5142`), handshake expiry (`:4997-5001`), report expiry inside count (`:1445-1469` via `:1495-1498`).
11. **Config persistence.** `clusterSaveConfig` writes `currentEpoch`/`lastVoteEpoch` vars + per-node configEpoch (`cluster_legacy.c:695-699`); load floors `currentEpoch` at the max seen (`cluster_legacy.c:657-664`, per-node `:589`). Crash/restart is out of v1 scope (§9) but this is the cite when it enters.

## 4. Epoch machinery (→ claims C1, C2)

Monotonicity is structural: every write to `currentEpoch` is either `max()`-ratchet (`cluster_legacy.c:3084-3085`, load floor `:660-661`) or `++` from its own value (`:1764,1832,4757`). Every write to a `configEpoch` field is guarded by strict `>` (adopt `:3087`, UPDATE `:3555`), equality to a just-bumped `currentEpoch` (`:1765,1833,4771-4777`), or the demotion-arm stamp (`:3321`) which is protected by the stale drop (`:3303-3304`). Persistence round-trips through nodes.conf (`:589,695-699`).

Uniqueness ("two nodes can't hold the same configEpoch for the same slot") rests on three legs: (a) elections get a *fresh* epoch because `currentEpoch` ratchets on every packet (`:3084`) and the winner stamps `failover_auth_epoch` (`:4771-4777`); (b) unilateral bumps take `maxEpoch+1` (`:1761-1765`); (c) residual collisions (concurrent bumps before propagation) are dissolved by `clusterHandleConfigEpochCollision` (`:1825-1846`) — the *smaller-ID* node moves forward, so equal-epoch dual mastery is transient by design, and slot rebind's strict-`>` guard (`:2492`) refuses to move a slot sideways between equal epochs. This is exactly the claim surface C2.

## 5. PFAIL → FAIL quorum path (→ claims C3)

Sequence: cron PFAIL (`:5184-5199`) → peers gossip the PFAIL flag (`clusterSendPing` always appends PFAIL nodes to gossip, `:4011-4027`) → receiving master adds a failure report (`:2241-2247` → `:1415-1443`) → `markNodeAsFailingIfNeeded` counts *fresh* reports (TTL `2*node_timeout`, `:1445-1469`) plus itself if master (`:1953-1954`) against `size/2+1` (`:1945`) → sets FAIL + `clusterSendFail` broadcast (`:1963-1969` → `:4140-4153`) → receivers set FAIL without re-checking (`:3399-3404`). Note FAIL-via-message is only as sound as the originator's quorum: the inductive claim must carry the certificate ("some node observed a master quorum").

Clearing: PFAIL clears on PONG (`:3267-3274`). FAIL clears via `clearNodeFailureIfNeeded` (`:1975-2008`): immediately for slaves and slotless masters (`:1983-1991`), for slot-owning masters only after `2*node_timeout` with the slots still unserved (`:1993-2007`). FAIL also clears implicitly when the node object is deleted (FORGET/blacklist, out of scope). "Flapping" safety = a slot-owning master cannot go FAIL→serving within the undo window while its slots remain claimed under an unstale epoch.

## 6. Slot ownership update paths (→ claims C5, C6)

All paths that move `server.cluster->slots[j]`:

| path | guard | cite |
|---|---|---|
| `clusterUpdateSlotsConfigWith` rebind | unclaimed **or** owner epoch `<` claimant epoch | `cluster_legacy.c:2486-2517` |
| demotion arm `clusterMoveNodeSlots` | stale drop above it; stamps sender's epoch | `cluster_legacy.c:3303-3321` |
| UPDATE receive | drop if `n->configEpoch >= reported` | `cluster_legacy.c:3542-3573` |
| election win claims master's slots | winner epoch = fresh `failover_auth_epoch` | `cluster_legacy.c:4770-4790`, `:4559-4566` |
| SETSLOT NODE (admin) | none on epoch (that's what import-close bump is for) | `cluster_legacy.c:6471-6543` |
| `clusterDelNode` (FORGET) frees slots | admin | `cluster_legacy.c:1592-1626` |
| `clusterClaimUnassignedSlots` at startup | unassigned + has keys + not importing | `cluster_legacy.c:5590-5617` |

The replay/resurrection claim (C5): an UPDATE or PING carrying slot s under epoch e cannot move s at a node whose current owner epoch is ≥ e — enforced per-path by `:2492` and `:3555`, and the stale demotion drop `:3303-3317` prevents a delayed packet from re-running an old master→slave transition. Torn-transition risk between owner bitmap and `owner_not_claiming_slot` is handled by clearing the bit on every add/del (`cluster_legacy.c:5401-5402,5417-5418`) and masking it out of UPDATEs (`:4169-4172`).

C6 (bookkeeping flips need an epoch bump): replica re-pointing happens only through `clusterSetMaster` (`cluster_legacy.c:5620-5680`), reached from the epoch-gated demote paths (`:2562-2604`, `:3333-3360`) and slave-migration/admin paths (out of scope); shard-id adoption follows the master (`updateShardId` `cluster_legacy.c:933-956`, gossip ext `:2843-2849`, slaveof fixup `:3376-3380`). The bus-model-relevant core: `slaveof`/shard flips that *serve slots differently* always ride on a strictly greater configEpoch.

## 7. Gossip liveness (→ claim C4)

Drivers: every node with a link and no outstanding ping is re-pinged within `node_timeout/2` (`cluster_legacy.c:5144-5154`); a random node is pinged every second (`:5086-5101`); a half-timeout of total silence drops and reconnects the link (`:5128-5142`), and reconnect sets `ping_sent` so detection can't stall (`:5009-5012`). On the receive side any packet counts as liveness (`data_received`, `:3074`), PONG zeroes the outstanding ping (`:3262-3264`), and pong times piggyback via gossip (`:2259-2279`). Under lossy-link fairness (a PING eventually gets through), every reachable node either refreshes `pong_received` or crosses `node_timeout` silence → PFAIL (`:5184-5199`) → quorum → FAIL (`:1943-1973`) — there is **no automatic node removal**; removal is admin FORGET (`:6561+`) + blacklist (`:1875-1941`), so the liveness claim ends at FAIL, not removal.

## 8. Candidate claims (sized exhaust-feasible)

Params for all: NODES=3 smoke (2 masters M0,M1 + 1 replica R of M0) → 4–5 for growth; SLOTS=1..2; EPOCH_CAP=2 smoke / 3 mid (config epochs as bounded u16 in the model block); mailbox `unordered, lossy, duplicating`.

| # | claim | form | key cites | smoke sizing (N=3,S=1,E=2) |
|---|---|---|---|---|
| C1 | **EpochMono**: `currentEpoch`, `lastVoteEpoch`, and every `configEpoch` view never regress at any node | per-transition assert | `:3084-3106,1764-1765,1832-1833,4338,4393,4757,4771-4777` | tiny; folds into every exhaust |
| C2 | **SlotEpochOrder**: at each node, per-slot owner epoch never decreases; ownership moves only to strictly greater epoch | invariant on slots_owner/slot_epoch | `:2491-2492,2519-2531,3303-3321,3555,4559-4566` | ~100k states N=3/S=1/E=2 |
| C3 | **FailQuorum**: a node flags FAIL only after ≥ `size/2+1` masters (incl. self) hold fresh reports, or a FAIL msg chains to such an observation; FAIL of a slot-owning master is not cleared inside the undo window | invariant + report-count relation | `:1943-1973,2239-2257,3391-3413,1445-1469,1975-2008` | same envelope; reports as 0..quorum counts |
| C4 | **GossipLiveness**: under fair lossy links, `ping_outstanding(n,m)` leads to (PONG → PFAIL clear) or (PFAIL → FAIL) | `leads_to` + fairness | `:5086-5154,5176-5199,3262-3282,2259-2279` | liveness tier; check with `danger check` leads_to |
| C5 | **NoUpdateResurrect**: processing UPDATE/PING never rebinds a slot to an epoch ≤ current owner epoch (no stale replay; no torn owner/claiming state) | invariant; subsumes brief's "UPDATE can't resurrect" | `:2491-2492,3303-3317,3542-3573,4155-4176` | folds into C2's exhaust |
| C6 | **EpochGatedReconfig**: `slaveof`/shard flips and master↔slave role flips that change slot service occur only with a strictly greater configEpoch behind them | invariant relating role/epoch transitions | `:2413-2427,2562-2604,3295-3365,5620-5680,933-956` | needs R + 2 masters; N=4 (3M+1R) for quorum+election interplay |
| C7 (top) | **NoDualClaim**: never do two distinct nodes serve the same slot under the same configEpoch in any node's view (equal-epoch ⇒ same owner) | global invariant | `:2492,1825-1846,4370-4385,4770-4790` | the claim the ladder builds to; prove tier for arbitrary epoch length |

Exhaust vs prove: C1–C3, C5, C6 exhaust at smoke (target ≤400k states, `bash port/run-model.sh cluster_bus -- --max-states 400000`); C7 exhausts at smoke but its *real* content is arbitrary epoch chains → prove tier (`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_cluster_bus.dg`) with the lemma ladder of the design doc.

## 9. What is modeled away (each omission named)

1. **Slot migration state machines** — `migrating_slots_to`/`importing_slots_from` transitions, MIGRATE command, ASM (`cluster_asm.c`), SETSLOT MIGRATING/IMPORTING (`cluster_legacy.c:6434-6470`). The bus model keeps only the *guard* `importing_slots_from[j] != NULL` blocks rebind (`:2481`) as a fixed per-slot environment bit. Owned by the failover/migration brief.
2. **Election data-freshness & timing** — `data_age`/validity factor (`:4616-4646`), slave rank delays (`:4412-4492,4654-4685`), retry backoff (`:4603-4652`). Timing-only; the model's nondeterministic scheduler subsumes delays. Election *epoch/vote mechanics* stay in scope.
3. **Manual failover offset handshake** — MFSTART/PAUSED/`mf_master_offset` (`:3431-3453,4932-4982`). FORCEACK is kept as a vote-guard boolean only.
4. **Replica migration** — `clusterHandleSlaveMigration` (`:4809-4930`); load-balancing, not epoch safety.
5. **Membership churn** — MEET/handshake (`:3109-3166,2034-2089`), FORGET + blacklist (`:1875-1941,6561+`), `clusterDelNode` slot freeing (`:1592-1626`), FORGOTTEN_NODE ext (`:2796-2812`). Fixed node population.
6. **Address/identity management** — `nodeUpdateAddressIfNeeded` (`:2359-2411`), gossip address updates (`:2281-2300`), hostname/human-nodename/shard-id-string extensions (`:2779-2850`; shard-id *consistency claim* is C6, the strings themselves are out), internal-secret merge (`:2820-2823`).
7. **Pub/Sub & module bus messages** — PUBLISH/PUBLISHSHARD (`:3406-3427`), MODULE (`:3575-3585,4178-4225`).
8. **Client redirection & data plane** — `getNodeByQuery`, `clusterRedirectClient`, dirty-slot key deletion (`:2441-2462,2601-2604`), `clusterUpdateState` OK/FAIL serving gates (`:5475-5576`; the `size` recompute at `:5517-5533` is kept as quorum input). `clusterCanAccessKeysInSlot` (`cluster.c:2171-2192`) consumes, never mutates.
9. **Wire parsing & sanity checks** — length/extension validation (`:2893-3070`), endianness, `clusterLink` buffers and I/O handlers (`:3614-3795`). The mailbox delivers well-formed messages only; message *content* faults are covered by loss/duplication/reorder.
10. **Crash/restart** — nodes.conf save/load (`:313-766`) is cited for durability of epochs (`:589,657-664,695-699`) but no crash transition in v1; adding one is a named variant (persisted set = currentEpoch, lastVoteEpoch, per-node configEpoch, slots, slaveof).
11. **CLUSTER RESET / SET-CONFIG-Epoch admin** — epoch resets (`:1137-1140`, `:6700+`) break C1 by fiat; excluded from the environment.
12. **`voted_time` rate guard as wall-clock** — modeled as a per-(voter,master) boolean cooldown with nondeterministic expiry, not milliseconds (`:4363-4371,4394`).
13. **Pong-time gossip adoption** (`:2259-2279`) — an optimization for PFAIL avoidance; the model's direct ping/pong paths subsume it. Kept out to shrink ping state.

## 10. Sizing estimate

Per-node field domains (smoke N=3: masters M0,M1 + replica R; S=1; EPOCH_CAP=2 → epoch domain 3):

| field group | domain/node |
|---|---|
| cur_epoch, cfg_epoch, last_vote_epoch | 3³ = 27 |
| role + slaveof | ≤ 2 × 3 = 6 |
| slots_owner[1] + owner epoch + not-claiming bit | 4 × 3 × 2 = 24 |
| pfail/fail view over 2 peers | 4² = 16 |
| report counts over 2 peers (0..quorum=2) | 3² = 9 |
| ping_outstanding/pong over 2 peers | 4² = 16 |
| election state (auth_epoch, granters bitmap over 2 masters, sent) | 3 × 4 × 2 = 24 |
| **raw per-node product** | ≈ 27×6×24×16×9×16×24 ≈ **2.1×10⁸** |

Raw 3-node product ≈ 10²⁵ — but these fields are tightly correlated by construction (epochs ratchet together, reports ⊆ pfail views, owner epoch = owner's cfg_epoch), and every claim in §8 is itself a pruning invariant. The cookbook rule (>2²¹ raw ⇒ prove tier, `docs/PORT-COOKBOOK.md` §2) says: **schedule the smoke exhaust only after the ladder lemmas are declared**, expecting the reachable set at N=3/S=1/E=2 to land in the 10⁵–10⁶ range with epoch-monotonicity pruning (messages add the dominant factor: 5 types × ≤8 payload combos × 6 directed mailboxes — keep mailboxes shallow, lossy+unordered+duplicating absorbs depth). Growth projection: N=4 (3M+1R)/S=2/E=3 for C6/C7 interplay; beyond that, or any unbounded-epoch statement of C7, straight to `danger prove` (`DANGER_PROVE_WORK=1000000000`).

## 11. Spot citations verified against tree

| seed cite | tree verify | status |
|---|---|---|
| `cluster_legacy.c:3081-3106` epoch ratchet/adopt | verified | ✅ |
| `cluster_legacy.c:2441-2618` clusterUpdateSlotsConfigWith | verified | ✅ |
| `cluster_legacy.c:1943-1973` markNodeAsFailingIfNeeded | verified | ✅ |
| `cluster_legacy.c:4297-4410` clusterSendFailoverAuthIfNeeded | verified | ✅ |
| `cluster_legacy.c:4756-4790` election start/win | verified | ✅ |
| `cluster_legacy.c:1758-1781` bump-without-consensus | verified | ✅ |
| `cluster_legacy.c:1825-1846` collision resolution | verified | ✅ |
| `cluster_legacy.c:3391-3413` FAIL message arm | verified | ✅ |
| `cluster_legacy.c:3542-3573` UPDATE arm | verified | ✅ |
| `cluster_legacy.c:3295-3365` demotion arm + stale drop | verified | ✅ |
| `cluster_legacy.c:5044-5253` clusterCron ping/PFAIL | verified | ✅ |
| `cluster_legacy.c:3262-3282` PONG liveness bookkeeping | verified | ✅ |
| `cluster_legacy.c:1975-2008` clearNodeFailureIfNeeded | verified | ✅ |
| `cluster_legacy.h:264-360` clusterNode/clusterState | verified | ✅ |
| `cluster_legacy.h:117-229` wire structs | verified | ✅ |
| `cluster_legacy.c:695-699,657-664` epoch persistence | verified | ✅ |

## 12. Remaining work (hand-off to design/author chains)

- Design doc `docs/design/cluster_bus.md` (params, procs, transitions, ladder, variants) — companion file.
- Author `danger/redis_cluster_bus.dg` smoke-first (N=3,S=1,E=2), `danger fast` for syntax turns, then `port/run-model.sh cluster_bus -- --max-states 400000`.
- Prove tier for C7/epoch chains; per-claim iteration with `--only CLAIM`.
- Named engine hand-offs expected: mailbox depth bounding under `lossy,duplicating`; liveness (`leads_to`) fairness assumptions for C4.

RECON-COMPLETE
