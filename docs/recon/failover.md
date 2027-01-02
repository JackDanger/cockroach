# Recon — Redis Cluster failover: replica election + manual failover + slot fences

**status:** recon-complete · **target:** failover (wave-1) · **model:** `danger/redis_failover.dg`
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git log -1` in the checkout = "Add tls-groups-mode to require hybrid post-quantum key exchange (#16532)")
**scope:** `src/cluster_legacy.c` (election: `clusterHandleSlaveFailover`, `clusterSendFailoverAuthIfNeeded`, AUTH_REQUEST/ACK dispatch in `clusterProcessPacket`; manual failover: `clusterHandleManualFailover`, `manualFailoverCheckTimeout`, MFSTART handler, `CLUSTER FAILOVER` command; slot fences: `clusterUpdateSlotsConfigWith`, `CLUSTER SETSLOT`; epochs: `clusterBumpConfigEpochWithoutConsensus`, `clusterHandleConfigEpochCollision`) + `src/cluster_legacy.h` (`clusterMsg`, `clusterState`, `_clusterNode` — the brief said `src/cluster.h`; the state actually lives in `cluster_legacy.h`, noted) + `src/networking.c` (pause machinery `pauseActions`/`unpauseActions`/`updatePausedActions`) + `src/server.c` (pause expiry in `serverCron`).

## Summary bullets

- Redis Cluster failover is majority-vote per election epoch: a replica whose master is FAIL bumps `currentEpoch`, broadcasts FAILOVER_AUTH_REQUEST, and is promoted when `failover_auth_count >= size/2+1` (`cluster_legacy.c:4746-4773`). Each voting master votes **at most once per epoch** (`lastVoteEpoch` guard, `cluster_legacy.c:4325-4331`, set at `4392`), and only if the candidate's claimed slots are not owned by a higher-`configEpoch` master (`4371-4389`). Winner's `configEpoch` is set to the election epoch (`4766-4773`).
- Manual failover (CLUSTER FAILOVER) is a two-party handshake on top of the same election: replica sends MFSTART; master pauses client writes (`pauseActions(PAUSE_DURING_FAILOVER, now + CLUSTER_MF_TIMEOUT*CLUSTER_MF_PAUSE_MULT, …)`, `cluster_legacy.c:3560-3562`) and flags its packets PAUSED (`3898-3899`); the replica arms `mf_can_start` only when its replication offset equals the master's post-pause offset (`4964-4970`); every mf state has a timeout exit (`manualFailoverCheckTimeout`, `4945-4950`).
- Slot-ownership changes from the bus are fenced two ways: an `importing_slots_from[j]` slot is **never** rebound by bus messages (`2485`), and a claimed slot is rebound only if the claimant's `senderConfigEpoch` strictly exceeds the current owner's (`2491-2492`). `CLUSTER SETSLOT … STABLE/NODE` is the only close of the importing fence (`6467-6470`, `6543-6547`).
- ACK counting is *not* deduplicated at the receiver (`3541-3547` increments unconditionally for eligible senders); the once-per-epoch guarantee is entirely voter-side via `lastVoteEpoch` (`4325-4331`, `4392`). This is the model-able crux of ElectionSafe.
- Model surface: 2 masters + 2 replicas + 1 slot (smoke, ~100k states per brief), epochs capped at 2-3, replication offsets ∈ {0,1}, bus letters lossy + unordered. ElectionSafe/WinnerEpoch/ImportFence sized exhaust-feasible at smoke; MF pause-boundedness and 3-master variants are prove-tier candidates.

## 1. Structures (model state and its C correspondents)

Per-node view (`struct _clusterNode`, `cluster_legacy.h:296-330`; global `struct clusterState`, `cluster_legacy.h:332-390`):

| model field | source | cited |
|---|---|---|
| `role ∈ {master, replica}` + `slaveof` | `n->flags & CLUSTER_NODE_MASTER/SLAVE`, `n->slaveof` | `cluster_legacy.h:300`, `cluster_legacy.h:307-311`; flip on promotion `cluster_legacy.c:4556` (`clusterSetNodeAsMaster`) |
| `failed` (per remote node, local view) | `n->flags & CLUSTER_NODE_FAIL`, `n->fail_time` | `cluster_legacy.h:318-319`; set by FAIL message `cluster_legacy.c:3485-3505`; tested `nodeFailed(master)` `4337` |
| `currentEpoch` (per node) | `clusterState.currentEpoch` | `cluster_legacy.h:334`; bumped on election start `4748`, on bump-without-consensus `1764`, on collision `1832`; adopt larger from packets `3082-3084` |
| `configEpoch` (per node, per peer-view) | `clusterNode.configEpoch` | `cluster_legacy.h:300`; adopted if greater `3086-3089`; winner sets `4766-4773`; slot-update guard `2491-2492` |
| `slots[j] owner` (local view) | `clusterState.slots[CLUSTER_SLOTS]` | `cluster_legacy.h:339`; `clusterDelSlot`/`clusterAddSlot` `5410-5420`/`5395-5407` |
| `migrating_slots_to[j]`, `importing_slots_from[j]` | `clusterState.migrating_slots_to`, `importing_slots_from` | `cluster_legacy.h:337-338`; set by SETSLOT `6448`, `6465`; cleared `6468-6470`, `6543-6547`; bus fence `2485` |
| `failover_auth_time/count/sent/epoch` | `clusterState.failover_auth_*` | `cluster_legacy.h:349-354`; init/retry `4665-4681`; request `4747-4754`; count `3544`; win test `4761` |
| `lastVoteEpoch` (voter side) | `clusterState.lastVoteEpoch` | `cluster_legacy.h:363`; once-per-epoch guard `4325-4331`; set `4392` |
| `mf_end`, `mf_slave`, `mf_master_offset`, `mf_can_start` | `clusterState.mf_*` | `cluster_legacy.h:357-365`; set by CLUSTER FAILOVER `6673-6693`, MFSTART handler `3557-3562`, offset learn `3116-3127`, arm `4964-4970`; cleared `resetManualFailover` `4932-4942` |
| `repl_offset` (master write offset / replica processed offset) | `hdr->offset`, `replicationGetSlaveOffset()` | header fill `3891-3894`; compare `4964`; learn `3112-3113` |
| `paused` (write pause end-time per purpose) | `server.client_pause_per_purpose[PAUSE_DURING_FAILOVER]` | `networking.c:5838-5851` (`pauseActions`: end = max(end, new)), expiry by time `networking.c:5769-5787` (`updatePausedActions`), unpause `networking.c:5867-5871` |
| `owner_not_claiming_slot[j]` | `clusterState.owner_not_claiming_slot` | `cluster_legacy.h:383-389`; set `2519-2527`, cleared in add/del `5398-5400`/`5414-5417` — hygiene only, see §7 |

Message wire format (`clusterMsg`, `cluster_legacy.h:224-260`): header carries `currentEpoch` (offset 16), `configEpoch` (offset 24), `offset` (32), `sender` (40), `myslots` (80), `slaveof` (2128), `mflags` (2253: `FLAG0_PAUSED` = bit0, `FLAG0_FORCEACK` = bit1 — `cluster_legacy.h:288-293`). These header fields are the entire payload of FAILOVER_AUTH_REQUEST / FAILOVER_AUTH_ACK / MFSTART (`3023-3027`: `explen = sizeof(clusterMsg)-sizeof(union clusterMsgData)`).

## 2. Interaction surface (the interleaving points)

Every node is single-threaded; all state below is crossed only at these points. External drivers the model must reproduce:

1. **Packet receive** — `clusterProcessPacket` (huge switch; entry validation `3023-3047`, sender resolution + epoch adoption `3070-3113`, dispatch `3533-3570`). One packet = one atomic step in the model (redis's event loop guarantees no preemption inside it).
2. **clusterCron tick** — `clusterCron` tail: `manualFailoverCheckTimeout()` `5230`; if replica: `clusterHandleManualFailover()` `5233` then `clusterHandleSlaveFailover()` `5235`; replica migration `5241-5243`; `clusterUpdateState()` `5247`. Each call is a separate interleaving point.
3. **clusterBeforeSleep** — deferred TODO bits executed between event-loop iterations: `CLUSTER_TODO_HANDLE_MANUALFAILOVER` → `clusterHandleManualFailover` + `clusterHandleSlaveFailover` (`5262-5268`), `CLUSTER_TODO_HANDLE_FAILOVER` → `clusterHandleSlaveFailover` (`5270-5273`), `CLUSTER_TODO_UPDATE_STATE` → `clusterUpdateState` (`5277-5278`). Set via `clusterDoBeforeSleep` (`5290-5292`); set-at-receive bits: `3108` (election reset), `3123` (mf offset learn), `3546` (ACK quorum), `3557` MFSTART path, `4681` (mf election schedule).
4. **Client command** — `CLUSTER FAILOVER [FORCE|TAKEOVER]` (`6641-6695`) and `CLUSTER SETSLOT …` (`6398-6549`) arrive on the client port, atomic in the loop. These are the *admin* interleavings that race the bus protocol.
5. **Bus transport** — send blocks are queued per-link and written by `clusterWriteHandler` (`3604+`); links drop (`freeClusterLink`), delivery is TCP-ordered per link but the model must treat letters as **lossy + unordered** (brief: "Bus letters lossy+unordered") because per-link reconnects reorder logical delivery and any packet can be lost.
6. **serverCron pause expiry** — `updatePausedActions()` recomputes the aggregate pause from wall-clock every cron (`server.c:1818` callsite, `networking.c:5769-5787`): pause lift is a *time* event, not a message — the model needs an abstract "timeout fires" transition.

Timers/delays (rank delay, auth_timeout/retry, MF timeout) are all wall-clock; in the model each is a nondeterministic "delay elapsed" choice, ordered only where the code orders them (§3, §4).

## 3. Replica election path (→ claims ElectionSafe, WinnerEpoch, AuthCountIntegrity)

Requester side (`clusterHandleSlaveFailover`, `4593-4778`):

- Preconditions: caller is a replica, master FAIL (or manual failover armed), master serves slots (`4622-4632`).
- Data-freshness gate skipped for manual failover (`4646-4657`) — liveness guard, modeled away (§7).
- Election (re)schedule after `auth_retry_time`: reset `failover_auth_count/sent`, set rank-biased `failover_auth_time` (`4665-4684`); rank *re-adjustment* while waiting (`4687-4713`) — timing only, modeled away.
- Election start: `currentEpoch++; failover_auth_epoch = currentEpoch;` (`4747-4750`), broadcast AUTH_REQUEST with FORCEACK bit iff `mf_end` (`4267-4268`), `failover_auth_sent = 1` (`4753`).
- ACK receive: counted iff sender is master, `sender->numslots > 0`, and `senderCurrentEpoch >= failover_auth_epoch` (`3541-3547`). **No per-sender dedup here.**
- Win: `failover_auth_count >= size/2+1` (`4594`, `4761`) → `myself->configEpoch = failover_auth_epoch` if smaller (`4766-4773`) → `clusterFailoverReplaceYourMaster()` (`4776`):
  - promote self to master, unset replication (`4554-4557`);
  - claim every slot of the old master: `clusterDelSlot(j); clusterAddSlot(myself,j)` (`4560-4564`);
  - `resetManualFailover()` (`4576`→`4932-4942`).

Voter side (`clusterSendFailoverAuthIfNeeded`, `4297-4402`; dispatched at `3533-3535`):

- Must be a master serving ≥1 slot (`4311`).
- `requestCurrentEpoch < currentEpoch` → deny (`4315-4323`). Note receive-side epoch adoption (`3082-3084`) makes `>` impossible.
- **`lastVoteEpoch == currentEpoch` → deny (`4325-4331`) — the once-per-epoch vote.** Set only at grant (`4392`).
- Candidate must be a replica of a *failed* master, unless FORCEACK (`4335-4361`).
- 2×node-timeout since last vote *about that master* (`4363-4377`) — rate limit, modeled away (§7).
- Slot-epoch guard: for every slot the candidate claims (its master's slots, via `hdr->myslots`), deny if our `slots[j]` owner has `configEpoch > requestConfigEpoch` (`4371-4389`). This is what keeps a stale replica from being elected over a fresher config.
- Grant: `lastVoteEpoch = currentEpoch; voted_time = now;` (`4392-4393`), send AUTH_ACK (`4395`, `4275-4283`).

**Claim ElectionSafe (candidate):** at most one replica is promoted per election epoch. Load path: once-per-epoch vote (`4325`, `4392`) ⇒ each master contributes ≤1 ACK per epoch; eligible ACKs only (`3541-3542`); quorum = `size/2+1` (`4594`, `4761`) intersects in ≥1 voter ⇒ two winners in one epoch impossible. *Sub-claim worth isolating:* ACK counted once per (voter, epoch) — guaranteed only voter-side; a duplicated AUTH_ACK letter (lossy+**duplicating** bus) must not inflate `failover_auth_count`. This is a real model-able interleaving: receiver does not dedup (`3541-3547`), so safety rests on the voter sending at most one ACK per epoch (`4392` gate at `4325`) — the model's duplicating mailbox can *deliver* the same letter twice and inflate the count. Whether that breaks ElectionSafe is exactly the kind of question the model answers (a duplicate ACK from a *single* voter can reach quorum only if quorum ≤ count of distinct... — see design §5).

**Claim WinnerEpoch (candidate):** a promoted replica's `configEpoch` strictly exceeds the losing master's `configEpoch`. Load path: winner's `configEpoch = failover_auth_epoch` (`4769`); `failover_auth_epoch` is a fresh `currentEpoch++` (`4748-4749`); every node's `currentEpoch` ≥ any `configEpoch` it has seen advertised (`3082-3089`) and the slot-epoch guard (`4371-4389`) plus a majority of voters means the quorum saw the old master's `configEpoch ≤ requestCurrentEpoch-1`. Chain is quorum + epoch monotonicity, not local.

**Election-reset interleaving:** if a master advertises `configEpoch >= failover_auth_epoch` while our election is in flight, we reset `failover_auth_time = 0` and retry (`3095-3108`) — explicitly skipped during manual failover (`mf_end != 0`, `3098`) because votes may already be in flight. Model must include: a late PONG from the just-promoted winner arrives at a *still-campaigning second replica*.

## 4. Manual failover path (→ claims MFBoundedPause, MFOffsetGate)

Driver (`CLUSTER FAILOVER`, `6641-6695`): replica-only, master known, master not FAIL unless FORCE (`6656-6669`); `resetManualFailover()` then `mf_end = now + CLUSTER_MF_TIMEOUT (5000ms)` (`6671-6675`); plain → `clusterSendMFStart(master)` (`6693`, `4286-4294`); FORCE → `mf_can_start = 1` directly (`6688-6691`); TAKEOVER → bump epoch without consensus + immediate `clusterFailoverReplaceYourMaster()` (`6680-6686`) — **variant only**, it deliberately violates last-failover-wins (documented `1741-1756`).

Master side (MFSTART handler, `3549-3570`): only from own replica (`3551-3552`); `resetManualFailover()` (`3557`); `mf_end = now + CLUSTER_MF_TIMEOUT`, `mf_slave = sender` (`3558-3559`); **`pauseActions(PAUSE_DURING_FAILOVER, now + CLUSTER_MF_TIMEOUT*CLUSTER_MF_PAUSE_MULT, PAUSE_ACTIONS_CLIENT_WRITE_SET)` (`3560-3562`)** — writes paused ≤ 10s (`cluster_legacy.h:24-25`); then every outgoing packet carries `FLAG0_PAUSED` while `mf_end` (`3898-3899`), and cron re-pings `mf_slave` continuously (`5179-5186`).

Replica side:
- Learns master's paused offset only from a PAUSED-flagged packet from its master (`3116-3127`): `mf_master_offset = sender->repl_offset`, arms `CLUSTER_TODO_HANDLE_MANUALFAILOVER`.
- `clusterHandleManualFailover` (`4954-4974`): if `mf_master_offset == replicationGetSlaveOffset()` → `mf_can_start = 1` (`4964-4970`) → election via `clusterHandleSlaveFailover` with FORCEACK (`4267-4268`) so masters vote despite the master being up (`4335-4337`).
- Timeout arm: `manualFailoverCheckTimeout` (`4945-4950`, from `clusterCron` `5230`): `mf_end < now` → `resetManualFailover()`.
- `resetManualFailover` (`4932-4942`): master-side ⇒ `unpauseActions(PAUSE_DURING_FAILOVER)` (`4936`); clears all four mf fields. Also called on promotion (`4562`).

**Claim MFBoundedPause (candidate):** every master-side write-pause entered via MFSTART is lifted within a bounded number of abstract steps: either by `resetManualFailover` (timeout `4945-4950`, or success `4576`) or by wall-clock expiry inside `updatePausedActions` (`networking.c:5769-5787`, end-time driven, `server.c:1818`). No exit path depends on receiving another message — the model claim is: **paused ⟹ eventually unpaused under fair cron/time ticks, with no message requirement**. Sized exhaust-feasible (1M+1R+2nd master to vote).

**Claim MFOffsetGate (candidate):** `mf_can_start` set ⟹ replica's processed offset ≥ the offset the master had *after* pausing writes. Load path: master pauses *before* any PAUSED packet is emitted (`3560-3562` then `3898-3899`); replica only accepts the offset from PAUSED packets (`3116-3120`) and only starts when its own offset matches (`4964`). Interleaving the model must explore: old non-PAUSED packet delayed past MFSTART; two sequential MFSTARTs (second `resetManualFailover` at `3557` re-arms); master processing a write between pause-lift and replica promotion (impossible while paused; possible after timeout — the race the election's FORCEACK then inherits).

## 5. Slot fences: SETSLOT + bus updates (→ claims ImportFence, EpochNoRegress, SingleOwner)

`clusterUpdateSlotsConfigWith` (`2441-2609`) — called from PING/PONG processing when a master's claimed slots bitmap differs from our view (`3427-3428`) and from UPDATE messages (`3589-3591`):

- Slot already bound to sender → keep, clear `owner_not_claiming_slot` (`2477-2480`).
- **`importing_slots_from[j]` set → `continue` (`2485`): the importing fence. Nothing on the bus rebinds it.** Only `CLUSTER SETSLOT j NODE|STABLE` (local admin) closes it (`6467-6470`, `6543-6547`).
- Rebind iff slot unclaimed or `slots[j]->configEpoch < senderConfigEpoch` (`2491-2492`) — **the last-epoch guard**: a slot's owner-epoch never regresses via bus update. Rebind = `clusterDelSlot`+`clusterAddSlot` in one step (`2514-2515`).
- If all of curmaster's slots moved to sender → reconfigure self as replica of sender (`2565-2576`); sub-replica safeguard — reattach to grandmaster (`2577-2596`).
- Reverse direction: sender *stops* claiming a slot we think it owns → set `owner_not_claiming_slot[j]` (`2521-2529`), keep binding (comment `2517-2525`: avoids FAIL flip and client errors).
- Stale-sender cure: if sender claims a slot whose known owner has a greater `configEpoch`, send that sender an UPDATE with the newer config (`3448-3472`) — healing/liveness, modeled away but its *absence* is safe because of the `2491-2492` guard.

`CLUSTER SETSLOT` (`6398-6549`): `MIGRATING id` (owner-only, target master; `6435-6448`), `IMPORTING id` (not-owner, target master; `6450-6465`), `STABLE` (clears both, `6467-6470`), `NODE id` (`6472-6547`): refuses if I hold keys and am giving it away (`6481-6488`); clears `migrating_slots_to` when keyless (`6490-6492`); `clusterDelSlot`+`clusterAddSlot` (`6495-6496`); demote-to-replica if I gave away my last slot (`6498-6512`); self-assignment closes importing and bumps `configEpoch` without consensus (`6524-6547`, `1758-1777`).

**Claim ImportFence (candidate):** while `importing_slots_from[j] ≠ ⊥`, `slots[j]` is never rebound by any bus-driven path. The only writers to `slots[j]` are `2441-2609` (fenced at `2485`), SETSLOT NODE (`6495-6496`, admin), failover claim (`4560-4564`, local promotion) and `clusterClaimUnassignedSlots` (`5600+`, unclaimed-only). Sized tiny: 2 masters, 1 slot, one UPDATE/AUTH race.

**Claim EpochNoRegress (candidate):** in any node's view, a slot's owning `configEpoch` never decreases: bus rebind requires strict increase (`2491-2492`); peer `configEpoch` adoption is max-only (`3086-3089`); `CLUSTER ANNOUNCE`-style UPDATE messages with `n->configEpoch >= reportedConfigEpoch` are dropped (`3581`). (Brief's "CLUSTER ANNOUNCE cannot regress epoch of a slot" = this guard; the wire name is the UPDATE message + PING/PONG `myslots` path.)

**Claim SingleOwner (candidate, local):** `slots[j]` has exactly ≤1 owner in any node's local view, and every rebind is del-then-add in one atomic handler step (`2514-2515`, `6495-6496`, `4560-4564`; `clusterAddSlot` refuses an occupied slot `5396`). Cross-node "no two masters both serve j with the same epoch" is the collision-resolution property (`1825-1848`) — prove-tier variant.

**Replica migration** (`clusterHandleSlaveMigration`, `4809-4895`): migrate only to a master that is orphaned (no working replicas, `MIGRATE_TO` flag, `numslots > 0`), only if my master keeps ≥ `migration_barrier` working replicas (`4823-4827`), only the smallest-id candidate (`4841-4860`), only after `CLUSTER_SLAVE_MIGRATION_DELAY` (`4885`), executed by `clusterSetMaster(target)` (`4890`). Gated by `orphaned_masters && max_slaves >= 2` at the cron callsite (`5241-5243`). **Claim MigrationSafety (candidate):** a replica never migrates to a master with zero slots / a replica never leaves its master below the barrier — plus the failover-adjacent race: migration target orphaned_time vs. the target's own slots being claimed by a failover winner (`4766-4776`) — "no master ever ends with zero serving masters if a migrating path exists" resolves to: migration only *strengthens* slot-serving masters; it never moves slots itself.

## 6. Epoch machinery (shared premise for all claims)

- `currentEpoch` adopt-max from every packet header (`3082-3084`); self-bump on election (`4748`), bump-without-consensus (`1764`), collision resolution (`1832`).
- `configEpoch` peer-adoption is max-only (`3086-3089`).
- Collision resolution (`clusterHandleConfigEpochCollision`, `1825-1848`; triggered `3477-3479`): lexicographically *smaller* node id bumps to `++currentEpoch`. Termination argument: greatest-id node never moves.
- `clusterBumpConfigEpochWithoutConsensus` (`1758-1777`): only when `myself->configEpoch != maxEpoch` — refuses when already maximal.

## 7. What is modeled away (each omission named)

1. **Wall-clock delays**: election rank delays (`4671-4680`), rank re-adjustment (`4687-4713`), `auth_timeout/auth_retry_time` (`4606-4610`, `4665`, `4741`), data-age/validity-factor gate (`4646-4657`), re-vote rate limit (`4363-4377`), migration delay (`4885`), rejoin/writable delays (`5475-5491`, `5551-5561`). All are liveness/timing heuristics; the model replaces each with a nondeterministic "timer fired" edge and checks safety only. MF *pause bound* is kept as a fair-tick liveness claim (§4), not as a ms value.
2. **FAIL/PFAIL detection** (gossip `clusterProcessGossipSection`, fail reports, `3485-3505`): folded into a nondeterministic driver that sets/clears `failed` on the old master in each node's view.
3. **The replication stream**: no psync/backlog; `repl_offset` is a bounded counter (domain {0,1}) advanced by a `master_write` step (when unpaused) and a `replica_catchup` step.
4. **16384 slots → 1 slot** (2 in the fence variant). `hdr->myslots` becomes one bit.
5. **Node names → small indices**; id-ordering used only in collision resolution and migration candidacy.
6. **ASM (atomic slot migration, `cluster_asm*`)**: SETSLOT refuses slots under ASM (`6417-6431`); MFSTART cancels ASM tasks (`3553-3554`); the ASM task machine itself is a separate subsystem (its own wave).
7. **TAKEOVER path** (`6680-6686`) and `clusterBumpConfigEpochWithoutConsensus` (`1758-1777`): by-design consensus violation (documented `1741-1756`); variant-only, expected to falsify WinnerEpoch.
8. **`owner_not_claiming_slot`** (`2521-2529`, `cluster_legacy.h:383-389`): propagation hygiene; does not gate any rebind (rebinds are fenced by `2485`/`2491` alone), so omitted.
9. **Stale-sender UPDATE cure** (`3448-3472`) and UPDATE-message handling beyond the epoch drop (`3581-3591`): healing path; safety is carried by the `2491-2492` guard.
10. **Config persistence / crash-restart** (`CLUSTER_TODO_SAVE_CONFIG/FSYNC`, `nodes.conf`): wave-1 models a non-crashing cluster; crash-recovery of `currentEpoch/lastVoteEpoch` is a named follow-up (it is exactly where once-per-epoch votes could break).
11. **Cluster bus handshake/MEET, node add/forget/blacklist** (`1595-1602`, `6524-6530` area, FORGET `6556-6580`): static membership, N=4.
12. **Pub/Sub, module messages, key tracking** (`3516-3531`, `3593-3602`): no shared state with failover.
13. **Single-threaded event-loop glue, parsers, I/O** (`clusterWriteHandler` `3604+`, link management): no model-able interleaved state per the porting rule; the bus is reduced to per-pair lossy+unordered(+duplicating) mailboxes.
14. **`CLUSTER FAILOVER FORCE`** (`6688-6691`): kept as a transition (it is one bit: skip offset gate) but the smoke runs it disabled; variant `mf_force`.

## 8. Candidate claims and sizing (exhaust vs prove)

Smoke param set (brief): MASTERS=2, REPLICAS=2, SLOTS=1, EPOCH_CAP=2, OFFSET_CAP=1; bus lossy+unordered(+duplicating). `--max-states 400000`.

| # | claim | statement | load path (cites) | est. reachable | tier |
|---|---|---|---|---|---|
| C1 | ElectionSafe | ≤1 promotion per `failover_auth_epoch` | `4325`,`4392`,`3541-3547`,`4594`,`4761` | ~2^17 (smoke) | exhaust 400k; prove for MASTERS=3 |
| C2 | AuthCountIntegrity | `failover_auth_count` ≤ #distinct eligible voters that granted in `failover_auth_epoch` (duplicate-letter inflation is the interesting failure) | `3541-3547` (no dedup), `4325`,`4392`,`4275-4283` | ~2^16 | exhaust — expected to produce a counterexample or sharpen into "count ≥ quorum ⟹ ≥quorum distinct voters granted" |
| C3 | WinnerEpoch | winner `configEpoch` > losing master's `configEpoch` at promotion | `4748-4749`,`4766-4773`,`4371-4389`,`3082-3089` | ~2^17 | exhaust (smoke); prove-tier with EPOCH_CAP=3 |
| C4 | MFOffsetGate | `mf_can_start=1` ⟹ replica offset ≥ master's post-pause offset | `3560-3562`,`3898-3899`,`3116-3127`,`4964-4970` | ~2^15 (1M+1R+1 voter) | exhaust |
| C5 | MFBoundedPause | master write-pause from MFSTART always has an enabled exit needing no message (fair ticks) | `3560-3562`,`4932-4950`,`4576`,`networking.c:5769-5787`,`server.c:1818` | ~2^15 | exhaust (safety form: pause only while mf_end armed; liveness form: leads_to) |
| C6 | ImportFence | `importing_slots_from[j]≠⊥` ⟹ no bus rebind of `slots[j]` | `2485`,`2477-2515`,`6467-6470`,`6543-6547` | ~2^12 | exhaust (fits 100k easily) |
| C7 | EpochNoRegress | slot owner `configEpoch` never decreases in any node's view | `2491-2492`,`3086-3089`,`3581`,`6524-6547` | ~2^14 | exhaust (smoke); with bump-without-consensus → prove variant |
| C8 | MigrationSafety | migration only to orphaned slot-serving master; barrier respected | `4823-4827`,`4841-4860`,`4885-4890`,`5241-5243` | ~2^16 | exhaust (smoke); racing-migration variant → prove |

Sizing math for C1 smoke (product of per-field domains, reachability prunes): per master ≈ role/fail(4)·configEpoch(3)·currentEpoch(3)·lastVoteEpoch(3) ≈ 2^6.8 → two masters 2^13.6; per replica ≈ mf fields (mf_end 3 · mf_slave — replica side n/a · mf_master_offset 3 · mf_can_start 2)·auth fields (sent 2 · count 3 · epoch 3 · time-stage 3)·offset 2 ≈ 2^8.6 → two replicas 2^17.2; slot ownership × migrating/importing ≈ 2^4; in-flight letters bounded by one AUTH_REQ+one ACK per (pair, epoch) with throttle (failover_auth_sent) ≈ 2^10-2^12. Product ≈ 2^45 raw, but most combinations are unreachable (single election per epoch, vote-once); expected reachable ≈ 10^5-4·10^5 — matches the brief's ~100k at `--max-states 400000`. MASTERS=3 or EPOCH_CAP=3 pushes past 2^21 ⇒ **prove tier** (`DANGER_PROVE_WORK=1000000000 danger prove`), per the cookbook's sizing rule (`docs/PORT-COOKBOOK.md` §2).

RECON-COMPLETE
