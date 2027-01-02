# Recon — Redis Sentinel: failure detection + leader election + failover FSM (`src/sentinel.c`)

**status:** recon-complete · **target:** redis-sentinel (model `danger/redis_sentinel.dg`) · **sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git log -1` = pin, clean tree)
**scope:** `src/sentinel.c` (5701 lines — the only sentinel source in this tree; **there is no `src/sentinel.h`**, the brief's reference is stale: all SRI_* states/structs live at the top of `sentinel.c`). Scope is the concurrency surface: failure detection (SDOWN/ODOWN), failover-leader election, the failover state machine, config-epoch gossip via the hello bus, and the old-master rejoin path. Everything else in the file (config parsing/rewrite, SENTINEL client commands other than `is-master-down-by-addr`, scripts, TLS, auth) has no model-able interleaved state and is named out below.

## Name drift vs the brief (brief cites redis ~3.x names)

| brief name | this tree |
|---|---|
| `sentinelCheckFailoverState` | `sentinelFailoverStateMachine` (`sentinel.c:5547-5574`) |
| `SentinelSwitchMaster` | `sentinelFailoverSwitchToPromotedSlave` (`sentinel.c:5536-5545`) |
| `sentinelVoteForLeader` | `sentinelVoteLeader` (`sentinel.c:4965-4996`) |
| `sentinelRequestLeaderElection` | `sentinelGetLeader` (`sentinel.c:5021-5094`) |
| `sentinelObjectivelyDown` | `sentinelCheckObjectivelyDown` (`sentinel.c:4827-4862`) |
| `waitForFailoverStart` | `sentinelFailoverWaitStart` (`sentinel.c:5324-5355`) |
| `SRI_DISCONNECTED` flag | no such flag; disconnection is `instanceLink.disconnected` (`sentinel.c:135`) |
| `SRI_MASTER_DONE` end state | no such state; the FSM ends at `SENTINEL_FAILOVER_STATE_UPDATE_CONFIG` → master reset (`sentinel.c:99-105`, `5645-5651`) |

**Is this "just cluster failover restated"?** No. The election core is raft-lite (vote-once-per-epoch + majority), but the failover FSM (7 states with per-state abort/timeout exits driven by INFO observation, not RPC replies), the config-epoch gossip convergence, and the old-master rejoin path are sentinel-specific surface. Keep the model; the election core may reuse raft-model idioms (vote bitmaps, epoch = term).

## Summary bullets

- Sentinel is a single-threaded event-loop process (`sentinelTimer` runs the whole acting half at `server.hz`, randomized to 10–19 Hz per tick to desynchronize peers, `sentinel.c:5697-5700`). All interleaving that matters is **between processes** (sentinels × redis instances), mediated by three message channels: PING/PONG, INFO replies, the `__sentinel__:hello` pub/sub bus, and `SENTINEL is-master-down-by-addr` request/reply.
- Failure detection is two-tier: SDOWN is local and timer-based (`sentinelCheckSubjectivelyDown`, `sentinel.c:4753-4825`); ODOWN is a **weak quorum** over other sentinels' SDOWN reports, refreshed by periodic asks and expired after `5×sentinel_ask_period` of silence (`sentinel.c:4827-4862`, flag expiry `4919-4923`). The code comments explicitly disclaim strong agreement (`sentinel.c:4832-4836`).
- Leader election is per (master, epoch): a sentinel votes at most once per epoch (`sentinelVoteLeader` guard `master->leader_epoch < req_epoch && sentinel.current_epoch <= req_epoch`, `sentinel.c:4973-4986`); a winner needs **both** a majority of the *locally known* sentinel set (`voters = dictSize(master->sentinels)+1`, `sentinel.c:5034`, quorum check `5077-5080`) **and** `>= master->quorum` votes. Votes are solicited via the `is-master-down-by-addr` ask once a failover has started (`sentinel.c:4940-4946`).
- **Election safety rests on equal views of the sentinel set.** `voters_quorum = voters/2+1` is computed against the *local* known-sentinels dict (`sentinel.c:5034`, `5076`). Two sentinels with disjoint partial views can each assemble a "majority" of their own view in the same epoch (each physical sentinel still votes once per epoch, but the denominators differ). With full views, intersecting majorities give at-most-one-leader-per-epoch. This is the load-bearing assumption for the two-leaders claim — it must be a stated model precondition (and a deliberate violation variant).
- The failover FSM has 7 states (`sentinel.c:99-105`): `NONE → WAIT_START → SELECT_SLAVE → SEND_SLAVEOF_NOONE → WAIT_PROMOTION → RECONF_SLAVES → UPDATE_CONFIG → (reset → NONE)`. Every state has an exit: WAIT_START aborts on election timeout (`5342-5347`), SELECT_SLAVE aborts on no-good-slave (`5362-5364`), SEND_SLAVEOF_NOONE and WAIT_PROMOTION abort on `failover_timeout` (`5381-5387`, `5406-5410`), RECONF_SLAVES force-ends on timeout (`5440-5446`), UPDATE_CONFIG is terminal-transient — consumed on the next timer pass by `sentinelFailoverSwitchToPromotedSlave` (`5645-5651`). Abort is only legal at state ≤ WAIT_PROMOTION (`serverAssert` at `5578`).
- Promotion is observed, not acknowledged: the FSM advances from WAIT_PROMOTION only when an INFO reply shows the promoted replica reporting `role:master` (`sentinel.c:2843-2864`), at which point `config_epoch = failover_epoch` (`2851`) and the new config is gossiped via forced hello (`2863`).
- Config convergence is epoch-gated: a hello carrying `master_config_epoch > master->config_epoch` triggers `sentinelResetMasterAndChangeAddress` (`sentinel.c:3104-3135`); `config_epoch` never regresses (guard `3104`; the only reset of `config_epoch` is on error-restore `3129` and SENTINEL MONITOR/RESET paths). The reset wipes any in-progress failover on the receiving sentinel (`sentinelResetMaster`, `1553-1585`, flags masked to `SRI_MASTER` at `1563`).
- **Nothing fences the old master.** During and after failover the old master keeps serving clients until some sentinel observes it (it is re-added as a slave entry by the switch, `sentinel.c:1640-1649`) and sends it SLAVEOF via the `+convert-to-slave` (`2869-2878`) or `+fix-slave-config` (`2884-2898`) paths. Two masters serving simultaneously is reachable under partition — the "promoted replica never serves against a live old master" claim from the brief is **expected to FAIL**; the checkable positive claims are per-epoch uniqueness and config-epoch monotonicity/convergence (see §8).
- Two failovers for the same master at *different* epochs can overlap (sentinel A starts at epoch 6, sentinel B — having seen a newer epoch — at 7; a third sentinel can legally vote in both, `sentinel.c:4967-4986`). Overlap resolves because the later-epoch promotion carries a higher `config_epoch`, which resets the loser's FSM via hello (`3104-3135`). This interleaving is the heart of the model.

## 1. Structures (model state and its C correspondents)

Per-sentinel global (`struct sentinelState`, `sentinel.c:261-287`):

| model field | source | cited |
|---|---|---|
| `current_epoch: u64` (0..EPOCH_CAP) | `sentinel.current_epoch` | `sentinel.c:263`; bumped by hello (`3096-3102`), vote request (`4967-4971`), failover start (`++` at `5169`) |
| `myid` | `sentinel.myid` | `sentinel.c:262` (identity only; modeled as proc index) |
| `tilt: bool` | `sentinel.tilt` | `sentinel.c:265`; entered on clock jump (`5674-5685`); acting half skipped (`5608-5613`), isdown replies forced 0 (`4171`) |

Per (sentinel, master) — the master `sentinelRedisInstance` (`sentinel.c:167-258`):

| model field | source | cited |
|---|---|---|
| `sdown, odown: bool` | `SRI_S_DOWN`, `SRI_O_DOWN` | `sentinel.c:48-49`; set/cleared `4804-4824`, `4846-4861` |
| `failover_state: 0..6` | `failover_state` | `sentinel.c:245`; enum `99-105`; dispatch `5547-5574` |
| `failover_epoch: u64` | `failover_epoch` | `sentinel.c:244`; `= ++current_epoch` at start (`5169`) |
| `config_epoch: u64` | `config_epoch` | `sentinel.c:172`; set to `failover_epoch` on promotion (`2851`); bumped by hello (`3104-3107`) |
| `leader: id`, `leader_epoch: u64` | `leader`, `leader_epoch` (my vote for this master) | `sentinel.c:241-243`; written in `sentinelVoteLeader` (`4973-4986`) |
| `failover_in_progress: bool` | `SRI_FAILOVER_IN_PROGRESS` | `sentinel.c:53`; set `5166`, cleared by abort (`5580`) or reset (`1563`) |
| `force_failover: bool` | `SRI_FORCE_FAILOVER` | `sentinel.c:61`; set by SENTINEL FAILOVER command (`4228`); bypasses leadership at `5333` |
| `promoted_slave: id` | `promoted_slave` + `SRI_PROMOTED` on the slave entry | `sentinel.c:251`; set `5367-5369`; cleared by abort (`5584-5587`) |
| `master_addr: id` (which physical instance the master record points at) | `addr`, swapped by `sentinelResetMasterAndChangeAddress` | `sentinel.c:173`, `1615-1672` |
| `fo_start_timer, fo_state_timer, election_timer, reconf_timer: bool` (expired?) | `failover_start_time`, `failover_state_change_time`, `slave_reconf_sent_time` vs `failover_timeout`/`sentinel_election_timeout`/`sentinel_slave_reconf_timeout` | `sentinel.c:246-249`; timers modeled as nondeterministic expiry booleans (see §7) |

Per (sentinel, other-sentinel) — entries in `master->sentinels` (`sentinel.c:202`):

| model field | source | cited |
|---|---|---|
| `peer_master_down: bool` | `SRI_MASTER_DOWN` on the sentinel entry | `sentinel.c:50`; set/cleared by ask reply (`4882-4886`); expired after `5×ask_period` (`4919-4923`) |
| `peer_vote: id`, `peer_vote_epoch: u64` | `leader`, `leader_epoch` on the sentinel entry | set from ask reply (`4887-4899`); cleared on expiry (`4919-4923`) |
| `peer_known: bool` | membership in `master->sentinels` | discovered via hello (`sentinel.c:3042-3093`) — **static = full views in the base model; partial views are the violation variant** |

Per (sentinel, replica) — entries in `master->slaves` (`sentinel.c:203`):

| model field | source | cited |
|---|---|---|
| `replica_eligible: bool` | folded from `sentinelSelectSlave` filters (down flags, link, priority≠0, freshness, `master_link_down_time` bound) | `sentinel.c:5297-5309`; modeled as nondeterministic eligibility bit |
| `reconf: {NONE, SENT, INPROG, DONE}` | `SRI_RECONF_SENT/INPROG/DONE` | `sentinel.c:56-59`; transitions sent (`5526-5531`), observed in INFO (`2903-2927`), timeout-forced DONE (`5510-5517`) |
| `promoted: bool` | `SRI_PROMOTED` | `sentinel.c:54`; set `5367` |

Physical redis instances (environment procs):

| model field | source | cited |
|---|---|---|
| `m_up: bool` (old master alive, serving) | reachability observed via PING/INFO | `sentinel.c:4755-4759`, `2955-2999` |
| `r_role[r]: {SLAVE, MASTER}` | `role:` line in INFO | parsed `sentinel.c:2757-2759`; drives `role_reported` (`2810-2821`) |
| `r_master_ptr[r]: id` (who replica replicates from) | `master_host:`/`master_port:` in INFO | `sentinel.c:2761-2784`; drives `+fix-slave-config` (`2884-2898`) |
| `r_link_up[r]: bool` | `master_link_status:` in INFO | `sentinel.c:2786-2792`; drives RECONF_INPROG→DONE (`2918-2926`) |

## 2. Interaction surface (the interleaving points)

All cross-process state crosses exactly four channels; each is a message-carrying interleaving point for the model:

1. **PING → PONG/LOADING/MASTERDOWN reply** — updates `link->last_avail_time`, clears `act_ping_time` (`sentinel.c:2960-2972`). Model: master/replica/sentinel "reachable" bit per link; loss = reply dropped (act_ping_time ages → SDOWN). Sent every `min(down_after_period, 1s)` (`3338-3341`).
2. **INFO → parsed reply** — `sentinelInfoReplyCallback` → `sentinelRefreshInstanceInfo` (`sentinel.c:2930-2945`, `2673-2928`). Carries: role, runid (reboot detect `2694-2710`), slave list (discovery `2712-2750`), `master_host/port/link_status`, `slave_repl_offset`, `slave_priority`. The **acting half** of this function mutates failover state (promotion observed `2843-2864`; convert-to-slave `2869-2878`; fix-slave-config `2884-2898`; reconf flags `2903-2927`). INFO period drops from 10s to 1s for replicas while the master is ODOWN/failing over (`3313-3322`).
3. **Hello pub/sub `__sentinel__:hello`** — payload: `sentinel_addr, runid, current_epoch, master_name, master_addr, master_config_epoch` (`sentinel.c:3185-3227`). Receive: `sentinelReceiveHelloMessages` → `sentinelProcessHelloMessage` (`3144-3183`, `3021-3142`): discovers sentinels, bumps `current_epoch` (`3096-3102`), and **applies newer config** (`3104-3135`). Sent every 2s to every instance (`3344-3346`); forced early on promotion (`2863`, helper `3250-3262`). **This bus rides on the redis instances' pub/sub** — delivery requires the master (or any shared instance) to be up; model as a lossy unordered broadcast bus between sentinels, with the master-down case modeled by message loss.
4. **`SENTINEL is-master-down-by-addr <ip> <port> <epoch> <runid|*>` → `[isdown, leader, leader_epoch]`** — request handler `sentinel.c:4136-4189` (isdown = local SDOWN and not tilt, `4171-4173`; vote via `sentinelVoteLeader`, `4175-4179`); sent by `sentinelAskMasterStateToOtherSentinels` (`4907-4952`) every 1s while SDOWN (runid=`*`, no vote solicited) or forced on failover start (runid=myid, vote solicited, `4940-4946`); replies processed by `sentinelReceiveIsMasterDownReply` (`4864-4905`).

Intra-process sequencing that the model must respect (per timer tick, `sentinelHandleRedisInstance`, `sentinel.c:5595-5629`): reconnect → send periodic commands → (tilt gate) → checkSDOWN → [masters: checkODOWN → startFailoverIfNeeded (+forced ask) → failoverStateMachine → ask]. The whole tree walk then handles the deferred UPDATE_CONFIG switch (`5631-5660`). Within one sentinel this is atomic per tick — the model's per-sentinel step granularity.

Timer idiom for the model: election/heartbeat timers are NOT state. Every timeout in the C code is a `mstime() - t > K` check evaluated each tick; the model's `else` arm (always-enabled timeout) is exactly this nondeterministic expiry, matching the paxos/raft `.dg` idiom and the syntax doc's "an `else` arm is the timeout". The desync randomization (`rand()%SENTINEL_MAX_DESYNC` at `5176`, `4986-4988`; hz jitter at `5700`) is subsumed by nondeterministic scheduling.

## 3. Failure-detection path (→ claims OdownQuorum, OdownSticky)

- SDOWN: set when no valid pong for `> down_after_period` (via `act_ping_time`/`last_avail_time`, `sentinel.c:4755-4759`), or the master reports `role:slave` for long enough (`4800-4803`), or master-reboot grace expires (`4803-4805`); cleared on any valid pong window (`4816-4823`). Events `+sdown`/`-sdown` at `4808`/`4819`.
- ODOWN: while SDOWN, count 1 + known sentinels with `SRI_MASTER_DOWN`; set if `>= master->quorum` (`sentinel.c:4839-4854`); cleared below quorum (`4856-4861`). Comment at `4832-4836`: "ODOWN is a weak quorum ... no strong guarantees" — time-skewed agreement only.
- Vote/flag freshness: peer `SRI_MASTER_DOWN` + vote are **expired after 5s of no reply** (`4919-4923`) and refreshed by each ask reply (`4882-4886`). Under sustained master failure with live inter-sentinel links, asks every 1s keep flags fresh → ODOWN is sticky. Under a lossy inter-sentinel bus, flags expire → ODOWN flaps. **Oscillation claim holds only under a bounded-loss fairness assumption on the ask channel** (see §8, claim OdownSticky, and variant V2).
- Failover trigger: ODOWN + no failover in progress + `now - failover_start_time >= 2×failover_timeout` (`sentinelStartFailoverIfNeeded`, `5188-5225`; delay check `5197-5203`). The randomized `failover_start_time` offset on start (`5176`) and on voting for another sentinel (`4986-4988`) is a liveness desync, modeled away.

## 4. Leader-election path (→ claims ElectionSafe, VoteOncePerEpoch)

- Failover start: `failover_state = WAIT_START`, `SRI_FAILOVER_IN_PROGRESS`, `failover_epoch = ++sentinel.current_epoch` (`sentinel.c:5164-5181`). Note the epoch allocation is **local and unsynchronized**: two sentinels starting "simultaneously" from the same `current_epoch` pick the *same* failover epoch; one that has seen a newer epoch picks a higher one. Both races are intended and handled (below).
- Vote solicitation: asks carry `current_epoch` and runid=myid once `failover_state > NONE` (`4940-4946`). A receiver bumps its `current_epoch` to `req_epoch` if larger (`4967-4971`), then votes iff `master->leader_epoch < req_epoch && sentinel.current_epoch <= req_epoch` (`4973-4986`), recording `leader_epoch = sentinel.current_epoch` (`4977`). **Vote-once-per-epoch** follows: `leader_epoch` is monotone and a repeat request with the same epoch fails the guard. A sentinel CAN vote in epoch 6 for A and later in epoch 7 for B — legal and necessary for liveness.
- Vote tally (`sentinelGetLeader`, `5021-5094`): counts only peer votes with `leader_epoch == sentinel.current_epoch` (`5040-5042`); own vote goes to the current plurality winner, else self (`5063-5071`); winner needs `max_votes >= voters/2+1` AND `>= master->quorum` (`5076-5080`), `voters = known sentinels + 1` (`5034`).
- WaitStart: leader check each tick (`5328-5331`); if not leader (and not `SRI_FORCE_FAILOVER`), abort after `min(sentinel_election_timeout, failover_timeout)` from `failover_start_time` (`5333-5347`). If leader: `+elected-leader`, → SELECT_SLAVE (`5349-5354`).
- **Safety argument** (for ElectionSafe under full views): all sentinels know the same N; each winner needs > N/2 distinct votes in the same epoch; each sentinel contributes ≤ 1 vote per epoch (guard `4973`); majorities intersect → contradiction. **Failure mode when views diverge** (partial `peer_known`): denominators shrink, two disjoint majorities possible in one epoch — variant V1, expected verdict FAIL. This matches the recon bullet above and must be a stated precondition, matching the code's reliance on hello discovery having converged.
- **Overlap across epochs**: A's epoch-6 failover and B's epoch-7 failover can be in flight simultaneously. Resolution: whoever promotes first stamps `config_epoch = failover_epoch` (`2851`); hellos propagate it (`3104-3135`); the loser's master record is reset, wiping its FSM (`1563`, `1567-1570`). If B (higher epoch) promotes *after* A, B's config wins; A's promotion is superseded. Model must allow two in-flight failovers at different epochs — it is the interesting interleaving.

## 5. Failover state machine path (→ claims FsmExit, AbortWindow, SinglePromotionPerEpoch)

Per state (dispatch `sentinel.c:5547-5574`; `UPDATE_CONFIG` deliberately absent from the switch — handled deferred at `5645-5651`):

1. **WAIT_START** — leader election (§4). Exits: win → SELECT_SLAVE (`5349-5354`); timeout → abort (`5342-5347`).
2. **SELECT_SLAVE** — `sentinelSelectSlave` filters (not down, connected, fresh ping ≤ 5×ping_period, fresh INFO, priority ≠ 0, `master_link_down_time <= (now - s_down_since) + 10×down_after` when master SDOWN) then sorts by (priority, repl_offset desc, runid) (`5278-5322`; filters `5297-5309`; comparator `5250-5276`). Exits: none eligible → abort (`5362-5364`); else mark `SRI_PROMOTED`, set `promoted_slave`, → SEND_SLAVEOF_NOONE (`5366-5373`). Model: nondeterministic pick among `replica_eligible`.
3. **SEND_SLAVEOF_NOONE** — if promoted replica disconnected, wait; abort on `failover_timeout` (`5381-5387`). Else `sentinelSendSlaveOf(ri, NULL)` — MULTI {SLAVEOF NO ONE; CONFIG REWRITE; CLIENT KILL ×2; EXEC} (`5096-5162`) — replies discarded; effect observed via INFO. → WAIT_PROMOTION (`5389-5397`).
4. **WAIT_PROMOTION** — pure timeout wait; abort on `failover_timeout` (`5404-5411`). Advance happens in the INFO path: promoted replica reports `role:master` → `config_epoch = failover_epoch`, → RECONF_SLAVES, forced hello, client-reconf script (`sentinel.c:2843-2864`). **Point of no return**: `sentinelAbortFailover` asserts state ≤ WAIT_PROMOTION (`5578`) — after promotion the failover cannot be aborted, only ended.
5. **RECONF_SLAVES** — each tick, send SLAVEOF(newmaster) to up to `parallel_syncs` (default 1, `sentinel.c:89`) not-yet-reconfigured replicas (`5476-5534`); per-replica stuck-SENT timeout forces DONE after `sentinel_slave_reconf_timeout` (`5510-5517`). INFO observes SENT→INPROG (replica now points at promoted addr, `2903-2916`) and INPROG→DONE (link status up, `2918-2926`). End: `sentinelFailoverDetectEnd` — all reachable replicas DONE (or SDOWN-skipped) → UPDATE_CONFIG (`5413-5438`); `failover_timeout` forces end + best-effort SLAVEOF to stragglers (`5440-5473`).
6. **UPDATE_CONFIG** — next timer pass: `sentinelFailoverSwitchToPromotedSlave` → `sentinelResetMasterAndChangeAddress(master, promoted_addr)` (`5536-5545` → `1615-1672`): master record's addr becomes the promoted replica; **the old master address is re-added as a slave** (`1640-1649`); failover state wiped (`1553-1585`).

Exit-completeness (claim FsmExit) is structural given nondeterministic timers: every state has a transition that fires on timer expiry or INFO observation; no state waits on an event the model can withhold forever except INFO observations, which the lossy-bus fairness must eventually deliver. Note SELECT_SLAVE has *no* timer — it always resolves in one tick (`5362-5373`).

## 6. Config-gossip path (→ claims ConfigEpochMonotone, ConfigConverges)

- Hello carries `(current_epoch, master_config_epoch, master_addr)` per master (`sentinel.c:3216-3225`). `sentinelGetCurrentMasterAddress` advertises the promoted replica's address from RECONF_SLAVES onward (`1685-1701`) — so the leader gossips the new address *before* its own UPDATE_CONFIG completes.
- Receiver: `master_config_epoch > master->config_epoch` and address differs → `+config-update-from`, `sentinelResetMasterAndChangeAddress` (`3104-3127`); on DNS-resolution failure the old epoch is restored for retry (`3129-3132`). `config_epoch` is otherwise monotone per (sentinel, master): written only at `2851` (promotion, = own failover_epoch > old config_epoch since failover_epoch = ++current_epoch ≥ ... see note), `3107` (hello, strictly greater), and reset paths (SENTINEL RESET/MONITOR — admin actions, modeled away). *Model check*: is `failover_epoch > config_epoch` guaranteed at promotion time? `failover_epoch = ++current_epoch` (`5169`) and `config_epoch ≤ current_epoch` (config epochs only ever come from some failover_epoch ≤ current_epoch) — yes, by induction. This little invariant (ConfigEpochLtCurrent) belongs at the bottom of the lemma ladder.
- A sentinel in `tilt` still processes hellos? Yes — `sentinelProcessHelloMessage` is called from the pub/sub callback regardless of tilt (the tilt gate is only in `sentinelHandleRedisInstance`'s acting half, `5608-5613`, and in the isdown reply, `4171`). Config application during tilt is real behavior; model note only.

## 7. Old-master rejoin path (→ claims OldMasterReconfigured, SplitBrainWindow bounded)

- After the switch, the old master is a slave entry that reports `role:master` (`sentinel.c:2841` branch, `SRI_SLAVE` flag + role master + not PROMOTED): if the (new) master looks sane (`2664-2670`), the entry hasn't been down recently, and the role mismatch has persisted `> 4×publish_period` (`2851-2853`), sentinel sends SLAVEOF(newmaster) — `+convert-to-slave` (`2869-2878`).
- Independently, a slave entry pointing at the wrong master address gets SLAVEOF(master->addr) after `failover_timeout` of stable mismatch — `+fix-slave-config` (`2884-2898`).
- Both paths require the old master to be **reachable from some sentinel**. A partitioned old master keeps serving indefinitely — there is no fencing token, no lease, no client-side epoch check in sentinel.c. `min-replicas-to-write` lives in `config.c`/replication code, not sentinel scope.
- Therefore: the brief's claim 4 ("a promoted replica can never serve against a live old master it hasn't disconnected from") is **expected to FAIL** in the model — the counterexample is: sentinels partitioned from master (SDOWN quorum), failover completes, promoted replica serves, old master still serving its partition. What IS checkable: (a) per-epoch uniqueness (two promotions carry different config epochs — reduces to ElectionSafe); (b) bounded-window convergence (once the partition heals and a sentinel observes the old master, SLAVEOF is eventually sent and observed); (c) a serving instance's master record never reverts to an older config epoch (ConfigEpochMonotone).

## 8. Candidate claims (sized exhaust-feasible; every claim cited)

Sizing conventions: S = sentinels (3), R = replicas (2), EPOCH_CAP (2), one master group, lossy unordered bus. State-space products are worst-case per-proc products × message multiplicity; reachable space is far smaller (most combos unreachable). Tier recommendation per claim below; global estimate in §10.

1. **VoteOncePerEpoch** (lemma, safety): for each sentinel s and master: `leader_epoch[s]` is monotone nondecreasing, and `leader[s]` changes only when `leader_epoch[s]` increases.
   - Sources: guard `sentinel.c:4973-4977`; epoch bump `4967-4971`.
   - Product: per-sentinel vote state `(leader: 4 × leader_epoch: 3) × current_epoch: 3` ≈ 36/sentinel; trivial. **Exhaust.**
2. **ConfigEpochLtCurrent** (lemma, safety): `config_epoch ≤ current_epoch` and `failover_epoch ≤ current_epoch` per sentinel; at promotion `failover_epoch > old config_epoch`.
   - Sources: `sentinel.c:5169`, `2851`, `3104-3107`.
   - Same scale as 1. **Exhaust.**
3. **ElectionSafe** (the brief's claim 2, safety): no two sentinels both decide themselves leader for the same failover epoch — i.e., no reachable state where `s1 ≠ s2`, both in/after SELECT_SLAVE with `failover_epoch[s1] == failover_epoch[s2]`. Precondition: full sentinel-set views (`peer_known` all true).
   - Sources: vote-once `sentinel.c:4973-4986`; tally `5040-5042`, majority+quorum `5076-5080`; leader check `5328-5331`.
   - Product: election-relevant state per sentinel ≈ `current_epoch(3) × leader(4) × leader_epoch(3) × per-peer(2 peers × (vote:4 × vote_epoch:3)) × failover_epoch(3)` ≈ 3·4·3·12²·3 ≈ 15.5k/sentinel → naive 3-sentinel product ≈ 3.7×10¹², reachable prunes hard (epochs shared, votes correlated). Expect ≤ 10⁵–10⁶ states with ballot bounding. **Exhaust smoke (EPOCH_CAP=2), prove for the general claim.**
4. **OdownQuorum** (safety): ODOWN set ⇒ at least `quorum` sentinels currently have SDOWN on the master *or had it within the flag-expiry window*.
   - Sources: count `sentinel.c:4839-4845`; flags from replies `4882-4886`; expiry `4919-4923`; isdown replies gated on replier's own SDOWN `4171-4173` (and tilt `4171`).
   - Weak claim (by design — comment `4832-4836`); stated over the model's expiry booleans. **Exhaust.**
5. **OdownSticky** (the brief's claim 3, liveness-flavored safety): under bounded loss on the ask channel (≤ 4 consecutive reply losses, i.e. fairness "one reply lands per expiry window") and while the master stays unreachable from all sentinels: once ODOWN is set at a sentinel it stays set until failover start.
   - Sources: refresh `sentinel.c:4882-4886` vs expiry `4919-4923`; ask cadence `4948-4950`.
   - **Variant V2** (unbounded loss) expected verdict FAIL (flag expiry → flap) — the counterexample documents exactly the "without connection change" precondition of the brief's claim. **Exhaust both.**
6. **FsmExit** (the brief's claim 1, deadlock-freedom): no reachable state with `SRI_FAILOVER_IN_PROGRESS` where the FSM has no enabled progress-or-abort transition. Enumerated exits: `sentinel.c:5342-5347` (WAIT_START), `5362-5364` (SELECT_SLAVE), `5381-5387` (SEND_SLAVEOF_NOONE), `5406-5410` (WAIT_PROMOTION), `5440-5446` + `5413-5438` (RECONF_SLAVES), `5645-5651` (UPDATE_CONFIG). Also: `failover_state` values stay within 0..6 (dispatch exhaustive over 1..5, `5547-5574`; UPDATE_CONFIG consumed at `5645-5651`).
   - Structural claim; small. **Exhaust.**
7. **AbortWindow** (safety): abort only at state ≤ WAIT_PROMOTION; after promotion (config_epoch stamped) the failover always ends in UPDATE_CONFIG (never in NONE-via-abort).
   - Sources: assert `sentinel.c:5578`; promotion `2851-2858`; detect-end `5413-5446`.
   - **Exhaust.**
8. **SinglePromotionPerEpoch** (safety, the model's form of brief claim 4): no two replicas both promoted (role master via SLAVEOF NO ONE from a sentinel) stamped with the same config epoch. Reduces to ElectionSafe (each promotion stamps its leader's failover_epoch, `2851`; same epoch ⇒ same leader ⇒ one promoted_slave per leader… plus: one sentinel runs ≤ 1 failover per master at a time, `5193`).
   - Sources: `sentinel.c:2851`, `5166-5169`, `5193`.
   - **Prove** (depends on ElectionSafe).
9. **ConfigEpochMonotone** (safety): per (sentinel, master), `config_epoch` never decreases along any execution.
   - Sources: writes at `sentinel.c:2851`, `3104-3107`; error-restore `3129-3132` is a no-op net. **Exhaust/prove.**
10. **OldMasterReconfigured** (liveness, bounded-fairness): after some sentinel completes UPDATE_CONFIG to the promoted replica and the old master is reachable, eventually the old master's replica entry points at the new master (convert-to-slave `2869-2878` or fix-slave-config `2884-2898`). Check as bounded-response under fairness, or drop to the recon note if the engine's liveness support balks.
11. **SplitBrainPossible** (variant V3, **expected verdict FAIL-as-designed**): ∃ reachable state with old master serving AND promoted replica serving. This is the honest replacement for the brief's claim 4; the counterexample trace IS the documentation (sentinel has no fencing).

## 9. What is modeled away (each omission named)

1. **TILT mode** (`sentinel.c:5674-5685`, gate `5608-5613`, isdown-0 `4171`): a clock-jump *delay* mechanism; nondeterministic timer expiry already subsumes arbitrary acting-half delays. Named risk: tilt suppresses isdown votes — subsumed by message delay/loss on the ask channel.
2. **Wall-clock timing values** (`down_after_period`, `failover_timeout`, `sentinel_election_timeout`, `slave_reconf_timeout`, ask/ping/info/publish periods, `sentinel.c:67-83`): all become nondeterministic expiry booleans; only the *order* (ask cadence < flag expiry) is kept, as the fairness bound in claim OdownSticky.
3. **INFO text parsing, runid strings, IPs/hostnames/ports, DNS resolution** (`sentinel.c:2673-2800`, `575-670`): identities are proc indexes; resolution failure (`3129-3132`) folded into bus loss.
4. **Replica-selection criteria** (priority, repl_offset, runid sort, freshness filters, `sentinel.c:5250-5322`): folded into a nondeterministic `replica_eligible` bit + nondeterministic pick. No claim depends on *which* eligible replica is chosen.
5. **`parallel_syncs > 1`** (`sentinel.c:89`, window `5496-5508`): reconf pipelining is a throughput knob; model sends reconf to one replica per step (equivalent interleavings explored).
6. **Connection sharing/refcounting of sentinel links** (`instanceLink`, `sentinel.c:131-165`, `1126-1156`): intra-process resource management, no interleaved protocol state. Per-link up/down bits retained only as reachability.
7. **TLS/auth/renamed commands** (`sentinel.c:2360-2650`, `1726-1736`): transport concerns; the bus abstraction assumes authenticated peers.
8. **Scripts** (notification/client-reconfig, `sentinel.c:747-1033`): fire-and-forget side effects; `deny_scripts_reconfig` likewise.
9. **Config-file persistence (`sentinelFlushConfig`) and sentinel crash/restart**: sentinels persist epochs/votes to disk; a crashed sentinel recovers `current_epoch`/votes from the rewritten config. Base model: sentinels don't crash (matches raft recon's CRASH_CAP=0 smoke; a crash variant needs durable-state split — follow-up, not this design).
10. **SENTINEL admin commands** (MONITOR/RESET/SET/REMOVE/CKQUORUM, `sentinel.c:4190-4437`): operator actions; RESET wipes state (`1553-1585`) in ways that would preempt every claim. Out of model scope; `SENTINEL FAILOVER` (force, `4209-4228`) kept only as the `force_failover` nondeterministic start variant.
11. **Sentinel-set membership dynamics** (hello discovery `3042-3093`, address-switch dedup `3049-3093`): base model pins full views (the ElectionSafe precondition); partial views are variant V1.
12. **`SRI_MASTER_REBOOT` fast-path** (`sentinel.c:64`, `2698-2705`, `4803-4805`): an SDDOWN accelerator; subsumed by SDOWN's own timer.
13. **Slave-discovery via INFO** (`sentinel.c:2712-2750`): the replica set is a model parameter (R=2), discovered statically.
14. **Master-reports-slave SDOWN trigger** (`sentinel.c:4800-4803`): a second SDOWN cause; the model's master-role env proc can produce it, but no claim depends on it — folded into the generic unreachable/oldmaster roles.
15. **Multiple master groups**: each master group's state is fully independent in the C code (separate dicts, separate epochs usage is the only coupling via `current_epoch` — shared! See §10 note: `current_epoch` is per-sentinel global, so two masters couple through epoch bumps, `3096-3102`/`4967-4971`. With one master group this coupling vanishes — named.) The brief's "2 masters scenarios" is read as "2 master-*role* instances" (old + promoted), not 2 groups; flag for design review.
16. **Client behavior** (CLIENT KILL side-effects, ask-master-on-reconnect protocol, `sentinel.c:5141-5157`): no sentinel state crosses clients in either direction.

## 10. Sizing estimate

Params: `S=3` sentinels, `R=2` replicas, `EPOCH_CAP=2` (≤ 2 failover starts; each consumes one epoch, `sentinel.c:5169`), `QUORUM=2`, 1 master group, lossy unordered bus, bounded mailboxes.

Per-proc worst-case products (reachable space much smaller):

| proc | state | product |
|---|---|---|
| sentinel (×3) | `current_epoch(3) × sdown(2) × odown(2) × fo_state(7) × fo_epoch(3) × config_epoch(3) × (leader,leader_epoch)(4·3) × promoted(3) × 2 peers × (mdown(2)·vote(4)·vote_epoch(3)) × R replicas × reconf(4) × timers(~2³)` | ≈ 3·2·2·7·3·3·12·3·24²·4²·8 ≈ **2.3×10⁹** naive; realistic reachable ≤ 10⁵ after epoch/flag correlation pruning |
| master env (×1) | `up(2) × role(2)` | 4 |
| replica env (×2) | `role(2) × master_ptr(3) × link_up(2)` | 12 |
| bus | hello `(sender_epoch(3)·config_epoch(3)·addr(2))` × in-flight cap; ask-req `(epoch(3)·solicit(2))`, ask-resp `(isdown(2)·vote(4)·vote_epoch(3))` × caps | with per-pair cap 2: ≈ (18·6·24)²·… ≈ 10⁴–10⁵ |

Naive global product is astronomically over the exhaust budget; the *reachable* space is what matters and is dominated by (a) epoch combinations (bounded by EPOCH_CAP+1 = 3 per sentinel, shared bump structure) and (b) in-flight message combinations. Benchmark anchor from the brief: **~100k states** for S=3, R=2, EPOCH_CAP=2 with mailbox caps 1–2.

Tier recommendation:
- **Smoke exhaust** (`bash port/run-model.sh sentinel -- --max-states 400000`): S=3, R=1 (single eligible replica — promotion path), EPOCH_CAP=1, mailbox cap 1. Expect 10⁴–10⁵ states. Must settle FsmExit, AbortWindow, VoteOncePerEpoch, ConfigEpochLtCurrent, OdownQuorum, OdownSticky(+V2), ElectionSafe(at cap 1), ConfigEpochMonotone.
- **Full exhaust**: S=3, R=2, EPOCH_CAP=2, mailbox cap 2 — target ≤ 4×10⁵ states; if the explorer exceeds, shrink mailbox caps first (lossy+unordered already subsumes multiplicity), never the epoch cap.
- **Prove tier** (`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_sentinel.dg`): ElectionSafe, SinglePromotionPerEpoch, ConfigEpochMonotone as an induction ladder over epochs — lemma order in the design doc. Prover-decline risk: the failover FSM loop (WAIT_START→…→UPDATE_CONFIG→reset→WAIT_START) repeats across interleaving points; keep the loop-carried state minimal (epochs only) or the induction claims per-epoch.
- **Variants** (expected FAIL, documenting preconditions): V1 partial sentinel views → ElectionSafe counterexample; V2 unbounded ask loss → OdownSticky counterexample; V3 SplitBrainPossible → serving-overlap counterexample.

## 11. Spot citations verified against tree

| cite | content | status |
|---|---|---|
| `sentinel.c:99-105` failover state enum | verified | ✅ |
| `sentinel.c:167-258` sentinelRedisInstance | verified | ✅ |
| `sentinel.c:261-287` sentinelState (current_epoch:263) | verified | ✅ |
| `sentinel.c:4753-4825` sentinelCheckSubjectivelyDown | verified (+sdown 4808, -sdown 4819) | ✅ |
| `sentinel.c:4827-4862` sentinelCheckObjectivelyDown (+odown 4849) | verified | ✅ |
| `sentinel.c:4136-4189` is-master-down-by-addr handler (tilt 4171, vote 4175-4179) | verified | ✅ |
| `sentinel.c:4864-4905` sentinelReceiveIsMasterDownReply | verified | ✅ |
| `sentinel.c:4907-4952` sentinelAskMasterStateToOtherSentinels (expiry 4919-4923, solicit 4940-4946) | verified | ✅ |
| `sentinel.c:4965-4996` sentinelVoteLeader (guard 4973-4977) | verified | ✅ |
| `sentinel.c:5021-5094` sentinelGetLeader (count 5040-5042, quorum 5076-5080) | verified | ✅ |
| `sentinel.c:5164-5181` sentinelStartFailover (epoch 5169) | verified | ✅ |
| `sentinel.c:5188-5225` sentinelStartFailoverIfNeeded (delay 5197-5203) | verified | ✅ |
| `sentinel.c:5250-5322` select slave (filters 5297-5309) | verified | ✅ |
| `sentinel.c:5324-5411` WaitStart/SelectSlave/SendSlaveOfNoOne/WaitPromotion | verified (aborts 5344, 5363, 5384, 5408) | ✅ |
| `sentinel.c:5413-5534` DetectEnd/ReconfNextSlave (force-end 5440-5446, reconf timeout 5510-5517) | verified | ✅ |
| `sentinel.c:5536-5545` SwitchToPromotedSlave (+switch-master 5540) | verified | ✅ |
| `sentinel.c:5547-5593` FailoverStateMachine/AbortFailover (assert 5578) | verified | ✅ |
| `sentinel.c:2843-2864` promotion observed in INFO (config_epoch 2851, +promoted-slave 2855) | verified | ✅ |
| `sentinel.c:2869-2898` convert-to-slave / fix-slave-config | verified (2877, 2898) | ✅ |
| `sentinel.c:2903-2927` RECONF_SENT→INPROG→DONE in INFO | verified | ✅ |
| `sentinel.c:3021-3142` sentinelProcessHelloMessage (epoch 3096-3102, config 3104-3135) | verified | ✅ |
| `sentinel.c:3185-3227` sentinelSendHello payload | verified | ✅ |
| `sentinel.c:1615-1672` sentinelResetMasterAndChangeAddress (old master as slave 1640-1649) | verified | ✅ |
| `sentinel.c:1553-1585` sentinelResetMaster (flags mask 1563) | verified | ✅ |
| `sentinel.c:1685-1701` sentinelGetCurrentMasterAddress | verified | ✅ |
| `sentinel.c:5595-5660` HandleRedisInstance/DictOfRedisInstances (UPDATE_CONFIG 5645-5651) | verified | ✅ |
| `sentinel.c:5687-5701` sentinelTimer (hz jitter 5700) | verified | ✅ |

## 12. Remaining work

- **Design** (`docs/design/sentinel.md`): params per §10, proc/message layout per §1–§2, invariant ladder ordered VoteOncePerEpoch → ConfigEpochLtCurrent → ElectionSafe → SinglePromotionPerEpoch, with FsmExit/AbortWindow/Odown* as exhaust-tier claims, variants V1–V3 with expected verdicts.
- **Author** `danger/redis_sentinel.dg` (later chain): mailbox discipline per the raft model (`unordered, lossy, duplicating`; sender ids as payload, no `from`).
- **Watch item for authoring**: `current_epoch` is per-sentinel *global* across master groups — with one master group this is moot, but the epoch-bump coupling (§9.15) is the first thing to revisit if a second group is ever added.
- **Engine hand-off candidates**: mailbox-cap vs lossy/duplicating redundancy (cap shrink first, §10); if prove declines the epoch ladder due to the FSM loop, record as an F-series finding rather than weakening claims.

RECON-COMPLETE
