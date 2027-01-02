# Design — Redis Sentinel: election + failover FSM (`danger/redis_sentinel.dg`)

**status:** design-complete · **target:** `danger/redis_sentinel.dg` · **recon:** `docs/recon/sentinel.md` (RECON-COMPLETE)
**sources:** `redis/src/sentinel.c` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: SDOWN/ODOWN failure detection over a lossy bus, failover-leader
election per (master, epoch), the 7-state failover FSM including
INFO-observed promotion, config-epoch gossip and convergence, and the
old-master rejoin path. One master group, 3 sentinels, 2 replicas.

Named abstractions (each is a deviation from source, with the reason):

1. **Timers are expiry booleans, not clocks.** Every timeout in sentinel.c is
   a `mstime() - t > K` check evaluated on a timer tick (recon §2). Each
   timer is a `bool expired` set by the nondeterministic `else` arm (the
   raft/paxos `.dg` idiom: an `else` arm is the timeout, always enabled).
   The only *quantitative* timing fact the claims need — ask cadence (1s) <
   flag expiry (5×ask) — becomes the fairness bound in variant V2, not state.
2. **The redis instances are environment procs.** Master and replicas are
   small machines (`up`, `role`, `master_ptr`, `link_up`) that answer
   PING/INFO/SLAVEOF. INFO is not a message payload: a sentinel "observes"
   an instance by reading its env-proc state in one step (the INFO
   request/reply is reliable-or-absent; absence = bus loss). SLAVEOF is a
   message: its *effect* on the replica env proc is what INFO later observes
   (`sentinel.c:5389-5397`: "we don't really care about the reply").
3. **Hello bus = broadcast mailbox between sentinels.** The pub/sub channel
   rides on redis instances (recon §2.3); a down master degrades it to loss.
   Modeled as one unordered, lossy, duplicating mailbox per sentinel pair
   carrying `(sender_current_epoch, master_config_epoch, master_addr)`;
   master-down simply increases loss (subsumed by `lossy`).
4. **Ask channel = request/reply messages.** `is-master-down-by-addr` req
   `(req_epoch, solicit_vote, from_id)` → resp `(isdown, vote_id, vote_epoch)`
   (`sentinel.c:4136-4189`, `4864-4905`). Sender ids are payload, never
   `from` (raft design §0.7: unordered mailboxes forget senders).
5. **Sentinel-set views are static and full in the base model.** Hello
   discovery (`sentinel.c:3042-3093`) is collapsed: every sentinel knows all
   S sentinels from the start. This is the load-bearing ElectionSafe
   precondition (recon §4); partial views are variant V1.
6. **Replica selection is nondeterministic.** Priority/offset/runid ordering
   and the eligibility filters (`sentinel.c:5250-5322`) fold into an
   `eligible[R]` bit vector (set nondeterministically each tick, but stable
   during a failover — see transition 3.6 note) + a nondeterministic pick.
   No claim depends on which eligible replica wins (recon §9.4).
7. **One failover step per sentinel step.** `sentinelHandleRedisInstance`'s
   per-tick sequence (recon §2: checkSDOWN → checkODOWN →
   startFailoverIfNeeded → failoverStateMachine → ask) is one atomic
   transition in the model, guarded by tilt-free nondeterministic activation
   (tilt itself modeled away, recon §9.1 — it only delays, and delay is
   subsumed).
8. **Old master and promoted replica are distinct env procs.** "Serving
   writes" = env proc `role == MASTER`. The old master becomes a "slave
   entry" after the switch (`sentinel.c:1640-1649`): modeled as the sentinels'
   `master_addr` pointer flipping to the promoted replica, and the old
   master remaining observable as an env proc that can receive SLAVEOF.
9. **No sentinel crash/restart, no admin commands, no scripts, no second
   master group.** Recon §9 items 9, 10, 8, 15. `current_epoch` is
   per-sentinel global in C; with one group it is per-sentinel per-model.
10. **CONFIG REWRITE / persistence folded away.** Sentinel durable state =
    volatile state in the model; no crash transitions exist to distinguish
    them (follow-up variant, not this design).

## 1. Params

    param SENTINELS:  usize = 3;   // voters; majority = SENTINELS/2+1 (sentinel.c:5076); full views (§0.5)
    param REPLICAS:   usize = 2;   // slave entries of the master group (recon §9.13: set is static)
    param EPOCH_CAP:  u64   = 2;   // max value of any sentinel current_epoch; each failover start consumes one (sentinel.c:5169)
    param QUORUM:     u64   = 2;   // master->quorum: ODOWN threshold (sentinel.c:4846) AND min leader votes (sentinel.c:5077)
    param MSG_CAP:    u64   = 2;   // per-pair in-flight cap per message type (bus cap; lossy+unordered subsumes multiplicity)

Model blocks (checker configs; the unnamed block is the smoke default):

    model           { SENTINELS = 3; REPLICAS = 1; EPOCH_CAP = 1; QUORUM = 2; MSG_CAP = 1;
        constraint SENTINELS == 3; constraint QUORUM == 2; constraint EPOCH_CAP <= 2; constraint REPLICAS <= 2; }
    model full      { SENTINELS = 3; REPLICAS = 2; EPOCH_CAP = 2; QUORUM = 2; MSG_CAP = 2; ...same constraints... }
    model audit     { SENTINELS = 3; REPLICAS = 1; EPOCH_CAP = 1; QUORUM = 2; MSG_CAP = 1; ... }  // reduced for `danger audit`

`SENTINELS` and `QUORUM` are pinned by constraint in every block: the
majority arithmetic (`voters/2+1`, `sentinel.c:5076`) and the lemma ladder
are written for q = 2 of 3; 5-sentinel runs are a projection-only step after
the ladder proves (§6).

## 2. State

Two machine kinds: `sentinel[s]` (the protocol) and `redis[i]` (the
environment: 1 master + REPLICAS replicas = `redis[0]` old master,
`redis[1..REPLICAS]` replicas). Network discipline per recon §2:
all mailboxes `(unordered, lossy, duplicating)`.

    machine sentinel[s in 0..SENTINELS-1] daemon mailbox<AskMsg, reply AskMsg>(unordered, lossy, duplicating) { ... }
    machine redis[i in 0..REPLICAS]     daemon mailbox<SlaveOf, reply SlaveOf>(unordered, lossy, duplicating) { ... }
    // hello bus: sentinel->sentinel broadcast mailbox (unordered, lossy, duplicating)

### 2.1 Per-sentinel state (master-group view; recon §1)

| model var | source | citation |
|---|---|---|
| `current_epoch: u64` (0..EPOCH_CAP) | `sentinel.current_epoch` | `sentinel.c:263`; bumps `3096-3102`, `4967-4971`, `5169` |
| `sdown, odown: bool` | `SRI_S_DOWN`/`SRI_O_DOWN` | `sentinel.c:48-49`; `4804-4824`, `4846-4861` |
| `fo_state: u64` (0..6; enum of `sentinel.c:99-105`) | `failover_state` | `sentinel.c:245`; dispatch `5547-5574` |
| `fo_epoch: u64` (0..EPOCH_CAP) | `failover_epoch` | `sentinel.c:244`; `= ++current_epoch` `5169` |
| `config_epoch: u64` (0..EPOCH_CAP) | `config_epoch` | `sentinel.c:172`; writes `2851`, `3104-3107` |
| `vote_id: u64` (0 = none, else 1..SENTINELS), `vote_epoch: u64` | `leader`, `leader_epoch` (my vote) | `sentinel.c:241-243`; written `4973-4986` |
| `master_addr: u64` (redis index the master record points at) | `addr` swap | `sentinel.c:1615-1672`; advertised from RECONF_SLAVES on `1685-1701` |
| `promoted: u64` (0 = none, else redis index) | `promoted_slave` + `SRI_PROMOTED` | `sentinel.c:251`, `54`; set `5367-5369` |
| `force: bool` | `SRI_FORCE_FAILOVER` | `sentinel.c:61`, `5333` |
| per peer p: `peer_down[p]: bool`, `peer_vote[p]: u64`, `peer_vote_epoch[p]: u64`, `peer_fresh[p]: bool` | `SRI_MASTER_DOWN`, `leader`, `leader_epoch`, ask-reply freshness vs 5×ask expiry | `sentinel.c:50`; `4882-4899`; expiry `4919-4923` |
| per replica r: `reconf[r]: u64` (0 NONE, 1 SENT, 2 INPROG, 3 DONE) | `SRI_RECONF_SENT/INPROG/DONE` | `sentinel.c:56-59`; `5526-5531`, `2903-2927`, `5510-5517` |
| expiry booleans: `fo_start_x`, `elect_x`, `fo_timeout_x`, `reconf_x`, `ask_x` | `failover_start_time`, election timeout, `failover_timeout`, `slave_reconf_sent_time`, ask cadence vs expiry | checks at `sentinel.c:5197-5203`, `5342-5347`, `5381-5387`/`5406-5410`, `5510-5517`, `4919-4923` |
| `eligible[REPLICAS]: bool` | folded `sentinelSelectSlave` filters | `sentinel.c:5297-5309` |

### 2.2 Per-redis-instance state (environment; recon §1)

| model var | source | citation |
|---|---|---|
| `up: bool` | reachability (PING/INFO replies) | `sentinel.c:4755-4759`, `2960-2972` |
| `role: u64` (0 SLAVE, 1 MASTER) | `role:` in INFO; SLAVEOF effect | `sentinel.c:2757-2759`; SLAVEOF NO ONE send `5096-5162` |
| `master_ptr: u64` (redis index this instance replicates from; replicas only) | `master_host/port` in INFO | `sentinel.c:2761-2784` |
| `link_up: bool` (replicas only) | `master_link_status:` in INFO | `sentinel.c:2786-2792` |

### 2.3 Network messages

    enum AskMsg {
        AskReq  { epoch: u64, from_id: u64, solicit: bool },              // sentinel.c:4940-4946 (runid=myid or "*")
        AskResp { from_id: u64, to_id: u64, isdown: bool,
                  vote_id: u64, vote_epoch: u64 },                        // sentinel.c:4183-4188 reply triple; 4882-4899
    }
    enum HelloMsg {                                                        // sentinel.c:3216-3225 payload
        Hello { from_id: u64, cur_epoch: u64, config_epoch: u64, addr: u64 },
    }
    enum SlaveOfMsg {
        SlaveOf { target_addr: u64 },   // 0 = "NO ONE" → promote; else replicate-from   sentinel.c:5096-5162
    }

`duplicating` models ask-reply repetition and pub/sub fanout; `lossy`
subsumes delay-forever and the master-down hello-bus degradation; caps per
§1 `MSG_CAP`.

### 2.4 Aux (model-only)

| aux | purpose |
|---|---|
| `votes_for[e][c]: u64` bitmap | per-epoch per-candidate vote reflection for the ElectionSafe claim (shadow of the vote messages each candidate tallied; mirrors `sentinelLeaderIncr` counters, `sentinel.c:4999-5019`) |
| `decided_leader[e]: u64` | sentinel id that passed the leader check at epoch e (0 = none; set at transition 3.8) — claim target |
| `promoted_at_epoch[e]: u64` | redis index promoted with config_epoch e (0 = none; set at transition 3.11) — claim target for SinglePromotionPerEpoch |
| `serving_overlap: bool` | witness flag for variant V3 (old master `role==MASTER` ∧ promoted `role==MASTER`) |

## 3. Procs / transitions (per-sentinel; env procs at 3.14–3.16)

Granularity: one transition = one timer-tick acting-half pass for one
master group (recon §2 intra-process order) or one message receipt. All
line cites are `sentinel.c`.

    // 3.1 ping/observe tick — SDOWN update (4753-4825)
    //   guard: none (else-arm = tick)
    //   if redis[master_addr].up and reachable { sdown = 0 }             // 4816-4823
    //   else if expiry bool { sdown = 1 }                                // 4804-4814
    tick_observe {
        else {
            if redis[master_addr].up { sdown = 0 } else { sdown = 1 }
            // nondeterministic per-tick: models pong-arrived vs down_after expired
        }
    }

    // 3.2 ODOWN recompute (4827-4862) — runs whenever tick_observe runs (5621)
    //   quorum = 1 + #{p: peer_down[p] && peer_fresh[p]}                 // 4839-4845 (expiry folded into peer_fresh, 4919-4923)
    //   odown = sdown && quorum >= QUORUM                                // 4846-4854 / 4856-4861
    recompute_odown { ... }

    // 3.3 failover start (5188-5225 → 5164-5181)
    start_failover {
        if !odown || fo_state != 0 { skip }                              // 5190-5193
        if !fo_start_x { skip }                                          // 2×failover_timeout delay, 5197-5203
        if current_epoch >= EPOCH_CAP { skip }                           // model bound (epoch exhaustion)
        fo_epoch = current_epoch + 1; current_epoch = fo_epoch           // 5169
        fo_state = 1 /*WAIT_START*/; promoted = 0
        // forced ask with solicit=true follows (5618-5619) → send AskReq to all peers
    }

    // 3.4 ask send (4907-4952): every tick while sdown (solicit = fo_state>0, 4943-4946)
    send_ask {
        if !sdown { skip }
        for p != s { send AskReq { epoch = current_epoch, from_id = s+1, solicit = (fo_state > 0) } }
    }

    // 3.5 ask request receipt = the is-master-down-by-addr handler (4136-4189)
    on_ask_req(AskReq q) {
        isdown = sdown                                                    // 4171-4173 (tilt modeled away)
        // vote (4175-4179 → 4965-4996):
        if q.epoch > current_epoch { current_epoch = q.epoch }            // 4967-4971
        if q.solicit && vote_epoch < q.epoch && current_epoch <= q.epoch {// 4973
            vote_id = q.from_id; vote_epoch = current_epoch               // 4975-4977
        }
        reply AskResp { from_id = s+1, to_id = q.from_id, isdown,
                        vote_id, vote_epoch }                             // 4183-4188
    }

    // 3.6 ask reply receipt (4864-4905)
    on_ask_resp(AskResp r) {
        peer_down[r.from_id-1] = r.isdown; peer_fresh[r.from_id-1] = 1    // 4882-4886
        if r.vote_id != 0 {                                               // "*" reply has no vote, 4888
            peer_vote[r.from_id-1] = r.vote_id
            peer_vote_epoch[r.from_id-1] = r.vote_epoch                   // 4894-4898
        }
    }

    // 3.7 peer-flag expiry (4919-4923) — nondeterministic (timer boolean)
    expire_peer {
        else { peer_down[p] = 0; peer_vote[p] = 0; peer_fresh[p] = 0 }    // per peer p, any tick
    }

    // 3.8 WAIT_START: leader tally + elect/abort (5324-5355 → 5021-5094)
    fo_wait_start {
        if fo_state != 1 { skip }
        // tally: votes for candidate c = #{p: peer_vote[p]==c && peer_vote_epoch[p]==current_epoch}  // 5040-5042
        // own vote: if none yet, vote plurality winner else self (5063-5071 → 4965-4996)
        // winner needs count >= SENTINELS/2+1 && count >= QUORUM          // 5076-5080
        if winner == s+1 || force {                                       // 5331-5333
            decided_leader[fo_epoch] = s+1                                // aux (claim target)
            fo_state = 2 /*SELECT_SLAVE*/                                 // 5349-5354
        } else if elect_x {                                               // 5337-5347
            fo_state = 0; fo_epoch = 0  // abort not elected              // 5344-5346 → 5576-5593
        }
    }

    // 3.9 SELECT_SLAVE (5357-5374 → 5278-5322) — always resolves in one tick
    fo_select_slave {
        if fo_state != 2 { skip }
        if exists r: eligible[r] {
            promoted = pick r; reconf[r] = 3 /*n/a*/                      // 5366-5372 (SRI_PROMOTED)
            fo_state = 3 /*SEND_SLAVEOF_NOONE*/
        } else { fo_state = 0 }                                           // abort no good slave, 5362-5364
    }

    // 3.10 SEND_SLAVEOF_NOONE (5376-5402)
    fo_send_slaveof_noone {
        if fo_state != 3 { skip }
        if !redis[promoted].up {                                          // link disconnected, 5381
            if fo_timeout_x { fo_state = 0; promoted = 0 }                // abort, 5381-5387
            skip
        }
        send SlaveOf { target_addr = 0 } to redis[promoted]               // SLAVEOF NO ONE, 5389-5396 → 5096-5162
        fo_state = 4 /*WAIT_PROMOTION*/                                   // 5395-5397
    }

    // 3.11 WAIT_PROMOTION: timeout here; advance happens on INFO observation (5404-5411 + 2843-2864)
    fo_wait_promotion {
        if fo_state != 4 { skip }
        if redis[promoted].role == 1 /*MASTER*/ {                         // INFO observed promotion, 2843-2850
            config_epoch = fo_epoch                                       // 2851
            promoted_at_epoch[fo_epoch] = promoted                        // aux (claim target)
            fo_state = 5 /*RECONF_SLAVES*/                                // 2852-2858
            // forced hello (2863) → send Hello with new config_epoch/addr (3.13)
        } else if fo_timeout_x { fo_state = 0; promoted = 0 }             // abort, 5406-5410
    }

    // 3.12 RECONF_SLAVES + end detection (5476-5534 → 5413-5474)
    fo_reconf_slaves {
        if fo_state != 5 { skip }
        // per replica r != promoted, reconf[r]==0 && redis[r].up:
        //     send SlaveOf{target_addr = promoted}; reconf[r] = 1         // 5519-5531
        // reconf stuck-SENT timeout: reconf[r] = 3                        // 5510-5517
        // INFO observation folded: reconf 1→2 when redis[r].master_ptr == promoted   // 2903-2916
        //                          reconf 2→3 when redis[r].link_up                  // 2918-2926
        // end: all reachable r have reconf[r]==3 (or r down) → fo_state = 6          // 5413-5438
        // force end: fo_timeout_x → fo_state = 6 + best-effort resend                // 5440-5473
    }

    // 3.13 UPDATE_CONFIG + hello gossip (5645-5651 → 5536-5545 → 1615-1672; hello 3185-3227)
    fo_update_config {
        if fo_state != 6 { skip }
        master_addr = promoted                                            // switch-master, 5540 → 1645-1655
        fo_state = 0; fo_epoch = 0; promoted = 0                          // reset, 1553-1585
        sdown = 0; odown = 0                                              // 1656-1657 + flags mask 1563
    }
    send_hello {                                                          // every publish period, 3344-3346
        // addr advertised = promoted-from-RECONF_SLAVES-onward else master_addr   // 1685-1701
        for p != s { send Hello { from_id = s+1, cur_epoch = current_epoch,
                                  config_epoch, addr = (fo_state >= 5 ? promoted : master_addr) } }
    }
    on_hello(Hello h) {                                                   // 3021-3142
        if h.cur_epoch > current_epoch { current_epoch = h.cur_epoch }    // 3096-3102
        if h.config_epoch > config_epoch {                                // 3104
            config_epoch = h.config_epoch
            if h.addr != master_addr {
                master_addr = h.addr                                      // +config-update-from → switch, 3106-3127
                fo_state = 0; fo_epoch = 0; promoted = 0                  // reset wipes FSM, 1563-1570
                sdown = 0; odown = 0
            }
        }
    }

    // 3.14 env: redis[i] answers SLAVEOF (SlaveOfMsg receipt)
    //   target_addr==0 → role = 1 (promotion takes effect)                 // SLAVEOF NO ONE, 5096-5110
    //   else → role = 0; master_ptr = target_addr; link_up nondet next tick // replica reconfig, INFO-observed
    // 3.15 env: master crash / partition driver — redis[0].up flips nondeterministically
    //   (the failure injection that starts everything; recon §3)
    // 3.16 env: old-master rejoin — when a sentinel's master_addr != 0 and redis[0].up,
    //   convert-to-slave / fix-slave-config paths send SlaveOf{master_addr} to redis[0]
    //   (2869-2878 / 2884-2898; gated by sentinelMasterLooksSane, 2664-2670, folded
    //    into: sender has sdown==0 && odown==0 && its master record is sane)

## 4. Invariant ladder (lowest lemma first; prove in declaration order)

Exhaust-tier claims are checked in every model block; prove-tier claims form
the induction ladder. Ordering rationale: later claims name aux state
(`decided_leader`, `promoted_at_epoch`) whose updates are guarded by the
earlier lemmas.

1. **L1 VoteOncePerEpoch** (exhaust + prove base). For every sentinel s:
   `vote_epoch[s]` monotone nondecreasing; `vote_id[s]` changes only with
   `vote_epoch[s]`. Sources: guard `sentinel.c:4973-4977`.
2. **L2 ConfigEpochLtCurrent** (exhaust + prove base). For every sentinel:
   `config_epoch ≤ current_epoch ∧ fo_epoch ≤ current_epoch`, and at the
   promotion write `fo_epoch > old config_epoch`. Sources: `sentinel.c:5169`,
   `2851`, `3104-3107`. Induction step needs L1 (epoch bumps dominate).
3. **L3 OdownQuorum** (exhaust). `odown[s] ⇒ sdown[s] ∧ (1 + |{p: peer_down ∧ peer_fresh}|) ≥ QUORUM`
   at the moment of setting. Sources: `sentinel.c:4839-4854`, freshness
   `4919-4923`, replies gated on replier sdown `4171-4173`.
4. **L4 FsmExit** (exhaust, deadlock-freedom). No reachable state with
   `fo_state ∈ 1..6` and no enabled transition. Enumerated exits (recon §5):
   `sentinel.c:5342-5347`, `5362-5364`, `5381-5387`, `5406-5410`,
   `5413-5446`, `5645-5651`.
5. **L5 AbortWindow** (exhaust). `fo_state` transitions to 0 via abort only
   from `fo_state ≤ 4`; from `fo_state ≥ 5` the only exit is via 6
   (UPDATE_CONFIG). Sources: assert `sentinel.c:5578`; `5413-5446`.
6. **L6 ElectionSafe** (prove; exhaust at EPOCH_CAP=1). `decided_leader[e]`
   written at most once per epoch e (equivalently: no two sentinels pass the
   leader check with equal `fo_epoch`). Sources: `sentinel.c:4973-4986`,
   `5040-5042`, `5076-5080`; precondition full views (§0.5). Depends on L1.
7. **L7 SinglePromotionPerEpoch** (prove). `promoted_at_epoch[e]` written at
   most once per epoch e. Sources: `sentinel.c:2851`, one in-flight failover
   per sentinel `5193`. Follows from L6 + L2.
8. **L8 ConfigEpochMonotone** (prove). Per sentinel, `config_epoch`
   nondecreasing along executions. Sources: writes `sentinel.c:2851`,
   `3104-3107`. Follows from L2 (the promotion write exceeds the old value).
9. **L9 OdownSticky** (exhaust, fairness-gated). Under bounded ask loss
   (peer_fresh cannot stay 0 across two consecutive ask rounds while the
   master is unreachable): once `odown[s]`, it holds until `fo_state[s] > 0`.
   Sources: refresh `sentinel.c:4882-4886` vs expiry `4919-4923`. (Fairness
   expressed as a constraint on `expire_peer` frequency — see §5 V2.)
10. **L10 OldMasterReconfigured** (exhaust, bounded-response under fairness;
     drop to a recon note if the engine lacks the liveness form). After any
     sentinel completes `fo_update_config` to addr a≠0 and `redis[0].up`,
     within bounded steps some sentinel sends `SlaveOf{a}` to `redis[0]`.
     Sources: `sentinel.c:2869-2878`, `2884-2898`.

## 5. Variants with expected verdicts

| variant | change | expected verdict | documents |
|---|---|---|---|
| **V1 partial-views** | `peer_known[S][S]` matrix, set nondeterministically at init (hello discovery lag, `sentinel.c:3042-3093`); majority denominator = known set (`5076` with local `voters`, `5034`) | L6 **FAIL**: two sentinels with disjoint views each tally a "majority" in the same epoch (recon §4 failure mode) | ElectionSafe's full-view precondition |
| **V2 unbounded ask loss** | drop the fairness bound on `expire_peer` (3.7) | L9 **FAIL**: peer flags expire faster than replies land → ODOWN flaps while master stays down (`4919-4923`) | OdownSticky's bounded-loss precondition; the brief's "without connection change" clause |
| **V3 split-brain witness** | add claim `ServingUnique`: never `redis[0].role==MASTER ∧ redis[r≥1].role==MASTER`; keep everything else | **FAIL**: partition sentinels|master → ODOWN → failover completes while old master keeps serving; no fencing exists in sentinel.c (recon §7) | honest replacement for brief claim 4; the counterexample trace is the deliverable |
| **V4 force-failover** | `force=1` start without ODOWN (`sentinel.c:4209-4228`, leadership bypass `5333`) | ladder holds (L6 unaffected: force bypasses the tally, so SinglePromotionPerEpoch is the one to watch — promotion stamped with the forced fo_epoch; two forced failovers at different epochs converge via config gossip) | operator-initiated path |

V3's expected counterexample shape: sentinels lose ping contact with
redis[0] (env flips `up=0` for their observations while `role` stays
MASTER) → SDOWN×3 → asks → ODOWN → election → promotion of redis[1] →
both `role==MASTER`. This is reachable in the *base* model too; V3 just
names the claim that turns it into a verdict.

## 6. Sizing estimate

Per-proc worst-case products (recon §10; reachable space is far smaller
because epochs are shared and flag/FSM combinations are correlated):

| component | product (naive) |
|---|---|
| sentinel[s] ×3 | `current_epoch(3) × sdown(2) × odown(2) × fo_state(7) × fo_epoch(3) × config_epoch(3) × (vote_id·vote_epoch)(4·3) × master_addr(3) × promoted(3) × peers 2×(2·4·3·2) × reconf REPLICAS×4 × eligible 2^R × timers ~2^5` ≈ 10¹⁰ naive → expected reachable ≤ 10⁵–10⁶ |
| redis[i] ×(R+1) | `up(2) × role(2) × master_ptr(4) × link_up(2)` = 32 |
| mailboxes | per ordered pair, per type, cap MSG_CAP: AskReq(3·4·2)=24, AskResp(4·4·2·4·3)=384, Hello(4·3·3·3)=108 → with cap 1–2 and 6 pairs ≈ 10³–10⁶ |

Anchors:
- **smoke** (default block: R=1, EPOCH_CAP=1, MSG_CAP=1): expect
  10⁴–10⁵ states. Command: `bash port/run-model.sh sentinel -- --max-states 400000`.
  Must settle L1–L5, L6/L7/L8 at cap 1, L9, L10.
- **full** (R=2, EPOCH_CAP=2, MSG_CAP=2): target ≤ 4×10⁵ states. If the
  explorer exceeds the cap, shrink MSG_CAP first (lossy+unordered+duplicating
  already subsumes replay multiplicity), then REPLICAS to 1 — never
  EPOCH_CAP below 2 for the full block (overlap across epochs is the
  interesting interleaving, recon §4).
- **prove tier** for L6–L8 (the epoch ladder), per AGENTS.md:
  `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_sentinel.dg`
  Prover-decline risk: the FSM loop (start → … → update_config → start)
  repeats across interleaving points; keep loop-carried state to epochs
  only (the reset at 3.13 clears everything else) so the induction
  hypotheses stay per-epoch. If the prover still declines, that is an
  F-series engine hand-off, not a claim weakening (AGENTS.md standing rule).

DESIGN-COMPLETE
