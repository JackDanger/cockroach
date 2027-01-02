# Design — Redis Cluster bus: gossip epochs, PFAIL→FAIL quorum, slot ownership (`danger/redis_cluster_bus.dg`)

**status:** design-complete · **target:** `danger/redis_cluster_bus.dg` · **recon:** `docs/recon/cluster_bus.md` (RECON-COMPLETE)
**sources:** redis @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`, `src/cluster_legacy.c`, `src/cluster_legacy.h`

## 0. Scope and named abstractions (read before the model)

Modeled: bus epoch machinery (currentEpoch ratchet, configEpoch adoption/bump/collision), slot-ownership rebinding under strict epoch order, UPDATE repair, PFAIL→FAIL weak quorum with report expiry, FAIL clearing rules, election vote/epoch mechanics (start, vote-once, slot-epoch guard, quorum win, slot claim), master↔slave role flips that ride on epochs, ping/pong liveness drivers.

Named abstractions (each a deviation from source, with reason):

1. **Fixed population, fixed shard map.** NODES nodes; masters and replicas assigned at init (smoke: M0,M1 masters, R replica of M0). MEET/handshake/FORGET/blacklist excluded (recon §9.5). `clusterState.size` (masters with slots, `cluster_legacy.c:5517-5533`) is a **param-derived constant** `SIZE = MASTERS`, since slot counts never drop a master to zero in the modeled shard map except via election win, which preserves it.
2. **Gossip folded into Ping flags.** The gossip section (`cluster_legacy.h:117-127`) is modeled as two bitmaps on Ping/Pong: `pfail_of`, `fail_of` — the only gossip content the claims read (`cluster_legacy.c:2239-2257`). Addresses, pong-times, extensions dropped (recon §9.6, §9.13).
3. **Time as booleans + timeout transitions.** `ping_sent/pong_received/data_received` become `ping_outstanding[m]` and `pong_fresh[m]`; cron's timeout checks (`cluster_legacy.c:5176-5199`) become a nondeterministic `timeout(m)` transition enabled when `ping_outstanding`. Failure-report TTL (`cluster_legacy.c:1445-1469`) becomes `report_fresh` booleans with an expiry transition. FAIL undo window (`cluster_legacy.c:1993-2007`) becomes `fail_undo_ready` with nondeterministic set. The event-loop scheduler subsumes wall-clock (recon §9.2).
4. **Reports as counts, not sets.** `fail_reports` list → per-(observer,subject) count of distinct *master* reporters, 0..QUORUM, plus freshness bit. Add is idempotent per reporter (`cluster_legacy.c:1415-1443`); a bitmap per reporter is the prove-tier refinement. Count semantics preserve the quorum threshold, which is all C3 reads.
5. **Slots as per-node owner+epoch arrays.** `server.cluster->slots[j]` + owner `configEpoch` → `owner[S] ∈ 0..NODES (NODES = NONE)` and `owner_epoch[S]`. `owner_not_claiming_slot` (`cluster_legacy.h:356-360`) kept as a per-slot bit since it feeds `isSlotUnclaimed` (`cluster_legacy.c:118-120`) and UPDATE masking (`cluster_legacy.c:4169-4172`). `importing_slots_from[j]` is a **constant per-slot environment bit** (recon §9.1) — it only ever *blocks* rebind (`cluster_legacy.c:2481`).
6. **PONG = Ping with `is_pong` set.** Identical wire format and processing except liveness bookkeeping (`cluster_legacy.c:3262-3282`); one message type, one flag.
7. **Sender id as payload.** Unordered mailboxes forget senders (`~/danger/docs/syntax.md` "Claims about messages"; `from` refused on unordered). Every message carries `from_id`; AuthAck also `to_id` (mirrors directed send `cluster_legacy.c:4275-4284`).
8. **No crash/restart in v1.** Persisted set (currentEpoch, lastVoteEpoch, configEpochs, slots, slaveof — `cluster_legacy.c:589,657-664,695-699`) named for a `crash` variant; v1 nodes are immortal, link loss is the fault model.
9. **UPDATE is point-to-point, UPDATE-all folded.** Redis sends one UPDATE for the first stale slot found (`cluster_legacy.c:3455-3459` `break`); the model may send UPDATE for any stale slot nondeterministically — a superset of behaviors, safe for safety claims.
10. **`clusterBeforeSleep` batching folded.** Deferred save/broadcast flags (`cluster_legacy.c:5300-5302`) are ordering details inside one atomic node step; sends happen in the same transition as the state change (PONG broadcast = Ping to all, `cluster_legacy.c:4081-4113`).

Out of scope (recon §9): migration state machines, manual-failover offset handshake, replica migration, pub/sub & module messages, client redirection/data plane, wire parsing, admin epoch resets.

## 1. Params

    param NODES:     usize = 3;   // M0,M1 masters; R replica of M0 (fixed shard map, §0.1)
    param MASTERS:   usize = 2;   // nodes 0..MASTERS-1 are masters; QUORUM = MASTERS/2+1
    param SLOTS:     usize = 1;   // slot 0 owned by M0 at init (slot 1 by M1 when SLOTS=2)
    param EPOCH_CAP: u64  = 2;    // bound on currentEpoch/configEpoch (u16 in model block)

Model blocks:

    model           { NODES = 3; MASTERS = 2; SLOTS = 1; EPOCH_CAP = 2;
        constraint NODES == MASTERS + 1; constraint MASTERS >= 2; constraint SLOTS <= 2; constraint EPOCH_CAP <= 4; }
    model quorum3   { NODES = 4; MASTERS = 3; SLOTS = 2; EPOCH_CAP = 3; ...same constraints... }  // C6/C7 interplay
    model audit     { NODES = 3; MASTERS = 2; SLOTS = 1; EPOCH_CAP = 2; ... }                    // reduced for `danger audit`

`QUORUM = MASTERS/2 + 1` (= 2 at smoke, matching `(size/2)+1` at `cluster_legacy.c:1945,4595`). EPOCH_CAP is a liveness fence, not a correctness bound: transitions that would exceed it are disabled (epoch exhaustion is a modeled deadlock, surfaced as such); C7's unbounded statement is prove-tier.

## 2. State

    machine node[n in 0..NODES] daemon mailbox<Msg, reply Msg>(unordered, lossy, duplicating) { ... }

`lossy` subsumes link drop/reconnect (`cluster_legacy.c:5128-5142`); `duplicating` subsumes retransmit-after-reconnect; `unordered` subsumes cross-pair reorder.

### 2.1 Epoch state (durable in source; no crash in v1)

| model var | source | citation |
|---|---|---|
| `cur_epoch: u16` (0..EPOCH_CAP) | `clusterState.currentEpoch` | `cluster_legacy.h:306`; ratchet `cluster_legacy.c:3084-3085`; bumps `:1764,1832,4757` |
| `last_vote_epoch: u16` | `lastVoteEpoch` | `cluster_legacy.h:351`; guard `:4338`; set `:4393` |
| `cfg_epoch[n]: u16` (view of each node incl. self) | `clusterNode.configEpoch` | `cluster_legacy.h:271`; adopt-if-greater `:3087-3088`; election stamp `:4771-4777`; demotion stamp `:3321` |

### 2.2 Topology & slot view

| model var | source | citation |
|---|---|---|
| `is_master[n]: bool`, `slaveof[n] ∈ 0..NODES ∪ {NONE}` | flags + `slaveof` | `cluster_legacy.h:67-68,278-281`; flips `:2413-2427,3295-3365,5620-5680` |
| `owner[s] ∈ 0..NODES ∪ {NONE}`, `owner_epoch[s]: u16` | `slots[j]` + owner `configEpoch` | `cluster_legacy.h:318`; add/del `cluster_legacy.c:5395-5425`; rebind `:2512-2513` |
| `not_claiming[s]: bool` | `owner_not_claiming_slot` | `cluster_legacy.h:356-360`; set `:2530`; clear `:2482,5401,5417` |
| `importing[s]: bool` (const env bit) | `importing_slots_from[j] != NULL` | guard only: `cluster_legacy.c:2481` |

### 2.3 Failure-detection state

| model var | source | citation |
|---|---|---|
| `pfail[m], fail[m]: bool` (m ≠ self) | peer node flags | `cluster_legacy.h:69-70`; PFAIL set `:5184-5199`; FAIL set `:1963-1965,3399-3404`; clears `:3267-3274,1975-2008` |
| `reports[m] ∈ 0..QUORUM`, `reports_fresh[m]: bool` | `fail_reports` + TTL cleanup | `cluster_legacy.h:101-105`; add `:1415-1443,2241-2247`; del `:1472-1493,2249-2255`; TTL `:1445-1469`; count `:1495-1498` |
| `ping_outstanding[m], pong_fresh[m]: bool` | `ping_sent/pong_received/data_received` | `cluster_legacy.h:283-285`; send `:3996`; recv `:3262-3264,3074` |
| `fail_undo_ready[m]: bool` | undo window `2*node_timeout` | `cluster_legacy.c:1993-2007` (CLUSTER_FAIL_UNDO_TIME_MULT `cluster_legacy.h:29`) |

### 2.4 Election state (replica-side)

| model var | source | citation |
|---|---|---|
| `auth_epoch: u16`, `auth_sent: bool`, `granters: bitmap(MASTERS)` | `failover_auth_epoch/_sent/_count` | `cluster_legacy.h:343-347`; start `:4756-4768`; ACK `:3416-3429`; win `:4770-4790`; reset on epoch claim `:3090-3106` |
| `voted_cooldown[m]: bool` (per master m, voter-side) | `voted_time` rate guard | `cluster_legacy.c:4363-4371,4394` |

### 2.5 Network messages

    enum Msg {
        Ping    { from_id: u16, is_pong: bool, cur_epoch: u16, cfg_epoch: u16,
                  claims_master: bool, master_id: u16,              // hdr slaveof==NULL ? self : slaveof (cluster_legacy.c:3079,3884-3889)
                  claims: [bool; SLOTS],                            // hdr myslots (cluster_legacy.h:210)
                  pfail_of: u16, fail_of: u16 },                    // gossip bitmaps (§0.2)
        Fail    { from_id: u16, about_id: u16 },                    // cluster_legacy.c:4140-4153
        Update  { from_id: u16, about_id: u16, cfg_epoch: u16,
                  claims: [bool; SLOTS] },                          // cluster_legacy.c:4155-4176 (claims pre-masked by not_claiming)
        AuthReq { from_id: u16, cur_epoch: u16, cfg_epoch: u16,
                  claims: [bool; SLOTS], force_ack: bool },         // cluster_legacy.c:4262-4273
        AuthAck { from_id: u16, to_id: u16, cur_epoch: u16 },       // cluster_legacy.c:4275-4284
    }

### 2.6 Aux / ghost

| aux | purpose |
|---|---|
| `ever_fail_quorum[m]: bool` | C3 certificate: set when any node sets FAIL[m] having observed QUORUM fresh master reports (`cluster_legacy.c:1953-1966`); FAIL-via-message asserts the chain |
| `won_epoch[n]: u16` | election bookkeeping for the ladder (L5) |

## 3. Procs / transitions (each cites `cluster_legacy.c:line`)

One machine per node; `receive` arms + a cron `else` arm (timeout, always enabled per `~/danger/docs/syntax.md` "Blocking and timeouts"). All node-local steps are atomic — true to the single-threaded event loop (recon §1).

### 3.1 `receive Ping` (is_pong=false or true; shared header processing)

1. `cur_epoch = max(cur_epoch, msg.cur_epoch)` — `:3081-3085`. **(C1 assert: never decreases)**
2. If `msg.cfg_epoch > cfg_epoch[from_id]`: adopt `cfg_epoch[from_id] = msg.cfg_epoch` (`:3086-3088`); if I have a pending election with `auth_epoch <= msg.cfg_epoch` and sender claims master: clear election (`:3090-3106`).
3. If `is_pong`: `ping_outstanding[from_id] = false; pong_fresh[from_id] = true` (`:3262-3264`); if `pfail[from_id]`: clear it (`:3267-3274`); else if `fail[from_id]`: apply clear rules — clear if subject is slotless-master-or-replica in my view, or if `fail_undo_ready[from_id]` and I still attribute its slots to it (`:1975-2008`).
4. Role arms: if `claims_master` and not `is_master[from_id]` in my view → promote view (`:2413-2427`). If not `claims_master` and `is_master[from_id]` in my view → demotion arm: **stale drop** if `cfg_epoch[from_id] > msg.cfg_epoch` → drop rest of packet (`:3303-3317`); else move any slots I attribute to `from_id` onto `master_id`, set `cfg_epoch[master_id] = msg.cfg_epoch` (`:3319-3321`), mark `from_id` replica of `master_id` (`:3353-3360`).
5. Slot update: if sender (or its master) is master in my view and `claims` differs from my attribution for it → per slot s where `claims[s]`:
   - if `owner[s] == from_master`: `not_claiming[s] = false` (`:2480-2483`);
   - else if `importing[s]`: skip (`:2481`);
   - else if `owner[s] == NONE or not_claiming[s] or owner_epoch[s] < msg.cfg_epoch`: rebind — `owner[s] = from_master; owner_epoch[s] = msg.cfg_epoch; not_claiming[s] = false` (`:2486-2517`, unclaimed def `:118-120`). **(C2/C5 guard: strict `>`)**
   - where not `claims[s]` and `owner[s] == from_master`: `not_claiming[s] = true` (`:2519-2531`).
   - If all my (or my master's) slots moved to sender: `slaveof = sender` (demote, `:2562-2604` → `clusterSetMaster` `:5620-5680`). **(C6: only reached via epoch-greater rebind)**
6. UPDATE repair: if sender claims s while `owner_epoch[s] > msg.cfg_epoch` and owner ≠ NONE/sender → send `Update{about: owner[s], cfg_epoch: owner_epoch[s], claims: owner[s]'s slots masked by not_claiming}` to sender (`:3438-3463`, masking `:4169-4172`).
7. Epoch collision: if both masters and `msg.cfg_epoch == my cfg_epoch[self]` and `from_id > self_id` → `cur_epoch++; cfg_epoch[self] = cur_epoch`; broadcast Ping (`:3466-3472` → `:1825-1846`; smaller-ID yields, `:1830` memcmp).
8. Gossip reports: for each master g with bit in `pfail_of|fail_of` (g ≠ self, known): if I'm... the *sender* being a master gates report add (`:2239-2241`): `reports[g] = min(QUORUM, reports[g]+1)` if not already counted from this sender (count model: track per-sender-per-subject bit), `reports_fresh[g] = true`; then quorum check (§3.6) (`:2241-2247`). Bits absent → remove sender's report (`:2249-2255`).
9. Reply: if not `is_pong` → send `Ping{is_pong: true, ...my header...}` to `from_id` (`:3167-3168`).

### 3.2 `receive Fail`

If `about_id ≠ self` and not already `fail[about_id]`: set `fail[about_id]`, clear `pfail[about_id]` (`:3391-3413`). **(C3 assert: `ever_fail_quorum[about_id]` already set — the sender's certificate chains.)**

### 3.3 `receive Update`

Let `a = about_id`. If `cfg_epoch[a] >= msg.cfg_epoch`: drop (`:3555`). Else: if `a` is replica in my view → promote view (`:3557-3558`); `cfg_epoch[a] = msg.cfg_epoch` (`:3560`); run §3.1-step-5 rebind with claims from the message (`:3565-3573` → `:2441`). **(C5: no resurrect — drop-if-not-newer plus strict-> rebind.)**

### 3.4 `receive AuthReq` (I am a master with slots, else ignore — `:4314`)

Deny unless all hold: `msg.cur_epoch >= cur_epoch` (`:4328`); `last_vote_epoch < cur_epoch` (i.e. not yet voted this epoch, `:4338-4344`); sender is replica of a master I flag FAIL, or `force_ack` (`:4351-4361`); not `voted_cooldown[sender's master]` (`:4363-4371`); for every claimed slot s: `owner[s] == NONE or owner_epoch[s] <= msg.cfg_epoch` (`:4373-4385`).
On grant: `last_vote_epoch = cur_epoch`; `voted_cooldown[master] = true`; send `AuthAck{to_id: from_id, cur_epoch}` (`:4393-4398`). **(C1/L4: vote-once per epoch.)**

### 3.5 `receive AuthAck` (I am a replica with `auth_sent`)

If `to_id == self`, sender is a master with slots in my view, and `msg.cur_epoch >= auth_epoch`: add sender to `granters` (`:3416-3429`). If `|granters| >= QUORUM`: win — `cur_epoch = max(cur_epoch, auth_epoch)` already holds; `cfg_epoch[self] = auth_epoch` if greater (`:4771-4777`); become master; claim every slot of my former master: for each, `owner[s] = self; owner_epoch[s] = cfg_epoch[self]` (`:4770-4790` → `:4549-4566`); broadcast Ping (`:4573-4575`).

### 3.6 Cron arm (else/timeout — the `clusterCron` drivers, `:5044-5253`)

Nondeterministic choice among:
- **tick_ping(m)**: if link-live and not `ping_outstanding[m]` and not `pong_fresh[m]`: send Ping to m, `ping_outstanding[m] = true` (`:5144-5154`, `:3996`; random-ping `:5086-5101` folded in).
- **timeout(m)**: if `ping_outstanding[m]` and not `pong_fresh[m]`: if not `pfail/fail[m]` → set `pfail[m]` (`:5176-5199`); then quorum check.
- **quorum_check(m)**: if `pfail[m]` and not `fail[m]` and `reports[m] + (I am master ? 1 : 0) >= QUORUM`: clear pfail, set `fail[m]`, set `ever_fail_quorum[m]`, broadcast `Fail{about: m}` (`:1943-1973`, threshold `:1945`, broadcast `:4140-4153`).
- **report_expire(m, g)**: `reports_fresh`-based decrement (`:1445-1469`).
- **undo_window(m)**: set `fail_undo_ready[m]` nondeterministically after FAIL (`:1993-2007`).
- **cooldown_clear(m)**: clear `voted_cooldown[m]` (`:4363` time guard expiry).
- **start_election** (replica whose `slaveof` is FAIL-flagged, `:4598-4620`): `cur_epoch++; auth_epoch = cur_epoch; auth_sent = true; granters = {}`; broadcast AuthReq with my claims = master's slots and `cfg_epoch = cfg_epoch[master]` (`:4756-4768`).
- **bump_unilateral** (master, env-triggered: models SETSLOT-close/BUMPEPOCH/TAKEOVER callers, recon §3.7): if `cfg_epoch[self] == 0 or cfg_epoch[self] < max over views` → `cur_epoch++; cfg_epoch[self] = cur_epoch`; broadcast Ping (`:1758-1781`).
- **pong_stale(m)**: clear `pong_fresh[m]` (models ping interval elapsing, `:5144-5150`).

### 3.7 Environment

None beyond §3.6's `bump_unilateral` and `importing[s]` const bits. No admin epoch resets, no node removal (recon §9.5, §9.11).

## 4. Invariant ladder (lowest lemma first)

Prove in declaration order; each lemma is declared below the ones it uses (`docs/PORT-COOKBOOK.md` §1).

1. **L1 `epoch_recv_mono`** — `cur_epoch` never decreases: all writes are `max()` (§3.1.1) or `++` (§3.1.7, §3.6 start_election/bump). Cites `:3084,1764,1832,4757`.
2. **L2 `cfg_epoch_mono`** — `cfg_epoch[x]` at any node never decreases: adopt-if-greater (§3.1.2, `:3087`), UPDATE drop (§3.3, `:3555`), election stamp guarded by `if greater` (§3.5, `:4771-4777`), collision/bump set to fresh `cur_epoch` (§3.1.7/§3.6, `:1832-1833,1764-1765`).
3. **L3 `slot_epoch_mono`** — `owner_epoch[s]` at any node never decreases, and owner changes only with strict increase: single rebind guard (§3.1.5, `:2491-2492`) + demotion-arm stale drop (§3.1.4, `:3303-3317`) + election win claims under fresh epoch (§3.5). Uses L2. **This is C2/C5.**
4. **L4 `vote_once_per_epoch`** — per master, `AuthAck` sent at most once per epoch; `last_vote_epoch` monotone (§3.4, `:4338,4393`). Uses L1.
5. **L5 `election_epoch_fresh`** — an election won at epoch e implies a QUORUM of masters each saw every claimed slot's owner epoch ≤ the candidate's advertised epoch and voted exactly once at e (§3.4 slot guard `:4373-4385` + quorum intersection + L4); therefore the winner's `cfg_epoch = auth_epoch` strictly exceeds the prior shard master's epoch as seen by that quorum. Uses L2, L4.
6. **L6 `fail_needs_quorum`** — `fail[m]` at any node ⇒ `ever_fail_quorum[m]`: local set requires the count (§3.6, `:1953-1966`); FAIL-message set asserts the certificate (§3.2, `:3399-3404`). Plus stability: `fail[m]` of a slot-owning master is not cleared before `fail_undo_ready[m]` while `owner` of its slots is unchanged (§3.1.3, `:1993-2007`). **This is C3.**
7. **L7 `no_dual_claim`** (top) — for any node view, slot s, epoch e: `owner[s] = X ∧ owner_epoch[s] = e` implies no node has `owner[s] = Y ≠ X ∧ owner_epoch[s] = e`. Equal epochs for one slot arise only from (a) same election (same winner), (b) unilateral bump collision — dissolved by collision resolution which strictly orders by node ID (§3.1.7, `:1825-1846`) while L3 forbids sideways rebind. Uses L3, L5. **This is C7.**
8. **C4 `gossip_liveness`** (`leads_to`, fairness: fair lossy delivery) — `ping_outstanding(n,m)` ⇒ eventually (`pong_fresh(n,m)` clearing any PFAIL) or (`pfail(n,m)` and, if master-quorum reports arrive, `fail(n,m)`). Cites `:5144-5154,5176-5199,3262-3282`. No removal modeled (recon §7).

Proof discipline: per-claim `danger check F --only CLAIM` while iterating; L1–L3 must pass smoke exhaust before L4+ is attempted; C4 runs under `danger check` with the liveness tier; the full ladder goes to `danger prove` for epoch-cap-free C7 (`DANGER_PROVE_WORK=1000000000`).

## 5. Variants (expected verdicts)

| variant | change | expected | why |
|---|---|---|---|
| `v_rebind_ge` | rebind guard `owner_epoch[s] <= msg.cfg_epoch` (drop strictness, `:2492`) | **FAIL** L3/C2 | stale Ping rebinds slot to old owner after partition heals — the exact `:3438-3449` scenario |
| `v_update_no_guard` | drop `:3555` stale-UPDATE drop | **FAIL** L2/L3 | delayed UPDATE resurrects old owner/epoch |
| `v_no_stale_drop` | demotion arm without `:3303-3317` stale drop | **FAIL** L3 | reordered packet re-runs an old master→slave handoff, regressing owner epoch |
| `v_reuse_epoch` | election win keeps master's old cfg_epoch (skip `:4771-4777`) | **FAIL** L7 | two masters serve same slot under same epoch |
| `v_vote_no_slot_guard` | skip `:4373-4385` slot-epoch check in vote grant | **FAIL** L7 via L5 | stale replica wins with epoch not covering current owners |
| `v_vote_twice` | drop `last_vote_epoch` guard (`:4338`) | **FAIL** L5 (vote-once) → L7 | two candidates both reach quorum at one epoch |
| `v_fail_no_quorum` | FAIL on PFAIL alone (skip `:1953-1956`) | **FAIL** L6 | single observer fails a node — quorum is load-bearing |
| `v_fail_undo_early` | clear FAIL of slot-owning master without undo window (`:1993-2007`) | **FAIL** L6 stability | FAIL→serving flap while reports unstale |
| `v_collision_off` | disable §3.1.7 collision bump | **FAIL** L7 (with `bump_unilateral` enabled) | two unilateral bumps can land on the same epoch for the same slot |
| `v_reliable` | mailbox without `lossy` | **PASS** all (sanity) | loss is not required for safety; liveness trivially holds |

## 6. Sizing projection + smoke

### 6.1 Estimate (from recon §10)

Raw per-node product at smoke (N=3, MASTERS=2, S=1, E=2): ≈ 2×10⁸ (epochs 3³ × topology 6 × slot view 24 × fail view 16 × reports 9 × ping 16 × election 24); raw 3-node product ≈ 10²⁵ — nominally prove-tier by the cookbook >2²¹ rule (`docs/PORT-COOKBOOK.md` §2). But the correlations are the claims themselves (L1–L3 prune epoch combinations; reports ⊆ pfail views; owner_epoch = cfg_epoch[owner]); with the ladder declared, reachable states at smoke are expected **10⁵–10⁶**, dominated by mailbox contents (5 types × small payloads × 6 directed boxes). This matches the brief's ~100k-state smoke target.

- **Exhaust tier**: smoke block only — `bash port/run-model.sh cluster_bus -- --max-states 400000` (engine env per cookbook: `DANGER_STATE_MEMORY_MB` 8192 unloaded / ≤2048 loaded).
- **Growth**: `quorum3` block (N=4, MASTERS=3, S=2, E=3) for genuine 2-of-3 quorums and C6/C7 interplay — exhaust only if smoke lands ≤10⁵; else straight to prove.
- **Prove tier**: `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_cluster_bus.dg` — required for L7 free of EPOCH_CAP and for any N≥5.
- **Syntax turns**: `danger fast danger/redis_cluster_bus.dg` before any check.

### 6.2 Claim-to-tier map

| claim | smoke exhaust | prove |
|---|---|---|
| L1–L3 (C1, C2/C5) | ✅ primary | ✅ (epoch chains) |
| L4, L6 (C3) | ✅ | ✅ |
| L5, L7 (C7) | ✅ smoke-only content | ✅ **real content lives here** |
| C4 liveness | ✅ leads_to + fairness | optional |

## 7. References

- Recon of record: `docs/recon/cluster_bus.md` (structures, cites, modeled-away list, raw sizing).
- Cookbook: `docs/PORT-COOKBOOK.md` (sizing rule, lemma order, engine env).
- Failover brief owns: migration state machines, manual failover offsets, election data-freshness — this model's election arm covers **vote/epoch mechanics only**.

DESIGN-COMPLETE
