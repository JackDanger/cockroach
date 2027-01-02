# Valkey drift check — Sentinel (failure detection + leader election + failover FSM)

**target pin:** valkey @ `cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout `/home/termag/termag/projects/redis/valkey`, verified `git log -1` = pin, clean tree)
**recon of record:** `docs/recon/sentinel.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`)
**model:** `danger/redis_sentinel.dg`
**method:** unified diff of `redis/src/sentinel.c` vs `valkey/src/sentinel.c` (~6.9k diff lines) + function-by-function re-verification of every recon §11 citation against the valkey tree.

## 1. FILE MAP

| redis file (recon cites) | valkey file | drift size |
|---|---|---|
| `src/sentinel.c` (the only file the recon cites; recon §scope: "there is no `src/sentinel.h`") | `src/sentinel.c` — **not renamed** | 5701 → 5560 lines; ~6910-line unified diff, of which the large majority is mechanical rename churn (`master`→`primary`, `slave`→`replica`, `SRI_MASTER*`→`SRI_PRIMARY*`, `hiredis`→`libvalkey`, `redisAsyncContext`→`valkeyAsyncContext`, formatting). Real semantic additions: coordinated failover (`SRI_COORD_FAILOVER`, `master_failover_state` INFO field, `sentinelFailoverTo`/`sentinelFailoverSendFailover`, `sentinelKillClients`, `sentinelPubSubHelloNewPrimary`, direct `SENTINEL PUBLISH` hello path) ≈ 250 new lines; removals: TLS-identity verification (`tls_verify_hostnames`, `sentinelTLSVerifyCallback` plumbing) and redis-side config-injection guards, both out of model scope. |

Rename notes for the FILE MAP convention: sentinel.c kept its name; none of the redis→valkey file renames (`iothread.c`→`io_threads.c`, `dict.c`→`hashtable.c`) or new siblings (`cluster_migrateslots.c`, `lrulfu.c`) touch this subsystem — the recon cites no file outside `src/sentinel.c`.

## 2. SEMANTIC DELTAS

### 2.1 Cosmetic renames (no claim impact)

`SRI_MASTER→SRI_PRIMARY` (valkey `sentinel.c:64`), `SRI_SLAVE→SRI_REPLICA` (65), `SRI_MASTER_DOWN→SRI_PRIMARY_DOWN` (68), `SRI_MASTER_REBOOT→SRI_PRIMARY_REBOOT` (80), failover-state names `SELECT_SLAVE→SELECT_REPLICA`, `SEND_SLAVEOF_NOONE→SEND_REPLICAOF_NOONE`, `RECONF_SLAVES→RECONF_REPLICAS` (112-118), struct `sentinelRedisInstance→sentinelValkeyInstance` (192), `slaves→replicas` dict (231), `promoted_slave→promoted_replica` (259), hiredis→libvalkey throughout. Wire compat preserved: asks are still sent as `is-master-down-by-addr` (`sentinel.c:4696`) and the handler accepts both spellings (`3936-3937`); `sentinelSendReplicaOf` still maps the `SLAVEOF` command name on the wire (`4993`). Hello channel name unchanged (`"__sentinel__:hello"`, 101). **All model claims unaffected.**

### 2.2 NEW behavior: coordinated failover (server-side FAILOVER integration)

Valkey adds a second promotion path alongside the classic ODOWN-driven one:

- New flag `SRI_COORD_FAILOVER` (`sentinel.c:81`) and per-instance `monitored_instance_failover_state` parsed from a new INFO field `master_failover_state:` (`2626-2633`; states `NS`/`NO_FAILOVER`/`FAILOVER` at 143-147).
- New admin form `SENTINEL FAILOVER <name> COORDINATED` (`4005-4047`): refuses if the primary doesn't report FAILOVER support (`4016-4019`), forces `SRI_S_DOWN`, calls `sentinelStartFailover` (epoch allocation unchanged, `5024`), sets `SRI_COORD_FAILOVER`, and — unlike the plain form which sets `SRI_FORCE_FAILOVER` and skips election (`4042-4045`) — **runs the real leader election** via a forced ask round (`4041`, `SENTINEL_ASK_FORCED` at 149/4691-4692).
- FSM dispatch: state `SEND_REPLICAOF_NOONE` branches on `SRI_COORD_FAILOVER` (`5423-5428`) to `sentinelFailoverSendFailover` (`5222-5249`), which sends `CLIENT PAUSE WRITE` + `FAILOVER TO <promoted> TIMEOUT <t>` **to the still-up old primary** (`sentinelFailoverTo`, 4842-4890) instead of `REPLICAOF NO ONE` to the promoted replica. Abort exit preserved (`5228-5231`, needs ≥1s of failover_timeout left).
- Promotion still observed, not acknowledged, via INFO role change (`2663-2667`), stamping `config_epoch = failover_epoch` (`2674`), → RECONF_REPLICAS, forced hello (`2688`) — identical to redis. Coordinated adds `sentinelKillClients` on old primary and promoted replica (`2681-2684`).
- Hello suppression: sentinels do not publish hellos to an instance while a coordinated failover is before/at WAIT_PROMOTION or the instance reports `master_failover_state:...` in progress (`3150-3155`) — client writes are paused there, so PUBLISH would block.
- `sentinelSendReplicaOf` prepends `FAILOVER ABORT` inside the MULTI when the target reports a stuck failover (`4981-4987`).
- New stuck-failover repair: a replica reporting `master_failover_state` in progress for > failover_timeout gets `REPLICAOF <primary>` (`+fix-slave-config`) (`2702-2713`).

**Claim impact:**
- **ElectionSafe — HOLDS.** Coordinated failover allocates `failover_epoch = ++current_epoch` (`5024`) and must win the same `sentinelGetLeader` majority+quorum tally (`4826-4827`). The election core is untouched.
- **SinglePromotionPerEpoch — HOLDS for sentinel-driven failovers; scope caveat widened.** Valkey also lets an operator issue `FAILOVER` *directly on a primary* (no sentinel involved): the primary pauses writes, waits for the replica to catch up, and hands off — promoting a replica with **no config-epoch stamp**. Sentinels only observe this via `master_failover_state` and repair stragglers. Mutual exclusion for that path rests on the primary's write pause + replication-offset handshake, not sentinel epochs. The model's claim remains true of the modeled (sentinel-driven) system; the drift is named here for the record, as was done for sysadmin role changes in recon §9.
- **FsmExit / AbortWindow — HOLD.** Every FSM state still has a timer/observation exit; the abort window assert is unchanged (`serverAssert(ri->failover_state <= SENTINEL_FAILOVER_STATE_WAIT_PROMOTION)`, `5441`).
- **SplitBrainPossible (V3, expected FAIL) — verdict unchanged.** The classic ODOWN path still has no fencing (nothing fences an unreachable old master). The coordinated path actually *narrows* the split-brain write window (`CLIENT PAUSE WRITE` on the old primary, `4858-4863`) — a fencing improvement, but only for coordinated failovers initiated while the primary is up.
- **OldMasterReconfigured — HOLDS, strengthened on the coordinated path:** the old primary demotes itself via the FAILOVER handshake and its clients are killed (`2681-2684`), in addition to the unchanged `+convert-to-slave` (`2692-2699`) and `+fix-slave-config` (`2715-2730`, `2702-2713`) repair paths.

### 2.3 ODOWN peer-flag expiry moved into the quorum check

Redis expired `SRI_MASTER_DOWN` + peer votes inside `sentinelAskMasterStateToOtherSentinels` (redis `4919-4923`). Valkey moved expiry into `sentinelCheckObjectivelyDown` itself (`4603-4611`), so stale replies are expired **even when the primary is healthy, before counting** (comment 4603-4604); the redis ask function early-returned when not SDOWN, letting flags linger. The freshness rule is identical (`> sentinel_ask_period * 5`, `4606`), the count/quorum/weak-quorum disclaimer are unchanged (`4597-4601`, `4611-4628`).
**OdownQuorum — HOLDS (slightly strengthened: fewer stale flags counted). OdownSticky — HOLDS (refresh path `4646-4650` vs expiry `4603-4611` unchanged in kind; V2 unbounded-loss variant still expected FAIL by the same expiry mechanism).** Model cite for `expire_peer` moves: redis `4919-4923` → valkey `4603-4609`.

### 2.4 Hello-processing hardening

- Epoch tokens are validated as unsigned (`string2ull`, `2857-2860`) — a negative token can no longer wrap into a huge `current_epoch`.
- Config-apply condition extended (`2928-2953`): guard is still strictly `primary->config_epoch < primary_config_epoch` (`2930`); a same-address hello now bumps `config_epoch` *without* a reset; a pub/sub hello naming a different address is applied only if it matches a known replica (`sentinelPubSubHelloNewPrimary`, `2932`), and then the replica's own address is used (`2937-2945`). Non-pubsub hellos are exempt (`2932`).
- New direct delivery path: `SENTINEL PUBLISH __sentinel__:hello ...` accepted from sentinel clients (`sentinelPublishCommand`, `4510-4524`, `via_pubsub=false`).

**ConfigEpochMonotone — HOLDS** (writes still only at promotion `2674` and hello strictly-greater `2930-2933`; reset-on-apply `2945` → `sentinelResetPrimaryAndChangeAddress` `1625-1681` unchanged in kind). **ConfigConverges — HOLDS** (the extra same-address bump only accelerates convergence; the model's lossy unordered broadcast bus subsumes the new direct-PUBLISH path). No model change; the recon's `3104` guard cite maps to valkey `2930-2931`.

### 2.5 Removed / out-of-scope changes

- TLS peer-identity verification (`tls_verify_hostnames`, link `tls_identity_err` plumbing) removed — recon §9.7 already modeled TLS away.
- `sentinelStringContainsControlChars` / config-arg quoting helpers dropped (valkey took a different config-rewrite hardening: config-file writability/temp-file preflight, `532-570`) — recon §9.9/§9.10 scope.
- `SENTINEL FAILOVER` gained pre-checks (no-suitable-replica `4029-4031`, unsupported-coordinated `4016-4019`) — admin path, modeled as nondeterministic start per recon §9.10.

### 2.6 Claim-by-claim valkey citations (all re-verified against the pin)

| claim (recon §8) | verdict under valkey | valkey `src/sentinel.c` cites |
|---|---|---|
| 1 VoteOncePerEpoch | **HOLDS** | guard `4725` (`leader_epoch < req_epoch && current_epoch <= req_epoch`), record `4726-4731`, epoch bump `4718-4723` |
| 2 ConfigEpochLtCurrent | **HOLDS** | `failover_epoch = ++current_epoch` `5024`; promotion stamp `2674`; hello bump `2919-2924`/`2930-2933` |
| 3 ElectionSafe | **HOLDS** (coordinated failover uses the same election, §2.2) | vote-once `4725`; tally peer votes at current epoch `4790-4792`; voters `4784`; majority+quorum `4826-4827`; leader check `5175-5178`; server-side-FAILOVER caveat named in §2.2 |
| 4 OdownQuorum | **HOLDS** (strengthened, §2.3) | count `4603-4611`; set `4613-4623`; clear `4624-4628`; isdown gated on replier SDOWN+!tilt `3968`; weak-quorum comment `4597-4601` |
| 5 OdownSticky (+V2) | **HOLDS** (V2 still expected FAIL) | refresh `4646-4650`; expiry `4603-4609`; ask cadence gate `4691-4692` |
| 6 FsmExit | **HOLDS** | exits: WAIT_START `5189-5194`; SELECT_REPLICA `5207-5209`; SEND_REPLICAOF_NOONE `5259-5262` + coordinated `5228-5231`; WAIT_PROMOTION `5282-5285`; RECONF `5310-5315`/`5316-5322`; UPDATE_CONFIG deferred `5502-5509`; dispatch `5415-5431` (UPDATE_CONFIG absent from switch, same as redis) |
| 7 AbortWindow | **HOLDS** | assert `5441`; promotion stamp `2674-2680`; detect-end/force-end `5288-5347` |
| 8 SinglePromotionPerEpoch | **HOLDS** for sentinel-driven failovers (§2.2 caveat: primary-side `FAILOVER` promotes without an epoch) | stamp `2674`; one failover per primary at a time `5046-5047` |
| 9 ConfigEpochMonotone | **HOLDS** (§2.4) | writes `2674`, `2930-2933`; no error-restore path anymore — reset-on-apply `2945` → `1625-1681` (unresolvable addr → reset to replica's own address, `2937-2945`) |
| 10 OldMasterReconfigured | **HOLDS** (strengthened on coordinated path, §2.2) | convert-to-slave `2692-2699`; fix-slave-config `2715-2730`; stuck-failover fix `2702-2713`; old primary re-added as replica `1651-1654` |
| 11 SplitBrainPossible (V3, expected FAIL) | **verdict unchanged** | no fencing on the classic path; coordinated path pauses old-primary writes `4858-4863` (window narrowed, not eliminated) |

Unchanged mechanics re-verified (recon §11 spot cites → valkey): failover-state enum `112-118`; `sentinelValkeyInstance` `192-265`; `sentinelState` (current_epoch `268-291`); SDOWN `4529-4591` (+sdown `4575`, −sdown `4585`); per-tick order in `sentinelHandleValkeyInstance` `5458-5486` (tilt gate `5467-5471`, SDOWN `5475`, ODOWN `5479`, start+forced ask `5480`, FSM `5481`, ask `5482`); UPDATE_CONFIG switch deferred `5502-5509`; `sentinelTimer` hz jitter `5546-5560` (`5559`); select-replica filters `5140-5158` + comparator `5097-5126`; RECONF_SENT→INPROG→DONE observed in INFO `2731-2748`; hello payload send `sentinelSendHello` `3001-3040` (advertised addr via `sentinelGetCurrentPrimaryAddress` `1694-1708`); reset wipe flags mask `1574`; old-master-as-replica `1651-1654`; INFO 1s period while ODOWN/failover `3122-3127`; desync `rand()%SENTINEL_MAX_DESYNC` `5027`, `4735-4736`.

## 3. MODEL DECISION

**No claim is falsified by the valkey drift; the model is unchanged.** All renames are cosmetic; coordinated failover is an additive path that (a) reuses the modeled election core, (b) keeps the observe-promotion-via-INFO + epoch-stamp protocol, and (c) only *strengthens* the old-master rejoin story. The two honest scope notes to carry forward: (1) valkey's primary-side `FAILOVER` promotes without a config epoch — SinglePromotionPerEpoch remains a claim about sentinel-driven failovers only; (2) coordinated failover's `CLIENT PAUSE WRITE` is a partial fencing mechanism the model does not represent (recon V3's split-brain counterexample is still valid for the classic path).

Model header pin updated to valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd with redis @ 2c5cf6d provenance retained; header citation line numbers remain redis@2c5cf6d lines (marked as such) — the verified redis→valkey line mapping is §2.6 of this document. No header paths needed renaming (sentinel.c kept its name; the model cites no iothread.c/dict.c paths).

VALKEY-DRIFT-COMPLETE
