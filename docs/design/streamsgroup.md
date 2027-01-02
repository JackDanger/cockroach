# Design — Redis streams consumer groups + PEL (`danger/redis_streamsgroup.dg`)

**status:** design-complete · **target:** `danger/redis_streamsgroup.dg` · **recon:** `docs/recon/streamsgroup.md` (RECON-COMPLETE)
**sources:** `redis/src/{t_stream.c,stream.h,blocked.c}` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: one stream, one consumer group, two consumers. XADD (append +
optional inline trim), XREADGROUP (`>` new delivery, explicit-id history,
CLAIM/min-idle walk, BLOCK with signal/wake/timeout), XACK, XCLAIM (idle
filter, ownership transfer), XAUTOCLAIM (cursor scan), XDEL, XTRIM (≡ XDEL
prefix per brief), group SETID as a variant-gated admin rewind, XNACK/FORCE as
variant-gated transitions.

Named abstractions (each is a deviation from source, with the reason):

1. **Commands are transitions.** Redis is single-threaded; a command is the
   atomicity unit (recon §2). Multi-id commands (XACK id id …) and the
   CLAIM/XAUTOCLAIM walks fold into a single transition each — their per-id
   steps cannot interleave with other clients, so folding is sound and cuts
   the state space. Citations per transition in §3/§4.
2. **IDs are small ints.** `(ms,seq)` 128-bit ids → `0..ENTRIES` dense domain
   (`stream.h:12-15` vs recon §7.2). Ordering preserved; overflow paths
   (`t_stream.c:717-721`, `2963-2968`) unreachable by construction.
3. **Entries are bits.** rax+listpack storage and tombstone flags
   (`t_stream.c:1772-1832`) → `live[e] ∈ {absent, live, deleted}`; payloads
   carry no information for any claim (recon §7.1, §7.3).
4. **PEL as shared table.** group PEL rax + consumer PEL raxes sharing
   `streamNACK*` (`stream.h:121-172`) → one table per entry:
   `owner[e] ∈ {none, A, B, unowned}`, `dcount[e]`, `dtick[e]`. The
   "shared NACK" aliasing of the C code is *represented by construction*;
   C3 (PELPartition) checks the representation stays faithful (owner field
   == unique containing consumer).
5. **PEL time list as ordered sequence + zone boundary.** The doubly-linked
   `pel_time` list with NACK zone (`stream.h:129-141`, helpers
   `t_stream.c:6303-6447`) → a permutation of PEL ids sorted by
   `(in_zone, dtick)` plus a boundary index. CLAIM/autoclaim iterate it in
   order. At ENTRIES=4 this is ≤4!·2^4 orderings; only the *order*, not the
   pointers, is state.
6. **Time is a 3-tick clock.** `commandTimeSnapshot`/idle ms
   (`t_stream.c:2258-2262`) → global `tick ∈ {0,1,2}` with a nondeterministic
   `advance_tick` transition; idle(e) ≡ `tick - dtick[e] ≥ MINIDLE` with
   MINIDLE=1. Saturating at 2 keeps "recently delivered" vs "idle enough"
   distinguishable — all the CLAIM paths need.
7. **Blocking as consumer state, not client state.** `db->blocking_keys`
   FIFO + ready-list (`blocked.c:400-450`, `498-556`) → per-consumer
   `blocked ∈ {no, wait_new}` + a single `ready` flag on the stream + FIFO
   wait order (2 consumers ⇒ a 2-slot queue). A signal transition sets
   `ready`; a `wake` transition pops the head waiter, re-runs the serve
   guards, and either serves or re-blocks (tail). Timeout = nondeterministic
   unblock-null arm (danger "else arm is the timeout" idiom). Claim-timeout
   cron (`t_stream.c:6506-6541`) folds into `advance_tick` setting `ready`
   when a blocked CLAIM waiter exists.
8. **NOACK folded to a read flag.** It skips NACK creation
   (`t_stream.c:2572`) but still bumps `group_last_id`; kept as a
   nondeterministic per-read choice because C2/C4 interact with it
   (recon §7.18).
9. **XSETID excluded; SETID variant-gated.** XSETID (`t_stream.c:4199-4296`)
   is out entirely (recon §7.10). XGROUP SETID (`t_stream.c:4113-4123`) and
   XCLAIM FORCE / XNACK FORCE exist only in the expect-FAIL / V4 variants —
   they are the documented exceptions to C1/C2/C4.
10. **No propagation/AOF/stats.** `streamPropagate*`, `streamUpdate*Stat`,
    `entries_read`, notifications, dirty counters (recon §7.4-7.6) carry no
    interleaved state.

Out of scope (recon §7): multi-stream reads, multi-group ACKED/DELREF +
`min_cgroup_last_id` cache (follow-up model), IDMP, modules, persistence,
XREAD/XRANGE/XPENDING/XINFO, approx trim/MAXLEN, real-time clock edges.

## 1. Params

    param ENTRIES:   usize = 4;   // stream capacity; XADD range 1..ENTRIES (brief)
    param CONSUMERS: usize = 2;   // fixed by brief; ladder written for 2
    param DCAP:      u64 = 2;     // delivery_count cap (saturating; LLONG_MAX edges out)
    param TICKS:     u64 = 2;     // clock domain 0..TICKS; MINIDLE = 1
    param COUNT:     u64 = 2;     // per-command delivery/claim bound
    param SETID:     u64 = 0;     // 1 enables the SETID-rewind variant (expect FAIL)
    param FORCE:     u64 = 0;     // 1 enables XCLAIM/XNACK FORCE (expect FAIL vs C4)
    param XNACK:     u64 = 0;     // 1 enables XNACK + NACK zone (C9)

Model blocks (checker configs; unnamed = smoke default):

    model          { ENTRIES=4; CONSUMERS=2; DCAP=2; TICKS=2; COUNT=2; SETID=0; FORCE=0; XNACK=0;
        constraint ENTRIES <= 6; constraint CONSUMERS == 2; constraint DCAP <= 3; constraint TICKS <= 3; }
    model setid    { ... SETID=1 ... }   // expected FAIL on C1/C2/C4 (documented redis behavior)
    model force    { ... FORCE=1 ... }   // expected FAIL on C4
    model nackzone { ... XNACK=1 ... }   // adds C9; expected PASS
    model audit    { ENTRIES=3; COUNT=2; ... }  // reduced for `danger audit`

`CONSUMERS` is pinned to 2 by constraint in every block: the wait-FIFO and the
ladder are written for 2; a 3-consumer run is a projection-only step after the
ladder verifies (§6).

## 2. Shared state

Global (the single stream + its single group):

| model var | source | citation |
|---|---|---|
| `stream_last: u64` (0..ENTRIES) | `s->last_id` | `stream.h:49`; write `t_stream.c:935` |
| `added: u64` (0..ENTRIES) — ids 1..added have been XADDed | implicit in rax contents | `t_stream.c:933-936` |
| `live: [u64; ENTRIES+1]` per id ∈ {ABSENT,LIVE,DELETED} | entry + tombstone flag | `t_stream.c:1772-1832`, `1838-1851` |
| `group_last: u64` (0..ENTRIES) | `cg->last_id` | `stream.h:111`; all writes via `t_stream.c:3622-3636` (callers `2522`, `4120`, `5049`, `3852`) |
| `owner: [u64; ENTRIES+1]` per id ∈ {NONE, A, B, UNOWNED} | `cg->pel` + `nack->consumer` | `stream.h:121-128`, `159-172`; chokepoints recon §6 C3 |
| `dcount: [u64; ENTRIES+1]` ∈ 1..DCAP | `nack->delivery_count` | `stream.h:162`; bumps `t_stream.c:2594`, `5170`, `5437` |
| `dtick: [u64; ENTRIES+1]` ∈ 0..TICKS | `nack->delivery_time` | `stream.h:161`; sets `t_stream.c:3761`, `6442-6446` |
| `pel_order: [u64; ENTRIES]` + `pel_len` + `zone_len` | pel_time list + NACK zone | `stream.h:129-141`; helpers `t_stream.c:6303-6447` |
| `tick: u64` ∈ 0..TICKS | `commandTimeSnapshot()` | `t_stream.c:2258-2262` |
| `ready: bool` | key in `db->ready_keys` | `blocked.c:498-556` |

Per-consumer `c ∈ {A,B}` (machine locals):

| model var | source | citation |
|---|---|---|
| `blocked: u64` ∈ {NO, WAIT_NEW, WAIT_CLAIM} | entry in `db->blocking_keys` (+CLAIM timeout reg) | `blocked.c:412-447`; `t_stream.c:3590-3598` |
| `wait_pos: u64` | FIFO position in per-key list | `blocked.c:426-435` (tail add), `619-648` (head serve, rotate) |

Aux (model-only): `delivered_max: u64` ghost — max id ever delivered new to the
group (for C2's statement across SETID-free runs); `claim_pass_id: u64` — id
being processed inside folded walks (for C8).

Derived (macros, not state): `in_pel(e) ≡ owner[e] != NONE`;
`idle(e) ≡ tick - dtick[e] ≥ 1`; `zone ≡ pel_order[0..zone_len]`.

## 3. Procs

Three machines; every transition is one atomic redis command (recon §2,
abstraction 1):

    machine consumer[c in 0..CONSUMERS-1] daemon { ... }  // XREADGROUP/XACK/XCLAIM/XAUTOCLAIM/block
    machine producer daemon { ... }                        // XADD (+ optional inline trim)
    machine admin    daemon { ... }                        // XDEL, XTRIM(≡XDEL prefix), SETID*, XNACK*
                                                           // * variant-gated

### 3.1 `xadd` (producer)
`t_stream.c:2880-3051`; append guard `717-721`; effect `933-936`; signal `3051`.

    if added >= ENTRIES { skip }
    added = added + 1
    live[added] = LIVE
    stream_last = added
    ready = true            // signalKeyAsReady; wakes waiters via wake transition
    // optional inline trim folded: may also perform xtrim_prefix (3.8) in same step

### 3.2 `xreadgroup_new` (consumer c, `>` path, not blocked)
`t_stream.c:3327-3342` (`>` parse), serve guard `3441-3444`, start `3509-3512`,
delivery loop `t_stream.c:2500-2600`.

    if blocked != NO { skip }
    if max_live_id() <= group_last { goto maybe_block (3.5) }
    let noack = nondet bool                       // recon §7.18
    let n = min(COUNT, #live ids > group_last)
    for id in next n live ids > group_last (ascending):
        group_last = id                           // t_stream.c:2508-2522 (guarded >)
        if !noack:
            if owner[id] == NONE:                 // fresh NACK, t_stream.c:2573-2575
                owner[id] = c; dcount[id] = 1; dtick[id] = tick
                pel_order append id                 // pelListInsertAtTail, t_stream.c:2600
            else:                                 // SETID-rewind re-delivery, t_stream.c:2577-2596
                owner[id] = c; dcount[id] = 1; dtick[id] = tick
                pel_order move-to-tail id           // pelListUpdate, t_stream.c:2595
        delivered_max = max(delivered_max, id)
    // propCount>0 ⇒ dirty; propagation itself modeled away (recon §7.6)

### 3.3 `xreadgroup_history` (consumer c, explicit id path)
`t_stream.c:3434-3435`, `2656-2755`.

    if blocked != NO { skip }
    for id in consumer c's PEL, ascending, up to COUNT:   // own PEL only, t_stream.c:2678-2682
        if live[id] != LIVE:
            emit (id, nil)                        // t_stream.c:2700-2710; no state change
        else:
            dcount[id] = min(dcount[id]+1, DCAP)  // t_stream.c:2697
            dtick[id] = tick; pel_order move-to-sorted id   // t_stream.c:2698

### 3.4 `xreadgroup_claim` (consumer c, `>` + CLAIM/min-idle)
`t_stream.c:3388-3420` (arm check), walk `t_stream.c:2371-2471`.

    if blocked != NO { skip }
    // cleanup pass over zone/head: drop NACKs of deleted entries (t_stream.c:3391-3415)
    for id in pel_order (from head) while count < COUNT:   // single pass, each id once
        if live[id] != LIVE:
            pel_remove(id)                        // streamCleanupDeletedPEL, t_stream.c:2165-2181
            continue
        if !idle(id) { break }                    // t_stream.c:2389-2390
        owner[id] = c                             // transfer if needed, t_stream.c:2418-2428
        dcount[id] = min(dcount[id]+1, DCAP)      // t_stream.c:2429
        dtick[id] = tick
        claim_pass_mark(id)                       // aux for C8-at-most-once
        // chain aside, splice back sorted after walk: t_stream.c:2431-2470
    pel_order = sorted-by-dtick (zone first)      // pelListInsertChainSorted, t_stream.c:6394-6418
    if nothing claimable && blocked requested { goto maybe_block (3.5) with WAIT_CLAIM }

### 3.5 `maybe_block` / `wake` (consumer c)
Block: `t_stream.c:3574-3598` + `blocked.c:412-447`. Wake: `blocked.c:619-674`,
`726-760`.

    maybe_block(WAIT_NEW|WAIT_CLAIM):
        blocked = kind; wait_pos = tail of queue  // blockForKeys tail add, blocked.c:433-435
    wake:                                          // enabled iff ready && head waiter is c
        ready = (more waiters remain)             // ready_list dedup, blocked.c:538-545
        blocked = NO                              // unblockClientOnKey, blocked.c:726-737
        re-run 3.2 (or 3.4 if WAIT_CLAIM) guards; if unserved: blocked = kind, wait_pos = tail
        // timeout arm (danger else): blocked = NO, reply null — no state change

### 3.6 `xack` (consumer c — any consumer may ack any group id)
`t_stream.c:4366-4443`, removal `4400-4412`.

    for id in chosen live-or-not PEL ids (nondet subset, folded):
        if in_pel(id): pel_remove(id)             // unlink, group+consumer raxRemove, destroy

`pel_remove(id)`: `owner[id]=NONE`; remove from `pel_order` (fix `zone_len` if
zoned) — `pelListUnlink` `t_stream.c:6343-6367` + `4404-4412`.

### 3.7 `xclaim` (consumer c)
`t_stream.c:4968-5278`.

    // optional LASTID: if id > group_last { group_last = id }   // t_stream.c:5047-5050
    for id in nondet id subset:
        if live[id] != LIVE:
            if in_pel(id): pel_remove(id)         // deleted-entry drop, t_stream.c:5105-5120
            continue
        if !in_pel(id):
            if FORCE { owner[id]=UNOWNED; dcount[id]=1; dtick[id]=tick; pel_order append }
            else continue                         // t_stream.c:5122-5128 (FORCE gated by param)
        if owner[id] not in {NONE,UNOWNED} && !idle(id) { continue }  // t_stream.c:5138-5142
        owner[id] = c                             // transfer, t_stream.c:5155-5176
        dcount[id] = min(dcount[id]+1, DCAP)      // t_stream.c:5168-5172 (no RETRYCOUNT in model)
        dtick[id] = tick; pel_order move-to-sorted id   // pelListUpdate, t_stream.c:5152
        if was UNOWNED: zone_len--                // leaving the NACK zone

### 3.8 `xautoclaim` (consumer c)
`t_stream.c:5280-5518`.

    let start = nondet id (0 = scan from head)    // startid arg, t_stream.c:5305-5311
    let cursor = start
    for id in pel_order ids ≥ start, ascending, single pass, up to COUNT:   // t_stream.c:5400-5403
        cursor = id
        if live[id] != LIVE:
            pel_remove(id)                        // t_stream.c:5405-5423 (re-seek forward)
            count--
            continue
        if owner[id] owned && !idle(id) { continue }      // t_stream.c:5426-5429
        owner[id] = c; dcount[id] = min(dcount[id]+1, DCAP); dtick[id] = tick
        pel_order move-to-sorted id               // t_stream.c:5437-5455
    reply_cursor = first unvisited pel id > cursor, else 0   // t_stream.c:5468-5478

### 3.9 `xdel` / `xtrim_prefix` (admin)
XDEL `t_stream.c:5520-5591`; tombstone `1772-1832`. XTRIM `5722-5790` →
`streamTrim` `1038-1247`, modeled as exact MINID prefix delete (recon §7.14).

    xdel(id):        // id ∈ 1..added, live only (brief: XDEL on existing only)
        if live[id] == LIVE { live[id] = DELETED; stream_len-- }
    xtrim_prefix(k): // all live ids < k tombstoned, ascending
    // PEL entries for deleted ids survive (KEEPREF) — cleanup is lazy, recon §3.7

### 3.10 `xgroup_setid` (admin; SETID=1 only)
`t_stream.c:4113-4123` — the administrative rewind, expected to break C1/C2/C4.

    group_last = nondet 0..ENTRIES                // unconditional write, t_stream.c:4120

### 3.11 `xnack` (admin; XNACK=1 only)
`t_stream.c:4445-4591`.

    for id in nondet subset:
        if in_pel(id):
            owner[id] = UNOWNED; dtick[id] = 0    // t_stream.c:4536-4540
            pel_order move-to-zone-end id; zone_len++     // pelListInsertNacked, 4542-4543
        else if FORCE && live[id]==LIVE:          // t_stream.c:4547-4560
            owner[id] = UNOWNED; dcount[id] = 0; dtick[id] = 0; zone append
    ready = true                                  // signalKeyAsReady, t_stream.c:4571

### 3.12 `advance_tick` (any proc, daemon)
Clock + claim-timeout cron (`t_stream.c:6506-6541`, called `blocked.c:831`).

    if tick < TICKS { tick = tick + 1 }
    if exists WAIT_CLAIM waiter && exists idle pel entry { ready = true }  // t_stream.c:6526-6538

## 4. Transitions cited `path:line`

| transition | source |
|---|---|
| `xadd` | `t_stream.c:2880-3051`; id guard `717-721`; effect `933-936`; signal `3051` |
| `xreadgroup_new` | `t_stream.c:3327-3342`, guard `3441-3444`, start `3509-3512`, loop `2500-2600`, NACK `2573-2600` |
| `xreadgroup_history` | `t_stream.c:3434-3435`, `2656-2755`, nil-emit `2700-2710` |
| `xreadgroup_claim` | arm `t_stream.c:3388-3420`, walk `2371-2471`, cleanup `2165-2181`, splice `6394-6418` |
| `maybe_block`/`wake` | `t_stream.c:3574-3598`; `blocked.c:412-447`, `619-674`, `726-760`, dedup `538-545` |
| `xack` | `t_stream.c:4366-4443` (removal `4400-4412`) |
| `xclaim` | `t_stream.c:4968-5278` (LASTID `5047-5050`, deleted drop `5105-5120`, FORCE `5122-5128`, transfer `5155-5176`) |
| `xautoclaim` | `t_stream.c:5280-5518` (cleanup `5405-5423`, filter `5426-5429`, transfer `5431-5455`, cursor `5468-5478`) |
| `xdel`/`xtrim_prefix` | `t_stream.c:5520-5591`, tombstone `1772-1832`, trim `1038-1247` |
| `xgroup_setid` | `t_stream.c:4113-4123` (write `4120`) |
| `xnack` | `t_stream.c:4445-4591` (unown `4536-4543`, FORCE `4547-4560`, signal `4571`) |
| `advance_tick` | `t_stream.c:2258-2262`, cron `6506-6541` via `blocked.c:831` |

## 5. Invariant ladder (lowest lemma first)

Stated over reachable states; C1/C2/C4 carry the implicit side condition "no
`xgroup_setid` (and, for C4, no FORCE) transition has fired" — tracked by a
`rewound`/`forced` aux flag the variants set.

1. **StreamIdMonotone** — `stream_last` never decreases; `added` ids are a
   prefix and only `added` advances them.
   (`t_stream.c:717-721` guard, `935` write.) Pure single-counter lemma; the
   base of everything.
2. **NewDeliveryMonotone (C2)** — absent `rewound`: every new delivery has
   `id > group_last` at delivery time, so the new-delivery sequence is strictly
   increasing; `id ≤ delivered_max` and no id ≤ a PEL position is re-delivered
   as new. (Guards `t_stream.c:3441-3444`, `2508-2522`, start `3509-3512`.)
3. **GroupLastIdMonotone (C1)** — absent `rewound`: `group_last` never
   decreases; and `group_last ≤ stream_last`. (Writes `2522`, `5049` guarded by
   `>`; `4120` is the excluded exception.) Follows from 2 + the guarded writes.
4. **PELBoundedByLastId (C4)** — absent `rewound`/`forced`:
   `in_pel(e) ⇒ e ≤ group_last` (every PEL entry was actually delivered first:
   NACK creation at `2573-2600` happens under the `2508-2522` bump). From 2.
5. **PELPartition (C3)** — `owner[e] == c` ⇔ e is in consumer c's PEL;
   `UNOWNED` ⇔ e in no consumer PEL and e ∈ zone; group PEL =
   {e : owner[e] ≠ NONE}. Representation-level: holds by construction of the
   shared table, kept as the checked statement that transitions maintain the
   invariant the C aliasing guarantees (chokepoints recon §6 C3).
6. **ClaimTransferAtomic (C5)** — across any `xclaim`/`xautoclaim`/
   `xreadgroup_claim` step: group PEL size is unchanged by a transfer, the
   entry's owner changes old→new (or UNOWNED→new) in the same step, and
   `dcount` grows by exactly 1 for that entry (≤ DCAP). (`t_stream.c:5155-5176`,
   `5431-5455`.)
7. **DeletedNotServedWithPayload (C6)** — `live[e] ≠ LIVE ∧ in_pel(e)` implies:
   history emits nil and changes no ownership (`t_stream.c:2700-2710`); any
   CLAIM/XCLAIM/XAUTOCLAIM touch removes e from both PELs
   (`2165-2181`, `5105-5120`, `5405-5423`). Stated as: no reachable step emits a
   payload for a DELETED id, and post-cleanup `!in_pel(e)`.
8. **AutoclaimProgress (C8)** — within one `xautoclaim` step each PEL id is
   processed at most once (single forward pass; deletes re-seek forward), and
   `reply_cursor >` every id claimed in the step. (`t_stream.c:5400-5423`,
   `5468-5478`; re-claim across calls is gated by the idle filter `5426-5429`
   after `dtick` reset.)
9. **BlockedWakeServesNew (C7)** — a consumer in `WAIT_NEW` leaves blocked only
   via `wake` (signal present) or timeout; a wake that serves delivers only
   ids `> group_last` at serve time; history is served only to an explicit-id
   (non-blocked) read. (`blocked.c:619-674`; guards `t_stream.c:3441-3444`.)
   Depends on 2–3.
10. **NackZoneIntegrity (C9, XNACK=1 block only)** — zone =
    `pel_order[0..zone_len]` = exactly the UNOWNED entries; sorted inserts
    never land inside the zone (`t_stream.c:6369-6390`, `6420-6426`).

Proof order: 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9 (→ 10 in the nackzone block).
Each lemma may cite only lower ones; `--only CLAIM` for per-claim iteration.

## 6. Variants and expected verdicts

| variant | delta | expected | why |
|---|---|---|---|
| smoke (default block) | as §1 | all PASS | brief sizing, ~80k states |
| `setid` | SETID=1 | C1, C2, C4 **FAIL**; rest PASS | `t_stream.c:4120` unconditional rewind — real redis behavior; the counterexample is the documentation that SETID voids monotonicity (and triggers the `2577-2596` re-delivery path) |
| `force` | FORCE=1 | C4 **FAIL**; rest PASS | XCLAIM FORCE (`5122-5128`) / XNACK FORCE (`4547-4560`) create PEL entries for never-delivered ids > group_last |
| `nackzone` | XNACK=1 | all PASS incl. C9 | fork feature; zone bookkeeping |
| `delconsumer` (stretch) | admin may delete consumer B | C3 PASS; pending-loss documented | `streamDelConsumer` drops B's NACKs (`t_stream.c:3944-3969`) — extend C3 statement, expect PASS |
| projection (post-verify only) | ENTRIES=6, DCAP=3 | PASS via prove tier | raw product > 10^12, §7 |

## 7. Sizing estimate

State product (recon §8.1, repeated for the record):

    stream_last(5) · live-mask(≤16) · group_last(5) · owner(≤4^4=256)
    · dcount(≤2^4=16) · dtick(≤3^4=81) · pel_order(≤4!·zone 2^4≈384)
    · blocked/queue(≈2·3 per consumer) · ready/tick(2·3)

Raw upper bound ≈ 10^11–10^12 with `pel_order`; reachability pruning
(owner/dcount/dtick/order only for delivered ids ≤ group_last ≤ stream_last;
live ⊑ added prefix; zone contiguity; pel_order is a permutation of in-PEL
ids) cuts ~4–5 orders of magnitude.

- **smoke (default):** expected **~80k reachable states** (brief's figure,
  §8.1 recon) → **exhaust tier**:
  `bash port/run-model.sh streamsgroup -- --max-states 300000`
  (`--max-states` after `--`; `DANGER_STATE_MEMORY_MB=2048`,
  `DANGER_CHECK_THREADS=4` per cookbook).
- **variants setid/force/nackzone:** same sizing class; exhaust each
  separately with `--only` on the affected claims first.
- **projection (ENTRIES=6, CONSUMERS=3):** raw > 10^12 → **prove tier**:
  `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_streamsgroup.dg`
  Grow params only here, never mid-iteration (AGENTS.md rule).
- **audit:** `danger audit` on the reduced `audit` block after the ladder
  passes.

## 8. References

- Recon: `docs/recon/streamsgroup.md` (RECON-COMPLETE) — claim texts C1–C9,
  omissions list, cite-verification table.
- Sources: `redis/src/t_stream.c`, `redis/src/stream.h`, `redis/src/blocked.c`
  @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`.
- Cookbook: `docs/PORT-COOKBOOK.md`; engine idioms: `~/danger/examples/`
  (paxos/postgres group models); CLI traps: `--max-states` after `--`,
  lemma order = declaration order, shadowed-let vacuity.
- Sibling worked example: `docs/design/raft.md` + `danger/cockroach_raft.dg`.

DESIGN-COMPLETE
