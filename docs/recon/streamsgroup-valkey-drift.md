# Valkey drift check — streamsgroup (streams consumer groups + PEL)

**recon of record:** `docs/recon/streamsgroup.md` (RECON-COMPLETE), pinned to
redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (checkout `redis/`).
**drift target:** valkey @ `cd9f4b3eaea82038df1914373461ef10e7d15afd`
(checkout `valkey/`, pin verified via `git log -1`).
**sources inspected:** `valkey/src/t_stream.c` (4612 lines), `valkey/src/stream.h`
(161 lines), `valkey/src/blocked.c` (1075 lines).
**model under check:** `danger/redis_streamsgroup.dg`.

**Headline:** valkey at this pin has **none** of the redis-fork additions the
recon's pin note names — no XNACK, no PEL time-ordered list / NACK zone, no
`cgroups_ref` reverse index, no XREADGROUP CLAIM option, no claim-timeout
tracking — but it **independently carries XDELEX and XACKDEL** (with a simpler,
scan-all-groups implementation). Every claim C1–C8 of the checked core still
holds against valkey; **no model fix is required**. C9 (NackZoneIntegrity) and
the XNACK/CLAIM/claim-timeout model paths are redis@2c5cf6d-only: the C
structure they model does not exist in valkey.

## 1. FILE MAP

| recon cites (redis @ 2c5cf6d) | redis lines | valkey file | valkey lines | drift |
|---|---|---|---|---|
| `src/t_stream.c` | 7115 | `src/t_stream.c` (same path, **not renamed**) | 4612 | **massive**: −2503 lines. All redis-fork additions absent (XNACK ~4445-4591, XACKDEL-as-separate-command 4596-4717, XDELEX 5593-5720, pel-list helpers 6303-6447, cgroups_ref 3638-3756, claim timeouts 6474-6541, IDMP 4298-4364); valkey independently adds `xdelGenericCommand` (XDEL/XDELEX/XACKDEL unified, 3768-4107). Every redis line cite is stale; per-claim valkey lines in §2. |
| `src/stream.h` | 264 | `src/stream.h` (same path) | 161 | **large**: struct `stream` loses `cgroups_ref`; `streamCG` loses `pel_time_head/tail/pel_nack_tail`; `streamNACK` loses `pel_prev/pel_next` (valkey `stream.h:91-96` = delivery_time/delivery_count/consumer only); `streamConsumer` gains `seen_time`/`active_time` (valkey `stream.h:74-88`, observability only). |
| `src/blocked.c` | 854 | `src/blocked.c` (same path) | 1075 | **moderate**: same ready-list/FIFO/re-execution machinery (§2 C7), but no `handleClaimableStreamEntries` call from `blockedBeforeSleep` (valkey `blocked.c:1035`) — the claim-timeout drain does not exist. |

Renames from the brief checked and **not applicable** to this recon: no recon
citation touches `iothread.c`/`io_threads.c`, `dict.c`/`hashtable.c`, or any
other renamed file. New valkey siblings (`cluster_migrateslots.c`, `lrulfu.c`,
`hashtable.c`, `io_threads.c`) carry no streamsgroup-cited code. All three cited
files keep their redis paths in valkey.

## 2. SEMANTIC DELTAS (per recon claim)

### C1 GroupLastIdMonotone — **VALID, claim holds, no fix**

- Delivery bump: valkey `t_stream.c:1843-1858` — `group->last_id = id` at
  `t_stream.c:1853`, guarded by `streamCompareID(&id, &group->last_id) > 0` at
  `t_stream.c:1843` (replaces redis `streamUpdateCGroupLastId`; the
  `min_cgroup_last_id` cache the redis helper maintained is gone with
  `cgroups_ref`).
- XCLAIM LASTID, guarded by `>`: valkey `t_stream.c:3441-3444`.
- The one unconditional rewind, XGROUP SETID: valkey `t_stream.c:2950`
  (`cg->last_id = id;` in `xgroupCommand`), same semantics as redis
  `t_stream.c:4120`. Model's SETID=1 expected-fail variant maps unchanged.

### C2 NewDeliveryMonotone — **VALID, claim holds, no fix**

- `>` serve guard + rewrite: valkey `t_stream.c:2577-2585`
  (`streamLastValidID(s, &maxid)` 2579; `streamCompareID(&maxid, last) > 0` →
  `*gt = *last` 2581-2584).
- start = group_last + 1: valkey `t_stream.c:2609-2611` (`streamIncrID(&start)`).
- Monotone bump per delivered entry: valkey `t_stream.c:1843-1853`.
- XADD id guard/effect: valkey `t_stream.c:455-459` (EDOM if `id <= s->last_id`),
  `s->last_id = id` at `t_stream.c:661`; signal `signalKeyAsReady` at
  `t_stream.c:2308`; optional inline trim at `t_stream.c:2275`.

### C3 PELPartition — **VALID, claim holds, no fix** (structure simplified)

- Group PEL + consumer PELs still share `streamNACK` objects; `nack->consumer`
  still names the owner (valkey `stream.h:91-96`, `stream.h:74-88`,
  `stream.h:50-71`).
- Chokepoints: create on delivery valkey `t_stream.c:1888-1917`
  (`raxTryInsert` both PELs 1894-1895; SETID-rewind reassignment with
  `delivery_count = 1` 1903-1915); release via `streamDeletePELEntry` valkey
  `t_stream.c:2705-2717` (dual-rax remove + free), called from XACK
  `t_stream.c:3106`, XACKDEL/XDELEX phases `t_stream.c:3925, 3952, 3990`;
  transfer XCLAIM `t_stream.c:3522-3540`, XAUTOCLAIM `t_stream.c:3704-3720`.
- **Delta:** the "unowned (NACK-zone) entries" disjunct is **vacuous in
  valkey** — there is no XNACK, so the only transient `consumer == NULL` NACKs
  are XCLAIM-FORCE creations immediately claimed in the same command
  (valkey `t_stream.c:3503-3510`, comment at 3514-3516). The model's UNOWNED
  owner state is only reachable in the XNACK=1 variant (redis-fork-only); the
  core claim holds in valkey with that state unreachable.

### C4 PELBoundedByLastId — **VALID, claim holds, no fix**

- NACK creation still happens only at/after the `last_id` bump: bump
  valkey `t_stream.c:1843-1853` precedes create `t_stream.c:1888-1917` in the
  same delivery loop.
- FORCE exception unchanged (XCLAIM FORCE create valkey `t_stream.c:3503-3510`)
  — model's force=1 expected-fail variant maps unchanged.

### C5 ClaimTransferAtomic — **VALID, claim holds, no fix**

- XCLAIM transfer: remove from old consumer PEL valkey `t_stream.c:3522-3526`,
  re-time 3528, `delivery_count++` (absent RETRYCOUNT/JUSTID) 3530-3535, insert
  into new consumer PEL + `nack->consumer = consumer` 3536-3540 — one command
  step, group PEL untouched.
- XAUTOCLAIM transfer: valkey `t_stream.c:3704-3720` (remove 3704-3708,
  re-time 3712, count++ 3714, insert+own 3716-3720).
- Min-idle gates: XCLAIM valkey `t_stream.c:3517-3520` (skipped when
  `nack->consumer == NULL`), XAUTOCLAIM `t_stream.c:3699-3701`.

### C6 DeletedNotServedWithPayload — **VALID, claim holds, no fix**

- History read emits id + nil fields for a deleted entry: valkey
  `t_stream.c:1972-1976` (`streamReplyWithRange(...) == 0` → nil), live-entry
  count/time bumps `t_stream.c:1982-1983`.
- XCLAIM drops the NACK of a deleted entry from both PELs: valkey
  `t_stream.c:3485-3501`.
- XAUTOCLAIM drops + records in deleted_ids: valkey `t_stream.c:3677-3695`.
- **Delta:** the CLAIM-walk lazy purge (`streamCleanupDeletedPEL`, redis
  `t_stream.c:2165-2181`) has no valkey correspondent — the XREADGROUP CLAIM
  option does not exist (see "Absent features" below). Deletion/tombstone
  primitives themselves are unchanged: `streamIteratorRemoveEntry` valkey
  `t_stream.c:1349`, `streamDeleteItem` 1423-1436, `streamEntryExists` 1409.

### C7 BlockedWakeServesNew — **VALID, claim holds, no fix** (fewer signal sources)

- Ready-list drain: valkey `blocked.c:423-470` (`handleClientsBlockedOnKeys`).
- FIFO re-serve, capped at initial list length, tail rotation: valkey
  `blocked.c:664-748` (`count = listLength` 673, `count--` loop 676,
  `listRotateHeadToTail` 688, `unblockClientOnKey` 701).
- Whole-command re-execution inside an execution unit: valkey
  `blocked.c:749-800` (`enterExecutionUnit` 774,
  `processCommandAndResetClient` 775).
- Ready dedup (key not re-queued): valkey `blocked.c:562-605`
  (`signalKeyAsReadyLogic`, `dictAddRaw(db->ready_keys,...)` 589).
- Block registration: valkey `blocked.c:474` (`blockForKeys`,
  `unblock_on_nokey` registration 508+); XREADGROUP arms it at
  `t_stream.c:2664`. Timeout path: `unblockClientOnTimeout` valkey
  `blocked.c:826`.
- Serve guards at reprocess: history requires explicit non-`>` id (valkey
  `t_stream.c:2571-2574`); `>` rewritten to current group `last_id`
  (`t_stream.c:2581-2584`).
- **Delta (simplification):** signal sources shrink — XADD (valkey
  `t_stream.c:2308`) and XGROUP DESTROY (valkey `t_stream.c:2965`, which
  signals so blocked readers wake with -NOGROUP, same as redis). There is **no
  XNACK signal and no claim-timeout cron**: `blockedBeforeSleep` (valkey
  `blocked.c:1035`) has no `handleClaimableStreamEntries` call, and
  `db->stream_claim_pending_keys` does not exist. The claim's "wakes only via
  a signal" conjunct is *easier* in valkey.

### C8 AutoclaimProgress — **VALID, claim holds, no fix**

- Forward-only scan: `raxSeek(&ri, ">=", startkey, ...)` valkey
  `t_stream.c:3670`; `attempts = count * 10` bound 3661; loop 3674.
- Deleted-entry drop + forward re-seek: valkey `t_stream.c:3677-3695`
  (re-seek 3691).
- Idle filter: valkey `t_stream.c:3699-3701`.
- Cursor = next unvisited PEL id or 0-0 at EOF: valkey `t_stream.c:3744-3752`.
- Each PEL entry visited at most once per call; a follow-up call from the
  cursor cannot re-claim (delivery_time just reset, idle filter rejects) —
  unchanged.

### C9 NackZoneIntegrity (structure, optional) — **N/A IN VALKEY (no model fix; claim is redis@2c5cf6d-only)**

- The structure does not exist at the valkey pin: no `pel_time_head/tail`,
  `pel_nack_tail`, `pel_prev/pel_next` (valkey `stream.h:50-96`), no
  `pelListInsert*` helpers, no NACK zone, and **no XNACK command** (grep for
  `xnack` over valkey `t_stream.c`, `stream.h`, `blocked.c`, `commands.def`:
  zero hits). `streamNACK` is 3 fields (valkey `stream.h:91-96`).
- The claim rides the model's XNACK=1 variant only; it documents
  redis@2c5cf6d behavior and must not be read as a valkey property. Nothing to
  fix — the checked core (XNACK=0) never creates the zone.

### Absent features (recon pin-note items with no valkey correspondent)

| redis@2c5cf6d feature | valkey status | model impact |
|---|---|---|
| XNACK (`t_stream.c:4445-4591`) | absent (no command, no `pelListInsertNacked`) | `xnack` transition + XNACK=1 variant are redis-only; core unaffected |
| PEL time list + NACK zone (`t_stream.c:6303-6447`) | absent (valkey `stream.h` has no such fields) | `pel_order`/`zone_len` state + C9 are redis-only (D2 abstraction moot) |
| `cgroups_ref` reverse index (`t_stream.c:3638-3756`) | absent; valkey XDELEX/XACKDEL Phase 2 **scans all groups** via `raxNext` over `s->cgroups` (`t_stream.c:3980-4020`), ACKED consults `cg->last_id` directly (4000-4006) | single-group model unaffected; the streamsgroup-multi follow-up maps to a scan, no `min_cgroup_last_id` cache to model |
| XREADGROUP CLAIM option (`t_stream.c:3163-3176`) | absent (no min-idle parsing in `xreadCommand`, valkey `t_stream.c:2393+`) | `xreadgroup_claim` transition + WAIT_CLAIM are redis-only |
| Claim-timeout tracking/cron (`t_stream.c:6474-6541`, `blocked.c:831`) | absent (`blockedBeforeSleep` valkey `blocked.c:1035` drains nothing stream-specific) | `tick`-driven claim wakeup is redis-only; core wake paths unaffected |
| IDMP dedup (`t_stream.c:4298-4364`) | absent | already modeled away (recon §7.11) |

### Present-but-different (independent valkey work)

- **XDELEX / XACKDEL exist in valkey** — unified with XDEL in
  `xdelGenericCommand` (valkey `t_stream.c:3768-4107`; entry points
  `xdelCommand` 4108, `xdelexCommand` 4113, `xackdelCommand` 4118), with
  KEEPREF/DELREF/ACKED modes parsed at 3819-3830. Semantically aligned with the
  redis pin's versions, but implemented **without** `cgroups_ref`: DELREF drops
  other groups' refs by scanning every group (`t_stream.c:3980-4020`); ACKED
  checks `raxFind(cg->pel)` + `id > cg->last_id` per group (4000-4006). With
  GROUPS=1 the model's xdel/xtrim core transitions are unaffected (XACKDEL/
  XDELEX DELREF/ACKED were never in the checked core; recon §7.13).
- **XTRIM strategies:** valkey `streamTrim` (`t_stream.c:717-890`,
  `xtrimCommand` 4145) has **no** KEEPREF/DELREF/ACKED — plain MAXLEN/MINID +
  approx/limit only. The model's "XTRIM ≡ exact MINID prefix ≡ repeated XDEL"
  (recon §7.14) is fully accurate for valkey.
- **XSETID:** same guarded/unguarded split — guard `>= max_deleted_entry_id`
  valkey `t_stream.c:3030-3033`, top-item guard only when `s->length > 0`
  3036-3045, unconditional write `s->last_id = id` 3053. Empty-stream
  last_id regression preserved; still excluded from the transition set
  (recon §7.10).
- **XGROUP CREATE/SETID/DESTROY/DELCONSUMER:** CREATE via `streamCreateCG`
  valkey `t_stream.c:2738`, called 2934; SETID unconditional 2950; DESTROY
  frees + signals ready 2957-2966; DELCONSUMER pending-loss via
  `streamDelConsumer` 2804, called 2980 — all as recon §3.2 describes.
- **`streamConsumer.seen_time/active_time`** (valkey `stream.h:75-76`; bumped
  e.g. `t_stream.c:2594, 1918, 3469, 3552`): pure observability, no
  PEL/last_id interaction — same standing as `entries_read` (modeled away).

### Verdict

No recon claim C1–C8 is falsified by valkey behavior at this pin; the checked
core of `danger/redis_streamsgroup.dg` needs **no logic change**. The
redis-fork-only surfaces (XNACK zone, CLAIM walk, claim-timeout cron,
cgroups_ref) are absent upstream in valkey, so their model blocks/variants are
explicitly redis@2c5cf6d-only. The model header pin comment has been updated to
the valkey pin with the redis provenance retained; all in-model line cites are
marked `(redis@2c5cf6d line)` — the valkey equivalents are tabulated above.
No cited path was renamed (iothread.c/dict.c renames do not touch this recon),
so no header path edits were needed. No engine run performed: the edit was
comment-only and model logic is unchanged.

VALKEY-DRIFT-COMPLETE
