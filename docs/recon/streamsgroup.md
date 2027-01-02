# Recon — Redis streams consumer groups + PEL (`src/t_stream.c` + `src/stream.h`)

**status:** recon-complete · **target:** streamsgroup · **sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git -C redis log -1` = pin)
**scope:** `src/t_stream.c` (7115 lines) consumer-group machinery (XGROUP/XSETID/XREADGROUP/XACK/XNACK/XACKDEL/XCLAIM/XAUTOCLAIM/XDEL/XDELEX/XTRIM), `src/stream.h` (stream/streamCG/streamConsumer/streamNACK), plus the blocking-client machinery in `src/blocked.c` that XREADGROUP arms and that XADD/XNACK/XGROUP-DESTROY signal. Stream storage internals (rax+listpack), IDMP dedup, INFO Streams stats, and propagation/AOF are **named out of scope** (§7).

**Pin note:** this tree is newer than any released Redis — it carries fork additions
that upstream lacks: XNACK (`t_stream.c:4445`), XACKDEL (`t_stream.c:4596`), XDELEX
(`t_stream.c:5593`), the PEL time-ordered doubly-linked list with a NACK zone
(`stream.h:131-141`, `t_stream.c:6303-6447`), the `cgroups_ref` reverse index
(`stream.h:55-56`, `t_stream.c:3638-3723`), the XREADGROUP CLAIM option
(`t_stream.c:3163-3176`), and claim-timeout tracking
(`t_stream.c:6474-6541`). All cites below are against this pin.

## Summary bullets

- Redis is single-threaded: the atomicity unit is **one command** (plus explicit
  execution units around blocked-client reprocessing, `blocked.c:742-756`). There is
  no lock/partition scheme to model; the model-able interleaved state is the
  *sequence of atomic command steps* from multiple clients, the FIFO ready-list
  wakeup of blocked XREADGROUP clients (`blocked.c:347-392`, `blocked.c:619-674`),
  and the cron-driven claim-timeout wakeups (`t_stream.c:6506-6541`, called from
  `blocked.c:831`).
- A stream entry is delivered "new" to a group exactly along one guard:
  `id > group->last_id` (`t_stream.c:2508-2522`), and `group->last_id` chases each
  delivered id inside the same command step — so absent `XGROUP SETID`
  (`t_stream.c:4113-4123`) and `XCLAIM LASTID` (`t_stream.c:5047-5050`, guarded by
  `>`), group last_id is monotone and new deliveries are strictly increasing.
- Group PEL and consumer PELs share `streamNACK` objects (`stream.h:159-172`):
  each NACK is in the group PEL rax, in at most one consumer PEL rax, and
  `nack->consumer` names that owner (NULL = unowned "NACK zone" entry from XNACK).
  Every ownership transfer is a remove-old + insert-new pair inside one command
  (`t_stream.c:2583-2600`, `5155-5175`, `5430-5445`).
- Deleting a stream entry (XDEL/XTRIM tombstone, `t_stream.c:1772-1832`,
  `1038-1247`) does **not** touch the PEL; the NACK is released lazily on the next
  touch (XCLAIM `t_stream.c:5105-5120`, XAUTOCLAIM `5405-5420`, XREADGROUP-CLAIM
  scan `3388-3415`, history read emits ID+nil `2700-2710`) or eagerly by the
  DELREF strategy via `streamCleanupEntryCGroupRefs` (`t_stream.c:3677-3720`).
- Blocked XREADGROUP clients are re-served by **re-executing the whole command**
  (`blocked.c:726-760` → `processCommandAndResetClient`), never by a dedicated
  serve path — so "wakes exactly once and only sees new entries" reduces to the
  synchronous-serve guards plus ready-list FIFO order.
- Model surface (per brief): 1 stream, 1 group, 2 consumers, 4 entry ids,
  XADD range 4, XDEL on existing only, XTRIM ≈ XDEL. Estimated ~80k reachable
  states after pruning → exhaust tier, `--max-states 300000`.

## 1. Structures (model state and its C correspondents)

Stream-level (`struct stream`, `stream.h:46-71`):

| model field | source | cited |
|---|---|---|
| `live[e] ∈ {absent,live,deleted}` per entry id | rax+listpack entries; deletion = flag+tombstone, not removal | `t_stream.c:1772-1832` streamIteratorRemoveEntry; existence check `t_stream.c:1838-1851` streamEntryExists |
| `stream_last_id` | `s->last_id` | `stream.h:49`; written only at `t_stream.c:935` (XADD) and `t_stream.c:4257` (XSETID) |
| `stream_len` | `s->length` | `stream.h:48`; `--` at `t_stream.c:1811`, `1180`, `1262` |
| `first_id` | `s->first_id` | `stream.h:50`; recomputed after dels `t_stream.c:1235-1240`, `5560-5567` |
| `max_deleted_id` | `s->max_deleted_entry_id` | `stream.h:51`; bumped at `t_stream.c:5551-5553`, `4670-4672`, `1243` |

Group-level (`struct streamCG`, `stream.h:110-142`) — one group in the model:

| model field | source | cited |
|---|---|---|
| `group_last_id` | `cg->last_id` | `stream.h:111-114`; all writes through `streamUpdateCGroupLastId` `t_stream.c:3622-3636`, called from `2522` (delivery), `4120` (SETID), `5049` (XCLAIM LASTID), `3852` (CREATE) |
| `entries_read` | `cg->entries_read` | `stream.h:115-120`; observability only (lag), **modeled away** |
| `pel_owner[e]` | `cg->pel` rax id→NACK + `nack->consumer` | `stream.h:121-128`, `stream.h:159-172`; insert `t_stream.c:2575`, `4558`, `5126`; remove `4404-4412`, `3702-3710`, `5110-5116`, `5410-5416` |
| `pel_time_order` | `pel_time_head/tail/pel_nack_tail` + `pel_prev/pel_next` | `stream.h:129-141`; helpers `t_stream.c:6303-6447` — abstracted to an ordered sequence + zone boundary (§5) |
| `dcount[e]`, `dtime[e]` | `nack->delivery_count`, `nack->delivery_time` | `stream.h:161-162`; bumps at `t_stream.c:2594`, `2698`, `5170`, `5437`; XNACK modes `t_stream.c:991-1006` |
| `consumers` | `cg->consumers` rax + `consumer->pel` | `stream.h:134-141`, `144-157`; create `t_stream.c:3910-3933`, delete `3944-3969` |

Reverse index (`s->cgroups_ref`, `stream.h:55-56`): entry id → list of groups
holding a PEL ref; maintained by `streamLinkCGroupToEntry` (`t_stream.c:3638-3659`),
`streamUnlinkEntryFromCGroupRef` (`3661-3675`), walked by
`streamCleanupEntryCGroupRefs` (`3677-3723`) and `streamEntryIsReferenced`
(`3725-3756`). With 1 group it collapses to a per-entry boolean "referenced";
with DELREF/ACKED strategies it is the eager PEL-release path (§6).

Blocking state (`src/blocked.c`):

| model field | source | cited |
|---|---|---|
| per-consumer `blocked` flag + wait set | `db->blocking_keys` key→client list, `c->bstate` | `blocked.c:400-450` blockForKeys |
| `ready` flag on the stream key | `db->ready_keys` dict + `server.ready_keys` FIFO | `blocked.c:498-556` signalKeyAsReadyLogic (dedup: already-signaled key not re-queued, `blocked.c:538-545`) |
| `claim_expire` per key | `db->stream_claim_pending_keys` key→min expire_time | `t_stream.c:6474-6504` trackStreamClaimTimeouts; drained by `handleClaimableStreamEntries` `t_stream.c:6506-6541` from `blocked.c:831` |

Time: `commandTimeSnapshot()` per command (ms). Idle = `now - delivery_time`
(`t_stream.c:2258-2262` streamElapsedTime). Model as an abstract monotone tick
domain (§8).

## 2. Concurrency context: what "interleaved state" means here

Redis executes commands atomically on one event loop; nothing inside the
`t_stream.c` paths yields (no I/O, no module calls that can run other commands —
notifications and ready-signals take effect later, in `beforeSleep`). The
interleaving points the model must reproduce are therefore **between** commands:

1. **Command interleaving across clients.** Any interleaving of atomic steps
   (XADD, XREADGROUP, XACK, XCLAIM, XAUTOCLAIM, XDEL, XTRIM, XGROUP …) from
   different connections. Each step sees the full effects of the previous.
2. **Block → signal → reprocess.** A serving-impossible XREADGROUP registers in
   `blocking_keys` (`blocked.c:412-435`); XADD (`t_stream.c:3051`), XNACK
   (`t_stream.c:4571`), XGROUP DESTROY (`t_stream.c:4152`) and DEL/expire paths
   queue the key on the FIFO ready list (`blocked.c:498-556`);
   `handleClientsBlockedOnKeys` drains it in `beforeSleep`, serving clients **in
   block order, one full command re-execution each** (`blocked.c:619-674`,
   `unblockClientOnKey` `blocked.c:726-760`). Another client's command can consume
   the new entries before the woken client re-runs — the woken client then
   re-blocks. This re-ordering is the key liveness-relevant interleaving.
3. **Claim-timeout cron.** `blockedBeforeSleep` calls
   `handleClaimableStreamEntries` (`blocked.c:831`), which signals keys whose
   oldest pending entry has become idle enough (`t_stream.c:6526-6538`) — an
   asynchronous wakeup that can interleave anywhere between commands.
4. **Key deletion / type change** wakes XREADGROUP via `unblock_on_nokey`
   (`blocked.c:437-447`, `blocked.c:655-667`); the group is gone on reprocess →
   -NOGROUP. Out of the single-key model's scope except as a "destroy group"
   transition.

## 3. Command paths and their state crossings

### 3.1 XADD (producer → stream)

- ID generation: explicit id, `ms-*` seq bump, or `streamNextID(last_id)`
  (`t_stream.c:688-710`, `351-365`); the new id must satisfy
  `id > s->last_id` else EDOM (`t_stream.c:717-721`). Effect:
  `s->last_id = id` (`t_stream.c:935`), `length++`, `entries_added++`
  (`t_stream.c:933-936`).
- XADD may inline-trim (`t_stream.c:3026-3042` → `streamTrim`).
- Ends with `signalKeyAsReady(db,key,OBJ_STREAM)` (`t_stream.c:3051`) — the only
  producer-side interleaving effect.
- XADD never touches any group. `stream_last_id` monotone except via XSETID on an
  emptied stream (XSETID is guarded only against `max_deleted_entry_id` and the
  last *live* id: `t_stream.c:4238-4255`; on `length==0` the top-item check is
  skipped, so `last_id` **can** regress there — named, see claims).

### 3.2 XGROUP CREATE/SETID/DESTROY/CREATECONSUMER/DELCONSUMER (`t_stream.c:3977-4197`)

- CREATE: `streamCreateCG` with caller id or `$` = `s->last_id`
  (`t_stream.c:4064-4111`, `3828-3855`). Initial `last_id` arbitrary (incl. 0-0).
- SETID: `streamUpdateCGroupLastId(s,cg,&id)` **unconditionally**
  (`t_stream.c:4120`) — the one administrative rewind of `group->last_id`. The
  PEL is not touched; this is what can make PEL ids `>` `group->last_id` and can
  cause re-delivery of already-delivered entries (handled by the
  NACK-already-exists path, `t_stream.c:2577-2596`).
- DELCONSUMER: `streamDelConsumer` removes every NACK of the consumer from the
  group PEL and frees them (`t_stream.c:3944-3969`) — pending entries are
  *lost*, not reassigned.
- DESTROY: `streamDestroyCG` unlinks all NACKs from `cgroups_ref`
  (`t_stream.c:3872-3890`) then frees; signals ready so blocked readers wake with
  -NOGROUP (`t_stream.c:4152`).

### 3.3 XREADGROUP (`t_stream.c:3142-3620`) — the core serve path

Per stream (1 in the model), after resolving the group:

- ID forms: `>` → sentinel `{UINT64_MAX,UINT64_MAX}` (`t_stream.c:3327-3342`);
  explicit id → history read of the consumer's own PEL.
- Serve-synchronously decision (`t_stream.c:3429-3449`):
  - explicit id (`!= >`) → `serve_history=1`, always synchronous (`3434-3435`);
  - `>` → synchronous iff `streamLastValidID(s) > group->last_id`
    (`3441-3444`), and `*gt` is rewritten to the group's current `last_id` — this
    rewrite is what makes a *woken* blocked client read from the **current**
    group last_id, not the value at block time;
  - else, if CLAIM (min-idle-time) was given and the PEL head entry is idle
    enough → serve claimed (`3388-3420`, `3489-3491`).
- Consumer auto-creation on first read (`t_stream.c:3451-3461`).
- Serving `>`: `start = group->last_id + 1` (`t_stream.c:3509-3512`), then
  `streamReplyWithRange`:
  - for each stream entry `id > group->last_id`: bump `group->last_id = id` via
    `streamUpdateCGroupLastId` (`t_stream.c:2508-2522`), and unless NOACK create
    a NACK (`streamCreateNACK` `t_stream.c:3758-3771`) inserted into the group PEL
    (`raxTryInsert` `2573-2575`), the consumer PEL and the `cgroups_ref` index,
    appended to the PEL time list (`t_stream.c:2597-2600`); if a NACK for that id
    already exists (possible after SETID rewind), ownership is *reassigned* and
    `delivery_count` **reset to 1** (`t_stream.c:2577-2596`).
  - history reads: `streamReplyWithRangeFromConsumerPEL` iterates the
    **consumer's own PEL** (`t_stream.c:2656-2755`), emitting id+nil for deleted
    entries (`2700-2710`), bumping `delivery_count`/`delivery_time` for live ones
    (`2697-2698`). Never serves other consumers' entries; never creates NACKs.
  - CLAIM-mode (min_idle_time ≥ 0, `>`): walks `pel_time_head` while
    `idle ≥ min_idle` (`t_stream.c:2371-2471`), claims each entry
    (ownership transfer + `delivery_count++` + re-time), lazily purging deleted
    ones via `streamCleanupDeletedPEL` (`2440-2445`, `2165-2181`); claimed
    entries are chained aside and spliced back in time order
    (`pelListInsertChainSorted`, `2470`) so the walk visits each **at most
    once**.
- If nothing was served and BLOCK was given: rewrite `$` args, register
  claim-timeout if CLAIM was given, then
  `blockForKeys(...,BLOCKED_STREAM,...,xreadgroup)` (`t_stream.c:3574-3598`).

### 3.4 XACK / XNACK / XACKDEL (`t_stream.c:4366-4717`)

- XACK: for each id found in the group PEL: unlink from time list, remove from
  group PEL, remove from `nack->consumer->pel` (if any), `streamDestroyNACK`
  (`t_stream.c:4400-4412`). Unknown ids are no-ops. Atomic per id, and the only
  path that releases a *live* entry's NACK without transferring it.
- XNACK: disassociates the NACK from its consumer (`consumer = NULL`,
  `t_stream.c:4536-4540`) and moves it to the head NACK zone
  (`pelListInsertNacked`, `4542-4543`); FORCE creates unowned NACKs for existing
  stream entries not in the PEL (`4547-4560`); signals ready (`4571`).
- XACKDEL: XACK + conditional delete; DELREF calls
  `streamCleanupEntryCGroupRefs` to drop **other groups'** refs too
  (`t_stream.c:4662-4666`).

### 3.5 XCLAIM (`t_stream.c:4968-5278`)

- Optional `LASTID` advances `group->last_id` only if strictly greater
  (`t_stream.c:5047-5050`).
- Creates the claiming consumer if absent (`t_stream.c:5078-5083`).
- Per id: if the stream entry is gone → drop the NACK from both PELs, reply
  nothing for it (`t_stream.c:5105-5120`). Else if FORCE and no NACK → create
  one (unowned, then claimed below) (`5122-5128`). Else min-idle check against
  `nack->delivery_time` (`5138-5142`), then **transfer**: remove from old
  consumer PEL, `pelListUpdate` re-time, set/increment `delivery_count`, insert
  into new consumer PEL, `nack->consumer = consumer` (`t_stream.c:5144-5176`).
  Ownership and count change in the same command step — atomic by construction.

### 3.6 XAUTOCLAIM (`t_stream.c:5280-5518`)

- Forward-only scan: rax iterator seek `>= startid` over the group PEL
  (`t_stream.c:5400-5403`); `attempts = 10*count` bound (`5371`).
- Per PEL id: merge-join against the stream iterator for existence
  (`xautoclaimAdvance` `t_stream.c:5253-5302`); missing → drop NACK from both
  PELs, record in deleted_ids, re-seek (`t_stream.c:5405-5423`); idle filter
  (`5426-5429`); transfer + re-time + count bump (`5431-5455`).
- Cursor: after the loop, `raxNext` once; reply cursor = next unvisited PEL id,
  or 0-0 at EOF (`t_stream.c:5468-5478`). Within one call a PEL entry is visited
  at most once (forward-only iterator; deletions re-seek forward), so no entry
  can be claimed twice per call; progress across calls is the caller's
  responsibility (start = returned cursor).

### 3.7 XDEL / XDELEX / XTRIM (`t_stream.c:5520-5591`, `5593-5720`, `5722-5790`)

- XDEL: `streamDeleteItem` per id (`t_stream.c:1853-1866`) = tombstone flag +
  counters, `s->length--` (`1772-1832`); bumps `max_deleted_entry_id`, fixes
  `first_id` (`5544-5567`). **No PEL interaction** — NACKs for deleted ids
  survive until a later touch (§3.3–3.6) or a DELREF cleanup.
- XTRIM: `streamTrim` (`t_stream.c:1038-1247`) removes whole nodes or
  per-entry tombstones below MINID/past MAXLEN; KEEPREF leaves PEL refs,
  DELREF cleans them via `streamCleanupEntryCGroupRefs` (`1172-1174`), ACKED
  deletes only unreferenced entries (`streamEntryIsReferenced`,
  `t_stream.c:3725-3756`).

### 3.8 XSETID (`t_stream.c:4199-4296`)

Rewrites `s->last_id` (guarded `>= max_deleted_entry_id` and, when
`length>0`, `>= streamLastValidID`; **unguarded when the stream is empty** —
`4238-4255`) and `entries_added` (clamping groups' `entries_read`, `4262-4281`).
Does not touch groups' `last_id` or PELs. Excluded from the model's transition
set (named, §7); noted because it voids stream-last_id monotonicity on empty
streams.

## 4. PEL time-ordered list and NACK zone (`t_stream.c:6303-6447`)

Doubly-linked list over NACKs, ordered by `delivery_time`; zone
`[pel_time_head .. pel_nack_tail]` holds XNACKed (unowned, `delivery_time=0`)
entries.

- `pelListInsertAfter`/`AtTail` (`6316-6341`), `pelListUnlink` (`6343-6367`),
  `pelListInsertSorted` — skips the NACK zone, never inserts inside it
  (`6369-6390`), `pelListInsertChainSorted` (`6394-6418`),
  `pelListInsertNacked` — sets `delivery_time=0`, appends to zone end
  (`6420-6426`), `pelListUpdate` = unlink+set-time+insert-sorted (`6442-6446`).
- Invariants worth modeling abstractly (ordered sequence + boundary index):
  (a) zone entries are exactly the unowned ones, contiguous at the head;
  (b) `pelListInsertSorted/ChainSorted` never place a node inside the zone;
  (c) unlink/relink keeps head/tail/boundary consistent — the CLAIM walk
  (`t_stream.c:2385-2471`) relies on head = least `delivery_time` outside the
  zone to find idle entries in O(1)-ish.

## 5. Blocking/wakeup mechanics (`src/blocked.c`)

- `blockForKeys` (`400-450`): client appended to the per-key FIFO list; for
  XREADGROUP also registered in `blocking_keys_unblock_on_nokey`.
- `signalKeyAsReadyLogic` (`498-556`): no-op if no blocked client could match;
  dedup via `db->ready_keys` (a key already queued is not re-queued, `538-545`).
- `handleClientsBlockedOnKeys` (`347-392`): drains `server.ready_keys`;
  `handleClientsBlockedOnKey` (`619-674`) re-serves waiters **in FIFO block
  order**, capped at the initial list length, rotating the list so a client that
  re-blocks goes to the tail — fairness, and the reason a woken client is served
  *at most once per signal*.
- `unblockClientOnKey` (`726-760`): removes the client from the key, then
  **re-executes the command inside an execution unit**; the XREADGROUP serve
  guards (§3.3) decide what it actually gets; if still nothing, `blockForKeys`
  re-arms. Timeout expiry (`blocked.c:189-251` region) replies null.
- Consequence for claims: "a blocked consumer wakes on a matching new entry
  exactly once and only receives entries `> group->last_id` at serve time"
  decomposes into (ready-list FIFO + dedup) × (serve guards at reprocess).

## 6. Candidate claims (all exhaust-feasible at brief sizing)

C1 **GroupLastIdMonotone** — Except across an `XGROUP SETID` transition,
`group->last_id` never decreases. Guards: delivery `t_stream.c:2509`,
XCLAIM LASTID `t_stream.c:5048`; the SETID exception `t_stream.c:4120`.
C2 **NewDeliveryMonotone** — Absent SETID, the per-group sequence of ids
delivered as *new* (XREADGROUP `>`) is strictly increasing: no entry `<=` a
pending/delivered position is re-delivered as new. Guards: start=
`group->last_id+1` (`t_stream.c:3509-3512`), serve-only-if
`streamLastValidID > group->last_id` (`3441-3444`), monotone bump (`2508-2522`).
(Brief's "streamLastValidGroupID" has no such function in the tree; the claim is
about `streamLastValidID` `t_stream.c:1868-1878` vs `group->last_id`.)
C3 **PELPartition** — Group PEL = disjoint union of consumer PELs plus unowned
(NACK-zone) entries; `nack->consumer` names exactly the consumer whose PEL
contains the NACK; every consumer-PEL entry is in the group PEL. Mutation
chokepoints: create `t_stream.c:2573-2600`, transfer `5155-5176` /
`5431-5455` / `2418-2428`, release `4404-4412` / `3702-3716` / `5110-5116` /
`5410-5416` / `2165-2181`, XNACK `4536-4543`, DELCONSUMER `3950-3962`.
C4 **PELBoundedByLastId** — Absent SETID-rewind and FORCE-claim of
never-delivered ids, every group PEL id `<= group->last_id` (each was actually
delivered first: NACK creation happens only at/after the `last_id` bump,
`t_stream.c:2508-2522` before `2573-2600`).
C5 **ClaimTransferAtomic** — A successful XCLAIM/XAUTOCLAIM/CLAIM-walk transfer
moves the entry exactly once: group PEL size unchanged, entry leaves the old
consumer PEL and enters the new one in the same step, `delivery_count` increases
by exactly 1 (absent RETRYCOUNT). `t_stream.c:5155-5176`, `5431-5455`.
C6 **DeletedNotServedWithPayload** — A PEL entry whose stream entry was deleted
(XDEL/XTRIM tombstone) is never emitted with payload: history read emits id+nil
(`t_stream.c:2700-2710`); CLAIM/XCLAIM/XAUTOCLAIM paths drop the NACK from both
PELs instead (`2165-2181`, `5105-5120`, `5405-5420`). After any such touch the
NACK is gone from group and consumer PEL.
C7 **BlockedWakeServesNew** — A client blocked on `>` wakes only via a signal
(XADD/XNACK/claim-timeout/destroy) and, on reprocess, receives only entries
`> group->last_id` at serve time — never its own PEL history as "new" (history
requires an explicit non-`>` id, `t_stream.c:3434-3435`; `>` rewrites to current
`last_id`, `3441-3444`). Each signal serves each waiter at most once
(`blocked.c:629-648`).
C8 **AutoclaimProgress** — One XAUTOCLAIM call visits each PEL entry at most
once (forward-only iterator + re-seek on delete, `t_stream.c:5400-5423`), and
the returned cursor is `>` every id claimed in the call (`5468-5478`); a
follow-up call starting at the cursor cannot re-claim them (their
`delivery_time` was just reset, so the idle filter rejects until time passes,
`5426-5429`) — no infinite same-entry claim loop while the caller advances the
cursor.
C9 (structure, optional) **NackZoneIntegrity** — NACK zone = exactly the
unowned entries, contiguous at the head; sorted inserts never land inside it
(`t_stream.c:6369-6390`, `6420-6426`).

## 7. What is modeled away (each omission named)

1. **Storage encoding**: rax + listpack layout, master-entry compression,
   tombstone flags/counters, node splitting (`t_stream.c:686-990`,
   `1542-1836`). Entries are abstract live/deleted bits keyed by id.
2. **128-bit IDs**: `(ms,seq)` pairs collapse to a small integer id domain
   `0..ENTRIES`; ordering is total and dense. `streamNextID` overflow
   (`t_stream.c:355-365`), XADD id-exhaustion (`2963-2968`) out.
3. **Payloads**: field/value pairs irrelevant to every claim; entries carry no
   data.
4. **`entries_read` / lag accounting** (`t_stream.c:1954-2123`,
   `2509-2521`): INFO observability, no effect on PEL/last_id safety.
5. **INFO Streams distribution stats** (`t_stream.c:157-308`,
   `streamUpdateCGStat` etc.): metrics bookkeeping, no state-machine role.
6. **Propagation / AOF / replication** (`t_stream.c:2125-2248`,
   `streamPropagate*`): deterministic re-execution of the same effects on
   replicas; single-node model. Also `preventCommandPropagation`,
   `rewriteClientCommandArgument` for AOF.
7. **Multi-stream XREADGROUP** (`t_stream.c:3326-3620` loop over streams):
   one stream, one group. Multi-key blocking order folds away.
8. **Reply-shaping bounds**: COUNT kept (it bounds the CLAIM/autoclaim walks);
   MAXCOUNT/MAXSIZE/`pel_cleanup_budget` (`t_stream.c:2250-2256`,
   `3359-3367`) are perf/byte budgets, trimmed away.
9. **Real time**: `commandTimeSnapshot`/ms clock → abstract monotone tick
   `{0..T}`; idle = tick difference ≥ min-idle. CLOCK/IDLE/TIME option edge
   cases (future times, `t_stream.c:5060-5072`) out.
10. **XSETID** (`t_stream.c:4199-4296`): excluded from transitions; it can
    regress `s->last_id` on an emptied stream (`4238-4255`) and clamp
    `entries_read` — both void claims trivially and are administrative.
11. **IDMP dedup** (`t_stream.c:4298-4364`, `6550+`): producer idempotency,
    no interaction with groups/PEL.
12. **Client/event-loop glue**: CLIENT_DENY_BLOCKING (`t_stream.c:3570-3573`),
    MULTI/EXEC, keyspace notifications, `server.dirty`, `keyModified`/LRM,
    memory tracking (`updateSlotAllocSize`), module blocked clients
    (BLOCKED_MODULE, `blocked.c:655-673`). None carry model-able interleaved
    state.
13. **Multi-group strategies**: XACKDEL/XDELEX/XTRIM ACKED & DELREF semantics
    across *several* groups (`streamEntryIsReferenced`,
    `t_stream.c:3725-3756`, incl. the `min_cgroup_last_id` cache and its
    invalidation at `3622-3636`) — with one group the cache is trivial. Named
    as a follow-up model (streamsgroup-multi), not this one.
14. **Approx trim (`~`), LIMIT, MAXLEN** (`t_stream.c:1038-1247`): XTRIM is
    modeled as exact MINID removal ≡ repeated XDEL, per brief.
15. **XREAD (no group), XRANGE/XREVRANGE/XLEN, XPENDING, XINFO**: read-only
    w.r.t. group state (XREAD touches nothing shared with groups).
16. **Persistence**: RDB load paths (`pelListInsertSorted` on load,
    `t_stream.c:6369`), RESTORE, defrag. No crash/restart in this model.
17. **DELCONSUMER pending-loss** (`t_stream.c:3944-3969`): fixed 2-consumer
    population; named as a variant (V5), not in the main ladder.
18. **NOACK reads**: modeled as a per-read boolean; they skip NACK creation
    (`t_stream.c:2572`) but still bump `group->last_id` — kept because C2/C4
    interact with it.

## 8. Model design projection

### 8.1 Sizing estimate (exhaust vs prove)

Params (brief): STREAMS=1, GROUPS=1, CONSUMERS=2, ENTRIES=4, XADD range 4,
DCOUNT_CAP=2, ticks T∈{0,1,2} (idle granularity), COUNT≤2.

Raw product (before reachability pruning):

| component | values | count |
|---|---|---|
| `stream_last_id` | 0..4 | 5 |
| live mask over 4 ids (added in order ⇒ prefix) | ≤2^4 | 16 |
| `group_last_id` | 0..4 | 5 |
| per-entry PEL owner ∈ {none,A,B,unowned} (only ids ≤ group_last_id) | ≤4^4 | 256 |
| per-entry delivery_count ∈ {1,2} (PEL entries only) | ≤2^4 | 16 |
| per-entry delivery tick ∈ {0,1,2} (PEL entries only) | ≤3^4 | 81 |
| consumer blocked flags | 2^2 | 4 |
| ready/claim-signal flags | ≤4 | 4 |
| global tick | 3 | 3 |

Raw upper bound ≈ 5·16·5·256·16·81·4·4·3 ≈ 2.4·10^9 — but correlation pruning
(owner/dcount/dtick only for delivered ids; live mask ⊑ added prefix;
`group_last_id ≤ stream_last_id`; zone contiguity) collapses the reachable
space by ~4 orders of magnitude. **Expected reachable: ~80k states** (matches
the brief's estimate) → **exhaust tier**, command:

    bash port/run-model.sh streamsgroup -- --max-states 300000

Prove tier (`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000
./target/release/danger prove danger/redis_streamsgroup.dg`) only if ENTRIES or
CONSUMERS grow (projection: ENTRIES 4→6, CONSUMERS 2→3 pushes raw product past
10^12; grow only per the design's projection, never mid-iteration).

### 8.2 Interaction model

- Machines: `consumer[2]` (XREADGROUP new/history/CLAIM, XACK, XCLAIM,
  XAUTOCLAIM, block/wake), `producer` (XADD + optional inline trim),
  `admin` (XDEL, XTRIM≡XDEL-prefix, XGROUP SETID — variant-gated, XNACK —
  variant-gated). Shared state = §1 tables.
- Every transition = one atomic redis command (or, for multi-id commands, one
  atomic per-id step inside the command — the per-id steps don't interleave with
  other clients, so folding the whole command into one transition is sound and
  cheaper; the CLAIM/autoclaim walks fold likewise).
- Blocking: consumer marks `blocked`; signal transitions (XADD/XNACK/cron) set
  `ready`; a wake transition (FIFO, at most once per signal) re-runs the serve
  guards, then either serves or re-blocks. Timeout arm = nondeterministic
  unblock-with-null (per danger syntax "else arm is the timeout").

### 8.3 Claim → tier mapping

C1–C8 all exhaust at the brief sizing. C9 (NackZoneIntegrity) rides the same
model if XNACK is included (variant V4) — otherwise deferred. Expected-fail
variants (SETID rewind vs C1/C2/C4; FORCE-claim vs C4) are run to harvest the
counterexamples as documentation, not fixed: they are real redis behavior.

## 9. Spot citations verified against tree

| cite | what | status |
|---|---|---|
| `t_stream.c:2508-2522` | group last_id bump on delivery | ✅ read |
| `t_stream.c:2573-2600` | NACK create/reassign on delivery | ✅ read |
| `t_stream.c:3441-3444` | `>` serve guard + `*gt = *last` | ✅ read |
| `t_stream.c:3509-3512` | start = last_id+1 (via IncrID) | ✅ read (lines 3506-3512) |
| `t_stream.c:4120` | SETID unconditional last_id write | ✅ read |
| `t_stream.c:5047-5050` | XCLAIM LASTID guarded by `>` | ✅ read |
| `t_stream.c:5105-5120` | XCLAIM drops NACK of deleted entry | ✅ read |
| `t_stream.c:5155-5176` | XCLAIM transfer sequence | ✅ read |
| `t_stream.c:5400-5478` | XAUTOCLAIM scan/cleanup/cursor | ✅ read |
| `t_stream.c:4404-4412` | XACK dual-PEL removal | ✅ read |
| `t_stream.c:3677-3723` | streamCleanupEntryCGroupRefs | ✅ read |
| `t_stream.c:1772-1832` | tombstone semantics of delete | ✅ read |
| `t_stream.c:3051` | XADD signalKeyAsReady | ✅ read |
| `blocked.c:347-392` / `619-674` / `726-760` | ready-list drain, FIFO reprocess | ✅ read |
| `t_stream.c:6474-6541` + `blocked.c:831` | claim-timeout track/drain | ✅ read |
| `t_stream.c:6303-6447` | PEL time-list helpers | ✅ read |
| `stream.h:110-172` | streamCG/streamConsumer/streamNACK | ✅ read |

## 10. Remaining work (for the design/model chains)

- Design (`docs/design/streamsgroup.md`): params, shared-state layout, procs,
  transitions with cites, invariant ladder C1–C8 (C9 variant), variants with
  expected verdicts, sizing. 
- Model authoring (`danger/redis_streamsgroup.dg`): smoke-first at brief
  sizing; expected-fail variants harvested as documented counterexamples.
- Multi-group follow-up (streamsgroup-multi): `min_cgroup_last_id` cache
  invalidation vs ACKED/DELREF strategies (§7 item 13).

RECON-COMPLETE
