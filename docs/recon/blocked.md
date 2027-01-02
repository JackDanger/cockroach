# Recon: blocking commands (BLPOP/BRPOP/BZPOP*/XREAD BLOCK + timeout/module arms)

pin: `redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (checkout `/home/termag/termag/projects/redis/redis`)
Status: RECON-COMPLETE (pending; the last line of this file is authoritative)
Brief: `port/briefs/blocked.txt`

## 0. Source map

- `src/blocked.c` (854 lines) — the whole generic blocking machinery: `blockClient` (74),
  `unblockClient` (185), `blockForKeys` (400), `signalKeyAsReadyLogic` (498),
  `handleClientsBlockedOnKeys` (347), `handleClientsBlockedOnKey` (621),
  `unblockClientOnKey` (726), `releaseBlockedEntry` (566), `unblockClientOnTimeout` (805),
  `blockedBeforeSleep` (826). `blockingState` struct: `src/server.h:1378-1404`.
- `src/timeout.c` — blocked-client timeout radix tree: `addClientToTimeoutTable` (96),
  `removeClientFromTimeoutTable` (107), `handleBlockedClientsTimeout` (118),
  `checkBlockedClientTimeout` (21), monotonic deadline parse (186-193).
- `src/t_list.c` — BLPOP/BRPOP/BLMPOP: `blockingPopGenericCommand` (1305-1371),
  `blpopCommand` (1374), `brpopCommand` (1378); BLMOVE (1384-1401); BLMOVEM
  EXACTLY's `BLOCKED_LIST_NONEMPTY` choice (1721-1735); push side
  `pushGenericCommand` (484-527).
- `src/t_zset.c` — BZPOPMIN/MAX: `blockingGenericZpopCommand` (5191-5241); BZMOVE block
  (6011-6042).
- `src/t_stream.c` — XREAD/XREADGROUP BLOCK arm (3565-3600), `blockForKeys` at 3598 with
  `unblock_on_nokey=xreadgroup`; stream ready signals at 3042, 4148, 4571, 6534.
- `src/db.c` — ready-signal call sites: fresh key `signalKeyAsReady` (470, inside
  `dbAddByLink`); overwrite/delete `signalDeletedKeyAsReady` (677, 942);
  overwrite-with-list re-signal (848-850); `scanDatabaseForReadyKeys` (2676-2688) and
  `scanDatabaseForDeletedKeys` (2691-2726) for SWAPDB/FLUSHDB.
- `src/server.c` — the two scheduling points: post-command serve
  (`call(c,flags); if (listLength(server.ready_keys) ...) handleClientsBlockedOnKeys();`
  5146-5148) and `beforeSleep` → `blockedBeforeSleep` (2048).
- `src/module.c` — module blocked clients: `unblockClientFromModule` (8613-8652),
  `isModuleClientUnblocked` (8595-8599), `moduleUnblockClientByHandle` (9123-9137),
  `moduleUnblockClient` (9139-9143), `RM_UnblockClient` (9171-9184),
  `RM_SignalKeyAsReady` (9118-9120), `moduleHandleBlockedClients` (9220-).
- `src/cluster.c` — `clusterRedirectBlockedClientIfNeeded` (1580-) — env arm, not modeled.
- Per-db dicts and the ready queue: `redisDb.blocking_keys` / `blocking_keys_unblock_on_nokey`
  / `ready_keys` (`src/server.h:1279-1285`), `readyList` (`src/server.h:1406-1426`),
  `server.ready_keys` (`src/server.h:2689`).

## 1. Structures (the shared state)

1.1 — Per-db waiter registry `db->blocking_keys`: dict key → `list *` of `client*`, FIFO
(`server.h:1279`). Insertion is `listAddNodeTail(l,c)` in `blockForKeys` (`blocked.c:429`);
service reads `listFirst` (`blocked.c:639`). This list IS the wait queue per key.

1.2 — Per-client blocked-key set `c->bstate.keys`: dict key → `listNode*` (the client's
position node in the db-side list of 1.1), so release is O(1) unlink
(`blocked.c:415-430`, `blocked.c:575-580`; struct field `server.h:1385`). One client can be
in N db-side lists at once (multi-key BLPOP).

1.3 — `db->blocking_keys_unblock_on_nokey`: dict key → refcount of waiters that want a wake on
key *deletion* (XREADGROUP, module `REDISMODULE_BLOCK_UNBLOCK_DELETED`); a subset of
`blocking_keys` (`server.h:1280-1282`; incremented `blocked.c:433-441`, decremented/removed
`blocked.c:589-597`).

1.4 — Ready queue: `db->ready_keys` dict (dedup; `server.h:1285`) + `server.ready_keys` list of
`readyList{db,key,wake_modules}` (`server.h:1406-1426, 2689`). A key is queued at most once
between drains: `dictAddRaw(db->ready_keys,...)`; existing → early return
(`blocked.c:535-545`). The entry is removed from the dict *before* serving, so the same key
can be re-signaled mid-drain (`blocked.c:379`).

1.5 — Timeout table: radix tree keyed `[8B BE monotonic deadline]+[8B client ptr]`
(`timeout.c:70-88`), populated at block time when `timeout != 0` (`blocked.c:86` →
`timeout.c:96-105`, `CLIENT_IN_TO_TABLE` flag), torn down on any other unblock
(`blocked.c:215` → `timeout.c:107-115`).

1.6 — Counters: `server.blocked_clients`, `server.blocked_clients_by_type[btype]`
(`blocked.c:83-84`, `blocked.c:210-211`). `blocked_clients_by_type` is the fast-path filter
for signals (`blocked.c:511-520`).

1.7 — Client flags/state bits that matter: `CLIENT_BLOCKED`, `CLIENT_PENDING_COMMAND` (set
`blocked.c:449`, cleared on re-execution `blocked.c:745` or timeout `blocked.c:810-811`),
`CLIENT_REEXECUTING_COMMAND` (`blocked.c:746,772`; suppresses timeout overwrite on re-block,
`blocked.c:405-408`), `CLIENT_UNBLOCKED` (reprocess queue membership, `blocked.c:177-180`),
`bstate.btype ∈ {BLOCKED_NONE, BLOCKED_LIST, BLOCKED_LIST_NONEMPTY, BLOCKED_ZSET,
BLOCKED_STREAM, BLOCKED_WAIT, BLOCKED_WAITAOF, BLOCKED_MODULE, BLOCKED_POSTPONE(_TRIM),
BLOCKED_SHUTDOWN, BLOCKED_LAZYFREE}` (`server.h:1379`).

## 2. Lock/partition scheme

There are no locks: this is the single-threaded event loop. The partition of work is
**scheduling points**, and every "interleaving point" in this subsystem is one of these:

2.1 — **Post-command serve** (`server.c:5146-5148`): after every top-level `call()` that left
`server.ready_keys` non-empty, `handleClientsBlockedOnKeys()` drains the queue. A command is
atomic; signals accumulate *during* it and are served *after* it. Inside MULTI/EXEC or Lua,
signals accumulate across the whole script and the drain happens once at the end — so a
script can `LPUSH k; LPOP k` and leave waiters to wake on an empty key (see §5.4).

2.2 — **beforeSleep sequence** (`blocked.c:826-854`, called `server.c:2048`):
`handleBlockedClientsTimeout()` (timeouts) → `handleClaimableStreamEntries()` (stream PEL
expiry → `signalKeyAsReady`, `t_stream.c:6508-6541`) → `processClientsWaitingReplicas()`
(WAIT/WAITAOF) → `handleClientsBlockedOnKeys()` → `moduleHandleBlockedClients()` →
`processUnblockedClients()`. Timeout beats ready-serve within one beforeSleep (ordering at
`blocked.c:829-848`), but post-command serve (2.1) beats both across a loop iteration.

2.3 — **Re-entrancy guard**: `handleClientsBlockedOnKeys` has a static
`in_handling_blocked_clients` flag (`blocked.c:351-354, 390`) — a nested drain (e.g. from a
reprocessed BLMOVE's push) is refused; new signals land in the *fresh* `server.ready_keys`
list swapped in at `blocked.c:369-371` and are handled by the outer `while` loop
("iterate again and again", comment `blocked.c:341-345`).

2.4 — The one real lock in the subsystem: `moduleUnblockedClientsMutex` guarding the
module→main-thread hand-off list + pipe wakeup (`module.c:9124-9134`). Module worker threads
are the only true concurrent writers; the hand-off is a one-bit flag (`bc->unblocked = 1`)
plus list append.

## 3. Acquire/release/conflict paths

3.1 — **Block (acquire)** — `blockingPopGenericCommand` (`t_list.c:1305-1371`): parse
monotonic deadline (1310-1311); scan argument keys *in order* (1314-1327): skip missing,
type-error on wrong type, skip empty; first servable key wins — pop head (BLPOP) / tail
(BRPOP) and reply (1345-1359). Nothing servable → `CLIENT_DENY_BLOCKING` check (1364-1367)
→ `blockForKeys(c,BLOCKED_LIST,keys,numkeys,timeout,0)` (1371).
`blockForKeys` (`blocked.c:400-453`): per key, client-side `dictAddRaw` (415-418, dup keys
skipped), db-side `dictAddRaw` into `blocking_keys` (421-427), `listAddNodeTail(l,c)` (429),
store position node client-side (430), `unblock_on_nokey` accounting (433-441),
`CLIENT_PENDING_COMMAND` (449), `blockClient` (450) → flags+counters+timeout table
(`blocked.c:81-86`).
Same shape for zset (`t_zset.c:5191-5241`), stream (`t_stream.c:3565-3600`, with `$`
rewritten to the current last-ID before blocking, 3575-3583, and
`unblock_on_nokey=xreadgroup`, 3598).

3.2 — **Signal (conflict edge)** — push side: fresh list created by `dbAddByLink` →
`signalKeyAsReady(db,key,OBJ_LIST)` (`db.c:470`, reached from `pushGenericCommand`
`t_list.c:500`); push to a *pre-existing* list → `signalKeyAsReadyNonEmptyList`
(`t_list.c:516-521`, comment explains dbAdd already covers the fresh case). Overwrite with a
list (`db.c:846-850`), delete/overwrite-away (`db.c:677, 942` → `signalDeletedKeyAsReady`),
SWAPDB/FLUSHDB scans (`db.c:2685, 2722`), module `RM_SignalKeyAsReady`
(`module.c:9118-9120`), stream PEL expiry (`t_stream.c:6534`).
`signalKeyAsReadyLogic` (`blocked.c:498-563`): filter by `blocked_clients_by_type` counters
(511-520) — note a `BLOCKED_LIST` signal counts both LIST and LIST_NONEMPTY waiters
(511-514), a `BLOCKED_LIST_NONEMPTY` signal serves *only* NONEMPTY waiters and sets
`wake_modules=0` (505-506); then require a waiter for *this* key — deleted:
`blocking_keys_unblock_on_nokey` (522-525), else `blocking_keys` (529-531); then dedup into
`db->ready_keys` and append `readyList` to `server.ready_keys` (535-552).

3.3 — **Serve (release/conflict resolution)** — `handleClientsBlockedOnKeys`
(`blocked.c:347-398`): guard (351-354); loop: swap in a fresh `server.ready_keys` (369-371);
per entry: delete from `db->ready_keys` *first* (379) so re-signal is legal mid-drain;
`handleClientsBlockedOnKey` (381).
`handleClientsBlockedOnKey` (`blocked.c:621-679`): find the key's waiter list (626); bound
work by the *initial* length `count` (631) so a re-blocking client can't livelock the drain;
per iteration: re-find the list (a previous serve may have emptied/freed it, 634-637),
**rotate head to tail before touching the client** (646) — if the client stays blocked or
re-blocks it lands at the tail and other waiters keep their relative order; then *re-validate
the shape*: `lookupKeyReadWithFlags(..., LOOKUP_NOEFFECTS)` (649), `native_match` requires
the object's blocked-type to equal the waiter's btype, with `BLOCKED_LIST` objects also
matching `BLOCKED_LIST_NONEMPTY` waiters (653-657); module clients match any existing object
(659-660); `unblock_on_nokey` waiters match unconditionally (661). Only then
`unblockClientOnKey` (665) or, for modules with `wake_modules`, `moduleUnblockClientOnKey`
(666-669).
`unblockClientOnKey` (`blocked.c:726-779`): `releaseBlockedEntry(c, de, remove_key=1)` (730)
— unlink from the db-side list, drop empty per-key structures, decrement
`blocking_keys_unblock_on_nokey` (566-599); `unblockClient(c, 0)` (737) →
`unblockClientWaitingData` releases *all other* keys the client was on (455-469 via 190),
counters down, flags cleared, timeout table entry removed (209-215); then **reprocess the
original command** under `CLIENT_REEXECUTING_COMMAND` (744-772):
`processCommandAndResetClient` (753) re-runs BLPOP's scan (§3.1) — it pops (the common case)
or re-blocks (data was taken by an earlier waiter in the same drain), in which case it is
appended at the tail again (`blocked.c:429`) exactly where the pre-serve rotation put it.

3.4 — **Timeout (release)** — `handleBlockedClientsTimeout` (`timeout.c:118-137`): walk the
radix tree in deadline order, stop at the first future deadline (130); per expired entry:
clear `CLIENT_IN_TO_TABLE` (131), `checkBlockedClientTimeout` (132) → `unblockClientOnTimeout`
(`blocked.c:805-815`): module-already-unblocked guard (807), `replyToBlockedClientTimedOut`
— null array for list/zset/stream (255-257) — clear `CLIENT_PENDING_COMMAND` (810-811),
`unblockClient(c,1)` (813) which releases all keys (§3.3 cleanup) and queues for
reprocessing (`blocked.c:216` → `queueClientForReprocessing` 174-182 →
`processUnblockedClients` 116-157).

3.5 — **Module arm** — `unblockClient` dispatches `BLOCKED_MODULE` to
`unblockClientFromModule` after releasing key waits if blocked on keys
(`blocked.c:193-195`). `unblockClientFromModule` (`module.c:8613-8652`): fire disconnect
callback; **if `bc->blocked_on_keys && !bc->unblocked`, call `moduleUnblockClient`**
(8644-8646) — a client blocked on keys can never be stranded without its
`RedisModuleBlockedClient` being queued for the reply path; then `bc->client = NULL` (8651)
so late module-thread unblocks are no-ops for a dead client. `moduleUnblockClientByHandle`
(`module.c:9123-9137`) sets `bc->unblocked = 1` under `moduleUnblockedClientsMutex`, appends
to `moduleUnblockedClients`, pipe-wakes the loop. The exact-once interlock with timeout:
`unblockClientOnTimeout` returns immediately if `isModuleClientUnblocked(c)`
(`blocked.c:807` → `module.c:8595-8599`). `moduleHandleBlockedClients` (9220-) drains the
list in beforeSleep (§2.2), skipping reply callbacks for key-blocked clients already served
by `moduleTryServeClientBlockedOnKey`.

## 4. What is modeled away (each omission named; repeat in the .dg header)

1. **WAIT / WAITAOF** (`blockForReplication` `blocked.c:681-688`, `blockForAofFsync`
   690-699, `processClientsWaitingReplicas`): replication-offset counters, not key-shaped
   state; different conflict surface. Only the *timeout exit* claim (C5) covers them as a
   named btype.
2. **BLOCKED_POSTPONE / POSTPONE_TRIM / SHUTDOWN / LAZYFREE** (`blocked.c:702-720`,
   199-207, 269-325): pause/shutdown/lazyfree plumbing; `disconnectAllBlockedClients`
   skips POSTPONE (306-307). No key interleaving.
3. **Cluster redirect** (`cluster.c:1580-`, invoked from `clientsCronHandleTimeout`
   `timeout.c:55-59`): single-node model; cluster slot migration is out of scope.
4. **`unblock_on_nokey` / XREADGROUP deletion wake** (`blocked.c:433-441`, 521-525,
   589-597; `db.c:677,942,2722`): the refcounted deletion-signal path. Named, modeled away;
   the serve-side re-validation (§3.3, `blocked.c:649-661`) subsumes its *wake* half.
5. **Stream claim-timeout watcher** (`trackStreamClaimTimeouts`, `t_stream.c:3595-3596`;
   `handleClaimableStreamEntries`, 6508-6541): a second signal *source*; the model's pusher
   already produces arbitrary signal timings.
6. **Keyspace notification / reqres / stats / slowlog side effects** of unblock
   (`updateStatsOnUnblock` `blocked.c:94-113`): no model-able interleaved state.
7. **Module internals beyond the strand/exact-once contract**: `moduleTryServeClientBlockedOnKey`,
   temp clients, reply callbacks, threaded ctx (`module.c:8655-8760`, 9220-9330). Per the
   brief, a module client appears only as a btype with one unblock arm
   (`moduleUnblockClientByHandle`, 9123-9137) and the `blocked.c:807` guard.
8. **`CLIENT_DENY_BLOCKING`** (MULTI/Lua context, `t_list.c:1364-1367`): blocks become
   immediate null replies — removes the block transition, not a race.
9. **BLMOVE/BLMOVEM push-side re-signal inside a drain** (the "iterate again and again"
   loop, `blocked.c:341-345, 369-371`): the drain-swap mechanism is modeled (it is the
   re-signal ordering), but BLMOVEM EXACTLY's `BLOCKED_LIST_NONEMPTY` btype
   (`t_list.c:1721-1735`) is collapsed: modeled waiters are plain `BLOCKED_LIST`, and the
   signal-type distinction (`blocked.c:505-517`) is modeled away except as the
   `wake_modules` bit.
10. **The query-buffer reprocess queue** (`queueClientForReprocessing`/`processUnblockedClients`,
    `blocked.c:116-182`): pipelined-command plumbing after unblock; the model treats the
    unblock reply as terminal.
11. **Encodings, memory tracking, defrag, expires**: `lookupKeyReadWithFlags` effects are
    suppressed at serve time by `LOOKUP_NOEFFECTS` (`blocked.c:649`) — precisely so this
    subsystem does not touch them.
12. **Event-loop glue itself** (ae/epoll, read/write handlers, `processInputBuffer`):
    single-threaded I/O, no interleaved state (per AGENTS.md rule).

## 5. Interleaving points where model-able state crosses

5.1 — **Push vs. wait scan**: pusher's create+signal (§3.2) is atomic with its command; the
popper's key scan (§3.1) either sees the data (pops immediately) or blocks and relies on the
queued signal. A signal for a key with *no* waiters is dropped at `blocked.c:529-531` —
safe only because a later BLPOP re-scans the data itself. This is the "no lost wakeup"
argument, and it is checkable.

5.2 — **Serve drain vs. re-block**: within one `handleClientsBlockedOnKey`, waiter W1 is
unblocked and reprocessed; its re-run may re-block (data gone) or even push (BLMOVE dst),
which re-signals keys into the *fresh* ready list (`blocked.c:369-371`); the outer loop
picks them up after the current list. Rotation (646) + initial-count bound (631) +
re-find (634-637) are the three mechanisms keeping this fair and terminating. All three are
in the model.

5.3 — **Two waiters, one key, one element**: both in the same db-side list; the serve takes
the head (post-rotation), reprocess pops the only element; the second waiter is then served
a lookup that finds the key missing → `native_match` false (`blocked.c:649-657`) → stays
blocked. Exactly-once consumption falls out of `releaseBlockedEntry` unlinking + the
shape check. Checkable as C2/C3.

5.4 — **Script-internal signal, empty at drain**: MULTI/Lua `LPUSH k a; LPOP k` leaves a
queued ready entry for an empty/missing key; the drain wakes the head waiter, shape check
fails, rotation moves on (§3.3). Wake ≠ data — C1 must be stated as "wakes *and is served*
only when the shape holds", with "may spuriously re-validate and stay blocked" allowed.

5.5 — **Timeout vs. ready**: a client whose key became ready in iteration *i* is served in
the post-command drain of iteration *i* (§2.1) before beforeSleep's timeout walk (§2.2) can
fire; but a client whose signal arrived via a *module timer* (no command) or stream PEL
expiry (§2.2) races its own deadline inside one beforeSleep: timeout walk runs *first*
(`blocked.c:829-832` before 838). Either order is reachable at this pin; exact-once is kept
by the timeout-table teardown (`blocked.c:215`) and `CLIENT_IN_TO_TABLE` (§1.5).

5.6 — **Timeout vs. module unblock**: module thread sets `bc->unblocked=1` concurrently
(`module.c:9127`); main thread's timeout arm checks it first (`blocked.c:807`). Loser of the
race is a no-op. This is the only genuinely cross-thread interleaving in the subsystem;
modeled as a two-proc race on one bit.

5.7 — **Two-key waiter released from the second key**: client waits on {k1,k2}; push to k2;
serve finds it in k2's list; `releaseBlockedEntry(k2)` then `unblockClientWaitingData`
drops k1 (`blocked.c:730, 737→190, 455-469`). k1's other waiters must be untouched, and the
client must never again be reachable from k1's list (no stale position node — the O(1)
unlink at `blocked.c:580` is the only removal path).

## 6. Candidate model claims (all cites path:line; scoped exhaust-feasible)

**C1 (wake only on shape).** A blocked popper transitions BLOCKED→SERVED only when, at serve
time, at least one of its waited keys holds a non-empty list matching its blocked type;
the serve re-reads the key with `LOOKUP_NOEFFECTS` and re-validates
(`blocked.c:649-657, 661-665`; reprocess re-scans `t_list.c:1314-1327`). A wake that finds
no shape leaves the client blocked (`blocked.c:646` rotation, no unlink).

**C2 (consume exactly once).** One unblock produces exactly one reply and removes the client
from *every* waiter list: `releaseBlockedEntry` unlink + empty-cleanup
(`blocked.c:566-599`), all-keys release (`blocked.c:455-469` via 190), flag/counter/teardown
(`blocked.c:209-215`). No double reply for one unblock: after unblock the client is in no
`blocking_keys` list, so a subsequent ready entry for the same key cannot reach it
(`blocked.c:626-627` lookup fails / count bound 631); a key is dedup'd in the ready queue
(`blocked.c:535-545`) and de-queued before serve (`blocked.c:379`).

**C3 (FIFO with named nondeterminism).** Two same-key, same-direction waiters are served in
block order: tail insertion (`blocked.c:429`), head service with pre-serve rotation
(`blocked.c:639, 646`), initial-count bound (`blocked.c:631`). The documented and *only*
permitted reorder is the type-mismatch rotation (`blocked.c:329-345` comment; mismatch arm
653-661) — in the model: serve order == block order unless a mismatched-btype waiter was
rotated past. BLPOP(head) vs BRPOP(tail) on one list with two waiters: both orders of
`listTypePop(o,where)` are reachable (`t_list.c:1345-1359`) — the model must allow both and
nothing else.

**C4 (no lost wakeup; two-key arm).** A client blocked on {k1,k2} is reprocessed after a
push to *either* key, even if the pushed key is listed second: the signal is keyed by the
pushed key (`blocked.c:535-552`), the serve walks that key's own waiter list
(`blocked.c:626-631`), and the client is present there because `blockForKeys` registers it
on *all* argument keys (`blocked.c:415-430`). Dual edge: a push with zero waiters drops the
signal (`blocked.c:511-531`) yet no wakeup is lost, because the next BLPOP re-scans the data
before blocking (`t_list.c:1314-1327`).

**C5 (every block state exits at timeout).** Any blocked client with `timeout != 0` is in the
timeout radix tree (`blocked.c:86` → `timeout.c:96-105`), `handleBlockedClientsTimeout`
walks all expired entries every beforeSleep (`timeout.c:118-137` → `blocked.c:829`), and
`unblockClientOnTimeout` always replies and unblocks (`blocked.c:805-815, 241-267`).
`blockedClientMayTimeout` admits LIST/LIST_NONEMPTY/ZSET/STREAM/WAIT/WAITAOF
(`blocked.c:221-239`). Model statement: no reachable state with `now > deadline` and the
client still blocked (under fair T-FIRE scheduling); plus exact-once vs. the ready race
(§5.5) via `CLIENT_IN_TO_TABLE` (`timeout.c:104, 111-113, 131`).

**C6 (module client cannot be stranded).** For a `BLOCKED_MODULE` client blocked on keys,
every core-initiated unblock funnels through `unblockClientFromModule`, which queues the
blocked handle for the reply path iff it wasn't already (`module.c:8644-8646, 9123-9137`),
and the timeout arm defers to a module-side unblock already in flight
(`blocked.c:807`, `module.c:8595-8599`). Model: one bit (`unblocked`), two writers
(core timeout, module thread), claim = client leaves BLOCKED exactly once and
`bc->client` is never dereferenced after being nulled (`module.c:8651`).

## 7. Sizing estimate (exhaust vs prove)

Params (brief): KEYS=2 (k1,k2), 1 pusher P, 2 poppers A,B (+ TIME variant where one popper
has a finite deadline), list capacity MAXLEN=2, element identities = 2 tags, clock 0..3.

Raw product (before reachability):
- list contents: per key, length 0..2 over 2 tags with order: 1+2+4 = 7 → 7² = 49
- per-key waiter FIFO (sequence over {A,B}, len ≤ 2): 1+2+2 = 5 → 25
- per-popper phase: {READY, BLOCKED(key-subset ≤3), SERVED, TIMEDOUT} ≈ 6 → 36
- pusher element counter: ≤ 3
- ready set: subset of 2 keys × drain order ≈ 6; per-entry `wake_modules` folded in
- clock 0..3 → 4; per-popper deadline ∈ {∞,1,2} → 9
- module bit pair: 4

Product ≈ 49 × 25 × 36 × 3 × 6 × 4 × 9 × 4 ≈ **1.1×10⁸** raw, but the reachable fraction is
tiny: waiter-list membership is determined by phase, deadlines bind to the clock, the ready
set binds to recent pushes, and pushes are bounded by MAXLEN + element budget. Expected
reachable ≈ **6×10⁴ – 1.5×10⁵ states** (brief's ~80k) — inside the `port/run-model.sh blocked
-- --max-states 300000` envelope.

**Recommendation: exhaust tier** for the brief-sized model (smoke at MAXLEN=1 first, then the
full brief sizing, `--max-states 300000`). **Prove tier** (`DANGER_PROVE_WORK=1000000000
danger prove`) only for a named grown variant (KEYS=3 or 3 poppers or MAXLEN=3, raw product
> 2²³) — the invariant ladder in `docs/design/blocked.md` is written bottom-up so the same
file serves both tiers.

## 8. Notes for the designer

- The model's "scheduler" is the state: post-command drain (§2.1) vs. beforeSleep (§2.2)
  are the two interleaving contexts; `in_handling_blocked_clients` (`blocked.c:351-354`)
  justifies modeling the drain as non-reentrant with a deferred fresh list.
- Rotation-before-serve (`blocked.c:646`) is the single most bug-prone line in the
  subsystem — the model must reproduce it exactly, including the re-find after a serve
  freed the list (`blocked.c:634-637`).
- The timeout table's lazy cleanup comment (`timeout.c:72-76`) means stale entries are
  *filtered at walk time* by `checkBlockedClientTimeout`'s flag/timeout re-check
  (`timeout.c:21-33`) — model the walk as: expired entry → skip unless still blocked with
  that deadline.
- Watch the `CLIENT_REEXECUTING_COMMAND` timeout preservation (`blocked.c:405-408`) — a
  re-blocked client keeps its original deadline; a model that resets deadlines on re-block
  would falsify C5.
RECON-COMPLETE
