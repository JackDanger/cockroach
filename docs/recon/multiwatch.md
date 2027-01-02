# Recon: multiwatch — MULTI/EXEC + WATCH (wave-1 subsystem)

**Target:** `/home/termag/termag/projects/redis/redis/src/`
**Sources:** `multi.c` (546 lines), `db.c` (`keyModified`, `touchWatchedKey` call site,
`signalKeyAsReady`), `server.c` (`processCommand` queueing decision, `rejectCommand*`),
`server.h` (`multiState`, `pendingCommand`, client flags), `expire.c` (expiry signalling),
`blocked.c` + `module.c` (module-thread unblock path), `networking.c` (reset/free).
**Commit:** `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (pinned checkout)
**Scope:** the MULTI/EXEC queue state machine, the WATCH dirty-marking (CAS) machinery,
and the module-unblock ordering surface. SKIP: event-loop glue, RESP parsing, I/O
threads, replies, replication/AOF, keyspace notifications, client-side caching.

---

## Sources File Map

| File | Purpose | Concurrency scope |
|------|---------|-------------------|
| `multi.c:16-108` | client MULTI state lifecycle: `initClientMultiState` (:16), `freeClientMultiState` (:27), `queueMultiCommand` (:35), `discardTransaction` (:77), `flagTransaction` (:86), `multiCommand` (:91), `discardCommand` (:101) | main thread only |
| `multi.c:115-276` | `execCommandAbort` (:115), `execCommand` (:127) — the atomic apply | main thread only; `server.in_exec` (server.h:2216) |
| `multi.c:285-318` | `watchedKey` struct (:285-293) — doubly-linked via embedded `listNode`, offset math helpers (:295-318) | shared between per-client list and per-DB dict |
| `multi.c:321-454` | WATCH core: `watchForKey` (:321), `unwatchAllKeys` (:361), `isWatchedKeyExpired` (:393), `touchWatchedKey` (:415) | main thread; `REDIS_NO_SANITIZE` note at :409-413 |
| `multi.c:456-535` | `touchAllWatchedKeysInDb` (:466) — FLUSHDB/FLUSHALL/SWAPDB/slot-migration batch touch; `watchCommand` (:514), `unwatchCommand` (:531) | main thread |
| `db.c:1253-1260` | `keyModified` — the single funnel from "a key changed" to `touchWatchedKey` (:1256) (+ client-side-caching invalidate :1258) | called from every write path |
| `db.c:3077` | `keyIsExpired` — TTL check feeding `isWatchedKeyExpired` and the `wk->expired` bit | read-only |
| `server.c:4562-4600` | `rejectCommand`/`rejectCommandSds`/`rejectCommandFormat` — pre-execution rejects; `flagTransaction` (:4563, :4575); `execCommandAbort` when the rejected command is EXEC (:4566-4568, :4578-4580) | main thread |
| `server.c:5133-5148` | the queueing decision in `processCommand`: CLIENT_MULTI ∧ cmd ∉ {EXEC, DISCARD, MULTI, WATCH, QUIT, RESET} → `queueMultiCommand` (:5141), else `call` (:5144) | main thread |
| `expire.c:824-854, 924-936` | expire paths that signal: already-expired write target → delete + `keyModified` (:833); setting an expire → `keyModified` (:853); PERSIST → `keyModified` (:931) | main thread |
| `blocked.c:116-219` | `processUnblockedClients` (:116) — main-thread drain of `server.unblocked_clients`; `queueClientForReprocessing` (:172); `unblockClient` (:185) | main thread drain; enqueue from various paths |
| `module.c:290-291, 9122-9330` | `moduleUnblockedClients` list under `moduleUnblockedClientsMutex` (:290-291); `moduleUnblockClientByHandle` appends under the mutex (:9123-9134); `moduleHandleBlockedClients` drains on the main thread (:9222-9330) | **the one genuine cross-thread hand-off** |
| `networking.c:2197, 2389, 4530-4550, 3743` | RESET → `discardTransaction` (:2197); `freeClient` → `unwatchAllKeys` (:2389); `resetCommand` (:4530), `quitCommand` (:4547); `processPendingCommandAndInputBuffer` (:3743) | main thread |

---

## Structures

### Client-side transaction state (`server.h`)

| Field | Definition | Notes |
|-------|-----------|-------|
| `client.mstate` | `multiState` (server.h:1361-1374), member at :1696 | `commands` (array of `pendingCommand*`), `count` (:1364), `executing_cmd` (:1363), `cmd_flags`/`cmd_inv_flags` (:1366-1372), `alloc_count` (:1373) |
| `client.watched_keys` | `list*` of `watchedKey*` (server.h:1699) | per-client half of the dual linkage |
| `CLIENT_MULTI` | server.h:422 | in a MULTI context |
| `CLIENT_DIRTY_CAS` | server.h:424 | watched key touched → EXEC fails with nil |
| `CLIENT_DIRTY_EXEC` | server.h:432 | queueing error → EXEC fails with EXECABORT |
| `CLIENT_DENY_BLOCKING` | server.h:472 | set by EXEC for its duration (multi.c:164) |
| `CLIENT_BLOCKED` / `CLIENT_UNBLOCKED` / `CLIENT_PENDING_COMMAND` | server.h:423, :426, :456 | unblock/reprocess machinery |
| `pendingCommand` | server.h:2960-2976 | parsed argv + cmd + cached key result; pooled |

### DB-side watcher index

| Field | Definition | Notes |
|-------|-----------|-------|
| `redisDb.watched_keys` | `dict*` key → `list*` of clients (server.h:1286) | per-DB half of the dual linkage |
| `watchedKey` | multi.c:285-293: `{listNode node; robj *key; redisDb *db; client *client; unsigned expired:1}` | one struct lives in *both* lists; `node` is embedded so removal is O(1) without search (helpers multi.c:295-318); `expired` = "key was already expired when WATCH was called" (multi.c:352) |

### Queue growth discipline

`queueMultiCommand` (multi.c:35-74):
- **dirty short-circuit:** if `CLIENT_DIRTY_CAS|CLIENT_DIRTY_EXEC`, return *without
  enqueueing* (multi.c:38-40) — memory optimization with an observable effect:
  `mstate.count` freezes at whatever it was when the client went dirty.
- initial allocation 2 slots, doubling to `INT_MAX` (multi.c:42-50).
- moves the head `pendingCommand` out of `c->pending_cmds` (multi.c:55-57), then
  `count++` (:63). `executing_cmd` reset to -1 at init (:23), set per subcommand at :233.

---

## Lock / Partition Scheme

**There is none — and that is the point.** Every line of `multi.c`, `touchWatchedKey`,
and the queueing decision runs on Redis's single main event-loop thread. Atomicity of
EXEC is not achieved by locks but by *non-preemption*: from `execCommand`'s dirty check
(multi.c:150) through the per-command `call()` loop (multi.c:233-237) to
`discardTransaction` (multi.c:274), no other client's command runs. The model's
scheduler must therefore treat one full EXEC (check + apply-all + discard) as **one
atomic transition**, and allow interleaving only *between* commands.

Two documented exceptions, both named here:

1. **Module threads** (`module.c:290-291`): `RM_UnblockClient` /
   `moduleUnblockClientByHandle` (:9123-9134) appends to `moduleUnblockedClients`
   under `moduleUnblockedClientsMutex` — the only mutex in this subsystem. The main
   thread drains the list in `moduleHandleBlockedClients` (:9222-9330, lock released
   around the per-client body :9231-9330) and then `unblockClient(c,1)` (:9292) →
   `queueClientForReprocessing` (blocked.c:172-182) → drained by
   `processUnblockedClients` (blocked.c:116-155) which reprocesses the client's
   buffered input via `processPendingCommandAndInputBuffer` (networking.c:3743).
   So a *cross-thread* event (module unblock) is serialized into main-thread order
   through a mutex-protected FIFO: order of unblocks is the order of the appends.
2. **I/O threads read `c->flags`** but never write it and never read the
   `CLIENT_DIRTY_CAS` bit — the `REDIS_NO_SANITIZE("thread")` comment on
   `touchWatchedKey` (multi.c:409-413) and `touchAllWatchedKeysInDb` (:458-459)
   asserts no real data race. Not model-able state.

---

## Acquire / Release / Conflict Paths

### WATCH acquire — `watchCommand` (multi.c:514-529) → `watchForKey` (:321-358)

- WATCH inside MULTI: error reply, **no dirty flag** (:517-520). The transaction is
  *not* aborted (contrast with `rejectCommand*` paths).
- Already-dirty client: WATCH is accepted but is a no-op (:522-525) — a dirty client
  cannot accumulate new watches (matters for the flush asymmetry, I7 below).
- Dedup: same (db,key) already watched → return (:330-334).
- First watch of anything bumps `server.watching_clients` (:327); stat only.
- Dict insert or reuse of the shared key object (:337-346); `wk->expired =
  keyIsExpired(...)` (:352); then **dual-link**: `listAddNodeTail(c->watched_keys)`
  (:354) + `watchedKeyLinkToClients` (:355).

### Release paths — five of them

| Path | Code | Effect |
|------|------|--------|
| UNWATCH | `unwatchCommand` multi.c:531-535 | `unwatchAllKeys` (:532) **and clears DIRTY_CAS** (:533) |
| EXEC (success) | multi.c:167 unwatch *before* running the queue; multi.c:274 `discardTransaction` | watches gone before subcommands run → own writes can't self-dirty |
| EXEC (abort) | multi.c:157 `discardTransaction` | frees queue, clears MULTI\|DIRTY_CAS\|DIRTY_EXEC, unwatches (multi.c:77-82) |
| DISCARD | `discardCommand` multi.c:101-108 → `discardTransaction` :77-82 | same reset |
| RESET / client free | networking.c:2197 (`clearClientConnectionState`), :2389 (`freeClient`) | same reset / unwatch |

`discardTransaction` (multi.c:77-82) is the reset primitive: `freeClientMultiState`
+ `initClientMultiState` + clear all three flags + `unwatchAllKeys`.

`unwatchAllKeys` (multi.c:361-390) walks the client list, unlinks each `watchedKey`
from the per-key clients list (O(1) via the embedded node), deletes the dict entry
when the last watcher leaves (:372-373), and frees the struct — keeping the two
halves of the dual linkage in lockstep.

### Conflict (dirty marking) paths — three funnels

1. **Single-key touch:** every write command ends in `keyModified`
   (db.c:1253-1260) → `touchWatchedKey(db,key)` (:1256) → multi.c:415-454:
   - look up `db->watched_keys` (:420-422);
   - per watching client: `wk->expired` special case — if the key was already
     expired at WATCH time *and is now actually absent* ("logically no change"),
     clear `wk->expired` and skip (:431-440); a *recreate* of an expired-watched
     key `break`s out of the loop (:442);
   - otherwise `c->flags |= CLIENT_DIRTY_CAS` (:445) **and immediately
     `unwatchAllKeys(c)`** (:449) — dirtying and unwatching are one step; the
     comment (:446-448) says there is no point keeping the watch (or its memory)
     once dirty.
   Write paths that reach `keyModified`: `setKey` tail (db.c:858, reached from
   `setGenericCommand` t_string.c:84+, `getsetCommand` t_string.c:566, MSET
   t_string.c:798), `delGenericCommand` (db.c:1483), `getdelCommand` (db.c:1573),
   MOVE/RENAME/SWAPDB adjacents (db.c:2427-2658), and the expire family
   (expire.c:833 already-expired write target deleted, :853 expire set, :931
   persist). `dbAdd` for a *new* key signals only `signalKeyAsReady` (db.c:470) —
   the touch comes from the caller's `keyModified`.
2. **Whole-DB touch:** `touchAllWatchedKeysInDb` (multi.c:456-511) for
   FLUSHDB/FLUSHALL/SWAPDB/end-of-diskless-replication/slot-migration trim.
   **Asymmetry:** it sets DIRTY_CAS but does **not** unwatch (:503-507 — the
   safe-iterator's next pointer could dangle if it did; UAF note at :505-507).
   Dirty clients keep stale watch entries until EXEC/DISCARD/UNWATCH. The
   `wk->expired` matrix (:491-502) handles SWAPDB's replaced-with nuances.
3. **EXEC-time expiry:** `isWatchedKeyExpired` (multi.c:393-409) at the head of
   `execCommand` (:140-142): any watched key that has *become* expired (excluding
   keys already expired at WATCH time, :402-403) sets DIRTY_CAS at the last
   possible moment.

### EXEC — the atomic apply, `execCommand` (multi.c:127-276)

Order of operations, each a cite:

1. Not in MULTI → error, no state change (:134-137).
2. `isWatchedKeyExpired` → set DIRTY_CAS (:140-142).
3. Dirty check (:150): DIRTY_EXEC → EXECABORT reply (:151-152); DIRTY_CAS only →
   null-array reply (:153-155) — **EXECABORT takes precedence** when both are set.
   Either way `discardTransaction` (:157) and return: **zero commands applied**.
4. Set CLIENT_DENY_BLOCKING (:164); `unwatchAllKeys` (:167); `server.in_exec = 1`
   (:169, server.h:2216).
5. Reply array len = `mstate.count` (:185); loop j = 0..count-1 (:186):
   re-point `c->argv/cmd` at the queued `pendingCommand` (:188-191); ACL re-check
   at execution time (:194-229) — a NOPERM subcommand gets an error reply **but the
   transaction continues** (no abort); else `executing_cmd = j` (:233) and
   `call(c, CMD_CALL_FULL)` (:237). `serverAssert(!(c->flags & CLIENT_BLOCKED))`
   (:239) — blocking inside MULTI must have errored instead of blocking.
   CLIENT_CLOSE_AFTER_REPLY is deferred to AFTER_COMMAND (:241-247).
   Per-key module jobs drain between subcommands when configured (:254-255).
6. Restore DENY_BLOCKING (:266-267), restore argv (:269-273),
   `discardTransaction` (:274), `in_exec = 0` (:276).

### Queueing decision and error paths — `processCommand` (server.c)

- Queueing predicate: `CLIENT_MULTI` ∧ cmd proc ∉ {exec, discard, multi, watch,
  quit, reset} (server.c:5133-5140) → `queueMultiCommand` (:5141) + QUEUED reply.
  **Note:** `unwatchCommand` is *not* in the exclusion list and UNWATCH has no
  `CMD_NO_MULTI` flag (commands.def:13834: CMD_NOSCRIPT|CMD_LOADING|CMD_STALE|
  CMD_FAST|CMD_ALLOW_BUSY) — **UNWATCH inside MULTI is queued**, taking effect only
  at EXEC time, i.e. *after* the dirty check at multi.c:150. A queued UNWATCH can
  never rescue a dirty EXEC.
- Pre-execution rejects (`rejectCommand*` server.c:4562-4600): `flagTransaction`
  (multi.c:86-89) sets DIRTY_EXEC iff CLIENT_MULTI; if the rejected command is
  EXEC itself → `execCommandAbort` (server.c:4566-4568) → `discardTransaction`
  (multi.c:116) + EXECABORT. Cluster redirect on EXEC similarly discards
  (server.c:4913), on other commands flags (server.c:4915).
- CMD_NO_MULTI commands (server.c:4881-4884) are rejected outright (no queue).

---

## Interleaving Points (every place model-able state crosses)

| # | Point | What crosses | Cites |
|---|-------|--------------|-------|
| I1 | **WATCH → touch → EXEC window** | Client A watches k; client B's write to k runs `keyModified`→`touchWatchedKey` between A's WATCH and A's EXEC → A dirty. The whole CAS guarantee lives in this window. | multi.c:321-358, 415-454, 150-159; db.c:1256 |
| I2 | **Dirty-by-EXEC:** B's EXEC subcommands touch k while A watches it | A becomes dirty *during* B's atomic EXEC; A's own later EXEC aborts. EXEC subcommands are ordinary `call()`s → `keyModified` runs per subcommand. | multi.c:237, 445-449; db.c:1256 |
| I3 | **Self-immunity:** A's own EXEC unwatches at :167 before subcommands run | A's queued writes can never dirty A itself — ordering between unwatch and apply *within* the atomic step is load-bearing. | multi.c:167 vs :237, 445 |
| I4 | **Expiry crossing:** k becomes expired between A's WATCH and A's EXEC | `isWatchedKeyExpired` at :140 is the *last* dirty-set before the check at :150; exemption for keys already expired at WATCH (:352, :402-403) and the "expired key deleted = logically no change" case (:431-440). | multi.c:140-142, 352, 393-409, 431-442; db.c:3077 |
| I5 | **Queue-error × touch interplay:** both DIRTY_EXEC and DIRTY_CAS set | EXECABORT precedence (:151-155); queue frozen after first dirty (:38-40) — `count` no longer tracks commands sent. | multi.c:38-40, 86-89, 151-155; server.c:4562-4574 |
| I6 | **Unwatch-while-iterating:** `touchWatchedKey` unlinks the victim's `watchedKey`s from per-key lists mid-traversal | Safe via the embedded-node trick (:295-318); after dirtying, the victim watches nothing — subsequent touches of its other keys are no-ops for it. | multi.c:445-449, 361-390 |
| I7 | **Flush asymmetry:** `touchAllWatchedKeysInDb` dirties *without* unwatching | Dirty client retains watch entries; watchCommand refuses growth while dirty (:522-525) so entries can only go stale, not multiply. Contrast I6. | multi.c:466-511, esp. :503-507 |
| I8 | **Module-thread unblock → main-thread reprocess** | `RM_UnblockClient` (any module thread) → mutex append (:9123-9134) → main-thread drain (:9222-9330) → `unblockClient`(:9292) → `queueClientForReprocessing` (blocked.c:172-182) → `processUnblockedClients` (blocked.c:116-155) → buffered `MULTI … EXEC` reprocessed in FIFO order (networking.c:3743). Unblock FIFO order = mutex append order. | module.c:290-291, 9122-9330; blocked.c:116-219 |
| I9 | **NOPERM mid-EXEC does not abort** | ACL re-check failure replies an error for that subcommand and the loop continues (:218-229→:258) — "atomic" means *all queued commands run*, errors included, not all-or-nothing success. | multi.c:194-237 |
| I10 | **No blocking inside EXEC** | CLIENT_DENY_BLOCKING (:164) + `serverAssert(!CLIENT_BLOCKED)` (:239); a would-block subcommand errors instead. Blocks can only exist *between* commands. | multi.c:164, 239; server.h:472 |

---

## Candidate Claims (each sized exhaust-feasible)

### C1 — EXEC atomicity (spec refinement: queue → atomic apply)
> An EXEC either applies **zero** queued commands and replies nil/EXECABORT (any dirty
> bit set at multi.c:150), or applies **all** `mstate.count` queued commands in queue
> order, contiguously — no other client's command is interleaved into the applied
> sequence (single-thread contract; multi.c:150-159, :185-237, :274).

**Sizing:** 2 clients, 2 keys, ≤3 queued ops, op alphabet {SET k1/k2, DEL k1/k2, UNWATCH}
(5). Ghost applied-log bounded by 2 EXECs × 3 ops. States driven by pc-product of two
scripted procs (~12 pcs each → ≤144 skeletons) × queue contents (function of pc)
× flags (≤64) × db (3^2 values × 2^2 expiry = 36). Reachable-estimate **< 50k** → exhaust.

### C2 — Dirty precision
> At the EXEC check (multi.c:150), a client is DIRTY_CAS **iff** some key it watched
> (and still watched) was touched since its last WATCH/UNWATCH/EXEC/DISCARD/RESET —
> modulo the expired-at-WATCH exemption (multi.c:352, :431-440, :402-403). No abort
> without a touch (no false positive), no successful EXEC after a touch (no false
> negative).

**Sizing:** same envelope as C1, plus the expiry daemon (one boolean per key,
nondeterministic toggling between commands — db.c:3077 abstraction). Adds factor ≤4.
Reachable-estimate **< 80k** → exhaust.

### C3 — Reset cleanliness (no stale dirty on second cycle)
> After EXEC (either verdict), DISCARD, UNWATCH, or RESET:
> `!CLIENT_MULTI ∧ !DIRTY_CAS ∧ !DIRTY_EXEC ∧ watched_keys empty ∧ mstate.count == 0`
> (multi.c:77-82, :157, :274, :531-535; networking.c:2197). A client that runs a
> second clean WATCH→MULTI→EXEC cycle with no intervening touch **succeeds**.

**Sizing:** two consecutive cycles per client, same envelope. **< 100k** → exhaust
(the variant that breaks :80's flag-clearing must fail this).

### C4 — Queue accounting
> While `CLIENT_MULTI ∧ !dirty`: `count` grows by exactly 1 per accepted command and
> never exceeds MAXQ; once dirty, `count` is frozen (multi.c:38-40); outside MULTI,
> `count == 0` (multi.c:19, :77-82); DIRTY_EXEC ⇒ EXECABORT (not nil) and zero applies
> (multi.c:151-152).

**Sizing:** folded into C1's envelope (flags × count ≤ 3). **< 50k** → exhaust.

### C5 — Watcher bipartite consistency
> `c` watching `k` ⟺ `c ∈ db.watched_keys[k]` — the dual lists never desync
> (construction multi.c:354-355; teardown :361-390; touch-driven unwatch :449;
> flush keeps both halves :503-507). Corollary (non-flush paths): DIRTY_CAS ⇒
> `watched_keys` empty (:449).

**Sizing:** watch masks are 2 bits/client at KEYS=2; the bipartite check is a pure
state predicate. **< 30k** → exhaust.

### C6 — EXEC self-immunity
> An EXEC'ing client's own queued writes never set its own DIRTY_CAS (unwatch at
> multi.c:167 precedes the apply loop :186-260); only *other* clients' touches dirty
> it.

**Sizing:** C1 envelope with the writer role = self. **< 30k** → exhaust.

### C7 — Queued-UNWATCH cannot rescue a dirty EXEC (expected-verdict claim)
> UNWATCH issued inside MULTI is queued (server.c:5133-5140 exclusion list omits it;
> commands.def:13834 has no CMD_NO_MULTI) and the dirty check (multi.c:150) runs
> before any subcommand — the EXEC still aborts. Encodes documented Redis semantics;
> the "fix" variant (UNWATCH excluded from queueing) is expected to change the verdict.

**Sizing:** C1 envelope + one queued UNWATCH op. **< 50k** → exhaust.

### C8 — Module-unblock ordering (variant scope)
> Commands pipelined behind a module-blocked command are reprocessed in FIFO order
> w.r.t. the unblock (mutex-append order = drain order; module.c:9123-9134,
> :9222-9330; blocked.c:172-182, :116-155), and EXEC atomicity (C1) is preserved
> across the drain boundary.

**Sizing:** one module client + one writer client; unblock token modeled as a
mutex-protected one-deep FIFO. Adds ~2 bits + token position. **< 80k** → exhaust;
if the FIFO depth grows beyond 2, re-evaluate against prove.

---

## What Is Modeled Away (each omission named)

1. **The event loop and I/O threads themselves** — `aeEventLoop`, read/write
   handlers, `beforeSleep` (server.c:2050+), I/O-thread flag reads (the
   `REDIS_NO_SANITIZE` rationale, multi.c:409-413). The model takes the loop's
   non-preemption as the scheduler: one command = one atomic transition; EXEC =
   one atomic transition.
2. **RESP parsing, `pendingCommand` pooling, argv refcounting, `argv_len_sums`
   accounting** (multi.c:55-73, server.h:2951-2976) — queued commands are abstract
   ops {SET k v, DEL k, UNWATCH}; memory bookkeeping has no interleaved state.
3. **Replies and output buffers**, including RESP2/RESP3 null variants
   (multi.c:154) and the reply-array length (:185) — verdicts are modeled as a
   ghost outcome per EXEC (abort-nil / abort-execabort / applied), not bytes.
4. **ACL re-check at EXEC** (multi.c:186-229) and `authRequired` — per-subcommand
   error replies that do not alter the queue/dirty state machine (I9 notes the
   continues-on-error semantics; the model applies ops unconditionally).
5. **Replication, AOF, MONITOR feed** (multi.c:122, `call`'s propagation) —
   downstream observers of the same atomic apply.
6. **Keyspace notifications and client-side caching invalidation**
   (`notifyKeyspaceEvent`, `trackingInvalidateKey` db.c:1257-1258) — parallel
   notification funnels off `keyModified`; no feedback into WATCH state.
7. **`signalKeyAsReady` / blocking-key wakeup** (db.c:470, :848-850, :2685;
   `handleClientsBlockedOnKeys` server.c:5146-5148) — the BLPOP/list-waiter
   subsystem; its only overlap is sharing `keyModified`'s call sites. Different
   subsystem, different model.
8. **Cluster redirection and slot migration** (server.c:4903-4923; the `slots`
   parameter of `touchAllWatchedKeysInDb` multi.c:466-469) — single-node model;
   the whole-DB flush case of `touchAllWatchedKeysInDb` is kept (variant), the
   per-slot filter is not.
9. **Multiple DBs / SELECT / SWAPDB's `replaced_with` nuance** (multi.c:460-465,
   :491-502) — one DB; SWAPDB's two-sided existence check collapses to FLUSHDB's.
10. **`CLIENT_CLOSE_AFTER_REPLY` → `CLIENT_CLOSE_AFTER_COMMAND` juggling**
    (multi.c:241-247) and DENY_BLOCKING save/restore (:161-164, :266-267) —
    connection-lifecycle glue; the *invariant* it protects (no blocking inside
    EXEC, I10) is stated but the flag dance is not.
11. **`firePerKeyJobsBetweenSubcommands`** (multi.c:254-255) — module per-key job
    drain between EXEC subcommands; ordering observation point for modules only.
12. **Memory accounting** (`multiStateMemOverhead` multi.c:537-546,
    `watched_keys_mem`, `watching_clients` counters, `stat_clients_watch_pubsub_shared_overcount`).
13. **Precise lazy-expiry timing** (`expireIfNeeded` db.c:50, :325, :903;
    active-expire cycle) — collapsed to an environment daemon that may set a key's
    expired bit or delete an expired key between any two commands (expiry events
    are the only *timing* input to I4).

---

## Sizing Estimate Summary

Model shape (per the design doc): 2 scripted client procs (~12 program-counter
positions each: WATCH/MULTI/queue×≤3/EXEC/DISCARD/UNWATCH/second-cycle), one expiry
daemon, one optional module-thread proc.

| Component | Domain |
|-----------|--------|
| pc₁ × pc₂ | ≤ 12 × 12 = 144 skeletons |
| per-client flags {MULTI, DIRTY_CAS, DIRTY_EXEC} | 2^3 = 8 (reachable ≈ 6) |
| per-client watch mask + expired-at-watch bits | 4 × 4 = 16 |
| per-client queue (len ≤3 over 5-op alphabet, prefix-of-script) | ≤ 156 raw, = f(pc) in practice |
| db: per key {absent, v1, v2} × expired bit | 6^2 = 36 |
| ghost log + exec ids (bounded 2 EXECs) | ≤ 64 |

Raw product upper bound ≈ 144 × 8² × 16² × 36 × 64 ≈ **2^28**; but queue contents
and flags are deterministic functions of pc in the scripted-driver design
(postgres port idiom), so the reachable product is ≈ 144 × (flags/watch coupling)
× 36 ≈ **2^16–2^17 worst case, expected < 100k states** (brief agrees: exhaust
tier, `--max-states 300000` headroom). CLIENTS=3 pushes the skeleton product to
~2^11 × coupling → **prove tier** (`DANGER_PROVE_WORK=1000000000 danger prove`),
per cookbook §2's 2^21/2^22 rule.

| Claim | Params | Est. states | Tier |
|-------|--------|-------------|------|
| C1, C4, C6, C7 | 2 clients, 2 keys, MAXQ=3 | < 50k | exhaust |
| C2, C5 | + expiry daemon | < 80k | exhaust |
| C3 | 2 cycles | < 100k | exhaust |
| C8 | + module-thread proc | < 80k | exhaust (re-evaluate if FIFO > 2) |
| all @ CLIENTS=3 | 3 clients | > 2^21 | prove |

RECON-COMPLETE
