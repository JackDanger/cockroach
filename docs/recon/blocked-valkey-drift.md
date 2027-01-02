# Valkey drift check: blocking commands (blocked)

Target pin: `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout
`/home/termag/termag/projects/redis/valkey`).
Recon of record: `docs/recon/blocked.md` (pin `redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`).
Model: `danger/redis_blocked.dg`.
Sources inspected in valkey: `src/blocked.c`, `src/t_list.c`, `src/db.c` (plus every other
recon-cited file for the file map and per-claim cites).

Drift sizes below are changed-line counts from `diff -u redis/src/F valkey/src/F`
(count of `+`/`-` lines), with valkey file length in parentheses.

## 1. FILE MAP

| recon-cited redis file | valkey file | drift |
|---|---|---|
| `src/blocked.c` (854 ln) | `src/blocked.c` | 879 changed lines (1075 ln) |
| `src/timeout.c` | `src/timeout.c` | 147 changed lines (193 ln) |
| `src/t_list.c` | `src/t_list.c` | 1134 changed lines (1332 ln) |
| `src/t_zset.c` | `src/t_zset.c` | 5121 changed lines (3938 ln) |
| `src/t_stream.c` | `src/t_stream.c` | 6163 changed lines (4612 ln) |
| `src/db.c` | `src/db.c` | 4136 changed lines (3268 ln; db core rewritten onto kvstore) |
| `src/server.c` | `src/server.c` | 8782 changed lines (8671 ln) |
| `src/module.c` | `src/module.c` | 14691 changed lines (16231 ln) |
| `src/cluster.c` | `src/cluster.c` | 2437 changed lines (1869 ln; most cluster logic moved to new sibling `cluster_legacy.c`) |
| `src/server.h` | `src/server.h` | 6056 changed lines (4776 ln) |

Renames elsewhere in the tree (none cited by this recon): `iothread.c` → `io_threads.c`,
`dict.c` → `hashtable.c` (new-style hashtable API; `dict.h` remains as the compatibility
layer used throughout blocked.c). New siblings relevant to the subsystem:
`cluster_migrateslots.c`, `cluster_legacy.c`, `lrulfu.c`, and `bgiteration.c` — the latter
is the sole caller of the new `BLOCKED_INUSE` machinery (`bgiteration.c:2457` →
`blockClientInUseOnKeys`, `blocked.c:939`).

**Verdict: no claim is falsified at the valkey pin; the model needs no fix.** Only the
header pin/citations were updated (§3).

## 2. SEMANTIC DELTAS

### 2a. Structural deltas (mechanisms renamed/rehomed, claims unaffected)

- **`redisDb` → `serverDb`** rename; db core rewritten onto kvstore (`dbAdd` at `db.c:236`
  calls `kvstoreHashtableAdd`, then `signalKeyAsReady(db, key, val->type)`).
- **`blockingState` is now a lazily-allocated pointer** `c->bstate`
  (`server.h:1066-1099, 1479`; `initClientBlockingState`/`freeClientBlockingState`
  `blocked.c:85-102`). Same fields for the modeled surface.
- **Client flags → bitfield struct** `c->flag.*` (`c->flag.blocked`, `c->flag.pending_command`,
  `c->flag.reexecuting_command`, `c->flag.in_to_table`, `c->flag.deny_blocking`) —
  e.g. `blocked.c:481, 766`, `timeout.c:40, 114`. Same bits, new syntax.
- **Blocked-type enum shrank and grew** (`server.h:362-372`): gone are
  `BLOCKED_LIST_NONEMPTY`, `BLOCKED_WAITAOF`, `BLOCKED_POSTPONE_TRIM`, `BLOCKED_LAZYFREE`;
  new is **`BLOCKED_INUSE`** (key in use by a background thread; `blocked.c:844-1033`,
  caller `bgiteration.c:2457`). WAITAOF is folded into `BLOCKED_WAIT`
  (`numlocal` field, `server.h:1086-1090`; timeout reply arm `blocked.c:318-328`).
- **`readyList` lost `wake_modules`** (`server.h:1112-1115`): valkey has no
  `signalKeyAsReadyNonEmptyList` and no NONEMPTY signal type. Module waiters are matched
  inside the serve by `btype == BLOCKED_MODULE` (`blocked.c:700-704`) and
  `getBlockedTypeByType` maps `OBJ_MODULE → BLOCKED_MODULE` (`blocked.c:547-558`).
  This is exactly the recon's §4.9 collapse, now true of the source itself.
- **No push-to-pre-existing-list signal**: `pushGenericCommand` (`t_list.c:464-492`)
  signals nothing; the only list-push signal is the fresh-create path
  (`dbAdd` → `db.c:236`). Sound because waiters-on-key ⇒ the key holds no servable
  list, so any push that matters goes through `dbAdd`. Matches the model's existing
  collapse (header omission 6).
- **`handleClaimableStreamEntries` does not exist at this pin**: valkey's
  `blockedBeforeSleep` (`blocked.c:1035-1057`) has no stream PEL-expiry signal source —
  recon §2.2's second item is a redis@2c5cf6d-only mechanism. Nothing to model away.
- **Post-command serve gained a guard**: `server.c:5188` — `handleClientsBlockedOnKeys()`
  is skipped while `isInsideYieldingLongCommand()`. Same "serve after the atomic command"
  semantics for the modeled surface.
- **`unblockClientOnKey` wraps re-execution in an execution unit**
  (`enterExecutionUnit`/`afterCommand`/`exitExecutionUnit`, `blocked.c:774, 788-790`) —
  the reprocess is *more* atomic than at the redis pin; the model's atomic reprocess arm
  remains faithful.
- **`unblockClientOnError` is new** (`blocked.c:837-842`) — error-reply unblock used by
  the cluster-redirect arm (`timeout.c:71-78`), an env arm not modeled.
- **Module-client counting changed**: `server.blocked_clients` excludes module clients
  (`blocked.c:114-116, 282-283`); `blocked_clients_by_type` still counts all — the signal
  fast-path filter (`blocked.c:571-575`) is unaffected.
- **`disconnectAllBlockedClients` is gone**; SHUTDOWN unblock is
  `replyToClientsBlockedOnShutdown` (`blocked.c:336-350`). Modeled away either way.
- **`handleClientsBlockedOnKeys` gained an assert** (`also_propagate.numops == 0`,
  `blocked.c:431-433`) and its pipe-drain ordering is unchanged: timeout walk
  (`blocked.c:1037`) strictly before ready-serve (`blocked.c:1049`) within beforeSleep;
  post-command serve (`server.c:5188`) still beats both.

### 2b. Per-claim verdicts

**C1 (wake only on shape) — VALID, mechanism lines moved.**
Serve-time re-read with `LOOKUP_NOEFFECTS` and shape re-validation:
`blocked.c:690` (lookup), match condition `blocked.c:696-699` — now *strict* btype
equality (`receiver->bstate->btype == getBlockedTypeByType(objectGetType(o))`), module
clients match any existing object, `unblock_on_nokey` matches unconditionally; serve calls
`blocked.c:701-704`. A failed check leaves the client blocked after the pre-serve rotation
(`blocked.c:685-688`, no unlink). Reprocess re-scans argument keys in order:
`t_list.c:1176-1195`. The redis pin's `BLOCKED_LIST`-matches-`LIST_NONEMPTY` widening is
gone, which only *narrows* the wake set — C1 as stated ("served only when the shape
holds") still holds.

**C2 (consume exactly once) — VALID.**
`releaseBlockedEntry` unlink + empty-cleanup: `blocked.c:619-658` (unlink 629-630, empty
list teardown + nokey refcount 633-651). Serve path `unblockClientOnKey`:
`blocked.c:749-799` (release 753 → `unblockClient(c,0)` 762). All-keys release:
`unblockClientWaitingData` `blocked.c:530-545` via `unblockClient` `blocked.c:236`.
Flag/counter/teardown: `blocked.c:282-288` → `removeClientFromTimeoutTable`
`timeout.c:119-127`. Ready-queue dedup `blocked.c:589-601`, de-queue before serve
`blocked.c:453`, initial-count bound `blocked.c:673`. No double reply: after unblock the
client is in no `blocking_keys` list (`blocked.c:667` lookup fails / count bound 673).

**C3 (FIFO with named nondeterminism) — VALID, reorder surface narrowed.**
Tail insertion `blocked.c:505` (`listAddNodeTail`), head service with pre-serve rotation
`blocked.c:685-688` (`listFirst` 685, `listRotateHeadToTail` 688), initial-count bound
`blocked.c:673`. The only permitted reorder remains the shape-mismatch rotation
(`blocked.c:696-704` skip arm); at this pin the mismatch can only come from a type
overwrite (e.g. `signalDeletedKeyAsReady` on overwrite, `db.c:359`), never from a
NONEMPTY btype. The model (same-type waiters + `mismatched_waiter` variant) still covers
the reachable reorder. BLPOP-head vs BRPOP-tail both reachable: `t_list.c:1200-1211`
(`listTypePop(o, where)`).

**C4 (no lost wakeup; two-key arm) — VALID.**
`blockForKeys` registers the client on *all* argument keys: `blocked.c:474-528`
(client-side `dictAddRaw` 487-490, db-side 493-504, tail insert 505, position node 506).
Signal keyed by the pushed key: `signalKeyAsReadyLogic` `blocked.c:562-617` (per-btype
counter filter 566-575, waiter-for-this-key requirement 581-588, ready dedup 589-601,
queue 602-609). Serve walks that key's own list: `blocked.c:667-675`. Dual edge: a push
with zero waiters drops the signal at `blocked.c:585-588`, and no wakeup is lost because
the next BLPOP re-scans the data before blocking (`t_list.c:1176-1195`). The signal now
originates only from `dbAdd` fresh-create (`db.c:236`, reached from `pushGenericCommand`
`t_list.c:474-476`) — the "waiters ⇒ key absent" argument above is what keeps this sound,
and it is the same argument the recon made.

**C5 (every block state exits at timeout) — VALID.**
Population at block time when `timeout != 0`: `blocked.c:118` →
`addClientToTimeoutTable` `timeout.c:109-116` (`flag.in_to_table` 114). Deadline-ordered
radix walk every beforeSleep: `handleBlockedClientsTimeout` `timeout.c:130-148` (stop at
first future deadline 141; stale-entry filter `checkBlockedClientTimeout`
`timeout.c:39-49` with strict `timeout < now` at 40) → `blocked.c:1037`.
`unblockClientOnTimeout` always replies and unblocks: `blocked.c:826-833`
(null-array reply for list/zset/stream `blocked.c:309-317` → 829). `blockedClientMayTimeout`
admits LIST/ZSET/STREAM/WAIT (+ module via `moduleBlockedClientMayTimeout`):
`blocked.c:292-306` — WAITAOF is inside BLOCKED_WAIT at this pin. Teardown exact-once:
`removeClientFromTimeoutTable` `blocked.c:286` → `timeout.c:119-127`; flag cleared at
walk time `timeout.c:142`. Re-block preserves the original deadline:
`blocked.c:481-485` (`flag.reexecuting_command` guard). Model statement unchanged.

**C6 (module client cannot be stranded; exact-once) — VALID.**
Core-initiated unblock funnels through `unblockClientFromModule`
(`blocked.c:241-252` → `module.c:8596-8629`): the no-strand funnel
`if (bc->blocked_on_keys && !bc->unblocked) moduleUnblockClient(c);` at `module.c:8627`;
late module-thread unblocks neutralized by `bc->client = NULL` at `module.c:8629`.
Module-side unblock: `moduleUnblockClientByHandle` `module.c:9220-9234` —
`bc->unblocked = 1` at 9223 under `moduleUnblockedClientsMutex` (9221/9233), pipe wake
9224-9228, tail append 9230; `moduleUnblockClient` `module.c:9236-9239`. Timeout arm
defers to an in-flight module unblock: `blocked.c:828` → `isModuleClientUnblocked`
`module.c:8578-`. Reply drain: `moduleHandleBlockedClients` `module.c:9332-`.
New at this pin: `commitDeferredReplyBuffer` on core-initiated module unblock
(`blocked.c:244-251`) — reply durability for keyspace-notification-blocked clients;
a reply-path concern, no new interleaved state. Two-writer one-bit model unchanged.

### 2c. New behavior with no claim impact (named, modeled away)

- **`BLOCKED_INUSE`** (`blocked.c:844-1033`): a client command blocked while a background
  thread holds the key (`bgiteration.c:2457`). New btype, own hashtable
  (`inuse_key_to_clients`), same `blockClient`/timeout-table skeleton. Interacts with the
  modeled surface only through the shared timeout walk (C5's `blockedClientMayTimeout`
  excludes it — it is force-unblocked by the background thread, not by timeout). Out of
  scope like POSTPONE/SHUTDOWN.
- **WAITAOF folded into BLOCKED_WAIT** (see 2a) — C5's named-btype coverage is preserved
  via `BLOCKED_WAIT`.
- **BLMOVEM does not exist at this pin** (BLMOVE does: `t_list.c:1236-1274`); recon §4.9's
  collapse is now vacuous-true of the source.

## 3. Model header note

`danger/redis_blocked.dg` header updated in place:

- Target pin comment now reads `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd`,
  with the `redis @ 2c5cf6d...` provenance note kept on the following lines.
- No cited path in the header citation list was renamed (`iothread.c`/`dict.c` do not
  appear there), so no rename substitutions were needed.
- Every header citation was re-verified against the valkey checkout and renumbered to
  valkey path:line (scan/block, signal, drain, serve, timeout, module-arm, scheduler
  points, omission list, D5/D6, variant comments). Two redis@2c5cf6d-only mechanisms
  (the `signalKeyAsReadyNonEmptyList` pre-existing-list signal and the stream PEL
  claim watcher) are marked `(redis@2c5cf6d line; absent at valkey pin)` instead of
  being renumbered.
- No claim text, state, transition, or variant in the model body was touched — §2b
  found all six claims still valid.

VALKEY-DRIFT-COMPLETE
