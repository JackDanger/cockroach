# Valkey drift check — module_gil

**status:** drift-complete · **valkey pin:** `cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout `valkey/`, verified `git rev-parse HEAD`)
**recon of record:** `docs/recon/module_gil.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`)
**model:** `danger/redis_module_gil.dg` (header pin updated; no claim is false under valkey — no model change)

**Verdict up front:** every claim in the recon still holds under the valkey pin. Valkey renamed the public module API (`RM_*` → `VM_*`), removed `threadHoldsGIL`/`moduleThreadHoldsGIL`, reworked the module-timer handler (a stop-self guard around the removal — the rax removal is *after* the callback at both pins), dropped the reply-buffer API and its unload gate, and added an ACL unload gate and an idempotence guard on the on-keys timeout callback. None of these falsify a modeled claim; two (timer-handler order, reply-buffer gate) change *cited text* in the model header, which is annotated.

## 1. FILE MAP (redis files cited by the recon → valkey)

| redis src (cited) | valkey src | drift |
|---|---|---|
| `src/module.c` (16582 lines) | `src/module.c` (16231 lines) | **major overhaul** (as briefed): `RM_`→`VM_` prefix on the whole public API; `threadHoldsGIL`/`moduleThreadHoldsGIL` deleted; timer handler reworked; reply-buffer API absent; unload refactored into `moduleUnloadInternal`; new `module_gil_acquired` writes; `VM_Yield` restructured |
| `src/server.c` (8851) | `src/server.c` (8671) | moderate: `beforeSleep`/`afterSleep` GIL handoff intact (server.c:2176-2179, 2196-2205) plus new `module_gil_acquired` stores and `VALKEYMODULE_EVENT_EVENTLOOP` BEFORE/AFTER_SLEEP module events (server.c:2049, 2203); `postExecutionUnitOperationsEx` renamed `postExecutionUnitOperations` (server.c:4181) |
| `src/server.h` (5220) | `src/server.h` (4776) | moderate: `module_gil_acquiring` now `_Atomic int` (server.h:1985); new `module_gil_acquired` (server.h:1986); `execution_nesting` (server.h:2021) |
| `src/blocked.c` (854) | `src/blocked.c` (1075) | moderate-large: same module-blocking funnel, plus new `BLOCKED_INUSE` machinery (blocked.c:851-1033, out of scope); `CLIENT_BLOCKED` bit replaced by `c->flag.blocked` (set blocked.c:113, cleared 283); `commitDeferredReplyBuffer` on module unblock (blocked.c:249) |
| `src/timeout.c` (194) | `src/timeout.c` (193) | **near-zero drift**: `checkBlockedClientTimeout` 39-47, `addClientToTimeoutTable` 109-115, `removeClientFromTimeoutTable` 119-126, `handleBlockedClientsTimeout` 130-149 |
| `src/ae.c` (549) | `src/ae.c` (784) | moderate: hooks preserved — beforesleep called at ae.c:617, aftersleep at ae.c:649 (registered server.c:3365-3366) |
| `src/iothread.c` (1105) | **`src/io_threads.c`** (1372) — **RENAMED + rewritten** | valkey replaced the explicit pause/resume protocol with dynamic ignition/cooldown (`IOThreadsBeforeSleep`/`IOThreadsAfterSleep`); asserts are now `inMainThread()`-only (io_threads.c:125, 158, 194, 552; def io_threads.c:98-100) |
| `src/lazyfree.c` (403) | `src/lazyfree.c` (312) | rewritten; the main-or-GIL assert (redis lazyfree.c:241) is **gone** — no GIL references remain |
| `src/networking.c` (6272) | `src/networking.c` (7532) | large: IO-thread-aware reply machinery (`inMainThread()` branches, e.g. networking.c:2849, 3277); the main-or-GIL pause asserts (redis 2508/4299/4416) are **gone** |
| `src/t_hash.c` (6946) | `src/t_hash.c` (3272) | rewritten on the new entry/hashtable layer; the registry-write assert (redis t_hash.c:822) is **gone** |

Not cited by this recon but named in the brief: `src/dict.c` → **`src/hashtable.c`** (rename; t_hash rebuilt on it). New siblings `src/cluster_migrateslots.c` and `src/lrulfu.c` exist; both are outside the module-GIL concurrency surface (no GIL/blocked-client/timer state), noted for the registry only.

## 2. SEMANTIC DELTAS (per recon claim)

### GIL-Excl — STILL HOLDS (evidence changed character)
- `moduleGIL` mutex: `valkey/src/module.c:332`; init-locked at startup `module.c:13687-13689`; `module_gil_acquiring` init `module.c:13655`.
- Main handoff: `beforeSleep` releases at `server.c:2176-2179` (now also stores `module_gil_acquired = 0`, server.c:2178); `afterSleep` re-acquires under `module_gil_acquiring` at `server.c:2196-2205` (flag set server.c:2199, acquire 2200, cleared 2201, `module_gil_acquired = 1` 2202). "Do NOT add anything" warnings preserved (server.c:2181-2183, 2191-2193). ae hooks: server.c:3365-3366; ae.c:617, 649.
- **New (benign):** `server.module_gil_acquired` flag (server.h:1986) — observability only; not modeled, modelable if ever needed. `VALKEYMODULE_EVENT_EVENTLOOP` BEFORE_SLEEP (server.c:2049) and AFTER_SLEEP (server.c:2203) module events; AFTER_SLEEP fires *after* re-acquire — no new window. The re-acquire is gated on `!ProcessingEventsWhileBlocked` (server.c:2195), same implicit-hold invariant.
- **Changed:** the recon's in-source assert evidence (redis `iothread.c:430/462`, `lazyfree.c:241`, `networking.c:2508/4299/4416`, `t_hash.c:822`, all via `moduleThreadHoldsGIL()`) is **gone** — `threadHoldsGIL` and `moduleThreadHoldsGIL` do not exist anywhere in valkey. Valkey's IO threads are main-ignited and main-drained (`io_threads.c:155-200`), so the exclusivity property now rests on the GIL itself plus the redesign rather than on mutator asserts. The modeled claim (main-active ∧ module-active never co-occur) is unaffected — it was always about the main thread vs the module thread, not the IO threads.

### Nesting-Discipline — STILL HOLDS
- `moduleGILAfterLock` asserts `execution_nesting == 0` (module.c:9624-9631, assert 9627); `moduleGILBeforeUnlock` asserts `== 1`, exits the unit and flushes (module.c:9660-9670, assert 9663, flush 9668-9669). `enterExecutionUnit` server.c:1494-1502 (`execution_nesting++` 1495), `exitExecutionUnit` server.c:1504-1506; field server.h:2021.
- `VM_ThreadSafeContextLock` module.c:9636-9640 = `moduleAcquireGIL` (9679-9681) + `moduleGILAfterLock`; TryLock 9648-9657 via `moduleTryAcquireGIL` (9683-9685); Unlock 9673-9677 = `moduleGILBeforeUnlock` + `moduleReleaseGIL` (9687-9689).
- **Changed (moot):** redis's Lock-time ctx-kind assert (redis module.c:9536, reply-buffer ctx rejection) is gone — valkey has no reply-buffer ctx kind; `VM_ThreadSafeContextLock` takes `UNUSED(ctx)`. No effect on the claim.

### Fence-CloseOnce — STILL HOLDS
- Flush-at-unlock order preserved: `exitExecutionUnit()` then `postExecutionUnitOperations()` (module.c:9668-9669). **Renamed:** `postExecutionUnitOperationsEx` → `postExecutionUnitOperations` (server.c:4181; no-op while nested server.c:4182). Valkey adds a combined pending-work gate `hasPostExecutionUnitPendingWork` (server.c:4160-4166) — an optimization; the flush semantics (pending propagation flushed exactly once at unit exit, before the mutex is released) are unchanged.

### B1 basis (RM_Yield raw release/reacquire) — CHANGED behavior, model still correct
- `VM_Yield` (module.c:2596-2660) restructured: throttled by `ctx->next_yield_time` (2604, 2655) with a `yield_nesting` re-entry guard (2598-2600, 2657); the module-thread branch reads `module_gil_acquiring` atomically (module.c:2622-2627); if main is **not** acquiring, best-effort pipe poke and continue (2632-2637); if acquiring, **release / `sched_yield()` / reacquire** (module.c:2640-2642) — `sched_yield()` replaces redis's `usleep(0)`.
- The raw `moduleReleaseGIL()`/`moduleAcquireGIL()` pair with no `moduleGILBeforeUnlock`/`AfterLock` — the C basis for finding B1's `yielding` exception — still exists verbatim at module.c:2640-2642. Mid-yield the mutex is free while `execution_nesting` stays 1 and pending propagation is not flushed. **B1 and the l2/l3 `yielding` exceptions remain exactly right.**

### BC-ExactlyOnce / BC-TimeoutXorReply / BC-NoReplyToGone / BC-PrivDataOnce / Fence-Order — ALL STILL HOLD (two valkey strengthenings)
- Struct `ValkeyModuleBlockedClient` module.c:287-310 (`unblocked` 307; new `background_timer`/`background_duration` observability fields 308-310). Queue + mutex module.c:317-318.
- Enqueue: `moduleUnblockClientByHandle` module.c:9220-9232 — under the mutex, `unblocked = 1` (9223), enqueue (9229), pipe poke only when the list was empty (9224-9228). Same GIL-free contract.
- Drain: `moduleHandleBlockedClients` module.c:9332-9450 — pop under mutex (9336-9342); reply gate `c && !bc->blocked_on_keys && bc->reply_callback` (9354-9367); auth hold (9371-9372, folded out of the model as before); free privdata once via `moduleInvokeFreePrivDataCallback` (9373-9375 → 8836-8846; second call site 8914, auth path); `unblockClient(c,1)` (9413-9417); bc freed + `blocked_clients--` after unblock (9435-9438; other `--` site 8917). Refcount `++` at moduleBlockClient module.c:8692 (bc create 8690-8691; `VM_BlockClient` 9065-9070).
- Timeout path: `handleBlockedClientsTimeout` timeout.c:130-149 → `checkBlockedClientTimeout` timeout.c:39-47 → `unblockClientOnTimeout` blocked.c:826-832 with the `isModuleClientUnblocked` guard (blocked.c:828-829 → module.c:8578-8582; **same lock-free racy read** of `bc->unblocked` as redis — recorded, not modeled) → `replyToBlockedClientTimedOut` blocked.c:309-333 (module case 330) → `moduleBlockedClientTimedOut` module.c:9467-9505. bc still not freed on timeout (leak-by-contract preserved).
- **Valkey strengthening 1:** `moduleBlockedClientTimedOut` now opens with `if (bc->unblocked) return;` (module.c:9472-9473, "See #6798") — an idempotence guard against re-processing that redis lacked. Exactly-once is *more* robust in valkey.
- **Valkey strengthening 2:** the redis pin's `blocked_on_keys_explicit_unblock` flag is **gone**. `VM_UnblockClient` on a keys-blocked client now: refuses if the client is attached and no `timeout_callback` was given (module.c:9283-9286, `ENOTSUP`), returns early if already enqueued (9288), then routes through `moduleBlockedClientTimedOut(bc->client, 1)` (9289) with a `VALKEYMODULE_CTX_THREAD_SAFE` context. Same funnel-to-timeout-callback semantics, with added guards. BC-TimeoutXorReply still holds.
- Disconnect: `unblockClientFromModule` module.c:8596-8633 (disconnect_callback 8604-8612; auto-unblock on-keys 8630; `bc->client = NULL` 8632), called from `unblockClient`'s BLOCKED_MODULE case blocked.c:241-250. **New (benign):** `commitDeferredReplyBuffer(c, 0)` at blocked.c:249 — a durability fix for keyspace-notification-parked replies; single-threaded, no new interleaving. BC-NoReplyToGone gate (`c != NULL`, module.c:9340/9354) intact.
- `CLIENT_BLOCKED` bit → `c->flag.blocked` (set blocked.c:113, cleared 283, timeout-table removal 286). `blockClient` blocked.c:107-120 → `addClientToTimeoutTable` timeout.c:109-115.
- Fence-Order: `blockedBeforeSleep` order preserved — timeouts (blocked.c:1037) → blocked-on-keys (1049) → `moduleHandleBlockedClients` (1052) → `processUnblockedClients` (1055).
- New sibling `BLOCKED_INUSE` (blocked.c:851-1033): a test-only block-in-use facility with its own key map; touches no module-GIL state; out of scope (audit candidate only).

### Timer-MainOnly / Timer-UniqueId / Timer-NoFireAfterUnload / Unload-Quiesced — ALL STILL HOLD (handler reworked, gates moved)
- `moduleTimerHandler` module.c:10300-10357 — **reworked**: the handler now preserves the timer ID before the callback (10320-10325) and removes the rax entry **after** the callback, only if the callback didn't stop the timer itself (10336-10340). Redis @ 2c5cf6d removes the entry *after* the callback too (callback redis module.c:10657, raxRemove 10659) — valkey's rework added only the stop-self guard; there is no removal-order delta between the pins (repair per review 1: an earlier version of this line and of model note D6 had the redis order inverted). Impact on the model: none — the model's fire transition already fused fire+remove into one step; the TM_FIRED stage is now stated in D6 as an explicit over-approximation (id reuse on re-arm), annotated in the header. Still the ae time-event proc (installed module.c:10411), still main-loop-only → Timer-MainOnly holds.
- `Timers` rax module.c:10285; `ValkeyModuleTimer` struct 10291-10296. `VM_CreateTimer` module.c:10372-10416: ID-collision loop (`expiretime++` until a free rax slot) 10381-10388 → Timer-UniqueId holds; re-registration-from-callback documented 10363-10371.
- `VM_StopTimer` module.c:10420-10430, ownership check 10424. `moduleHoldsTimer` module.c:10453-10467.
- Unload: `moduleUnload` (module.c:14316-14324) → `moduleUnloadInternal` (module.c:14224). Gates: types 14225-14228, usedby 14229-14232, **blocked_clients 14233-14236**, **moduleHoldsTimer 14237-14240** — the two modeled conjuncts survive verbatim. **New gate:** ACL users referencing module commands block unload (module.c:14242-14254) — a strengthening, no model impact. **Removed gate:** the redis reply-buffer gate (redis module.c:14295-14298) is gone because valkey has no reply-buffer API at all (no `VM_CreateReplyBufferContext`/`moduleHoldsReplyBuffers` anywhere in `src/`). The model had already folded reply buffers out (header abstraction 6), so the modeled gate set now matches valkey *exactly*. `OnUnload` follows at module.c:14257+; `moduleUnloadAllModules` wrapper 14341-14357.

### API naming (pervasive, no semantics)
- Every public symbol the recon names as `RM_*` is `VM_*` in valkey (`VM_ThreadSafeContextLock` 9636, `VM_UnblockClient` 9273, `VM_BlockClient` 9065, `VM_AbortBlock` 9296, `VM_CreateTimer` 10372, `VM_StopTimer` 10420, `VM_Yield` 2596, `VM_Call` 6742, `VM_Replicate` 3820). The "lock the GIL before module API calls from threads" contract is restated at module.c:9555-9563. Redis-compatibility symbol names still resolve for legacy modules (e.g. `RedisModule_OnUnload` dlsym fallback, module.c:14265-14272).

## 3. MODEL HEADER UPDATE (done)

`danger/redis_module_gil.dg` header:
- Pin comment now reads `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd`, with the redis @ 2c5cf6d provenance note kept and all line-number citations marked as redis@2c5cf6d lines unless re-verified.
- No cited path in the header citation list was a rename (iothread.c/dict.c are not cited there; the rename pair is recorded in the header note anyway: iothread.c → io_threads.c, dict.c → hashtable.c).
- The one body comment citing `iothread.c:430` (L1 invariant note) now names `io_threads.c` with the redis@2c5cf6d line marked, plus the valkey replacement evidence (inMainThread-only asserts).
- D6's timer-removal-order text corrected (removal is after the callback at both pins — redis module.c:10657/10659, valkey module.c:10328/10334; the TM_FIRED stage is a stated over-approximation).
- No claim was falsified by valkey behavior, so no transition, guard, or invariant changed. `danger fast danger/redis_module_gil.dg` passes after the header edit.

VALKEY-DRIFT-COMPLETE
