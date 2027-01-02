# Recon — Redis module API concurrency: GIL, propagation fences, blocked clients, timers (`src/module.c` + `src/blocked.c` + `src/timeout.c`)

**status:** recon-complete · **target:** module_gil · **model target:** `danger/redis_module_gil.dg`
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git rev-parse HEAD`)
**scope:** the module API *concurrency contract*: the module GIL (`moduleGIL`) and the main-thread handoff at the event-loop sleep boundary, the execution-unit/propagation flush that fences thread-safe-context effects, blocked module clients (`RM_BlockClient`/`RM_UnblockClient`/timeout/disconnect lifecycle), and module timers + unload gating. Single-threaded event-loop glue, parsers, I/O and module-authored code are out (named below).

## Summary bullets

- The module GIL is a plain `pthread_mutex_t moduleGIL` (`module.c:305`) that **starts locked** (`module.c:13871-13873`); the main thread *implicitly* holds it while running and drops it only at the event-loop sleep boundary: `beforeSleep` releases (`server.c:2204-2208`) and `afterSleep` re-acquires under a `module_gil_acquiring` flag (`server.c:2224-2231`). Both sites carry "Do NOT add anything" warnings (`server.c:2210-2211`, `server.c:2220-2221`). Registered as ae hooks at `server.c:3311-3312`; ae calls beforesleep at `ae.c:384-385` and aftersleep at `ae.c:413-414`.
- GIL take/release on a module thread is always paired with an execution-unit bump: `moduleGILAfterLock` asserts `execution_nesting == 0` and enters a unit (`module.c:9524-9532`); `moduleGILBeforeUnlock` asserts `execution_nesting == 1`, exits the unit and flushes pending propagation (`module.c:9560-9571` via `postExecutionUnitOperationsEx`, `server.c:4137-4152`). That flush-at-unlock is the **fence**: effects accumulated by a thread-safe context are propagated before the GIL is handed back, so no later main-thread execution unit can overtake them.
- The brief asked to grep for `fence`: **this pin has no fence primitive** (no `fence` identifier anywhere in `src/`). The fence semantics live in the propagation flush above and in the unblock-queue drain order (§4). The brief's `RedisModule_ThreadSafeContextStart/Stop` names also do not exist in this pin; the actual pair is `RM_ThreadSafeContextLock`/`Unlock`/`TryLock` (`module.c:9535-9577`).
- Mutual exclusion is *enforced* by asserts, not just convention: shared-state mutators assert main-thread-or-GIL (`iothread.c:430`, `iothread.c:462`, `lazyfree.c:241`, `networking.c:2508`, `networking.c:4299`, `networking.c:4416`, `t_hash.c:822`). The model's top claim is exactly this predicate.
- A long-GIL-holding module thread yields cooperatively: `RM_Yield` sees `module_gil_acquiring` and does release/usleep/reacquire (`module.c:2563-2567`), else just pokes the wakeup pipe (`module.c:2559-2561`).
- Blocked clients: `RM_UnblockClient` from any thread (no GIL) flips `bc->unblocked = 1` and enqueues under `moduleUnblockedClientsMutex` (`module.c:9122-9135`); the main thread drains in `moduleHandleBlockedClients` (`module.c:9215-9320`) from `blockedBeforeSleep` (`blocked.c:847-849`). Exactly-once reply/timeout is guarded by `isModuleClientUnblocked` in the timeout path (`blocked.c:807-808`) and by `bc->client == NULL` on disconnect (`module.c:8647`, checked at `module.c:9226`).
- Timers fire **only** on the main event loop (`moduleTimerHandler`, `module.c:10636-10686`). Unload is *refused* while the module holds timers (`moduleHoldsTimer` gate, `module.c:14272-14275`) or blocked clients (`module.c:14268-14271`) — the "no timer fires after unload" claim is a gating invariant, not a cleanup path. Timer IDs are made unique by a collision loop (`module.c:10709-10719`).
- Sizing: main + 1 module thread + 2 blocked clients + 2 timers + 2 fence epochs ≈ 40k states reachable; exhaust tier with `--max-states 300000` (see §7).

## 1. Structures (model state and its C correspondents)

### 1.1 GIL / execution unit

| model field | source | cited |
|---|---|---|
| `gil_holder ∈ {none, main, module}` | `moduleGIL` pthread mutex | `module.c:305`; init-locked `module.c:13871-13873`; acquire `module.c:9587-9590`; tryacquire `module.c:9592-9596`; release `module.c:9598-9601` |
| `thread_holds` (per module thread) | `static __thread int threadHoldsGIL` | `module.c:9579-9585`; set/clear inside the mutex at `module.c:9589,9594,9599` |
| `main_acquiring` | `server.module_gil_acquiring` (atomic) | `server.h:2233`; set/reset around main's acquire `server.c:2228-2231`; init `module.c:13837`; read by `RM_Yield` `module.c:2552` |
| `nesting` (0/1 in model) | `server.execution_nesting` | `server.h:2264`; enter `server.c:1453-1462`; exit `server.c:1463-1465`; asserts `module.c:9527` (==0 after lock), `module.c:9564` (==1 before unlock) |
| `pending` / `flushed` propagation counters | `propagatePendingCommands` at unit exit | flush site `module.c:9568-9570` → `server.c:4137-4152` (no-op while nested, `server.c:4138-4139`) |
| `epoch` | model-only: one lock/unlock cycle of a thread-safe context | `module.c:9535-9540` ↔ `module.c:9573-9577` |

### 1.2 Blocked clients

| model field | source | cited |
|---|---|---|
| per-client `bc` handle + `state` | `RedisModuleBlockedClient` | struct `module.c:254-283` (`client` 255-257, `privdata` 264-266, `blocked_on_keys` 272, `unblocked` 273) |
| `bc.unblocked` | `int unblocked` | `module.c:273`; set to 1 under mutex `module.c:9125-9127`; read by timeout guard `module.c:8595-8600` → `blocked.c:807` |
| unblock queue | `moduleUnblockedClients` + `moduleUnblockedClientsMutex` | `module.c:291-292`; enqueue `module.c:9124-9133`; drain `module.c:9222-9234` |
| `client_gone` | `bc->client = NULL` on disconnect | `module.c:8647` (in `unblockClientFromModule`, `module.c:8612-8648`) |
| timeout armed/expired | `c->bstate.timeout` + `clients_timeout_table` rax | arm `blocked.c:74-86` → `timeout.c:92-101`; fire `timeout.c:20-31` ← `timeout.c:118-136` ← `blocked.c:828` |
| `CLIENT_BLOCKED` flag | `blockClient`/`unblockClient` | set `blocked.c:82-83`; cleared `blocked.c:212-215` (also `removeClientFromTimeoutTable` `blocked.c:215`) |
| `privdata_freed` count | `free_privdata` callback | invoked exactly at `module.c:8805-8817`; call sites `module.c:9263-9266`, `module.c:8826`, `module.c:8895` |
| `module.blocked_clients` | refcount for unload gate | ++ `module.c:8681`; -- `module.c:8800` (`moduleFreeBlockedClient`, `module.c:8799-8802`) |

### 1.3 Timers / unload

| model field | source | cited |
|---|---|---|
| per-timer `{armed, fired, stopped}` + unique id | `RedisModuleTimer` in `Timers` rax keyed by BE expire-time | rax `module.c:10616-10617`; struct `module.c:10624-10629`; create + id-collision loop `module.c:10698-10750` (`10709-10719`); stop with ownership check `module.c:10752-10764` (`10756-10758`) |
| `module_loaded` | `modules` dict entry | unload `moduleUnload` `module.c:14251-14325`; gates `14268-14271` (blocked clients), `14272-14275` (timers, via `moduleHoldsTimer` `module.c:10788-10800`) |

## 2. Interaction surface (the interleaving points)

Two real threads of control plus main-thread pseudo-steps; every interleaving point that model-able state crosses:

1. **Event-loop sleep boundary (GIL handoff).** Main: `beforeSleep` → `moduleReleaseGIL` (`server.c:2204-2208`), ae poll (`ae.c:387-412`), `afterSleep` → set `module_gil_acquiring=1`, `moduleAcquireGIL`, clear flag (`server.c:2224-2231`). While the mutex is free, a module thread may run an entire critical section; main cannot proceed until the module thread unlocks. This is the only point where the implicit main-thread hold ends.
2. **Module-thread lock section.** `RM_ThreadSafeContextLock` (`module.c:9535-9540`) = `moduleAcquireGIL` + `moduleGILAfterLock` (nesting 0→1); work; `RM_ThreadSafeContextUnlock` (`module.c:9573-9577`) = `moduleGILBeforeUnlock` (assert nesting==1, exit unit, **flush propagation**, `module.c:9560-9571`) + `moduleReleaseGIL`. TryLock variant `module.c:9545-9558` (failure = no state change).
3. **Yield handshake.** `RM_Yield` on a module thread holding the GIL: if `module_gil_acquiring` → release, `usleep(0)`, reacquire (`module.c:2563-2567`); else best-effort pipe poke (`module.c:2558-2561`). This re-opens the race window mid-hold.
4. **GIL-free unblock.** `RM_UnblockClient` → `moduleUnblockClientByHandle` takes **only** `moduleUnblockedClientsMutex`, sets `privdata`, `unblocked=1`, enqueues, pipe-pokes (`module.c:9122-9135`). Races with: main-thread timeout scan (§5) and the drain loop.
5. **Main-thread drain.** `blockedBeforeSleep` order (`blocked.c:826-853`): timeouts (`handleBlockedClientsTimeout`, `blocked.c:828`) → blocked-on-keys → `moduleHandleBlockedClients` (`blocked.c:847-849`) → `processUnblockedClients` (`blocked.c:851-853`). New client commands are processed **after** unblock replies — the second fence.
6. **Disconnect.** `unblockClient` → `unblockClientFromModule` sets `bc->client = NULL`, fires `disconnect_callback` if still set, and auto-unblocks on-keys clients (`module.c:8612-8648`); called from `unblockClient` (`blocked.c:185-197`, module case `blocked.c:195-196`).
7. **Timer fire.** `moduleTimerHandler` walks the rax on the main loop, fires due callbacks, removes them (`module.c:10636-10686`); re-arms the ae timer (`module.c:10672-10686`). Timers can be created (`module.c:10698-10750`) or stopped (`module.c:10752-10764`) from any context holding the GIL.
8. **Module unload.** `moduleUnload` gates: types/usedby/blocked_clients/timers (`module.c:14259-14275`), then `OnUnload` (`14277-14293`), reply-buffer check (`14295-14298`), cleanup, `dlclose` (`module.c:14300-14325`).
9. **Wakeup pipe.** `module_pipe` written at enqueue (`module.c:9128-9130`), yield (`module.c:2559`), and timer paths (`module.c:10984`); read end `modulePipeReadable` (`module.c:14327-14338`, registered `server.c:3303-3304`). Best-effort, modeled away (§6).

## 3. GIL exclusivity and the fence (→ claims GIL-Excl, Fence-CloseOnce, Nesting-Discipline)

- Main thread's hold is *implicit*: the mutex is locked at startup (`module.c:13871-13873`) and released only at the sleep boundary (`server.c:2208`). So "main active ∧ module holds GIL" is impossible **iff** main touches shared state only between acquire (`server.c:2230`) and release (`server.c:2208`). The asserts at `iothread.c:430`, `lazyfree.c:241`, `networking.c:2508/4299/4416`, `t_hash.c:822` are the in-source statement of the claim: *every* shared-state mutator runs on the main thread or under the GIL.
- **Claim GIL-Excl:** never both `main_active` and `module_active` (module thread inside a Lock/Unlock section). Sized with 1 module thread; generalization to N module threads is a projection (mutex is symmetric).
- **Claim Nesting-Discipline:** module thread holds GIL ⇒ `nesting == 1`; after unlock `nesting == 0` (asserts `module.c:9527`, `module.c:9564`); no double-lock by the same thread (Lock asserts not REPLY_BUFFER ctx, `module.c:9536`, and would deadlock — model as guarded).
- **Fence:** propagation accumulated during the hold is flushed exactly once, at unlock, before the mutex is released (`module.c:9566-9570` order: `exitExecutionUnit` → `postExecutionUnitOperationsEx`; flush is a no-op while nested, `server.c:4138-4139`). **Claim Fence-CloseOnce:** per epoch (one Lock/Unlock cycle): `pending > 0` at unlock ⇒ `flushed` increases by exactly `pending` and `pending → 0` before `gil_holder → none`; each epoch closes exactly once; nothing flushes mid-hold (except the modeled yield, which re-acquires before continuing, `module.c:2563-2567` — after re-acquire the epoch continues, it does not split).
- Second fence (order): unblock replies drain before new client commands (`blocked.c:847-853`). **Claim Fence-Order:** a command for client c is never processed between c's enqueue (`module.c:9132`) and c's reply-callback completion in the drain (`module.c:9244-9256`) in the same epoch. Modeled as: `commands_processed[c]` does not increase while c is in the queue.

## 4. Blocked clients (→ claims BC-ExactlyOnce, BC-NoReplyToGone, BC-PrivDataOnce, BC-TimeoutXorReply)

Lifecycle (`moduleBlockClient`, `module.c:8670-8748`):
- Create: `bc = zcalloc` hung on `c->bstate.module_blocked_handle` (`module.c:8680-8681`), module refcount++ (`module.c:8681`), `blockClient(c, BLOCKED_MODULE)` sets `CLIENT_BLOCKED` and arms the timeout table (`blocked.c:74-86` → `timeout.c:92-101`). Lua/MULTI/auth-conflict rejections return an already-aborted handle (`module.c:8717-8738`) — modeled as immediate-error variant or folded out (§6).
- Unblock from module thread: `RM_UnblockClient` (`module.c:9171-9180`) → `moduleUnblockClientByHandle` (`module.c:9122-9135`): under mutex, `privdata` set, `unblocked = 1`, enqueue + pipe poke. `RM_AbortBlock` nulls the callbacks first (`module.c:9184-9187`).
- Drain on main: `moduleHandleBlockedClients` (`module.c:9215-9320`): pop under mutex (`9222-9234`); **reply only if** `c != NULL && !blocked_on_keys && reply_callback` (`9240-9256`); on-keys explicit unblock routes to the timeout callback (`9258-9261`); auth-in-progress holds the bc (`9263-9264`, folded out §6); **free privdata once** (`9263-9266` → `module.c:8805-8817`); glue buffered replies (`9269-9273`); stats (`9281-9283`); `disconnect_callback = NULL`, `unblockClient(c,1)` clears `CLIENT_BLOCKED` + removes from timeout table (`9296-9299` → `blocked.c:212-215`); **free bc after unblocking the client** (`module.c:9311-9313`, comment `9305-9310`).
- Timeout on main: `handleBlockedClientsTimeout` (`timeout.c:118-136`) → `checkBlockedClientTimeout` (`timeout.c:20-31`) → `unblockClientOnTimeout` (`blocked.c:803-812`): **guard** `isModuleClientUnblocked` → return ASAP if already enqueued (`blocked.c:807-808`, reads `bc->unblocked`, `module.c:8595-8600`); else `replyToBlockedClientTimedOut` → `moduleBlockedClientTimedOut` fires `timeout_callback` (`blocked.c:261` → `module.c:9341-9367`) then `unblockClient` (`blocked.c:811`). Note the timeout callback fires but the **bc is not freed** here — "Eventually the module will call the API to unblock the client and the memory will be released" (`module.c:9334-9340` comment). A later `RM_UnblockClient` drains through the normal path with `c != NULL` but callbacks already consumed... actually the client was unblocked by timeout, `bc->client` was NOT nulled by the timeout path (only `unblockClientFromModule` nulls it, via `unblockClient` → module case `blocked.c:195-196`); so the late drain sees `c == NULL` and skips the reply (`module.c:9226`) but still frees privdata + bc (`module.c:9263-9266`, `9311-9313`). This is the exact interleaving the model must cover.
- Disconnect: `unblockClientFromModule` (`module.c:8612-8648`): `disconnect_callback` if set (`8619-8627`); auto-unblock only for on-keys clients (`8644-8645`); `bc->client = NULL` (`8647`). Plain blocked clients that disconnect rely on the module to eventually call `RM_UnblockClient` (documented leak-by-contract, `module.c:8631-8643`).

**Claims:**
- **BC-ExactlyOnce:** per blocked client, the pair (reply_callback ∨ timeout_callback) fires at most once total; bc is freed exactly once (module refcount balanced: `module.c:8681` vs `module.c:8800`).
- **BC-TimeoutXorReply:** never both reply_callback and timeout_callback for the same client — the guard `blocked.c:807-808` plus single-drain (`module.c:9231-9234`) plus `blocked_on_keys_explicit_unblock` routing (`module.c:9258-9261`).
- **BC-NoReplyToGone:** reply_callback never fires when `bc->client == NULL` (`module.c:9226` gate).
- **BC-PrivDataOnce:** `free_privdata` invoked at most once per bc (all paths funnel to `moduleInvokeFreePrivDataCallback`, `module.c:8805-8817`; drain `9263-9266`; disconnect-abort `8826`; auth-hold `8895` folded out).
- **BC-QueueOrder (fence, §3):** drain happens-before next command processing for that client (`blocked.c:847-853`).

Racy read note (engine hand-off candidate): `isModuleClientUnblocked` reads `bc->unblocked` **without** `moduleUnblockedClientsMutex` (`module.c:8595-8600` vs write under mutex `module.c:9125-9127`) — benign on the main thread because both the timeout path and the drain run on main, but it is a C-level data race against the module thread's write. Record, don't model: the model has true interleaving, so the *protocol* (worst case: timeout fires first, then drain skips reply because client gone) is what gets checked.

## 5. Timers and unload (→ claims Timer-MainOnly, Timer-NoFireAfterUnload, Timer-UniqueId, Unload-Quiesced)

- Fire site is main-only: `moduleTimerHandler` (`module.c:10636-10686`) is the ae time-event proc (`module.c:10743`), runs between afterSleep and beforeSleep, i.e. while main holds the GIL. **Claim Timer-MainOnly:** timer callbacks only fire when `gil_holder == main`.
- Unload gating: `moduleUnload` refuses while `module->blocked_clients > 0` (`module.c:14268-14271`) or `moduleHoldsTimer(module)` (`module.c:14272-14275` → `10788-10800`). **Claim Timer-NoFireAfterUnload:** no timer with `owner == m` fires when `m` is unloaded (follows from gate + main-only fire). Note the brief's phrasing "on module unload, all timers are released" is **wrong for this pin**: timers are not cleaned up; unload is *denied*. The claim is the gating invariant. `RM_StopTimer` enforces ownership (`module.c:10756-10758`).
- **Claim Timer-UniqueId:** two live timers never share an ID — collision loop `module.c:10709-10719` retries `expiretime++` until a free rax slot; `RM_StopTimer`/`RM_GetTimerInfo` look up by ID (`module.c:10754`, `10773`).
- **Claim Unload-Quiesced:** after unload, no blocked-client callback and no timer callback can reference the module — blocked_clients gate + timer gate + (folded) `reply_buffers` gate (`module.c:14295-14298`, named out as it needs the reply-buffer machinery).
- Re-registration: a timer callback may create a new timer for the same module (`module.c:10693-10697` comment); that keeps `moduleHoldsTimer` true, so the gate still holds — include a re-arm transition in the model.

## 6. What is modeled away (each omission named)

1. **pthread mutex internals** — `moduleGIL`/`moduleUnblockedClientsMutex` modeled as atomic grab/release with a holder field; pthread scheduling, priority, and the `usleep(0)` in `RM_Yield` (`module.c:2565`) become a plain release+reacquire interleaving point.
2. **Wall-clock / monotonic time** — timeouts and timer expiry are nondeterministic "armed → expired" bits; `getMonotonicUs` arithmetic (`module.c:8705-8715`, `10643-10645`) and the timeout-table rax (`timeout.c:74-136`) collapse to one expiry flag per client/timer. Overflow guards (`module.c:8708-8711`, `10676-10680`) are arithmetic, not concurrency.
3. **The wakeup pipe** — `module_pipe` writes (`module.c:9128-9130`, `2559`, `10984`) are best-effort wakeups; the model drains the queue every main-loop step, which subsumes "eventually noticed".
4. **IO threads & pauseIOThreads** — the asserts at `iothread.c:425-465`, `networking.c:2500-2512`, `lazyfree.c:235-245` are cited as evidence for GIL-Excl but the IO-thread pause protocol itself belongs to a separate io_threads subsystem.
5. **Module-auth blocked-client hold** — `clientHasModuleAuthInProgress` retain path (`module.c:9263-9264`, `8882-8900`) and `moduleFreeAuthBlockedClient` (`module.c:8819-8827`): an extra terminal state that doesn't change the exactly-once structure; named out, flagged for audit.
6. **`RM_BlockClientOnKeys` key signaling** — `moduleUnblockClientOnKey`/`moduleTryServeClientBlockedOnKey` (`blocked.c:781-797`, `module.c:8942-8961`) folds into "an unblock source that runs on main"; the `unblocked` re-processing guard (`module.c:8947-8948`) is the same flag as the timeout guard. Modeled as a second enqueue origin, not as key state.
7. **Propagation payload** — AOF/replica stream content, MULTI wrapping, `dirty` counter; the model carries only `pending`/`flushed` counters (the fence claim is about ordering and completeness, not bytes). `propagatePendingCommands` internals (`server.c:4143-4145`) are single-threaded given GIL-Excl.
8. **`processEventsWhileBlocked` re-entrancy** (`RM_Yield` main-thread branch, `module.c:2571-2573`) — event-loop glue reentry; no new interleaved state (main already holds the GIL).
9. **Reply buffers** — `RM_CreateReplyBufferContext` (`module.c:9474-9491`) and the unload gate (`module.c:14295-14298`): a second refcount of the same shape as `blocked_clients`; folded out, audit candidate.
10. **Event-loop machinery** — ae beforesleep/aftersleep plumbing (`ae.c:384-414`), `aeTimer` re-arm arithmetic (`module.c:10672-10686`), `dont_sleep` (`server.c:2202`): the model's main proc just cycles {release, sleep, acquire, work}.
11. **Temp-client pool, stats, slowlog, monitors** — `moduleTempClients` (`module.c:293-300`), `updateStatsOnUnblock` (`blocked.c:92+`), `c->woff` update (`module.c:9301-9302`): bookkeeping with no cross-thread state.
12. **Lua/MULTI/auth-conflict block rejections** (`module.c:8717-8738`) — synchronous error paths, no interleaving.
13. **`RM_CreateTimer` from a timer callback re-arming the ae timer** — covered by the re-arm transition; the ae-level delete/create (`module.c:10721-10744`) is glue.

## 7. Candidate claims and sizing

| claim | tier | est. reachable states | notes |
|---|---|---|---|
| GIL-Excl | exhaust | ~10k | 1 module thread; N=2 module threads is a projection |
| Nesting-Discipline | exhaust | ~10k | asserts `module.c:9527/9564` |
| Fence-CloseOnce (EPOCHS=2) | exhaust | ~20k | includes yield re-acquire window |
| Fence-Order (unblock-before-command) | exhaust | ~40k combined with BC set | |
| BC-ExactlyOnce / BC-TimeoutXorReply / BC-NoReplyToGone / BC-PrivDataOnce (CLIENTS=2) | exhaust | ~40k | disconnect + timeout + late-unblock interleavings |
| Timer-MainOnly / Timer-UniqueId / Timer-NoFireAfterUnload / Unload-Quiesced (TIMERS=2) | exhaust | ~15k | includes timer re-arm from callback |
| All claims, full param set (main + 1 module thread + CLIENTS=2 + TIMERS=2 + EPOCHS=2) | exhaust | **~40k reachable**; run `bash port/run-model.sh module_gil -- --max-states 300000` | per brief |
| Projection: CLIENTS=3, EPOCHS=3 | prove (`DANGER_PROVE_WORK=1000000000`) | product ≈ 5·6·7³·3³·3·2·4³ ≈ 6×10⁶ — beyond comfortable exhaust | only after the CLIENTS=2 ladder proves |

State-space product estimate (per claim set, full params): main proc ~5 states × module thread ~6 × per-client ~7² × per-timer ~3² × gil_holder 3 × nesting 2 × counters (pending/flushed/epoch ≈ 4³ bounded by EPOCHS=2) ≈ 5·6·49·9·3·2·64 ≈ **8.5×10⁵ upper product**, reachable ≈ 40k after guards. Exhaust tier for the base config; prove tier only for the param projection.

RECON-COMPLETE
