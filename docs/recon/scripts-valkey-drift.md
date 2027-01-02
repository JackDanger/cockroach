# scripts subsystem — valkey drift check

Recon of record: `docs/recon/scripts.md` (redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0, checkout `redis/`).
Target pin: **valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd** (checkout `valkey/`; HEAD commit subject "Skip the redundant delete in GETDEL when the key does not exist (#5089)").
All valkey `path:line` cites below verified against this pin. Model: `danger/redis_scripts.dg`.

**Headline**: valkey refactored scripting into a *scripting engine module ABI* (new `src/scripting_engine.c`; Lua moved to `src/modules/lua/`). The concurrency skeleton the model checks — run-ctx singleton, timeout window, busy gate, kill gates, cron handoff, propagation drain — is **preserved mechanism-for-mechanism**. Two genuine behavior deltas found (D-b dirty-flag timing, D-c LRU relink order + explicit eviction guard); **no claim becomes false, no model fix required**.

## 1. FILE MAP

| Recon-cited redis file | valkey file | Drift |
|---|---|---|
| `redis/src/script.c` (698 LOC) | `valkey/src/script.c` (377 LOC) | Heavy shrink. Run-ctx lifecycle (`scriptPrepareForRun`/`scriptResetRun`/`scriptInterrupt`/`scriptKill`) kept; per-command verify/call moved into `VM_Call` (`module.c`); `scriptSetRepl`/`scriptSetResp` moved into `modules/lua/script_lua.c`; jemalloc Lua arena gone (engine-side now). |
| `redis/src/script.h` (95) | `valkey/src/script.h` (132) | Same run-ctx flag bit values (script.h:68-74). Struct grew: `engine`, `original_db` added; engine fake-client field removed (script.h:77-87). |
| `redis/src/eval.c` (1809) | `valkey/src/eval.c` (907) | Halved. LDB moved to `scripting_engine.c` (debugger half) + `modules/lua/debug_lua.c` (754); script cache/LRU/reset kept, engine-generic; new time-limited memory eviction proc. |
| `redis/src/script_lua.c` (1767) | `valkey/src/modules/lua/script_lua.c` (2181) | **MOVED** (rename class: `script_lua.c` → `modules/lua/script_lua.c`). Hook, pcall path, error conversion preserved; calls core via `ValkeyModule_*` API. |
| `redis/src/functions.c` (1147) | `valkey/src/functions.c` (1214) | Same structure; kill delegates to `scriptKill` (functions.c:644-645), ctx swap at 241-243, flush at 857-881. |
| `redis/src/function_lua.c` (522) | `valkey/src/modules/lua/function_lua.c` (495) | **MOVED** into the Lua engine module. |
| `redis/src/server.c` (~8700) | `valkey/src/server.c` (8671) | Busy gate (5140-5154), cron handoff (1864-1921), propagation (4026-4508) preserved; drain gate relocated to `postExecutionUnitOperations` (4181-4182). |
| `redis/src/networking.c` | `valkey/src/networking.c` (7532) | `protectClient` 4055, `unprotectClient` 4064, `processEventsWhileBlocked` 7227-7262, `ProcessingEventsWhileBlocked` 165. |
| `redis/src/replication.c` (`replicationResumeMasterClient` 71-77) | **function removed** | Replaced by `queueClientForReprocessing(server.primary)` called directly from `exitScriptTimedOutMode` (script.c:52-56); implementation lives in `valkey/src/blocked.c:220`. New `throttle.c` throttled-client condition added. |
| `redis/src/lazyfree.c` + `redis/src/bio.c` | `valkey/src/lazyfree.c` (312) + `valkey/src/bio.c` (485) | Same names. `lazyFreeEvalScripts` 57, `freeEvalScriptsAsync` 257-260, `lazyFreeFunctionsCtx` 68, `freeFunctionsAsync` 273-277; bio jobs now call back into engine modules under the module GIL. |
| `redis/src/commands.def` | `valkey/src/commands.def` | Regenerated table; script entries at 12917-12921 (eval/evalsha/fcall), 6466/6468 (function flush/kill), 6669/6671 (script flush/kill), 12953 (shutdown). |
| — (new in valkey) | `valkey/src/scripting_engine.c` (1278) | Engine registry/ABI dispatch + LDB debugger core. `scriptingEngineCallFunction` 332; engine unregistration drains the bio queue (`bioDrainWorker(BIO_LAZY_FREE)`). |
| — (new in valkey) | `valkey/src/modules/lua/engine_lua.c` (572), `debug_lua.c` (754), `list.c` (77) | The Lua engine as a loadable module. |

Renames from other subsystems (`iothread.c` → `io_threads.c`, `dict.c` → `hashtable.c`): **not cited** by the scripts recon or by the `redis_scripts.dg` header — nothing to remap here. New siblings `cluster_migrateslots.c` (slot migration) and `lrulfu.c` (eviction policy) do not intersect the scripts concurrency surface.

## 2. SEMANTIC DELTAS

### Architectural delta (affects citation topology, not claims)

**D-a. Scripting engine modularization.** The Lua VM is now a module behind `engineMethods` (scripting_engine.c). The count hook no longer calls `scriptInterrupt` directly: `luaMaskCountHook` (modules/lua/script_lua.c:1923-1947) → `ValkeyModule_GetFunctionExecutionState` → `VM_GetFunctionExecutionState` (module.c:15178-15182) → `scriptInterrupt` (script.c:79-112). The timeout window (`processEventsWhileBlocked`, script.c:109), `protectClient` (script.c:107), and the kill return (`script.c:83-84, 111`) are all still reached on the same call stack, one API hop deeper. Interleaving points IP1–IP4 are unchanged in shape; the model's hook-step abstraction remains exact.

### Behavior deltas

**D-b. `SCRIPT_WRITE_DIRTY` is set only after validation passes (CHANGED).**
Recon: "set on the first write *command call* … set before `call()`, script.c:664-666". Valkey moved the set into `VM_Call` and added: "Set the dirty flag only after all validations have passed. A rejected write caught by server.pcall must not mark the script as having modified data, otherwise SCRIPT KILL would report UNKILLABLE." (module.c:7116-7121; the actual `call()` follows at module.c:7151).
New behavior: a write command *rejected by validation* (OOM-deny, stale, cluster redirect, cross-slot) and swallowed by `server.pcall` no longer makes the run UNKILLABLE — `SCRIPT KILL` after such a rejected write now succeeds where redis refused.
Claim impact: **SCR-1 still holds, no model fix.** Kill acceptance still implies `!SCRIPT_WRITE_DIRTY` (script.c:301-307 unchanged), and the flag is still set before the command executes (module.c:7119-7121 precedes 7151), so kill-still-implies-no-executed-write and the dataset-pristine consequence are intact — the rejected writes the change un-marks never mutated the dataset. The model's Write step only models successful writes, so it remains a sound abstraction (valkey is a refinement of the model on this point). The recon's parenthetical "(not first successful write; set before call())" no longer describes valkey — updated gloss: "set after validation, before execution".

**D-c. LRU relink moved post-run; eviction gains an explicit busy-window guard (CHANGED, strengthening).**
Redis did the LRU unlink/relink *before* `luaCallFunction` and explicitly did not touch the entry after the run (redis eval.c:664-668, 675-678, activedefrag comment). Valkey relinks *after* `scriptResetRun` (eval.c:687-692) and dereferences `es->node` post-run. Safety is preserved by a new explicit guard instead: `performScriptsEvictions` begins with `if (isInsideYieldingLongCommand()) return SCRIPTS_EVICT_OK;` (eval.c:449, comment 448-450 "the currently executing script cannot be freed underneath it"), covering both the registration path and the **new** time-limited eviction time-proc (`startScriptsEvictionTimeProc`, eval.c:501-507; memory eviction eval.c:445+).
Claim impact: **SCR-7 still holds, no model fix** — the protection is now explicit rather than incidental. (The 500-cap count eviction is unchanged: `LRU_LIST_LENGTH 500`, eval.c:380-393; SCRIPT LOAD entries still exempt, eval.c:373-374, 526-542.)

**D-d. Timedout-mode exit re-queues the primary inline (CHANGED plumbing, same effect).**
`replicationResumeMasterClient` is gone; `exitScriptTimedOutMode` calls `queueClientForReprocessing(server.primary)` directly, with new `!blocked && !throttled` conditions (script.c:46-57; `queueClientForReprocessing` blocked.c:220; throttler `throttle.c:153`). Claim impact: SCR-3 unaffected (the exit pairing and asserts are unchanged, script.c:47-48).

**D-e. `scriptResetRun` does more cleanup (additive).** Also restores `original_client->db` and resets `run_ctx->slot` (script.c:265-267). The model's reset-step quiescence content is unchanged. SCR-3 holds.

**D-f. `scriptRunCtx` reshaped (structural).** Added `engine`, `original_db`; dropped the embedded engine client; `cluster_compatibility_check_slot` gone (script.h:77-87). Singleton semantics identical (script.c:44, assert 137, install 249, clear 272). SCR-2/SCR-3 unaffected.

**D-g. MULTI/EXEC wrap has a new carve-out (not reachable from scripts).** `propagatePendingCommands` skips the transaction wrap for directly-run `CMD_TOUCHES_ARBITRARY_KEYS` commands (server.c:4122-4127). Script inner commands run inside the execution unit, so wrap-iff->1-op (server.c:4119, 4131-4133, 4142-4144) still applies to them. SCR-5 holds. (Drain gate relocated: `postExecutionUnitOperations` early return server.c:4181-4182; `propagatePendingCommands` server.c:4104-4149; queue `alsoPropagate` server.c:4026 ← call() 4508.)

**D-h. `repl_flags` fixity preserved, one hop deeper.** Fixed at prepare (script.c:230); `server.set_repl()` now sets the Lua call ctx's `replication_flags` (modules/lua/script_lua.c:1359-1380, init 2071) which become `VM_Call` flag bits (1185-1200 → module.c:7133-7139). Still changeable only by an explicit script step. SCR-5 holds.

**D-i. Async flush handoff: same shape, new GIL discipline.** `scriptingReset` → `evalReset` (eval.c:218); async release `evalRelease` (eval.c:194-206) → `freeEvalScriptsAsync` (lazyfree.c:257-260) → bio job `lazyFreeEvalScripts` (lazyfree.c:57). New: the bio job invokes engine `reset_env`/`free_function` callbacks under the module GIL (scripting_engine.c `scriptingEngineCallFreeFunction`), and engine unregistration drains the bio queue first (scripting_engine.c `scriptingEngineManagerUnregister` → `bioDrainWorker(BIO_LAZY_FREE)`). Function side: `functionReset` (functions.c:211-214) → `freeFunctionsAsync` (lazyfree.c:273-277) → `lazyFreeFunctionsCtx` (lazyfree.c:68). Flush commands still **not** `CMD_ALLOW_BUSY` (commands.def:6669 script-flush, 6466 function-flush), so flush-vs-run exclusivity is intact. SCR-6 holds (still a design variant, not in the base model).

**D-j. Engines can now be unregistered (new lifecycle, modeled away).** `scriptingEngineManagerUnregister` removes cached scripts/libraries for the engine (eval.c `evalRemoveScriptsFromEngine`; functions.c `functionsRemoveLibFromEngine`) after draining lazy-free bio jobs. Module unload is an admin-time operation gated like a flush; it adds no new in-run interleaving. Noted as a named omission candidate if a future claim set covers engine unload.

### Claim-by-claim verdict (valkey path:line for each still-valid claim)

| Claim | Verdict | Valkey cites |
|---|---|---|
| SCR-1 kill-only-when-clean | **HOLDS** (see D-b) | refusal script.c:301-307; flag set script.c:318-319; dirty set module.c:7119-7121 (post-validation, pre-call, call at 7151); kill observation script.c:83-84, 111 → raise modules/lua/script_lua.c:1930-1947; pcall error path modules/lua/script_lua.c:2112-2114; reset script.c:255-273 |
| SCR-2 single-runner / busy gate | **HOLDS** | singleton script.c:44, 137, 249, 272; processCommand assert server.c:4773-4775; busy gate server.c:5140-5154 (sloweval variant 5148); `isInsideYieldingLongCommand` server.c:959; whitelist commands.def:6671 (SCRIPT KILL), 6468 (FUNCTION KILL), 12953 (SHUTDOWN); EVAL/EVALSHA/FCALL carry no ALLOW_BUSY (commands.def:12917-12921) |
| SCR-3 reset restores quiescence | **HOLDS** (plus D-e additive cleanup) | enter script.c:59-65 + protect 107; exit script.c:46-57 + unprotect 262 (networking.c:4064); nesting pair server.c:1864-1875; clear script.c:272; paired asserts script.c:47-48, 60-61 |
| SCR-4 cron no-double-fire | **HOLDS** | snapshot server.c:1864-1869; same-ms guard server.c:1893; quantum advance server.c:1896-1899; zeroing server.c:1871-1875; `run_with_period` server.c:1616 |
| SCR-5 atomic ordered propagation, never the EVAL | **HOLDS** (see D-g/D-h) | queue server.c:4508 → alsoPropagate 4026; drain gate server.c:4181-4182; wrap server.c:4119, 4131-4133, 4142-4144; in-order drain server.c:4135-4139; veto script.c:269; repl fixity script.c:230 + modules/lua/script_lua.c:1359-1380 |
| SCR-6 flush exclusivity / async handoff | **HOLDS** (see D-i) | flush not ALLOW_BUSY commands.def:6669, 6466; busy gate server.c:5140-5154; reset eval.c:218; async release eval.c:194-206 → lazyfree.c:257-260 → bio free lazyfree.c:57; new VM/ctx install eval.c:107-114, functions.c:211-214; functions side functions.c:857-881 → lazyfree.c:273-277 → lazyfree.c:68 |
| SCR-7 running script never evicted | **HOLDS — strengthened** (see D-c) | eviction guard eval.c:449; count eviction eval.c:380-393 (cap 500); relink now post-run eval.c:687-692; SCRIPT LOAD exempt eval.c:373-374 |

**Model disposition: no claim is false under valkey; `danger/redis_scripts.dg` transitions and claims unchanged. Only the header citation block is re-pinned** (see below). The D-b gloss change and D-c relink-order change are documentation-level.

## 3. Model header note (applied to `danger/redis_scripts.dg`)

- Pin line updated to `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd`, with the redis @ 2c5cf6d provenance note retained.
- Renamed path updated in citations: `script_lua.c` → `modules/lua/script_lua.c` (the recon/model never cited `iothread.c` or `dict.c`, so those renames touch nothing here).
- Header citations re-verified and re-numbered against the valkey pin wherever the mechanism was confirmed this check (run lifecycle, timeout window, busy gate, kill, propagation, cron handoff, omission-list cites). No citation had to be left at a `(redis@2c5cf6d line)` marker — every header citation was mechanically verifiable against the valkey checkout; the one unverifiable micro-cite from the redis header ("reached from 4616") was replaced by the verified valkey drain gate (server.c:4181-4182).
- Smoke check: `danger fast danger/redis_scripts.dg` (syntax) after the header edit — header is comment-only, no transition/claim text touched.

VALKEY-DRIFT-COMPLETE
