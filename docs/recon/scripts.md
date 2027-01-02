# scripts (Lua EVAL / functions / script kill) Recon

## Sources

Pin: redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0 (checkout `/home/termag/termag/projects/redis/redis`). All `path:line` cites below verified against this pin.

| Path | LOC | Description |
|------|-----|-------------|
| `redis/src/script.c` | 698 | `scriptRunCtx` lifecycle, `scriptInterrupt`, `scriptKill`, per-command verify gates, `scriptCall` |
| `redis/src/script.h` | 95 | run-ctx flags (`SCRIPT_WRITE_DIRTY/TIMEDOUT/KILLED/...`), `scriptRunCtx` struct |
| `redis/src/eval.c` | 1809 | script cache (sha→luaScript dict + LRU), `evalGenericCommand`, `scriptingReset`, LDB debugger |
| `redis/src/script_lua.c` | 1767 | `luaMaskCountHook` (the VM yield point), `luaCallFunction`, error/reply conversion |
| `redis/src/functions.c` | 1147 | `fcallCommandGeneric`, `functionKillCommand`, `functionFlushCommand`, library ctx swap |
| `redis/src/function_lua.c` | 522 | Lua engine for functions: load hook, `luaEngineCall` → `luaCallFunction` |
| `redis/src/server.c` | ~8700 | busy gate in `processCommand`, `call()` propagation, `also_propagate` drain, `blockingOperationStarts/Ends`, `whileBlockedCron`, `serverCron` |
| `redis/src/networking.c` | — | `processEventsWhileBlocked`, `protectClient`/`unprotectClient` |
| `redis/src/replication.c` | — | `replicationResumeMasterClient` |
| `redis/src/lazyfree.c` + `redis/src/bio.c` | — | async flush: `freeLuaScriptsAsync` → bio job `lazyFreeLuaScripts`, `lazyFreeFunctionsCtx` |
| `redis/src/commands.def` | — | command flags, esp. `CMD_ALLOW_BUSY` whitelist |

Total relevant: ~3000 lines of C (of ~13k in these files; LDB, reply conversion, and library RDB glue excluded — see "What is modeled away").

### Correction of brief speculations (with cites)

The brief guessed some names that do not exist at this pin; the actual mechanisms:

- **There is no script rollback in Redis.** "Abort-cleanliness" is realized as *refusal*: `scriptKill` rejects the kill once `SCRIPT_WRITE_DIRTY` is set (`script.c:354-361`), so a killed script is always one that never wrote — the dataset is trivially pristine. No `db.c` pruning, no undo log.
- **"luaReplyOnError" / "evalGenericCommandDebug" do not exist.** The kill lands through `scriptInterrupt` returning `SCRIPT_KILL` (`script.c:129-130`), the hook raising a Lua error (`script_lua.c:1601-1612`), and the pcall error path replying (`script_lua.c:1708-1738`).
- **"replicationFeedSlavesFromMasterBuffer fixup" does not exist.** Scripts never propagate the EVAL/EVALSHA command at this pin: effects propagate per inner command via `alsoPropagateEx` in `call()` (`server.c:4479`), drained wrapped in MULTI/EXEC by `propagatePendingCommands` (`server.c:4070-4127`); the outer EVAL is vetoed by `preventCommandPropagation` in `scriptResetRun` (`script.c:323`).

## Data Structures

### `scriptRunCtx` (script.h:50-59) + singleton `curr_run_ctx` (script.c:33)

```c
struct scriptRunCtx {
    const char *funcname;
    client *c;                /* engine fake client (lctx.lua_client) */
    client *original_client;  /* the client that ran EVAL/FCALL */
    int flags;                /* SCRIPT_WRITE_DIRTY|TIMEDOUT|KILLED|READ_ONLY|... */
    int repl_flags;           /* PROPAGATE_AOF | PROPAGATE_REPL */
    monotime start_time;
    int slot;                 /* cluster: first accessed slot, -1 unset */
    int cluster_compatibility_check_slot;
};
```

Run-ctx flags (script.h:41-48): `SCRIPT_WRITE_DIRTY` (1<<0) — set on the first write *command call* (not first successful write; set before `call()`, script.c:664-666); `SCRIPT_TIMEDOUT` (1<<3); `SCRIPT_KILLED` (1<<4); `SCRIPT_READ_ONLY`, `SCRIPT_ALLOW_OOM`, `SCRIPT_EVAL_MODE`, `SCRIPT_ALLOW_CROSS_SLOT`.

`curr_run_ctx` is a global singleton: at most one script run at a time, enforced by `serverAssert(!curr_run_ctx)` in `scriptPrepareForRun` (script.c:177) and by the `processCommand` assert pair (server.c:4766-4774): outside timeout mode, `!scriptIsRunning()` must hold when any command starts.

### Script cache (`lctx`, eval.c:59-67)

```c
struct luaCtx {
    lua_State *lua;                      /* one VM for all clients */
    client *lua_client;                  /* fake client, CLIENT_SCRIPT|CLIENT_DENY_BLOCKING */
    dict *lua_scripts;                   /* sha1 -> luaScript {body, flags, lru node} */
    list *lua_scripts_lru_list;          /* EVAL-only LRU, cap 500 (eval.c:567) */
    unsigned long long lua_scripts_mem, lua_eval_scripts_mem;
} lctx;
```

`SCRIPT LOAD` entries are not in the LRU and never evicted (eval.c:569-571); EVAL entries evict at cap 500 (eval.c:572-578) or under `maxmemory_eval_scripts` (eval.c:588-596).

### Server state touched by a script run

- `server.also_propagate` (redisOp array) — effect-op queue drained at outermost execution-unit end (server.c:4070-4127).
- `server.execution_nesting` — ≥1 for the whole EVAL call, including the busy window (server.c:1453-1466; early return at server.c:4138-4140).
- `server.blocking_op_nesting`, `server.blocked_last_cron` — cron handoff pair (server.c:1912-1923).
- `server.busy_reply_threshold` (server.h:2819) — script timeout, from `lua-time-limit`.
- `ProcessingEventsWhileBlocked` (networking.c:42) — reentrancy counter for the busy window.
- Original-client flags: `CLIENT_PROTECTED` (networking.c:3243-3250).

### Functions library ctx (functions.c:36-103)

`curr_functions_lib_ctx` singleton: `functions` dict (name→functionInfo), `libraries` dict, `engines` dict. `FUNCTION RESTORE`/`LOAD` build a fresh ctx and swap (`functionsLibCtxSwapWithCurrent`, functions.c:206-210); `FUNCTION FLUSH` frees current (functions.c:810-834), async via bio (`lazyFreeFunctionsCtx`, lazyfree.c:85-94).

## Lock / partition scheme

Redis's main thread is a single-threaded event loop; there is **no mutex protecting script state** — mutual exclusion comes from run-to-completion semantics, with exactly two sanctioned reentry points:

1. **The Lua count hook** (`luaMaskCountHook`, script_lua.c:1597-1613), armed with `LUA_MASKCOUNT,100000` at script start (script_lua.c:1670) and disarmed after pcall returns (script_lua.c:1741). On timeout it calls `processEventsWhileBlocked` — this is *the* interleaving point where other clients' commands run while a script is logically "running". After a kill is detected the hook is re-armed as `LUA_MASKLINE` (script_lua.c:1609) so the script cannot `pcall`-swallow the kill error and keep running.
2. **The bio handoff** for async flush (lazyfree.c:372-378): the *old* VM/dict ownership passes to a bio worker thread under `bio_mutex[BIO_LAZY_FREE]` (bio.c:70,195); the main thread never touches the old pointers after `scriptingReset` reassigns `lctx` (eval.c:308-310 → eval.c:301-305 → eval.c:188+). Partition: flush commands are *not* `CMD_ALLOW_BUSY` (commands.def:6941 script-flush, commands.def:6761 function-flush), so a flush can never run while a script is alive (busy gate, server.c:5101-5113) — main-thread work and bio free are disjoint by construction.

Everything else (script cache dict, LRU, function libs) is main-thread-only.

## Acquire / release / conflict paths

### Run lifecycle (acquire → release)

| Phase | Code | Cite |
|---|---|---|
| acquire | `scriptPrepareForRun`: assert singleton free; admission gates (stale/RO-replica/disk-error/`*_ro`+write/min-replicas/OOM); select db; `flags=0`, `repl_flags=AOF|REPL`; `curr_run_ctx = run_ctx` | script.c:176-301 (singleton 177; flags/repl init 279-280; install 298) |
| run | `luaCallFunction`: save ctx in registry, arm hook, pcall, disarm hook | script_lua.c:1659-1745 |
| release | `scriptResetRun`: drop MULTI on engine client; if timedout → `exitScriptTimedoutMode` (clear TIMEDOUT, `blockingOperationEnds`, `replicationResumeMasterClient`) + `unprotectClient`; `preventCommandPropagation(original_client)`; `curr_run_ctx = NULL` | script.c:304-327 (timeout exit 312-317; propagation veto 323; clear 326); timeout-exit body script.c:35-41 |

### Timeout entry (the window opens)

`scriptInterrupt` (script.c:125-155), called from `luaMaskCountHook`: if elapsed ≥ `busy_reply_threshold` (script.c:132-134) → `enterScriptTimedoutMode` (sets TIMEDOUT, `blockingOperationStarts`, script.c:43-50) → `protectClient(original_client)` (script.c:149; removes the caller's read/write handlers so it can't disconnect mid-run, networking.c:3243-3250) → `processEventsWhileBlocked` (script.c:151; networking.c:5897-5945). While already timed out, every hook hit re-enters the window (script.c:126-130).

### Conflict resolution inside the window

- **Busy gate**: `processCommand` rejects any command without `CMD_ALLOW_BUSY` while `isInsideYieldingLongCommand()` (scriptIsTimedout or busy module), with `-BUSY` (sloweval/slowscript variant by `scriptIsEval()`), server.c:5101-5113; `isInsideYieldingLongCommand` at server.c:860-862. Whitelist (commands.def): `SCRIPT KILL` (6943), `FUNCTION KILL` (6763), `SHUTDOWN` (13706), plus connection/meta (AUTH/HELLO/QUIT/RESET/REPLCONF/DISCARD).
- **Kill**: `scriptKill` (script.c:345-374): no run → `-NOTBUSY` (346-349); master-obeyed caller → `-UNKILLABLE` (350-353); `SCRIPT_WRITE_DIRTY` → `-UNKILLABLE` (354-361); wrong kill kind (SCRIPT KILL on function / FUNCTION KILL on eval) → error (362-371); else set `SCRIPT_KILLED` (372-373). Effect lands on the next hook hit (script.c:129-130 → script_lua.c:1601-1612).
- **Cron handoff**: `blockingOperationStarts` snapshots `blocked_last_cron` on first nest (server.c:1912-1917); `whileBlockedCron` no-ops within the same millisecond and advances `server.cronloops` by whole hz quanta (server.c:1936-1948), so `run_with_period` tasks (server.c:1605 macro) fire at most once per quantum across `serverCron` and the blocked loop; `blockingOperationEnds` zeroes `blocked_last_cron` at nest 0 (server.c:1919-1923).
- **Resume of replica traffic**: `replicationResumeMasterClient` re-queues the master client only when no longer inside a yielding command (replication.c:71-77).

### Propagation (effect replication)

Inner `scriptCall` computes call flags from `repl_flags` (script.c:675-680) and invokes `call()` (script.c:681); a dirty inner command queues itself via `alsoPropagateEx` (server.c:4479). `propagatePendingCommands` runs only at `execution_nesting == 0` (early return server.c:4138-4140, reached from server.c:4616), wraps the batch in MULTI/EXEC iff `numops > 1` (server.c:4082-4098, 4117), drains ops in queue order (server.c:4111-4114). `repl_flags` are fixed at prepare (script.c:280) and can only change via `redis.set_repl()` → `scriptSetRepl` (script.c:583-590), i.e., by an explicit script step — never silently mid-script.

## Interleaving points (each = a Lua VM yield; C line cited)

- **IP1 — hook fires, timeout entry**: script_lua.c:1670 (hook armed) → script_lua.c:1597-1613 (hook body) → script.c:125-155 (elapsed gate, enter timedout, protect, window). Between arming and the first hook hit, the script runs uninterruptibly.
- **IP2 — window serves a foreign command**: networking.c:5897-5945 (`aeProcessEvents` inside `processEventsWhileBlocked`) → server.c:4766+ (`processCommand`) → busy gate server.c:5101-5113. Every command another client runs while a script is timed out runs *here*, nested inside the script's outer `call()` (so `execution_nesting > 0` throughout, server.c:4138).
- **IP3 — kill lands**: `scriptKill` flag-set script.c:372 (executed inside the IP2 window) is observed by the next hook hit script.c:129-130 → raise script_lua.c:1609-1612.
- **IP4 — script resumes / finishes / aborts**: pcall return script_lua.c:1708-1738; cleanup script_lua.c:1741-1744; reset script.c:304-327. Unprotect + resume-master + clear singleton all happen here.
- **IP5 — cron quantum boundary during a run**: server.c:1936-1948 (`whileBlockedCron`) vs server.c:1537+ (`serverCron` `run_with_period` users), coordinated only via `blocked_last_cron`/`cronloops`.
- **IP6 — propagation drain**: server.c:4138 (nesting gate), 4070-4127 (batch drain, MULTI/EXEC wrap). All of a run's effect ops become visible to replication/AOF atomically at outermost unit end.
- **IP7 — async flush handoff** (only when no script runs, per busy gate): eval.c:308-310 (`scriptingReset`) → eval.c:301-305 (`scriptingRelease(async)`) → lazyfree.c:372-378 (job create) → lazyfree.c:74-82 (bio frees old VM/dict) while eval.c:188+ installs the new VM. Cross-thread; the one true shared-memory race surface in this subsystem, protected by ordering (job owns old pointers) rather than by a lock on `lctx`.
- **IP8 — LRU relink around a run**: eval.c:664-668 (unlink/relink of the running script's LRU node) — no yield inside, but eviction (eval.c:572-578) can delete *other* scripts at the next `luaCreateFunction`; a running script's own entry is never freed mid-run (post-run the code explicitly does not touch `l`, eval.c:675-678).

Not interleaving points: `luaEngineLoadHook` (function_lua.c:67-79) — FUNCTION LOAD runs a fresh, not-yet-installed library ctx (functions.c:759-806), invisible to other clients until swap; pure local timeout. LDB line hook (script_lua.c:1673) — debug sessions; see modeled-away list.

## Candidate claims (sized exhaust-feasible)

Sizing basis (brief-mandated shape): 1 script runner + 2 normal clients + 3 keys; Lua abstracted to one `choose` step per hook quantum {write(k), no-op, loop}; hook budget 2 quanta to timeout; ≤3 script steps per run; propagation log capped at 4 entries.

### SCR-1 (kill-only-when-clean; no torn script)

**Path:line**: refusal `script.c:354-361`; flag set `script.c:372`; dirty set `script.c:664-666`; kill observation `script.c:129-130`, raise `script_lua.c:1609-1612`; abort reply `script_lua.c:1708-1738`; reset `script.c:304-327`.

**Statement**: If `SCRIPT_KILLED` is ever set on a run, `SCRIPT_WRITE_DIRTY` is unset at that moment (kill accepted ⇒ no write command had been called). Consequently a killed run leaves the dataset exactly as at run start, and a run that wrote always runs to its own completion (success or its own error) — never externally aborted mid-writes. Termination states partition: {finished-clean, finished-after-writes, killed-before-any-write, self-error}.

**Sizing**: runner PC ~8 × run-flags ~6 × hook budget 3 × steps 4 × dataset 2^3=8 × clients ~10² × log ~40 ≈ 3.7M raw product, but reachability cuts hard (flags are monotone, window only open when timed out): **~60k states, exhaust tier**.

### SCR-2 (single-runner exclusion / busy gate soundness)

**Path:line**: singleton assert script.c:177; processCommand asserts server.c:4766-4774; busy gate server.c:5101-5113; `isInsideYieldingLongCommand` server.c:860-862; EVAL/FCALL not ALLOW_BUSY (commands.def eval/fcall entries carry no CMD_ALLOW_BUSY; KILL entries do, 6943/6763).

**Statement**: At most one `curr_run_ctx` exists at any time; while a run is timed out, no non-whitelisted client command executes (all get `-BUSY`); in particular no second EVAL/FCALL/SCRIPT FLUSH/FUNCTION FLUSH can start until the current run resets.

**Sizing**: same model as SCR-1 — **exhaust tier** (~60k states).

### SCR-3 (run reset restores quiescence)

**Path:line**: enter script.c:43-50 + protect script.c:149; exit script.c:35-41 + unprotect script.c:312-317 (networking.c:3252-3262); nesting pair server.c:1912-1923; singleton clear script.c:326.

**Statement**: Every run that reaches reset (success, self-error, or kill) ends with: TIMEDOUT clear, `curr_run_ctx == NULL`, original client unprotected, `blocking_op_nesting` back to its pre-run value, `blocked_last_cron == 0`. Entry and exit are exactly paired (enter asserts `!timedout`, exit asserts `timedout` — script.c:36-37, 44-45).

**Sizing**: same model — **exhaust tier**.

### SCR-4 (cron no-double-fire across the blocked window)

**Path:line**: snapshot server.c:1912-1917; quantum advance server.c:1936-1948; zeroing server.c:1919-1923; `run_with_period` macro server.c:1605 and users (e.g. 1537, 1641, 1894).

**Statement**: With a monotone millisecond clock, `server.cronloops` never advances twice for the same quantum: the number of times a period-`P` cron body executes in any interval is ≤ what server.hz scheduling alone would produce — the blocked window adds no duplicate fires and no lost fires beyond one quantum of delay.

**Sizing**: add a small clock to the SCR-1 model (+~2× states) — **exhaust tier** (~120k states), or standalone tiny model (~5k states).

### SCR-5 (effect propagation is atomic, ordered, and never the EVAL itself)

**Path:line**: queue server.c:4479; drain gate server.c:4138-4140; MULTI/EXEC wrap server.c:4082-4098, 4117; in-order drain server.c:4111-4114; EVAL veto script.c:323 (via server.c:3953-3955, 4451-4480); repl_flags fixity script.c:280, 583-590.

**Statement**: The replication/AOF stream for one script run is: exactly the run's effect ops, in issue order, wrapped in a single MULTI/EXEC pair when >1 op; no op from another client appears between them; the EVAL/EVALSHA command itself never appears. (Window commands are nested, server.c:4138, so foreign ops cannot drain early; whitelisted window commands are non-write in practice, so the batch contains only the script's own effects.)

**Sizing**: same model with log cap 4 — **exhaust tier** (~60–100k states).

### SCR-6 (flush/reset exclusivity; async free handoff owns the old VM)

**Path:line**: flush not ALLOW_BUSY commands.def:6941, 6761; busy gate server.c:5101-5113; reset eval.c:308-310; async release eval.c:301-305 → lazyfree.c:372-378; bio free lazyfree.c:74-82; new VM install eval.c:188+; functions side functions.c:810-834 → functions.c:183-195 → lazyfree.c:85-94.

**Statement**: A flush can only execute when no run exists; after `scriptingReset`, every subsequent run uses the new VM/dict; the old VM/dict is freed exactly once (by the bio job iff async and dict size > LAZYFREE_THRESHOLD, else synchronously) and never referenced post-handoff.

**Sizing**: needs a third proc (bio worker) + a VM generation counter; runner states shrink (no kill needed): ~8 (gen/pc) × 8 (data) × 10² (clients) × 3 (bio) ≈ 20k — **exhaust tier** as a variant model; keep out of the SCR-1 base model to hold its ~60k budget.

### SCR-7 (running script is never evicted mid-run)

**Path:line**: eviction only in `luaScriptsLRUAdd`/`luaScriptsLRUEvict` eval.c:568-596 (load path); relink around run eval.c:664-668; no-touch-after-run eval.c:675-678.

**Statement**: `luaDeleteFunction` never targets the script whose run is in progress; eviction happens only at function-creation boundaries, never between a run's lookup and its reset.

**Sizing**: folds into SCR-1 base model for free (one extra ghost bit) — **exhaust tier**.

## What is modeled away (each omission named)

1. **The Lua interpreter itself** — VM, GC, pcall semantics, `luaL_loadbuffer` compilation, stack discipline. The script body is one `choose { write(k), noop, loop }` step per hook quantum; only the hook yield (IP1–IP4) is modeled, per the brief's citation rule.
2. **LDB debugger** (eval.c:800-1030+; `ldbStartSession` at eval.c:914, `CLIENT_LUA_DEBUG_SYNC` path, `ldbKillForkedSessions`) — debug sessions are a single-client socket protocol over a forked child; the sync mode serializes the server by design (its own claim, "debug blocks everything", is a one-line consequence of the connBlock inside `ldbStartSession` and adds no interleaved state). Omitted.
3. **ACL checks** (script.c:388-404), **command arity / NOSCRIPT gating** (script.c:376-386, 641-644), **shebang parsing** (`evalExtractShebangFlags`, eval.c), **RESP2/3 reply conversion** (script_lua.c) — per-command local validation; no shared mutable state crosses them.
4. **`mustObeyClient` paths** (script.c:350-353 and elsewhere) — replication-master-sent scripts are unkillable; this is a static per-run configuration bit, not an interleaving. Modeled as a param, default off.
5. **Cluster-mode gates** (`scriptVerifyClusterState`/`scriptCheckClusterCompatibility`, script.c:480-570, `clusterSlotStatsInvalidateSlotIfApplicable` script.c:687) — belong to the cluster bus recon; standalone (non-cluster) server only.
6. **Admission-control deny paths** (scriptPrepareForRun gates, script.c:183-258; per-command write/OOM verify, script.c:403-440, 456-478) — monotone config checks that only *reject* runs before they start or before their first write; they never mutate shared state mid-run. Collapsed to a single "run admitted" nondeterministic boolean.
7. **jemalloc Lua arena/tcache** (script.c:53-112) — allocator internals, no protocol state.
8. **I/O-thread ownership details of `protectClient`** (networking.c:3243-3262, tid checks, `queueClientForReprocessing` replication.c:71-77) — collapsed to a `client_frozen` boolean; the iothread handoff protocol is the iothreads subsystem's own recon.
9. **`ProcessingEventsWhileBlocked` counter and io-thread read suppression** (networking.c:5897-5945) — event-loop glue; the window is modeled directly as interleaving, no counter needed.
10. **AOF/replication byte streams** — `feedAppendOnlyFile`, slave output buffers, `flushSlavesOutputBuffersIfNeeded` (server.c:4147). Propagation is modeled as an ordered symbolic log of ops + MULTI/EXEC markers, not bytes.
11. **bio.c queue internals** (mutexes, cond vars, job lists, bio.c:70-360) — modeled as a single bio-worker proc that receives the handoff and frees; the queue mutex is correct-by-library and uncontended in the model's property.
12. **`maxmemory_eval_scripts` memory-pressure eviction** (eval.c:588-596) — same code path as the 500-cap LRU eviction (SCR-7), one eviction mechanism modeled.
13. **Non-Lua function engines, `FUNCTION DUMP/RESTORE` RDB payload format** (functions.c:676-810) — serialization format, no interleaved state. The ctx swap itself (functions.c:206-210) is covered by SCR-6's exclusivity argument.
14. **`FUNCTION LOAD` load-hook timeout** (function_lua.c:67-79, 100-140) — the loading library is invisible until the load finishes and the ctx is installed, so its timeout abort cannot interleave with other clients. Omitted.
15. **Monitors** (`replicationFeedMonitors`, eval.c:683, functions.c:621) — read-only tap; cannot affect protocol state.
16. **`scriptSetResp` / RESP negotiation** (script.c:572-580) — per-run reply formatting.
17. **Error-stats accounting** (`incrCommandStatsOnError` server.c:4160-4182, `afterErrorReply`) — counters only.

## Sizing estimate (state-space product per claim/param set)

Base model (SCR-1/2/3/5/7 share it):

| Component | Domain |
|---|---|
| runner PC | 8 (idle, prepared, step, hook, windowed, finishing, aborting, reset) |
| run flags reachable combos | 6 ({} , {TO}, {TO,KILLED}, {WD}, {WD,TO}, {RO-variants collapsed}) |
| hook budget | 3 (0..2 quanta) |
| script step counter | 4 (0..3) |
| dataset (3 keys × {0,1}) | 8 |
| per-client (PC 5 × reply 5, reachable ~10) | 10² = 100 |
| propagation log (len ≤4 over 3 keys + 2 markers, reachable ~40) | 40 |
| clock quanta | 2 |

Raw product ≈ 8·6·3·4·8·100·40·2 ≈ 3.7×10^6; reachable-state pruning (monotone flags, window open iff TIMEDOUT, log grows only on write steps) lands at **~6×10^4 states** (brief estimate ~60k concurs). **Verdict: exhaust tier.** Command: `bash port/run-model.sh scripts -- --max-states 300000`. SCR-4 adds one small clock (~2× states) — still exhaust. SCR-6 is a separate small variant (~20k states) — exhaust. No claim needs the prove tier at these params; the prove command in the brief (`danger prove danger/redis_scripts.dg` with `DANGER_PROVE_WORK=1000000000`) is the fallback if exhaust shows param sensitivity, and the eventual induction target for the invariant ladder.

RECON-COMPLETE
