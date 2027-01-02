# Design — Redis module API concurrency: GIL, fences, blocked clients, timers (`danger/redis_module_gil.dg`)

**status:** design-complete · **target:** `danger/redis_module_gil.dg` · **recon:** `docs/recon/module_gil.md` (RECON-COMPLETE)
**sources:** `redis/src` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: the GIL handoff at the event-loop sleep boundary, the thread-safe-context
Lock/work/Unlock section with its propagation-flush fence, the `RM_Yield`
release/reacquire handshake, blocked-client block/unblock/timeout/disconnect
lifecycle with the unblock queue, module timers with fire/re-arm/stop, and
module-unload gating. Scope is the *API contract*, not module authors' code.

Named abstractions (each a deviation from source, with the reason):

1. **Main thread models the mutex explicitly.** In source the main thread never
   calls `moduleAcquireGIL` except at afterSleep (`server.c:2224-2231`); its hold
   is implicit from startup (`module.c:13871-13873`). The model gives the main
   proc explicit `hold`/`release`/`acquire` transitions so the checker can state
   GIL-Excl over a single `gil_holder` variable.
2. **Clocks folded to nondeterminism.** Timeout and timer expiry are boolean
   `armed → expired` steps (recon §6.2). Time arithmetic and rax ordering carry
   no interleaved state.
3. **One module thread.** GIL-Excl is the property of a mutex; a second module
   thread only multiplies symmetric interleavings. Projection to 2 module
   threads after the ladder proves (§6).
4. **`RM_BlockClientOnKeys` folded into a second unblock origin.** Key signaling
   (`blocked.c:781-797`) reaches the same `moduleUnblockClientByHandle` enqueue
   and the same `unblocked` guard (`module.c:8947-8948`); the model keeps the
   flag and the explicit-unblock → timeout-callback routing
   (`module.c:9258-9261`) but no keyspace.
5. **Module-auth hold folded out** (recon §6.5): the drain always frees the bc
   (`module.c:9311-9313`). Audit candidate.
6. **Reply buffers folded out** (recon §6.9): the unload gate keeps the
   `blocked_clients` and `timers` conjuncts only (`module.c:14268-14275`).
7. **Pipe wakeups subsumed** (recon §6.3): main drains the unblock queue every
   loop iteration.
8. **No message mailbox.** Both procs share state directly (that is what the
   GIL/mutex discipline protects); the only queue is the unblock list, modeled
   as a per-client `queued` flag — FIFO order across clients is not claimed by
   any invariant (drain is a single pass, `module.c:9222-9234`).

Out of scope (recon §6): pthread internals, IO-thread pause protocol, Lua/MULTI
rejections, propagation payload, reply buffers, module-auth path, event-loop
plumbing, stats/slowlog/monitors, temp-client pool.

## 1. Params

    param CLIENTS: usize = 2;   // blocked module clients (RM_BlockClient handles)
    param TIMERS:  usize = 2;   // module timers outstanding
    param EPOCHS:  u64   = 2;   // GIL lock/unlock cycles the module thread may run (fence epochs)
    param WORK:    u64   = 2;   // propagation items a module thread may accumulate per epoch

Model blocks:

    model           { CLIENTS = 2; TIMERS = 2; EPOCHS = 2; WORK = 2;
        constraint CLIENTS <= 3; constraint TIMERS <= 3; constraint EPOCHS <= 3; constraint WORK <= 3; }
    model audit     { CLIENTS = 2; TIMERS = 1; EPOCHS = 2; WORK = 1; ...same constraints... }  // reduced for `danger audit`
    model big       { CLIENTS = 3; TIMERS = 2; EPOCHS = 3; WORK = 2; ...same constraints... }  // prove tier, §6

## 2. Shared state

One module, one main proc, one module-thread proc; no daemon mailbox (§0.8).

| model var | domain | source | citation |
|---|---|---|---|
| `gil_holder` | {NONE, MAIN, MOD} | `moduleGIL` | `module.c:305`; release `server.c:2208`; acquire `server.c:2230`; mod acquire/release `module.c:9587-9601` |
| `main_phase` | {RUN, RELEASED, ACQ, WORK_LOOP} | beforeSleep/afterSleep positions | `server.c:2204-2208`, `2224-2241` |
| `main_acquiring` | bool | `server.module_gil_acquiring` | `server.h:2233`; `server.c:2228-2231`; read `module.c:2552` |
| `nesting` | 0..1 | `server.execution_nesting` | `server.h:2264`; `module.c:9527`, `9564` |
| `pending` | 0..WORK·EPOCHS | accumulated propagation | flush site `module.c:9568-9570` → `server.c:4143-4145` |
| `flushed` | 0..WORK·EPOCHS | `propagatePendingCommands` effects | `server.c:4137-4152` |
| `epoch` | 0..EPOCHS | one Lock/Unlock cycle (model-only) | `module.c:9535-9577` |
| `bc[c].stage` | {IDLE, BLOCKED, TIMEDOUT, GONE_QUEUED, DRAINED, FREED} | `RedisModuleBlockedClient` + client lifecycle | struct `module.c:254-283`; block `module.c:8670-8748` |
| `bc[c].unblocked` | bool | `bc->unblocked` | `module.c:273`; set `module.c:9125-9127`; guard `blocked.c:807` |
| `bc[c].queued` | bool | membership in `moduleUnblockedClients` | `module.c:291-292`; enq `module.c:9132`; deq `module.c:9231-9234` |
| `bc[c].client_gone` | bool | `bc->client == NULL` | `module.c:8647` |
| `bc[c].reply_fired` | bool | reply_callback ran | `module.c:9244-9256` |
| `bc[c].timeout_fired` | bool | timeout_callback ran | `module.c:9350-9355` ← `blocked.c:261` |
| `bc[c].priv_freed` | bool | `free_privdata` ran | `module.c:8805-8817` |
| `bc[c].timeout_armed` | bool | `clients_timeout_table` entry | `timeout.c:92-101`; fire `timeout.c:20-31` |
| `blocked_clients` | 0..CLIENTS | `module->blocked_clients` | ++ `module.c:8681`; -- `module.c:8800` |
| `cmds[c]` | 0..2 | commands processed for c (Fence-Order probe) | order `blocked.c:847-853` |
| `tm[t].stage` | {ARMED, FIRED, STOPPED} | `RedisModuleTimer` in `Timers` | `module.c:10624-10629`; fire `module.c:10647-10659`; stop `module.c:10752-10764` |
| `tm[t].id` | 0..TIMERS·2 | unique timer ID (collision loop) | `module.c:10709-10719` |
| `module_loaded` | bool | `modules` dict membership | unload `module.c:14251-14325` |

Init (matches source): `gil_holder = MAIN` (init-locked, `module.c:13871-13873`),
`main_phase = RUN`, all clients IDLE, all timers ARMED (creation is part of
onload/command paths — starting armed covers the fire/unload race), `module_loaded = true`.

## 3. Procs and transitions

### 3.1 `main` proc — the event loop

    loop { M1 release → M2 sleep/yield → M3 acquire → M4 work-loop → M1 }

- **M1 release**: `main_phase==RUN ∧ gil_holder==MAIN` → `gil_holder:=NONE; main_phase:=RELEASED`. (`server.c:2204-2208`)
- **M2 wait**: `main_phase==RELEASED` → `main_acquiring:=true; main_phase:=ACQ`. (`server.c:2228-2229`) — main may sit in ACQ while MOD holds the GIL; this is the barrier.
- **M3 acquire**: `main_phase==ACQ ∧ gil_holder==NONE` → `gil_holder:=MAIN; main_acquiring:=false; main_phase:=WORK_LOOP`. (`server.c:2230-2231`)
- **M4 work-loop** (nondeterministic choice, all require `gil_holder==MAIN`):
  - **M4a timeout**: pick c with `bc[c].stage==BLOCKED ∧ bc[c].timeout_armed`; if `bc[c].unblocked` → disarm only (`blocked.c:807-808`); else `timeout_fired:=true; stage:=GONE_QUEUED; client_gone:=true; timeout_armed:=false` (`blocked.c:803-812` → `module.c:9341-9367`, client unblocked `blocked.c:811` → `module.c:8647`).
  - **M4b drain**: pick c with `bc[c].queued`; `queued:=false`; if `¬client_gone ∧ ¬reply_fired ∧ ¬timeout_fired` → `reply_fired:=true` (`module.c:9240-9256`); `priv_freed:=true` (`module.c:9263-9266`); `blocked_clients--`; `stage:=FREED` (`module.c:9296-9313`, free after unblock `9305-9313`).
  - **M4c command**: `cmds[c]++` for any c (Fence-Order probe), bounded 2. (order claim anchored at `blocked.c:847-853`)
  - **M4d timer fire**: pick t with `tm[t].stage==ARMED`; expire nondeterministically → `stage:=FIRED`; nondeterministically re-arm → `stage:=ARMED` (re-registration, `module.c:10693-10697`). Fire requires `module_loaded` *or is the counterexample* for Timer-NoFireAfterUnload.
  - **M4e unload**: guard `blocked_clients==0 ∧ ∀t. tm[t].stage!=ARMED` (`module.c:14268-14275`) → `module_loaded:=false`.
  - **M4f goto M1**.
- **E-disconnect** (env, main phase only): pick c `BLOCKED` → `client_gone:=true; if ¬unblocked → unblocked:=true; queued:=true` (auto-unblock folded, `module.c:8644-8647`; for the plain-RM_BlockClient case the module thread's T4 supplies the enqueue instead — both origins modeled by making E-disconnect's enqueue optional).

### 3.2 `mod` proc — the module thread

- **T1 lock**: `gil_holder==NONE ∧ epoch<EPOCHS` → `gil_holder:=MOD; nesting:=1; epoch++`. (`module.c:9535-9540`, `9587-9590`, `9524-9532`)
- **T2 work**: `gil_holder==MOD ∧ pending < WORK·EPOCHS` → `pending++`. (RM_Call/RM_Replicate accumulation; "must hold the GIL" `module.c:3771`, `3819`)
- **T3 yield**: `gil_holder==MOD ∧ main_acquiring` → `gil_holder:=NONE` then re-acquire (`gil_holder:=MOD`, guarded on free). (`module.c:2563-2567`) — re-opens the M3 window mid-epoch; nesting stays 1 (no unlock, no flush).
- **T4 unlock**: `gil_holder==MOD ∧ nesting==1` → `flushed += pending; pending:=0; nesting:=0; gil_holder:=NONE`. (`module.c:9560-9571` → `9573-9577` → `9598-9601`; flush `server.c:4137-4152`)
- **T5 unblock** (no GIL needed): pick c `BLOCKED`/`GONE_QUEUED` with `¬queued` → `unblocked:=true; queued:=true`. (`module.c:9122-9135`; the mutex only serializes enqueue — flag set is atomic in the model)

### 3.3 Environment nondeterminism

- Timeout arming: part of M4a (arm bit set at BLOCKED entry — `blocked.c:74-86` folded into the IDLE→BLOCKED step, which is a mod-command transition T0: `stage:=BLOCKED; timeout_armed:=true; blocked_clients++`, `module.c:8670-8748`, `8681`).
- Client disconnect: E-disconnect above.

## 4. Invariant ladder (lowest lemma first)

    L1 gil_excl:        never (main_phase ∈ {RUN,WORK_LOOP,ACQ-holding}) ∧ gil_holder==MOD.
                        I.e. gil_holder==MOD ⇒ main_phase==ACQ|RELEASED.   (server.c:2208/2230; asserts iothread.c:430, t_hash.c:822)
    L2 nesting_disc:    gil_holder==MOD ⇒ nesting==1; gil_holder!=MOD ⇒ nesting==0.   (module.c:9527, 9564)
    L3 fence_flush:     gil_holder==NONE ∧ epoch advanced ⇒ pending==0; flushed monotone;
                        flushed+pending ≤ WORK·EPOCHS.   (module.c:9566-9570; server.c:4138-4139)
    L4 fence_closeonce: per epoch value k, at most one transition increased flushed
                        while epoch==k (each Lock/Unlock cycle flushes exactly once,
                        at T4).   (module.c:9560-9577)
    L5 bc_wellformed:   per c: stage transitions only forward
                        IDLE→BLOCKED→GONE_QUEUED→FREED (or BLOCKED→FREED via drain);
                        FREED ⇒ reply_fired ∨ timeout_fired ∨ client_gone.   (module.c:9215-9320)
    L6 bc_xor:          per c: never reply_fired ∧ timeout_fired.   (blocked.c:807-808; module.c:9240-9261)
    L7 bc_noreplygone:  per c: client_gone at drain time ⇒ ¬reply_fired.   (module.c:9226)
    L8 bc_privonce:     per c: priv_freed set at most once ∧ (stage==FREED ⇒ priv_freed).   (module.c:8805-8817, 9263-9266)
    L9 fence_order:     per c: queued ∨ (blocked before drain) ⇒ cmds[c] unchanged
                        (no command processed between enqueue and drain).   (blocked.c:847-853)
    L10 refcount:       blocked_clients == |{c : stage ∈ {BLOCKED, GONE_QUEUED, DRAINED}}|;
                        0 ≤ blocked_clients ≤ CLIENTS.   (module.c:8681, 8800)
    L11 timer_mainonly: timer-fire transitions only from main with gil_holder==MAIN.   (module.c:10636-10686, 10743)
    L12 timer_unique:   ∀ t1≠t2 live: tm[t1].id ≠ tm[t2].id.   (module.c:10709-10719)
    L13 unload_gate:    module_loaded transitions to false only when
                        blocked_clients==0 ∧ ∀t. tm[t].stage≠ARMED.   (module.c:14268-14275)
    L14 timer_nofire:   ¬module_loaded ⇒ no timer of the module fires (post-unload
                        reachable states have no ARMED timers).   (module.c:14272-14275 + 10647-10659)
    TOP module_api_contract: L1 ∧ L6 ∧ L7 ∧ L8 ∧ L14 (the API contract the brief scopes).

Ladder order rationale: L1–L2 are local to the two procs and prune the space
hardest; L3–L4 need only counters; L5–L9 add the client array; L10–L14 add
timers/unload and sit on L5/L10. Prove in declaration order (`--only` for
per-claim iteration).

## 5. Variants (expected verdicts)

| variant | change | expected | exercises |
|---|---|---|---|
| `base` | as designed | PASS all L1–L14 | — |
| `v_no_timeout_guard` | M4a fires timeout even when `unblocked` (drop `blocked.c:807-808`) | FAIL L6 (reply+timeout both fire: enqueue first, drain later) | proves the guard load-bearing |
| `v_eager_unload` | M4e drops the timer conjunct (`module.c:14272-14275`) | FAIL L14 (ARMED timer fires after unload) | proves the gate load-bearing |
| `v_reply_to_gone` | M4b drops the `client_gone` check (`module.c:9226`) | FAIL L7 (timeout/disconnect then late RM_UnblockClient → reply to dead client) | proves the NULL gate load-bearing |
| `v_flush_early` | T4 flushes at lock instead of unlock | FAIL L3/L4 ordering conjunct (flush not paired with epoch close) | sanity on fence encoding |

Each variant is a separate model block + claim subset, never a silent weakening
of `base` (PORT-COOKBOOK).

## 6. Sizing estimate

State-space product (base): main 4 phases × mod ~5 × gil 3 × nesting 2 ×
(pending,flushed,epoch) ≈ (5·9·3 bounded) × per-client 6 stages·5 bools ≈ 64² /2
× per-timer 3² × loaded 2 ≈ 4·5·3·2·135·2048·9·2 ≈ 4×10⁷ upper product; guards
(counters bounded by EPOCHS·WORK=4, stage-machine forwardness, queue flags tied
to stage) cut reachable to **≈ 40k states** (matches brief).

- **base + variants**: exhaust tier. `bash port/run-model.sh module_gil -- --max-states 300000`.
- **big** (CLIENTS=3, TIMERS=2, EPOCHS=3): product ≈ 6×10⁶ reachable-class —
  prove tier after base ladder is green:
  `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_module_gil.dg`.
- `audit` block is the reduced config for `danger audit`.

Env: `DANGER_STATE_MEMORY_MB=2048` if the box is loaded (PORT-COOKBOOK), else default.

DESIGN-COMPLETE
