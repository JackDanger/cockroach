# Design: redis_scripts.dg — Redis Lua eval / script kill / busy window

Model of record: `danger/redis_scripts.dg` (to be authored — NOT this chain).
Recon of record: `docs/recon/scripts.md` (claims SCR-1..SCR-7, interleaving
points IP1..IP8). Sources: redis @ 2c5cf6da (`redis/src/script.c`,
`eval.c`, `script_lua.c`, `functions.c`, `server.c`, `networking.c`,
`replication.c`, `lazyfree.c`, `commands.def`) — all line cites verified
against the pin. Idiom reference: `~/danger/examples/postgres_fastpath.dg`.
Rules: `docs/PORT-COOKBOOK.md`.

## Scope

The single-runner scripting core of a standalone (non-cluster) Redis:

- **Run lifecycle**: `scriptPrepareForRun` → `luaCallFunction` →
  `scriptResetRun` (script.c:176-301, script_lua.c:1659-1745,
  script.c:304-327).
- **Timeout window**: hook fires → `enterScriptTimedoutMode` →
  `processEventsWhileBlocked` serving foreign commands under the busy gate
  (script.c:125-155, networking.c:5897-5945, server.c:5101-5113).
- **Kill**: `scriptKill` acceptance/refusal matrix and its observation on the
  next hook hit (script.c:345-374, 129-130, script_lua.c:1601-1612).
- **Effect propagation**: per-command queue, single MULTI/EXEC-wrapped drain
  at outermost unit end, EVAL veto (server.c:4479, 4138-4140,
  4070-4127; script.c:323).
- **Cron handoff**: `blockingOperationStarts/Ends` + `whileBlockedCron`
  quantum advance (server.c:1912-1923, 1936-1948).

The Lua VM is a `choose` oracle; its only modeled facet is the count-hook
yield (recon IP1-IP4), one `choose` step per hook quantum per the brief.

### Named omissions (each stays outside the checked core, by name)

Numbered to match recon "What is modeled away"; the ones most likely to be
questioned in review:

1. **Lua VM internals** (recon 1): script body = `choose { Write(k), Noop,
   Spin }`; pcall error/abort outcomes modeled, instruction semantics not.
2. **LDB debugger** (recon 2), **`mustObeyClient` unkillable-master bit**
   (recon 4, script.c:350-353 — param `OBEY`, default off), **cluster gates**
   (recon 5), **admission denies** (recon 6 — collapsed into one
   nondeterministic admit step), **RESP/ACL/shebang/arity** (recon 3, 16).
3. **I/O-thread details of protect/unprotect** (recon 8): `client_frozen`
   boolean only.
4. **bio.c queue internals** (recon 11): the flush variant models one
   bio-worker proc receiving an exclusive handoff.
5. **LRU memory-pressure eviction** (recon 12): only the 500-cap mechanism
   of SCR-7 is modeled, as a ghost bit.
6. **AOF/replication bytes** (recon 10): symbolic ordered op log with
   MULTI/EXEC markers.

## Params (frozen up front — do not grow mid-iteration)

| Param | Native | Smoke | Meaning |
|---|---|---|---|
| `KEYS` | unbounded | 3 | dataset keys (brief sizing) |
| `CLIENTS` | many | 2 | normal clients (brief sizing) |
| `HOOK_BUDGET` | `lua-time-limit` ms | 2 | hook quanta before timeout entry (script.c:132-134) |
| `SCRIPT_STEPS` | unbounded | 3 | max choose steps per run |
| `LOG_CAP` | unbounded | 4 | propagation-log capacity (ops + MULTI/EXEC markers) |
| `CLOCK_MAX` | mstime | 3 | millisecond-quanta horizon for the cron claim |
| `OBEY` | master-sent | 0 | run is replication-master-sent (unkillable, script.c:350-353) |

Smoke model block: `model { KEYS = 3; CLIENTS = 2; HOOK_BUDGET = 2;
SCRIPT_STEPS = 3; LOG_CAP = 4; CLOCK_MAX = 3; OBEY = 0; constraint KEYS < 5;
constraint CLIENTS < 3; constraint HOOK_BUDGET < 4; constraint SCRIPT_STEPS < 5;
constraint LOG_CAP < 6; constraint CLOCK_MAX < 5; constraint OBEY < 2; }`

## Shared state

- `shared running: bool` — `curr_run_ctx != NULL` (script.c:33, 330-332).
- `shared timedout: bool`, `shared killed: bool`, `shared write_dirty: bool`
  — the three mutable run-ctx flags (script.h:41-43); `SCRIPT_READ_ONLY`,
  `EVAL_MODE` etc. are per-run constants, folded into the proc.
- `shared frozen: bool` — original client protected (networking.c:3243-3250).
- `shared blk_nesting: u64` — `server.blocking_op_nesting` (server.c:1912-1923).
- `shared data: [u64; KEYS]` — dataset, values {0,1}.
- `shared log: seq<Op>` — `server.also_propagate` + the drained replication
  stream: `enum Op { Multi, Write{k: u64}, Exec }`; the log is the
  concatenation of what `propagateNow` emitted (server.c:3865+).
- `shared nesting: u64` — `server.execution_nesting` (server.c:1453-1466).
- `shared cronloops: u64`, `shared blocked_last: u64` (0 = unset),
  `shared now_ms: u64` — cron handoff (server.c:1912-1948); `blocked_last`
  shifted by +1 so 0 encodes "unset".
- `aux ghost run_writes: u64 = 0` — effect ops queued by the current run;
  witness for SCR-5 (never read by transitions; written once per write step
  at proc top, cookbook §3 shadowed-let lesson).
- `aux ghost evicted_running: bool = false` — set if eviction ever targets
  the in-flight script; witness for SCR-7.

Replies are per-client locals: `enum Reply { None, Busy, Ok, Notbusy,
Unkillable, KilledErr, ScriptErr }`.

## Procs

1. `proc runner` — the one EVAL executor: prepare → ≤`SCRIPT_STEPS` choose
   steps with hook checks between → finish/abort → reset. The choose step is
   the Lua VM (omission 1); between any two steps the runner may yield to
   the window exactly as the count hook does (IP1).
2. `proc client[j in 0..CLIENTS]` — loops issuing one outstanding command at
   a time: `choose { NormalWrite(k), ScriptKill, (variant V4 only:
   FlushAsync) }`. Normal commands interleave with the runner only at the
   busy window or when no run exists — the single-threaded loop is modeled
   directly by Danger interleaving, and the busy gate is an explicit
   transition guard (IP2, server.c:5101-5113).
3. `proc clock daemon` — advances `now_ms` up to `CLOCK_MAX` (IP5's
   monotone clock); required so `whileBlockedCron`'s quantum math has
   something to chew on.
4. (variant V4 only) `proc bio` — receives the flush handoff, frees the old
   VM generation exactly once (lazyfree.c:74-82).

## Transitions (each cites the redis path:line)

**runner — prepare (T1)**: guard `!running`; nondeterministic admit
(recon omission 6: admission denies collapsed); `running = true;
timedout = killed = write_dirty = false; blk_nesting` untouched; hook
budget `b = HOOK_BUDGET`; `nesting += 1` (outer call, server.c:1453-1461).
Cites: script.c:177 (singleton assert), script.c:279-280 (flags/repl
init), script.c:298 (ctx installed).

**runner — script step (T2)**: `choose`:
- `Noop` — nothing.
- `Write(k)` — `data[k] ^= 1` (inner `call()` dirty path); if
  `!write_dirty` then `write_dirty = true` (script.c:664-666 — flag set on
  the write *command*, before execution); queue `Write{k}` into pending ops
  (server.c:4479 via script.c:675-681); `aux run_writes += 1`.
- `Spin` — consume one hook quantum: `if b > 0 { b -= 1; }` else hook
  fires: if `timedout` { window (T3) } else { enter timeout (T4) }.
Cites: script_lua.c:1597-1613 (hook body), script.c:125-155
(`scriptInterrupt`).

**runner — timeout entry (T4)**: `timedout = true; blk_nesting += 1;
blocked_last = now_ms + 1` (snapshot); `frozen = true`. Cites:
script.c:43-50 (`enterScriptTimedoutMode`), script.c:149 + networking.c:
3243-3250 (`protectClient`), server.c:1912-1917 (`blockingOperationStarts`).

**runner — busy window (T3)**: a yield point, not a state mutation: while
`timedout`, client transitions whose guard is the busy gate become enabled
(this is `processEventsWhileBlocked`, networking.c:5897-5945); then
`whileBlockedCron` step: if `blocked_last - 1 >= now_ms` { no-op } else
{ advance `cronloops` by whole quanta and `blocked_last` likewise }.
Cites: server.c:1936-1948; no-op guard server.c:1941-1943. After the
window, kill observation: if `killed` { goto abort (T6) } — script.c:
129-130, script_lua.c:1601-1612.

**runner — finish (T5)**: after the step budget: success reply; goto reset
(T7). On the abort arm (T6) instead: `KilledErr` reply to the caller
(script_lua.c:1708-1738 error path; hook re-arm LUA_MASKLINE at
script_lua.c:1609 folded into the abort edge).

**runner — reset (T7)**: `if timedout { timedout = false;
blk_nesting -= 1; if blk_nesting == 0 { blocked_last = 0; } frozen = false;
}`; `running = false`; drain gate: `nesting -= 1; if nesting == 0 {
drain }` where drain wraps the pending ops in `Multi`/`Exec` iff >1 op and
appends to `log` in queue order; the EVAL itself never enqueues (veto).
Cites: script.c:35-41 (exit timedout), script.c:312-317 + networking.c:
3252-3262 (unprotect), server.c:1919-1923 (nesting end), script.c:323
(propagation veto), script.c:326 (singleton clear), server.c:4138-4140
(drain gate), server.c:4082-4098 + 4111-4117 (wrap + in-order drain).

**client — normal write (T8)**: guard: if `timedout` → reply `Busy`, no
state change (server.c:5101-5113; `slowevalerr` since EVAL). If `running`
and not timedout — window not open yet, the real command waits behind the
event loop: model as transition disabled (run-to-completion). Else execute:
`data[k] ^= 1`, reply `Ok`, queue own op + drain immediately (own
`nesting` push/pop around it). Cites: server.c:4766+ entry,
server.c:5101-5113 gate.

**client — script kill (T9)**: allowed during the window (CMD_ALLOW_BUSY,
commands.def:6943): if `!running` → `Notbusy` (script.c:346-349); if
`OBEY` → `Unkillable` (script.c:350-353, param); if `write_dirty` →
`Unkillable` (script.c:354-361); else `killed = true`, reply `Ok`
(script.c:372-373). Mode-of-kill check (script.c:362-371) is constant-true
in the model (EVAL runner, SCRIPT KILL client).

**client — reply drain**: reply consumed, back to `None` (terminal for the
claim that observed it).

**clock — tick (T10)**: `now_ms < CLOCK_MAX ⇒ now_ms += 1`. Monotone; the
physical oracle behind `server.mstime`.

## Invariant ladder (lowest lemma first; declaration order = consumption order)

1. `lemma singleton_runner`: `running` implies the runner proc is inside
   its prepared..reset region, and no client transition except the
   busy-gated ones is enabled. Cites: script.c:177, server.c:4766-4774.
2. `lemma flags_monotone`: within a run, `write_dirty` and `timedout` only
   go false→true (script.c:664-666, 43-50); `killed` only false→true and
   only while `timedout` (kill can only be processed inside the window —
   the sole place client commands run during a run).
3. `lemma busy_gate`: `timedout ⇒` client `NormalWrite` transitions are
   disabled (reply `Busy` leaves `data` untouched). Cites:
   server.c:5101-5113.
4. `lemma kill_clean`: `killed ⇒ !write_dirty` — the acceptance guard at
   script.c:354-361 is the only setter's precondition. From 2.
5. `invariant abort_pristine` *(final, SCR-1)*: a run that replies
   `KilledErr` leaves `data` equal to its value at that run's prepare; a
   run with `write_dirty` never replies `KilledErr`. From 2 + 4 + T2
   (writes only at `Write(k)` steps).
6. `invariant reset_quiescent` *(final, SCR-3)*: whenever the runner is at
   idle, `!timedout ∧ !killed ∧ blk_nesting == 0 ∧ blocked_last == 0 ∧
   !frozen ∧ nesting == 0`. Entry/exit pairing, T4/T7. Cites: script.c:
   35-41, 312-317, 326; server.c:1912-1923.
7. `invariant drain_atomic` *(final, SCR-5)*: every maximal
   `Multi..Exec` region of `log` contains exactly one run's `Write` ops in
   issue order (`aux run_writes` accounts for all of them), single-op
   drains appear unwrapped, no `Eval`-flavored op ever appears, and no op
   queued by a client appears between a run's first and last op. From 1
   (no foreign writer mid-run except gated window commands, which are
   non-write in the model) + T7's gate/wrap (server.c:4138, 4082-4098).
8. `invariant cron_no_double_fire` *(final, SCR-4)*: `cronloops` is
   monotone in `now_ms`, and between two ticks of `now_ms`, `cronloops`
   increases by at most 1. From T3's no-op guard (server.c:1941-1943) and
   quantum-quantized advance (server.c:1944-1948).
9. `invariant running_not_evicted` *(final, SCR-7)*: `aux
   evicted_running == false` always. Trivially holds in the base model
   because eviction only exists as a prepare-time step (eval.c:568-596,
   load path only; relink at eval.c:664-668 modeled inside T1/T7).

Liveness (one, per cookbook §1): `property run_completes: runner.started()
leads_to runner.done();` — weak fairness + bounded `SCRIPT_STEPS` +
bounded window rounds (clients have finitely many outstanding commands) ⇒
every run resets. This is the claim that the window cannot starve the
runner forever at these params.

## Variants with expected verdicts

| Variant | Change | Expected verdict |
|---|---|---|
| V1 baseline | as above | all claims exhaust-PASS (~60k states) |
| V2 mutation: kill drops the dirty guard | T9 accepts kill even when `write_dirty` (delete script.c:354-361 from the model) | `kill_clean` / `abort_pristine` FAIL — trace: prepare → Write(k) → timeout → kill → abort leaves `data` mutated with `KilledErr` replied; confirms the guard is load-bearing |
| V3 mutation: busy gate lets writes through | T8 guard ignores `timedout` (delete server.c:5101-5113) | `busy_gate` FAIL immediately, and `drain_atomic` FAIL — a foreign `Write` lands between the run's queued ops; confirms the gate backs both atomicity stories |
| V4 flush handoff | add `bio` proc + client `FlushAsync` command (only enabled when `!running`, commands.def:6941) + VM generation counter; old gen freed by bio exactly once | ownership claim PASS (~20k states); sub-variant V4b making flush ALLOW_BUSY ⇒ claim FAIL (runner would resume on a freed VM), pinning why flush must stay off the whitelist |
| V5 obey-master | `OBEY = 1` | `abort_pristine` holds vacuously for kills (all kills `Unkillable`); expect PASS — guards against a regression that drops the script.c:350-353 check |

## Sizing projection

State components and domains (smoke params): runner PC 8 × flag combos 6 ×
budget 3 × steps 4 × `data` 2^3=8 × per-client reachable ~10, squared for
`CLIENTS=2` → 100 × pending-ops/log reachable ~40 × clock 3+1.

Raw product ≈ 3.7×10^6; reachability (flags monotone by lemma 2, window
open iff `timedout`, log grows only on write steps, replies consumed
promptly) projects to **~6×10^4 reachable states** — matches the brief's
~60k estimate. **Tier: exhaust.** `bash port/run-model.sh scripts --
--max-states 300000` gives 5× headroom; V4 (~20k) and V5 (≤ V1) fit the
same cap. Prove (`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000
./target/release/danger prove danger/redis_scripts.dg`) is the induction
cross-check on the ladder once exhaust is green; lemmas 1-4 exist so the
final claims have small inductive steps.

## Engine commands

- `danger fast danger/redis_scripts.dg` — syntax/type-check.
- `bash port/run-model.sh scripts -- --max-states 300000` — exhaust tier
  (all variants V1-V5).
- `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000
  ./target/release/danger prove danger/redis_scripts.dg` — induction.
- Per-claim iteration: `danger check danger/redis_scripts.dg -- --only
  CLAIM` when a run reports a failing claim or lemma.

DESIGN-COMPLETE
