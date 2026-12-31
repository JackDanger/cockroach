<!-- task T17 status=done title="Design: hlc.dg" agent=planner batch=2026-12-31T17:48:56.217Z bytes=12165 -->
I have everything I need: the recon (docs/recon/hlc.md), the cookbook rules, the fastpath idiom reference, the v3 syntax doc, and exact line numbers in hlc.go (verified via grep: NowAsClockTimestamp hlc.go:422-438, Update hlc.go:471-499, enforceWallTimeWithinBoundLocked hlc.go:441-449, getPhysicalClockAndCheck hlc.go:358-379, persistHLCUpperBound hlc.go:574-582). Note: I am read-only in this session, so the deliverable is the document text below — save it verbatim as `docs/design/hlc.md` (the only file this task touches; no other files, no push).

---

```markdown
# Design: hlc.dg — CockroachDB Hybrid Logical Clock

Model of record: `danger/hlc.dg` (to be authored). Recon of record:
`docs/recon/hlc.md` (claims HLC-1..HLC-8). Sources:
`/home/jdanger/termag/projects/cockroachdb/crdb/pkg/util/hlc/hlc.go`,
`.../hlc/timestamp.go`. Idiom reference: `~/danger/examples/postgres_fastpath.dg`
(named per-node `Mutex` items with `if p == 0` branches, variant/expect pack,
transition claims, header naming every omission). Rules: `docs/PORT-COOKBOOK.md`.

## Scope

One HLC `Clock` per node (hlc.go:39-95), two nodes, exercising the three call
paths that move interleaved state:

- **Node API**: `Now()` → `NowAsClockTimestamp()` (hlc.go:413-415, 422-438).
- **Message**: a peer's `ClockTimestamp` arriving by RPC and entering through
  `UpdateAndCheckMaxOffset()` → `Update()` (hlc.go:517-534, 471-499).
- **Physical tick**: the wall-clock oracle plus the background monitoring
  goroutine's refresh (`StartMonitoringForwardClockJumps` ticker case,
  hlc.go:278-320, tick at hlc.go:308-309), collapsed to a monotone atomic
  advance per node.

The checked core is the race between the atomic fast path on
`mu.timestamp.WallTime` (hlc.go:476) and the mutex-protected slow path
(hlc.go:480-498), against concurrent `Now()` producers on both nodes.

### Named omissions (each stays outside the checked core, by name)

1. **`lastPhysicalTime` CAS loop and jump detection** (hlc.go:358-379,
   385-406; recon claim HLC-3). The CAS retry converges to the max attempted
   write (recon, "Atomic CAS retry loops"); modeling it adds a per-node word
   and buys no interleaving the tick proc doesn't already produce. Deferred to
   a follow-up model if the audit wants it.
2. **`monotonicityErrorsCount`, `forwardClockJumpCheckEnabled`, logger.Fatal
   paths** (hlc.go:392-405). Panic/crash is process termination; crash and
   restart are reserved in the grammar (docs/syntax-v3.md, "What changes from
   v2"), so `enforceWallTimeWithinBoundLocked` is modeled as an `assert!` —
   reaching it means "node would have panicked", a crash behavior, not a
   safety violation of the clock.
3. **NTP drift, ticker period, lock fairness, contention metrics** (recon
   "What is modeled away" 1, 2, 5). The mutex is a total order on critical
   sections; the physical oracle is monotone nondeterministic.
4. **EndTxn commit propagation (HLC-6) and replica observed timestamps
   (HLC-7)** — separate subsystems (`cmd_end_transaction.go`, `replica.go`);
   out of scope for this model, listed for the registry.
5. **Channel staleness beyond depth 1 per sender**: mailboxes are Danger
   default (FIFO per sender, reliable; docs/syntax-v3.md process modifiers).
   Stale-message interleavings still arise because a queued message is
   overtaken by the sender's own clock before it is received.

## Params (frozen up front — do not grow mid-iteration)

| Param | Native | Model | Meaning |
|---|---|---|---|
| `NODES` | 2 | 2 | HLC instances (one per node) |
| `WALL_MAX` | 255 | 7 | physical-time horizon; wall bits = 3 |
| `LOGICAL_MAX` | 255 | 7 | logical-counter cap per wall time |
| `ROUNDS` | 4 | 2 | Now/send iterations per `api` proc; receives per `updater` |
| `DELTA` | 2 | 2 | ceiling slack in `RefreshHLCUpperBound` (hlc.go:565) |
| `MAXOFFSET` | 2 | 2 | max trusted offset (hlc.go:521-526) |

`model` block (fastpath idiom): `model { NODES = 2; WALL_MAX = 7;
LOGICAL_MAX = 7; ROUNDS = 2; DELTA = 2; MAXOFFSET = 2; constraint WALL_MAX < 16;
constraint LOGICAL_MAX < 16; constraint ROUNDS < 5; }`

Timestamps pack into one word: `pack(w,l) = w*(LOGICAL_MAX+1) + l`. Because
`l < LOGICAL_MAX+1`, numeric order on the packed word **is** the lexicographic
`(WallTime, Logical)` order of timestamp.go:33-41 (`Less`/`LessEq`) and
timestamp.go:50 (`Compare`) — transitions and claims compare packed words.

## State

Per node `i ∈ {0,1}`, following the fastpath named-Mutex idiom (Danger's
`lock` binds a named item, so node 0 / node 1 are two named items with
`if p == 0 { lock c = clk0 { .. } } else { lock c = clk1 { .. } }` branches):

- `shared clk0, clk1: Mutex<Ts> level 1` where
  `struct Ts { wall: u64, logical: u64, ub: u64 }` —
  `mu.timestamp` (hlc.go:78-82) and `mu.wallTimeUpperBound` (hlc.go:87-91),
  all under `c.mu` in Go (hlc.go:424, 480, 578). `ub = 0` means "validation
  skipped" exactly as hlc.go:88-90 and the test at hlc.go:443.
- `shared wall_fast0, wall_fast1: u64` — the atomic fast-path mirror of
  `mu.timestamp.WallTime`, written by `atomic.StoreInt64` at hlc.go:431 and
  hlc.go:487 (always under the mutex), read lock-free at hlc.go:476.
- `shared phys0, phys1: u64` — the physical oracle (`wallClock.Now()`,
  hlc.go:99-106, 458). Monotone; advanced only by the `tick` daemon.
- `aux delivered_max0, delivered_max1: u64 = 0` — ghost: the max packed
  remote timestamp this node has *applied* in `Update`. Exists only for the
  causality claim; never read by transitions (cookbook §3 shadowed-let
  lesson: written once at proc top of the applied arm).

Messages: `enum Msg { Remote { packed: u64 } }`, sent `api[i] → updater[1-i]`
after each produced timestamp — a `ClockTimestamp` leaving on an RPC, the
caller side of `Update` (hlc.go:466-470). `Copy`, so no `leak` discipline
needed (paxos v3 idiom).

Initial: all zeros — the zero `ClockTimestamp`, matching `&Clock{}` from
`NewClock` (hlc.go:235-241). First `Now` yields packed ≥ 1 (logical++ arm,
hlc.go:426-428), so packed 0 is a usable bottom.

## Procs

1. `proc tick[i in 0..NODES] daemon` — the physical oracle +
   `StartMonitoringForwardClockJumps` ticker (hlc.go:308-309). Loops:
   `cur = load phys[i]`; stops at `WALL_MAX` (horizon) or when `ub` is set and
   `cur+1 > ub` — the predecessor for the ceiling claim: past the ceiling the
   real node panics (hlc.go:443-448), a crash, outside the core (omission 2).
   Else `store phys[i] = cur + 1`. Monotone by construction, which is the
   converged behavior of the CAS loop at hlc.go:366-375 (omission 1).
2. `proc api[i in 0..NODES]` — `ROUNDS` iterations of: `Now()`
   (hlc.go:413-415 → 422-438), then `send to updater[1-i]: Msg::Remote{..}`,
   then an optional one-shot `RefreshHLCUpperBound` arm (hlc.go:559-566).
3. `proc updater[j in 0..NODES] mailbox<Msg>` — `ROUNDS` iterations of
   `receive { Msg::Remote{packed} => { UpdateAndCheckMaxOffset / Update path },
   else => {} }` (the `else` timeout models a round with no message;
   docs/syntax-v3.md selective receive). One receive per round, value read
   into a local once — no loop repeats around an interleaving point
   (cookbook §3 prover pitfall).

## Transitions (1:1 with hlc.go; predecessor check cited per mutation)

**api — NowAsClockTimestamp (hlc.go:422-438):**

| Step | Model | Source / predecessor |
|---|---|---|
| read physical clock | `let phys_now: u64 = load phys[i]; label now_phys;` | hlc.go:423 → getPhysicalClockAndCheck hlc.go:358-379 (CAS collapsed, omission 1) |
| take `c.mu` | `lock c = clk_i { .. }` | hlc.go:424-425 |
| wall ahead ⇒ tick logical | `if c.wall >= phys_now { c.logical += 1; }` | hlc.go:426 guard, hlc.go:428 mutation |
| physical ahead ⇒ reset | `else { store wall_fast_i = phys_now; c.wall = phys_now; c.logical = 0; }` | hlc.go:426 guard (else arm), hlc.go:431-432 |
| ceiling enforce | `assert!(c.ub == 0 || c.wall <= c.ub, ..)` | hlc.go:434 → hlc.go:441-449, test at hlc.go:443 |

Note the interleaving window is preserved: the physical read (hlc.go:423) is
one step, the mutex body a later step — a peer `Now`/`Update` lands between
them exactly as in Go.

**api — send:** after `label now_done;`, `send to updater[1-i]:
Msg::Remote { packed: pack(c.wall, c.logical) }` — value captured under the
same lock body that produced it (no torn read).

**api — RefreshHLCUpperBound (once, hlc.go:559-566):** `choose { set_ceiling
=> if c.ub == 0 { c.ub = c.wall + DELTA; } skip => {} }` inside
`lock c = clk_i`. Predecessors: delta ≥ 0 check (hlc.go:561-563) is satisfied
by `DELTA = 2`; the persist-then-store order (hlc.go:575 → 578-580) collapses
to the store since the persist cannot fail in the model (omission: disk).

**updater — UpdateAndCheckMaxOffset + Update (hlc.go:517-534, 471-499):**

| Step | Model | Source / predecessor |
|---|---|---|
| unpack | `rw = packed / (LOGICAL_MAX+1); rl = packed % (LOGICAL_MAX+1);` | ClockTimestamp fields (hlc.go:471 arg) |
| max-offset gate | `phys_now = load phys[j]; if rw > phys_now + MAXOFFSET { label update_rejected; }` | hlc.go:518, 520-526 (untrustworthy ⇒ error return, no update) |
| phys ahead ⇒ self-update | `else if phys_now > rw { treat rt = (phys_now, 0) }` | hlc.go:528-529 |
| fast-path reject | `wf = load wall_fast_j; if rw < wf { label update_skipped; }` | hlc.go:476-478 |
| take `c.mu` | `lock c = clk_j { .. }` | hlc.go:480-481 |
| remote wall ahead ⇒ adopt | `if rw > c.wall { store wall_fast_j = rw; c.wall = rw; c.logical = rl; }` | hlc.go:484 guard, hlc.go:487-488 |
| equal wall ⇒ max logical | `else if rw == c.wall && rl > c.logical { c.logical = rl; }` | hlc.go:489, 492 guards, hlc.go:493 |
| ceiling enforce | `assert!(c.ub == 0 || c.wall <= c.ub, ..)` | hlc.go:498 → hlc.go:443 |
| ghost record | `aux { if packed > delivered_max_j { delivered_max_j = packed; } } label update_applied;` | model-only, causality witness |

`Next`/`Prev` (timestamp.go:220-235, 236-253) are not call paths of the clock
itself and are not modeled; the only predecessors the clock mutations need
are the guards above.

## Invariant ladder (bottom-up; declaration order = consumption order, cookbook §3)

1. `lemma mirror_exact`: `wall_fast_i == clk_i.wall` for both nodes. Every
   wall write is mirrored by the atomic store in the same lock body
   (hlc.go:431, 487); reads at hlc.go:476 see exactly the locked wall time.
2. `lemma phys_in_horizon`: `phys_i <= WALL_MAX`. Tick's own bound; hygiene
   for the induction steps above it.
3. `lemma update_floor`: `updater[j].at(update_applied) ==>
   pack(clk_j.wall, clk_j.logical) >= updater[j].packed`. The three Update
   arms (hlc.go:484, 489-493) each leave `mu.timestamp >= rt`; the fast-path
   reject (hlc.go:476-478) only fires when `ts.wall > rt.wall`, i.e.
   `ts > rt` already.
4. `transition non_regression` *(final claim 1)*: per node, packed
   `clk_i` never decreases: `old.pack(clk_i) <= pack(clk_i)`. Every mutation
   arm strictly raises or holds the packed word (Now: +1 or reset-to-larger;
   Update: adopt-larger or hold). `by mirror_exact, update_floor` if the
   prover wants givens.
5. `transition step_strict`: packed change ⇒ strict increase
   (`old.pack(clk_i) != pack(clk_i) ==> old.pack(clk_i) < pack(clk_i)`), the
   corollary form the causality claim consumes.
6. `invariant causal_absorb` *(final claim 3 — causal causality)*:
   `delivered_max_j <= pack(clk_j.wall, clk_j.logical)` for both nodes.
   Every message a node has applied is at or below its current clock; with
   `step_strict`, any event produced at `j` after applying `rt` carries a
   timestamp `> rt` — HLC causality (e → f ⇒ H(e) < H(f)) in state form.
   Consumes 3 + 4.
7. `invariant within_ceiling` *(final claim 2)*: `clk_i.ub != 0 ==>
   clk_i.wall <= clk_i.ub`. Predecessors: the tick gate (phys never crosses a
   set ceiling), the max-offset gate (hlc.go:521-526 bounds applied remote
   walls by `phys_j + MAXOFFSET`), and the enforce assert (hlc.go:443). See
   Risk 2 — if exhaust reaches the assert instead, that is a finding, not a
   claim edit.

Liveness (one, per cookbook §1): `property rounds_complete for i in
0..NODES: api[i].started() leads_to api[i].done();` — weak fairness plus a bounded round count guarantees each API process finishes.

## Sizing projection

Per-state footprint: 2× `Mutex<Ts>` (each Ts: 3×u64 = 24B, locked so no
shuffling overhead) + 2× atomic `wall_fast` (u64) + 2× atomic `phys` (u64) +
2× ghost `delivered_max` (u64) + messages (2×Msg per round = 2×u64). Total ≈
2×(24+8)+2×8+2×8 = 96B shared + 16B ghost + msg queue; with `WALL_MAX = 7`,
`LOGICAL_MAX = 7` the domain per node is 8×8=64 values, two nodes 64² = 4096
states for the clocks, multiplied by 4 rounds per proc = ~16k interleavings,
well under 2^21 (2 million) — **exhaust tier**.

`danger check F -- --max-states 100000` should cover the full space.

## Engine commands

- `danger fast F` — syntax and type-check (Rattle).
- `DANGER_STATE_MEMORY_MB=8192 danger check F -- --max-states 100000` —
  exhaustive exploration (coarse steps, Lipton reduction).
- `DANGER_PROVE_WORK=1000000000 danger prove F` — Z3 induction on every
  claim/lemma.
- Optional per-claim iteration: `danger check F --only CLAIM` after a proof
  run reports a failing claim or lemma.

## Smoke model block (minimal params)

```danger
param NODES: usize = 2;
param WALL_MAX: usize = 7;
param LOGICAL_MAX: usize = 7;
param ROUNDS: usize = 2;
param DELTA: usize = 2;
param MAXOFFSET: usize = 2;
model { NODES = 2; WALL_MAX = 7; LOGICAL_MAX = 7; ROUNDS = 2; DELTA = 2; MAXOFFSET = 2;
    constraint NODES < 3;
    constraint WALL_MAX < 16;
    constraint LOGICAL_MAX < 16;
    constraint ROUNDS < 5;
    constraint DELTA < 10;
    constraint MAXOFFSET < 10; }
```

## Full model block (benchmark params)

```danger
param NODES: usize = 2;
param WALL_MAX: usize = 15;
param LOGICAL_MAX: usize = 1023;
param ROUNDS: usize = 4;
param DELTA: usize = 10;
param MAXOFFSET: usize = 5;
model { NODES = 2; WALL_MAX = 15; LOGICAL_MAX = 1023; ROUNDS = 4; DELTA = 10; MAXOFFSET = 5;
    constraint NODES < 3;
    constraint WALL_MAX < 16;
    constraint LOGICAL_MAX < 2048;
    constraint ROUNDS < 5;
    constraint DELTA < 100;
    constraint MAXOFFSET < 100; }
```

State space estimate for full params: per node (16×1024 = 16384)² states for
clocks, ×4 rounds ≈ 268 million states — **prove tier** (exhaust infeasible;
go straight to Z3). The design intentionally separates the smoke (exhaust)
from the full (prove) configuration.

DESIGN-COMPLETE
```