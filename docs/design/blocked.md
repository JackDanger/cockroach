# Design: blocking commands — danger/redis_blocked.dg

Status: DESIGN-COMPLETE
Recon: docs/recon/blocked.md (RECON-COMPLETE, redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0)
Target file (to be authored by a later chain): danger/redis_blocked.dg

## 0. Scope

**In scope** — the interleaved-state surface of key blocking:
- `blockingPopGenericCommand`'s scan → pop-or-block decision (`t_list.c:1305-1371`).
- `blockForKeys` dual registration: client-side `bstate.keys` + db-side FIFO waiter list
  (`blocked.c:400-453`).
- `signalKeyAsReadyLogic` filtering/dedup/queue (`blocked.c:498-563`) and the push-side
  call sites (`db.c:470`, `t_list.c:516-521`).
- The drain: `handleClientsBlockedOnKeys`/`handleClientsBlockedOnKey` with the
  fresh-list swap, initial-count bound, re-find, and rotate-before-serve
  (`blocked.c:347-398, 621-679`).
- `unblockClientOnKey` → release + `unblockClient` + command re-execution (pop or
  re-block) (`blocked.c:726-779`, 185-219, 455-469, 566-599).
- The timeout arm: radix-tree walk → `unblockClientOnTimeout` (`timeout.c:96-137, 21-33`;
  `blocked.c:805-815, 241-267`).
- The module arm, as one btype + one bit: `unblocked` hand-off
  (`module.c:9123-9137, 8595-8599, 8644-8646`) and the `blocked.c:807` guard.

**Environment (explicitly out of scope)** — WAIT/WAITAOF, POSTPONE/SHUTDOWN/LAZYFREE,
cluster redirect, XREADGROUP's `unblock_on_nokey` deletion wake, stream PEL watcher,
BLMOVEM EXACTLY's `BLOCKED_LIST_NONEMPTY` (collapsed to a `wake_modules` bit), the
reprocess queue, keyspace notifications/stats, encodings/expiry/defrag, event-loop glue.
Each named in recon §4 and repeated in §8 below.

**Scheduling model.** Redis is single-threaded; the model's concurrency is between the two
scheduling contexts (recon §2): the *post-command drain* (`server.c:5146-5148`) and
*beforeSleep* (`blocked.c:826-854`, order: timeout-walk → serve-drain → module drain). Every
transition below is atomic; every interleaving the claims care about is a choice of which
context runs next. `in_handling_blocked_clients` (`blocked.c:351-354`) justifies modeling
the drain as non-reentrant with deferred signals.

## 1. Params

    param KEYS:    u64 = 2;    // k1, k2 — the two-key BLPOP case (recon C4)
    param POPPERS: u64 = 2;    // A, B — same-key FIFO + two-waiter race (recon C2/C3)
    param PUSHER_ELEMS: u64 = 2;  // element budget; ids e1,e2 give order-sensitive contents
    param MAXLEN:  u64 = 2;    // per-key list capacity; smoke sets 1
    param T_CAP:   u64 = 3;    // monotonic clock cap (timeout.c:120)
    param DEADLINES: u64 = 2;  // per-popper deadline choice: 0 (=never) or d in 1..DEADLINES

    model smoke { MAXLEN = 1; PUSHER_ELEMS = 1; T_CAP = 2;
        constraint now <= T_CAP; constraint forall k: len(list[k]) <= MAXLEN; }

Direction is a per-popper constant in the variant pack (BLPOP=head vs BRPOP=tail,
`t_list.c:1374-1381`); one variant flips B to tail for the C3 LEFT/RIGHT case.

## 2. State

    struct KeyState {
        len: u64,                       // 0..MAXLEN; 0 == key absent (empty lists are deleted,
                                        //   recon §5.4 — listElementsRemoved, t_list.c:1356-1359)
        elems: [u64; MAXLEN],           // FIFO order; elems[0]=head; values = element ids
        waiters: [u64; POPPERS],        // db->blocking_keys FIFO (server.h:1279;
                                        //   blocked.c:429 tail-insert, 639 head-serve)
        nwait: u64,
        ready: bool,                    // db->ready_keys dedup entry (blocked.c:535-545)
        wake_modules: bool              // readyList.wake_modules (server.h:1420-1425)
    }
    struct Popper {
        phase: u64,      // READY | BLOCKED | SERVED | TIMEDOUT
        waitset: u64,    // bitmask of KEYS, valid when BLOCKED (bstate.keys, server.h:1385)
        deadline: u64,   // 0 = no timeout (timeout.c:97); else absolute deadline
        in_to: bool,     // CLIENT_IN_TO_TABLE (timeout.c:104, 131)
        served_key: u64, served_elem: u64,   // reply witnesses for C2/C3
        block_seq: u64                       // FIFO witness: increasing block order
    }

- `shared keys: [KeyState; KEYS]` — the db keyspace + per-key waiter registry + ready dedup.
- `shared poppers: [Popper; POPPERS]`.
- `shared ready_q: [u64; KEYS]`, `shared nready: u64` — `server.ready_keys` FIFO of key ids
  (`server.h:2689`); append at signal (`blocked.c:552`), drain order = FIFO
  (`blocked.c:364-389`). Dedup invariant: a key id appears at most once (enforced by
  `keys[k].ready`).
- `shared now: u64 = 0` — monotonic clock (`timeout.c:120`).
- `shared seq_ctr: u64 = 0` — issues increasing `block_seq` values (FIFO witness).
- `shared mod_blocked: bool`, `shared mod_unblocked: bool` — the module arm: one client
  blocked on keys, one hand-off bit (`module.c:9127`).
- ghost witnesses: `wake_count: [u64; POPPERS]` (C2 exactly-once), `serve_order: [u64; POPPERS]`
  (C3 FIFO), `replies: [u64; POPPERS]` (one reply per unblock).

## 3. Procs and transitions

Single scheduler proc with `choose` over enabled transitions = the event loop. Every
transition is one atomic region (matching command/drain atomicity, recon §2.1-2.2).

| # | Guard | Effect | Source |
|---|-------|--------|--------|
| P1 | pusher budget left, len(k)<MAXLEN, len(k)==0 | create list: len:=1, elems[0]:=e; if any popper blocked with k in waitset: keys[k].ready:=true, ready_q push k, wake_modules:=true | `t_list.c:490-500` (dbAddByLink) → `db.c:470` → `blocked.c:511-552` |
| P2 | pusher budget left, 0<len(k)<MAXLEN | grow: elems[len]:=e, len++; signal only if a LIST_NONEMPTY waiter exists — *modeled away*, so P2 signals nothing unless a popper is blocked on k (which plain BLPOP never is on an existing key, recon §4.9); kept for content buildup | `t_list.c:516-521`, `blocked.c:505-517` |
| B1 | popper phase==READY | scan k1..k2 in order: first k with len>0 → pop (head or tail per popper dir), SERVED, witnesses set; else BLOCKED: waitset:={all keys}, deadline chosen ∈ {0}∪{1..DEADLINES} + now, in_to := deadline>0, block_seq := seq_ctr++, append to every waited key's waiters tail | `t_list.c:1310-1327` (scan), 1345-1359 (pop), 1371 + `blocked.c:400-453` (block), `blocked.c:81-86` + `timeout.c:96-105` (timeout table) |
| D1 | nready>0 | drain step: pop ready_q head k; keys[k].ready:=false (delete-before-serve); if nwait(k)>0: rotate waiters head→tail, take pre-rotation head w | `blocked.c:364-389` (swap/drain, 379), `blocked.c:626-646` |
| D2 | D1 chose w; keys[k].len>0 and w blocked on k (shape re-validation) | serve: unlink w from *this* key's waiters, then from *all* waited keys (all-keys release); phase:=READY then immediately re-run B1's scan (command re-execution): pop → SERVED (wake_count[w]++, serve_order append, replies[w]++), or no key servable → re-BLOCK: appended at every waited key's tail, keeping original deadline (REEXECUTING arm) | `blocked.c:649-657` (shape), 665 → 726-779: release (730, 566-599), all-keys (737→190, 455-469), reprocess (744-772), re-block deadline preservation (405-408) |
| D3 | D1 chose w; shape fails (len(k)==0 or w no longer on k) | no-op for w (stays blocked, already rotated); continue drain | `blocked.c:649-663` fall-through, 646 rotation, 631 count bound |
| T1 | some popper BLOCKED with in_to and deadline < now (walk order = deadline order; stale entries skipped) | timeout: replies[w]++ (null), phase:=TIMEDOUT, in_to:=false, unlink from all waited keys' waiters | `timeout.c:118-137, 21-33` → `blocked.c:805-815` (reply 809, flag 810-811, unblock 813) + `blocked.c:252-257` |
| T2 | module arm: mod_blocked and deadline passed, and !mod_unblocked | module timeout: mod_blocked:=false (reply via timeout callback) | `blocked.c:805-815` + `module.c:9325-` (may-timeout) |
| M1 | module thread: mod_blocked and !mod_unblocked | mod_unblocked:=true (mutex+pipe collapsed); mod_blocked:=false (reply path) | `module.c:9123-9137`, 9139-9143 |
| M2 | core unblock of module client (error/timeout path) with !mod_unblocked | mod_unblocked:=true — the no-strand funnel | `module.c:8644-8646` via `blocked.c:193-195` |
| E1 | now < T_CAP | now += 1 | `timeout.c:120` (fresh read per walk) |

Notes for the author:
- D1/D2/D3 are one transition with an internal `choose` over the ready queue head's waiter
  list rotation — the count bound (`blocked.c:631`) is structural in the model: one drain
  step serves at most one waiter, the loop is the scheduler re-firing D1 while nready>0.
- B1 inside D2 (re-execution) must be the *same code* as B1's scan/block — write it once as
  a macro/function. If the engine lacks functions, inline both and cross-check.
- The drain-swap (`blocked.c:369-371`) is implicit: D-steps interleave freely with P-steps,
  and a signal raised during D2's re-execution (impossible here — BLPOP never pushes) would
  just append to ready_q. BLMOVE's push-side is modeled away (recon §4.9).
- T1's "stale entries skipped" models the lazy radix cleanup (`timeout.c:72-76`): an entry
  fires only if the client is still BLOCKED with that exact deadline (`timeout.c:23-27`).
- M1 and T2 racing on the same client is the only true cross-thread interleave (recon §5.6);
  the guard `!mod_unblocked` in T2 is `blocked.c:807`.

## 4. Invariant ladder (declaration order = proof consumption order)

1. **L1 `waiter_membership`** (invariant): popper p is in keys[k].waiters ⟺ p.phase==BLOCKED
   ∧ k ∈ p.waitset. (Registration `blocked.c:415-430`; all-keys release `blocked.c:455-469`;
   unlink `blocked.c:580`.)
2. **L2 `waiter_fifo_shape`** (invariant): keys[k].waiters is a sequence of distinct poppers
   with strictly increasing block_seq ⟹ order by block_seq. (Tail insert `blocked.c:429`;
   rotation preserves relative order `blocked.c:646` + re-block re-append `blocked.c:429`.)
3. **L3 `ready_dedup`** (invariant): keys[k].ready ⟺ k ∈ ready_q; k appears ≤ once.
   (`blocked.c:535-545` dedup, 379 delete-before-serve.)
4. **L4 `timeout_table_consistent`** (invariant): p.in_to ⟺ (p.phase==BLOCKED ∧ p.deadline>0
   ∧ p not yet served/timed-out). (`timeout.c:96-115`, add at `blocked.c:86`, remove at
   `blocked.c:215`.)
5. **C1 `wake_only_on_shape`** (transition, by L1): a popper enters SERVED only via a D2 step
   whose guard saw len(k)>0 for a waited k, or via B1's direct scan with the same condition.
   (`blocked.c:649-665`, `t_list.c:1314-1327`.) *Recon C1.*
6. **C2 `consume_exactly_once`** (invariant, by L1, L3): wake_count[p] ≤ 1 ∧ replies[p] ≤ 1;
   SERVED ⟹ p in no waiters list. (`blocked.c:566-599, 209-215, 379`, `timeout.c:131`.)
   *Recon C2.*
7. **C3 `fifo_serve_order`** (invariant, by L2, L3): for same-key same-direction poppers
   p,q with block_seq[p] < block_seq[q], if both are served from that key then
   serve_order position of p < that of q. Permitted violation only via the mismatch rotation
   — unreachable in this model since all waiters are BLOCKED_LIST (the variant
   `mismatched_waiter` exercises the documented exception, `blocked.c:329-345, 653-661`).
   *Recon C3.*
8. **C4 `no_lost_wakeup`** (invariant, by L1, L3): if some key k has len(k)>0 and some popper
   is BLOCKED with k ∈ waitset, then keys[k].ready ∨ (a D-step is mid-drain on k) ∨ the
   popper's own re-execution is in flight — stated model-side as: no stable state with
   (len(k)>0 ∧ waiter blocked on k ∧ !ready(k) ∧ no pending serve). (Signal `blocked.c:535-552`;
   waiter presence `blocked.c:415-430`; serve `blocked.c:621-679`; the scan-before-block dual
   `t_list.c:1314-1327` covers the zero-waiter signal drop `blocked.c:529-531`.) *Recon C4.*
9. **C5 `timeout_exit`** (invariant under fair E1/T1 scheduling, by L4): no reachable state
   with p.phase==BLOCKED ∧ p.deadline>0 ∧ now > p.deadline after the scheduler has had its
   T1 turn — encoded as: E1 may not fire while a T1 is enabled (scheduler constraint), then
   invariant p.deadline==0 ∨ now ≤ p.deadline ∨ p.phase≠BLOCKED. (`timeout.c:118-137`,
   `blocked.c:805-815, 221-239`.) *Recon C5.*
10. **C6 `module_no_strand`** (invariant): mod_blocked ⟹ ¬mod_unblocked ∨ (T2/M2 already
    queued) — stated as: mod_unblocked ⟹ ¬mod_blocked, and once mod_unblocked, no T2 reply
    fires (exactly-once across the thread boundary). (`blocked.c:807`, `module.c:8644-8646,
    8595-8599, 9123-9137`.) *Recon C6.*

## 5. Variants (bug packs) with expected verdicts

- **`no_rotate`** — D1 serves the head without rotating (`blocked.c:646` deleted): when D2's
  re-execution re-blocks, the client is re-appended at the tail *behind* waiters that were
  blocked later — expect `violates C3` (FIFO inversion). If it also passes C2, the witness
  ghosts are miswired.
- **`signal_lost`** — P1 skips the ready queue when the waiter count is nonzero but forgets
  the dedup re-check, i.e. drops the signal if keys[k].ready was already true *and* the
  drain entry was consumed: expect `violates C4`.
- **`serve_no_revalidate`** — D2 without the len(k)>0 guard (`blocked.c:649` removed):
  expect `violates C1` (served from an empty key) — this is the script-internal
  LPUSH-then-LPOP window (recon §5.4).
- **`double_unblock`** — D2 releases only the served key, not all waited keys
  (`blocked.c:455-469` skipped): expect `violates C2` (stale membership → second serve).
- **`timeout_reset_on_reblock`** — D2's re-block arm resets deadline to now+DEADLINE instead
  of preserving (`blocked.c:405-408` inverted): expect `violates C5` in the DEADLINES=2
  model (or trivially passes — then drop the variant and note it).
- **`mismatched_waiter`** — one waiter tagged BLOCKED_ZSET on a list key
  (`blocked.c:653-661`): expect **pass** of C3-as-stated (the documented exception absorbs
  the rotation) and `violates` of a strict C3 — keep this variant as the evidence that the
  nondeterminism set is exactly the documented one.

    expect [no_rotate] => violates C3;
    expect [signal_lost] => violates C4;
    expect [serve_no_revalidate] => violates C1;
    expect [double_unblock] => violates C2;
    expect [mismatched_waiter] => violates C3_strict;   // documents the allowed exception

## 6. Model blocks and sizing

### 6.1 Smoke (exhaust, seconds)

    model smoke { MAXLEN = 1; PUSHER_ELEMS = 1; T_CAP = 2; DEADLINES = 1;
        constraint now <= T_CAP; constraint forall k: len(keys[k]) <= MAXLEN; }

Estimate: keys 2×(len 0..1 × 2 elem-slots)≈8, waiters 5²=25, phases 6²=36, ready 6,
clock 3, deadlines 2², module 4 ⇒ ≈ 8×25×36×6×3×4×4 ≈ 2.1×10⁵ raw, reachable ≈ 10³–10⁴.

### 6.2 Brief model (exhaust tier — primary)

    model full { MAXLEN = 2; PUSHER_ELEMS = 2; T_CAP = 3; DEADLINES = 2;
        constraint now <= T_CAP; constraint forall k: len(keys[k]) <= MAXLEN; }

Raw product (recon §7): keys 49 × waiters 25 × phases 36 × pusher 3 × ready 6 × clock 4 ×
deadlines 9 × module 4 ≈ 1.1×10⁸; reachable estimate **6×10⁴–1.5×10⁵** (brief's ~80k) —
membership, deadline, and ready coupling make most of the product unreachable.
Run under `bash port/run-model.sh blocked -- --max-states 300000` (brief command).
**Verdict rule:** if reachable states exceed the 300k cap or run > 30 min, do NOT weaken
claims; drop to `DEADLINES=1` (timeout arm still covered) and record the split in
port/findings.md.

### 6.3 Grown variant (prove tier, deferred)

KEYS=3 or POPPERS=3 or MAXLEN=3 pushes the raw product past 2²³ — **prove tier only**
(`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove
danger/redis_blocked.dg`, brief command). The ladder L1→L4→C1..C6 is declaration-ordered so
induction consumes the lemmas; do not attempt exhaust at this sizing.

## 7. Engine commands (run in this order)

1. `danger fast danger/redis_blocked.dg` — syntax turns.
2. `bash port/run-model.sh blocked -- --model smoke -- --max-states 300000` — smoke exhaust;
   all L*+C* claims must pass.
3. `bash port/run-model.sh blocked -- --max-states 300000` — brief-model exhaust (primary
   verdict).
4. Variant pack: `bash port/run-model.sh blocked -- --variant no_rotate --max-states 300000`
   etc. — each variant must produce its §5 expected verdict.
5. `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove
   danger/redis_blocked.dg` — induction over the full param set (second tier; brief command).
6. `danger audit danger/redis_blocked.dg` — gap report for the repair chain.
Memory hygiene per AGENTS.md: DANGER_STATE_MEMORY_MB=8192 idle / ≤2048 loaded,
DANGER_CHECK_THREADS=4.

## 8. Omitted, with names (repeat in the .dg header — recon §4)

1. WAIT/WAITAOF (blocked.c:681-699) — replication-offset surface, not key-shaped.
2. POSTPONE/POSTPONE_TRIM/SHUTDOWN/LAZYFREE (blocked.c:199-207, 702-720, 291-325).
3. Cluster redirect (cluster.c:1580-, timeout.c:55-59) — single-node model.
4. unblock_on_nokey / XREADGROUP deletion wake (blocked.c:433-441, 521-525, 589-597;
   db.c:677, 942, 2722).
5. Stream PEL claim-timeout watcher (t_stream.c:3595-3596, 6508-6541) — just another signal
   source.
6. BLOCKED_LIST_NONEMPTY / BLMOVEM EXACTLY (t_list.c:1721-1735; blocked.c:505-517) —
   collapsed to the wake_modules bit; plain BLPOP waiters never need it (recon §4.9).
7. BLMOVE push-side re-signal mid-drain (blocked.c:341-345, 369-371) — drain-swap is modeled;
   the BLMOVE command itself is not.
8. Module internals beyond the unblocked-bit contract (module.c:8655-8760, 9220-9330).
9. CLIENT_DENY_BLOCKING (t_list.c:1364-1367) — removes the block transition.
10. Reprocess queue (blocked.c:116-182) — unblock reply is terminal in the model.
11. Stats/slowlog/keyspace-notification side effects (blocked.c:94-113).
12. Encodings, expires, defrag, memory tracking; LOOKUP_NOEFFECTS already isolates them
    (blocked.c:649).
13. Event-loop/read-write glue — no model-able interleaved state (AGENTS.md).

accept module_bit_only: "module clients appear only as btype + unblocked bit per the brief;
  moduleTryServeClientBlockedOnKey and reply callbacks are environment."
accept no_blmovem_exactly: "BLOCKED_LIST_NONEMPTY collapsed to wake_modules; plain-list
  waiters at this pin are only ever woken by key creation (db.c:470)."

DESIGN-COMPLETE
