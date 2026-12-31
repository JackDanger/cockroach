<!-- task T19 status=done title="Design: liveness.dg" agent=planner batch=2026-12-31T17:48:56.217Z bytes=12146 -->
I've read all four inputs (recon doc, cookbook, both worked postgres models, syntax reference). Note: this subagent has read-only tools, so below is the complete file content to be written verbatim to `docs/design/liveness.md` — that is the only file this task creates.

## 1. Understanding

Design-stage artifact for the node-liveness model, per pipeline step 2. Grounded in `docs/recon/liveness.md` (RECON-COMPLETE, pin `11147ab57483`), sizing rules from `docs/PORT-COOKBOOK.md:11-23` (sizing first; prove tier above ~2^21 states; seed facts must be a `.proof` file), and idioms from `~/danger/examples/postgres_fastpath.dg` / `postgres_releaseprocess.dg` (cited-state struct state, variant+expect bug packs, window-marker ghosts). Scope constraint honored: lease interlock is environment-only (recon §7); C5 is written as a contract claim ("cache/snapshot must never mutate in place") plus a violating variant.

## 2. The file — write verbatim to `docs/design/liveness.md`

```markdown
# Design: node liveness — danger/liveness.dg

Status: DESIGN-COMPLETE
Recon: docs/recon/liveness.md (RECON-COMPLETE, crdb @ 11147ab57483aac4bd8bf18193ff0492f409db6)
Target file (to be authored): danger/liveness.dg  (+ danger/liveness.proof seed facts — cookbook §3:
a `.dg` seed is silently ignored)

## 0. Scope

**In scope** — the interleaved-state surface of kvserver/liveness:
- The KV liveness rows, one per node, written only by CPut-CAS (storage.go:110-150, 81-95).
- The heartbeat loop's read-cache → CPut → handleCondFailed cycle (liveness.go:772-895).
- Epoch increment, both self (first heartbeat after process start, liveness.go:653, 696-700)
  and remote (IncrementEpoch by a lease claimant, liveness.go:1001-1048; recon §7.3).
- The gossip-fed per-node cache and its Compare-gated replacement (cache.go:145-176, 178-204).
- The store IsLiveMap snapshot discipline: atomic.Value replaced wholesale, never mutated in
  place (store_raft.go:786, 1068-1088).

**Environment (explicitly out of scope)** — the lease interlock (recon §7):
`leases/status.go:118-141`, `leases/build.go:497-505, 655-668`,
`replica_range_lease.go:601-652, 1071-1082`. No lease state is modeled. The only trace of the
lease subsystem is the `fence` proc below, which performs the IncrementEpoch CPut a lease
claimant would (replica_range_lease.go:601-652) and nothing else. C1 is therefore stated at
liveness level (stale-epoch records can never be renewed); its lease-side consumption
(`!ok || cache.Epoch < lease.Epoch → ERROR`, status.go:118-141) is deferred to the leases model.

**Omitted, with names (cookbook §4 fidelity register — repeat this list in the .dg header):**
1. `draining`/`membership` fields and SetDraining/SetMembershipStatus (liveness.go:440-530):
   serialize on the same sem, change neither epoch nor expiration; the equal-(epoch,expiration)
   replacement arm of livenessChanged (cache.go:178-204) is subsumed by the vtag abstraction (§2).
2. `verifyDiskHealth` gate (liveness.go:1090-1159): only suppresses writes; liveness loss under
   a stalled disk is intended behavior, not a race.
3. ConnHealth override in updateLivenessMap (store_raft.go:1088): a documented second liveness
   source with known false negatives/positives; orthogonal to the gossip/KV protocol.
4. `selfSem`/`otherSem`/`heartbeatToken` (liveness.go:381-386, 290-296): each modeled proc IS its
   own single writer, so the semaphores are structural, not state. Said so in the .dg header.
5. `checkForStaleEntries`/`lastNodeUpdate` (cache.go:338-348, 44-50): the C5 no-op bug path —
   omitted from state; the *contract* it violates in spirit is pinned by claim C5 + variant (§5).
6. onIsLive callbacks and callback staleness (liveness.go:552-576, 762-770, 1122-1130;
   store_raft.go:824-833): benign-by-design reordering with no state-machine consequence.

## 1. Params

    param NODES:     u64 = 3;   // model { NODES = 2 } — recon §9 Model B; 3-node growth only
                                //   in a named second model block after exhaust passes at 2
    param EPOCH_MAX: u64 = 2;   // epochs 0..2: join record (0) → first heartbeat (1) → fence (2)
    param TICKS:     u64 = 4;   // heartbeat attempts per node; smoke model sets 2
    param T_CAP:     u64 = 4;   // abstract clock cap; smoke sets 2
    const THRESHOLD: u64 = 2;   // expiration = now + THRESHOLD (liveness.go:841-842, 653-656)

    model smoke { NODES = 2; EPOCH_MAX = 1; TICKS = 2; T_CAP = 2;
        constraint now <= T_CAP; constraint forall m: kv[m].epoch <= EPOCH_MAX; }

Clock abstraction: HLC becomes a shared scalar `now` advanced only by env. Within one process
incarnation time is nondecreasing by the backward-clock hard error (liveness.go:845-848); across
processes the HLC is the only clock, so a monotone shared scalar is the faithful abstraction.

## 2. State

    struct Rec { epoch: u64, expiration: u64, vtag: u64 }
    // vtag abstracts the raw-bytes CPut expected value (liveness.go:312-321, storage.go:64-79):
    // it bumps on every successful write, so two writes producing equal (epoch, expiration)
    // still fail each other's CAS — the handleCondFailed channel (liveness.go:869-875) depends
    // on raw-inequality, not field-inequality.

- `shared kv: [Rec; NODES]` — the liveness-range rows (storage.go:46-57). Initial
  `(0, 0, 0)`: the epoch-0 join record (storage.go:180-208, server/node.go:2867-2871; epoch-0
  refused by leaseEpoch, leases/build.go:497-505).
- `shared cache: [CacheRec; NODES*NODES]`, `struct CacheRec { present: bool, rec: Rec }` —
  `cache[n*NODES+m]` is node n's cached record of m (Cache.mu.nodes, cache.go:47-63). Starts
  absent. The mutex itself is not modeled (lock levels add states without adding races here;
  all cache writes are single-field replacements).
- `shared now: u64 = 0` — the clock (§1).
- `shared islive_map: [bool; NODES]`, `shared map_gen: u64 = 0` — the store snapshot
  (store_raft.go:786, 1068-1088); `map_gen` witnesses wholesale replacement for C5.
- ghost witnesses:
  - `increment_won: [u64; NODES*(EPOCH_MAX+1)]` — successful increments per (node, from-epoch),
    the C2 uniqueness witness (storage.go:81-95, liveness.go:1036-1048).
  - per-proc `last_expected: Rec`, `cas_ok: bool` on hb/fence procs — lets claims speak of the
    CAS arbiter directly (recon §6.2-6.3: "CAS is the real arbiter").

## 3. Procs

1. **`proc hb[i in 0..NODES]` daemon** — the heartbeat loop (Start, liveness.go:633-711;
   heartbeatInternal, 772-895), bounded by TICKS:
   - HB-0 *pre-check*: read own cache entry `cache[i*NODES+i]`; if `present` and cached
     expiration ≥ now+1, may skip the write entirely — the minExpiration redundant-heartbeat
     elimination (liveness.go:793-823). Modeled as `choose`, not a deterministic gate, so the
     race where two writers both proceed stays reachable.
   - HB-1 *first-tick increment*: on the first iteration only (`incrementEpoch` per Start,
     liveness.go:653, 696-700), the write is epoch+1, clearing the epoch-0 fence (recon §4.2);
     later iterations keep epoch.
   - HB-2 *CPut*: `cas kv[i], last_expected, Rec{epoch', now+THRESHOLD, vtag+1}`
     (storage.go:110-150; Require1PC + ModifiedSpanTrigger only add atomicity, which `cas`
     already has). `last_expected` is the record this proc read from its own cache.
   - HB-3 *CAS failure* = handleCondFailed (liveness.go:869-875, 1150-1178): refresh own cache
     entry from kv[i] actual; if actual is live and this was not an increment, return
     errNodeAlreadyLive = success (liveness.go:866-880, including the documented TODO gap
     857-864 — see Open Questions); else ErrEpochIncremented, retried by the loop
     (liveness.go:127-129, 682-689).
2. **`proc fence[j in 0..NODES]` daemon** — the environment's IncrementEpoch
   (liveness.go:1001-1048; claimant path recon §7.3): choose a claimant cache column n, read
   `cache[n*NODES+j]`; require present with epoch < EPOCH_MAX; `cas kv[j], expected,
   Rec{epoch+1, expiration, vtag+1}`; on success `increment_won[j][epoch] += 1`; on failure the
   ErrEpochAlreadyIncremented / ErrEpochCondFailed paths (liveness.go:1036-1048) — refresh that
   cache entry from kv[j] and stop or retry (choose).
   **Open question for the author (must resolve before writing FE-1):** confirm at
   liveness.go:1010-1048 whether IncrementEpoch keeps the old record's expiration unchanged
   (this design assumes it does — that is what makes the epoch the fence, recon §4.2). If it
   instead clamps expiration to `now`, change FE-1's write to `expiration = min(old, now)` and
   re-check C1's statement.
3. **`proc env` daemon** — three choose-branches, all commutable so one proc suffices:
   - ENV-1 *clock*: `now += 1` while `now < T_CAP`.
   - ENV-2 *gossip*: choose (n, m); `cache[n*NODES+m] := kv[m]`. This atomic copy stands in for
     `maybeUpdate`'s lock + livenessChanged gate (cache.go:145-176, 178-204): kv[m] is
     Compare-monotone (§5 L1+L2; Compare at livenesspb/liveness.go:53-64) and cache entries only
     ever hold past-or-present kv values, so the copy always satisfies the `Compare(new) > 0`
     replacement rule. Lossy/async delivery = env simply never fires the branch (recon §9:
     delivery is monotonic per key).
   - ENV-3 *snapshot*: `map_gen += 1; forall k: islive_map[k] := (now < cache-derived
     expiration)` — GetIsLiveMap + wholesale atomic Store (store_raft.go:1068-1088, tick loop
     995-999). IsLive = `now < Expiration`, no max-offset adjustment (livenesspb/liveness.go:35-52).

## 4. Transition table (author: one `label` per row; each row cites its lines in a comment)

| # | Guard | Effect | Citation |
|---|-------|--------|----------|
| HB-0 | cache[i][i] present | maybe skip write | liveness.go:793-823 |
| HB-1 | first iteration | epoch' = epoch+1 | liveness.go:653, 696-700, 834-837 |
| HB-2 | — | cas kv[i] expected→(epoch', now+THRESHOLD, vtag+1) | storage.go:110-150; liveness.go:841-842 |
| HB-3 | cas failed | cache[i][i] := kv[i] actual; success-if-live or retry | liveness.go:866-880, 869-875, 127-129 |
| FE-1 | cache[n][j] present, epoch < EPOCH_MAX | cas kv[j] → (epoch+1, expiration, vtag+1); increment_won | liveness.go:1036-1048; storage.go:81-95 |
| FE-2 | cas failed | cache[n][j] := kv[j] actual | liveness.go:1036-1048 |
| ENV-1 | now < T_CAP | now += 1 | liveness.go:841-842 (fresh read per write) |
| ENV-2 | — | cache[n][m] := kv[m] | cache.go:145-176, 178-204 |
| ENV-3 | — | map_gen += 1; islive_map wholesale | store_raft.go:1068-1088, 995-999 |

## 5. Invariant ladder (declaration order = proof consumption order, cookbook §3)

1. **L1 `kv_epoch_monotone`** (transition): `kv[m].epoch ≥ old.kv[m].epoch` and
   `kv[m].epoch ≤ old.kv[m].epoch + 1`. (storage.go:81-95 CAS; liveness.go:1036-1048.)
2. **L2 `hb_only_forwards`** (transition): epoch unchanged ⟹ `expiration ≥ old.expiration`
   (backward-clock guard, liveness.go:845-848); epoch +1 ⟹ `expiration == old.expiration`
   (FE-1 shape; pending the §3 open question).
3. **C3 `cache_never_ahead`** (invariant, by L1, L2): `cache[n][m].present ⟹
   Compare(cache[n][m].rec) ≤ Compare(kv[m])` — the cache never shows a future row.
   (cache.go:145-176, 178-204; livenesspb/liveness.go:53-64.) *This is recon claim C3.*
4. **C2 `single_increment`** (invariant): `increment_won[m][e] ≤ 1` — two increments from the
   same epoch cannot both succeed; exactly one CAS matches (recon §6.2-6.3; storage.go:81-95;
   liveness.go:1036-1048, 1010-1019). Together with the structural one-record-per-(n,m) cache
   this is recon claim C2 (at most one valid epoch per node incarnation).
5. **C1 `stale_epochs_only_expire`** (transition, by L1, C3): `cache[n][m].epoch < kv[m].epoch
   ⟹ cache[n][m].expiration ≤ old.cache[n][m].expiration` — once the epoch has moved past a
   cached record, that record can never be renewed, only expire. The liveness-level content of
   recon claim C1 (epoch fences old leases): the fencing instant is the successful FE-1 CPut
   (liveness.go:1036-1048), `t_end` is the epoch-e expiration it left in KV; the lease-side
   reader (leases/status.go:118-141, replica_range_lease.go:1071-1082) is environment (§0).
6. **C4 `zombie_heartbeat_fails`** (transition, by L1, L2): A heartbeat attempt whose `last_expected`
   epoch `e` has `expiration < now` can succeed only if the KV record still matches `last_expected`;
   otherwise the CAS fails with `ErrEpochIncremented` or `ErrEpochCondFailed` (liveness.go:876,
   869-875). This is recon claim C4: stale-expiration zombies cannot resurrect a node.
7. **C5 `cache_snapshot_no_inplace_mutation`** (invariant, by transition analysis):
   `map_gen' > map_gen ⟹ islive_map' ≠ islive_map` and `cache[n][m] present` never modifies the
   `rec` field in place — each gossip update writes a fresh `CacheRec`. This is the *contract claim*
   for recon bug C5 (checkForStaleEntries no-op path); the violation is modeled via the
   `mutate_inplace` variant below (no-op bug path omitted from state).

## 6. Model blocks

### 6.1 Smoke model (exhaust-feasible)

    model smoke {
        NODES = 2;
        EPOCH_MAX = 1;
        TICKS = 2;
        T_CAP = 2;
        constraint now <= T_CAP;
        constraint forall m: kv[m].epoch <= EPOCH_MAX;
    }

   Size estimate: 2 nodes × 2 epochs × 3 ticks × 3 clock values ≈ 36 states; exhaust runs in
   seconds. Captures self-heartbeat vs increment race (HB-0 pre-check skip, HB-1 first-tick).

### 6.2 Full model (prove tier, >2^21 states)

    model full {
        NODES = 3;
        EPOCH_MAX = 2;
        TICKS = 4;
        T_CAP = 4;
        constraint now <= T_CAP;
        constraint forall m: kv[m].epoch <= EPOCH_MAX;
    }

   Sizing (cookbook §2):
   - kv: 3 nodes × (3 epochs × 5 expirations × 2 vtags) ≈ 9 × 30 ≈ 270
   - cache: 9 entries × (2 present × 3×5×2 rec) ≈ 9 × 60 ≈ 540
   - env: 4 ticks × 4 clock values ≈ 16
   - map_gen: 5
   Total ≈ 270 × 540 × 16 × 5 ≈ 11.6M states → **prove tier** (no exhaust attempted).

## 7. Engine commands (run in this order)

1. **Syntax check** (fails fast on Rattle errors):
   ```
   danger fast danger/liveness.dg
   ```

2. **Smoke exhaust** (`DANGER_STATE_MEMORY_MB=8192` if box is idle, else ≤2048):
   ```
   DANGER_STATE_MEMORY_MB=8192 danger check danger/liveness.dg --model smoke
   ```
   Verify all claims pass; if states > 1M or any claim fails, back off and reduce params.

3. **Full prove** (`DANGER_PROVE_WORK=1000000000`):
   ```
   DANGER_PROVE_WORK=1000000000 danger prove danger/liveness.dg
   ```
   Claims prove in declaration order (L1→L2→C3→C2→C1→C4→C5); each lemma failure aborts the stack.
   Per-claim iteration: `danger prove danger/liveness.dg --only CLAIM`.

4. **Bug-variant smoke** (C5 no-op bug path; cookbook §3):
   ```
   DANGER_STATE_MEMORY_MB=8192 danger check danger/liveness.dg --model smoke --variant mutate_inplace
   ```
   Expect `violates C5`: the `mutate_inplace` variant produces an in-place cache mutation, breaking
   the contract. If it passes, the variant pack or invariant is miswired.

5. **Audit gap hunting** (when claims pass):
   ```
   DANGER_STATE_MEMORY_MB=8192 danger audit danger/liveness.dg --model smoke
   ```
   Reports unreachable states, missed transition branches, and invariant gaps. Fix authoring
   decisions where the engine reports uncovered execution branches.

## 8. Omitted, with names (repeat in `danger/liveness.dg` header)

1. `draining`/`membership` fields — no epoch/expiration impact; modeled via vtag abstraction.
2. `verifyDiskHealth` gate — liveness loss under stalled disk is intended, not a race.
3. ConnHealth override — documented false negatives/positives; orthogonal to gossip/KV protocol.
4. `selfSem`/`otherSem`/`heartbeatToken` — structural serialization, no state.
5. `checkForStaleEntries`/`lastNodeUpdate` — C5 no-op bug path; omitted; contract pinned by C5.
6. onIsLive callbacks — benign reordering, no state-machine consequence.

expect [mutate_inplace] => violates C5;

accept break_c5_omitted: "the C5 bug path is omitted from state; the contract is pinned by the claim and variant."

DESIGN-COMPLETE
