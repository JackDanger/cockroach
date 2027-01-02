# kvrehash Design — danger/redis_kvrehash.dg

**Target:** redis `src/dict.c` + `src/kvstore.c` @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`
**Recon:** docs/recon/kvrehash.md (claims C1–C12, interleaving points IP-1…IP-9)
**Idiom base:** `~/danger/examples/postgres_lmgr.dg` — flat shared arrays, one transition per
source-level critical section, claims in declaration order (lemma ladder); scan cursor kept as
persistent proc state like the cursors in `postgres_group.dg`.

## Scope

Modeled: one kvstore of N sub-dicts; per dict the two-table incremental rehash state machine
(`ht[0]`, `ht[1]`, `rehashidx`, `pauserehash`, `ht_used[2]`); add/delete/find with mid-op
rehash steps and resize starts; the SCAN reverse-binary cursor with the two-table expansion
arm; a generic Pauser (safe iterator / held link); serverCron's FIFO rehash service and
resize round-robin; the rehashing-list membership callbacks.

Named omissions: exactly the recon §6 list (bucket internals/chaining, siphash, most
dictType callbacks, `dict_can_resize` bands, `force_full_rehash`, wall-clock budgets,
defrag/prefetch, expires/blessed kvstores + ebuckets, cluster routing/`kvstoreMoveDict`,
child-process gating, cursor bit-packing, sampling/stats, event-loop glue).

## Params

    param KEYS:   u64 = 4;    // key universe; hash(k) fixed: k & 1 = bucket in size-2 table,
                              //   k & 3 = bucket in size-4 table. Keys {0,2} share bucket 0
                              //   small and split in big; {1,3} likewise — the scan-expansion
                              //   shape (dict.c:2126-2130).
    param ND:     u64 = 2;    // sub-dicts in the kvstore (kvstore.c:33)
    param EXP0:   u64 = 1;    // small table = 2 buckets (dict.h:157)
    param EXP1:   u64 = 2;    // big table   = 4 buckets
    param BUDGET: u64 = 1;    // buckets migrated per cron rehash round
                              //   (models dictRehashMicroseconds, dict.c:891-906)
    param MAXOPS: u64 = 6;    // op budget per writer proc (bounds the exhaust)
    model smoke { KEYS = 3; ND = 2; EXP0 = 1; EXP1 = 2; BUDGET = 1; MAXOPS = 4; }
    model full  { KEYS = 4; ND = 2; EXP0 = 1; EXP1 = 2; BUDGET = 1; MAXOPS = 6; }
    // prove tier (if full exceeds 300k states): KEYS = 6; ND = 3.

Fixed in the model (named constants): shrink band = expand band = "always allowed"
(`dict_can_resize` ENABLE arm, recon §6.5); expand trigger `used[0] >= slots(EXP0)`
(dict.c:2296-2305), shrink trigger `used[0]*8 <= slots(EXP0)` with floor EXP0
(dict.c:2323-2340); empty-visit cap folded into BUDGET (dict.c:843).

## Shared state

Per dict `d ∈ [0,ND)`:

    h0:     [u64; ND*2]   // ht[0] bucket -> key-set bitmask (2 buckets; 0 when absent)
    h1:     [u64; ND*4]   // ht[1] bucket -> key-set bitmask (4 buckets; valid iff rehashing)
    used0:  [u64; ND]     // ht_used[0]  (dict.h:164)
    used1:  [u64; ND]     // ht_used[1]
    ridx:   [i64; ND]     // rehashidx, -1 = not rehashing (dict.h:170)
    paused: [u64; ND]     // pauserehash counter (dict.h:174)
    live:   [u64; ND]     // key-set bitmask of live keys (ghost = union of tables; checked)

kvstore-level (kvstore.c:28-44):

    rq:      [i64; ND]    // rehashing FIFO as a permutation of dict ids, head at rq[0]
    rqlen:   u64
    rcursor: u64          // resize_cursor (kvstore.c:36)
    ovh:     u64          // overhead_hashtable_rehashing (kvstore.c:43) — for C12

Scanner proc persistent state (one scanner):

    scur:    u64          // dict cursor value (dict.c:2157)
    sdidx:   i64          // sub-dict being scanned (-1 = idle; models the packed cursor,
                          //   recon §6.13)
    seen:    u64          // bitmask of keys returned so far (ghost, for C7)
    slive0:  u64          // bitmask of keys live at scan start (ghost, for C7)
    sactive: bool

## Procs

| Proc | Role | Source |
|------|------|--------|
| `writer[w]` × 2 | add/delete/find against dict `w % ND` | dict.c:977-1108,1214-1240 |
| `scanner` × 1 | one SCAN cursor driven call-by-call to completion; callback may delete the just-returned key (active-expire shape, kvstore.c:360, db.c:1763+) | dict.c:2201-2263, kvstore.c:327-372 |
| `pauser` × 1 | acquires/releases `pauserehash` (safe iterator dict.c:1699/1611; two-phase link dict.c:1429/1446) | dict.h:247-248 |
| `cron` × 1 | rounds of { resize round-robin; FIFO rehash service } | server.c:1352-1410, kvstore.c:656-697 |

## Transitions (each cites the redis path:line)

Per-dict helpers (inlined in transitions, single atomic step each):

- **T-step** `_dictRehashStepIfNeeded(d, idx)` (dict.c:2352-2364): if rehashing and not
  paused: if bucket `idx ≥ ridx` of h0 non-empty → migrate it (`_dictBucketRehash`,
  dict.c:918-941); else migrate the next non-empty bucket at/after `ridx`, advancing `ridx`
  past empties (`dictRehash(n=1)`, dict.c:865-875). *Migrate bucket i* =
  for each key in `h0[d][i]`: set bit in `h1[d][hash1(key)]`, clear in h0, `used0--`,
  `used1++` (dict.c:771-812, counters 799-800); then **T-complete**.
- **T-complete** `dictCheckRehashingCompleted` (dict.c:815-831): if `used0 == 0` and
  rehashing: remove d from `rq` (kvstore.c:162-176), `ovh -= size(EXP0)` (kvstore.c:170-175),
  `h0 := h1`, `used0 := used1`, clear h1/used1, `ridx := -1` (dict.c:821-828).
- **T-start** `_dictResize` (dict.c:670-735), only when not rehashing (assert dict.c:674):
  allocate h1 (zero), `ridx := 0` (dict.c:707), push d at `rq` tail + record node
  (kvstore.c:147-152), `ovh += size(EXP0)` (kvstore.c:154-159). Empty fast path
  (`used0==0 && paused==0`, dict.c:716-727) swaps immediately instead (with T-complete's
  list/ovh bookkeeping, dict.c:717).

Op transitions (one Danger transition each; the mid-op rehash step is the interleaving
point IP-1/IP-2 and is *inside* the transition, matching the single-threaded source):

- **Add(k)** (dictAddRaw, dict.c:977-1006): T-step(hash0(k)); expand-if-needed → T-start
  (dict.c:988 → 2279-2307); if k ∈ live → no-op (dup check, dict.c:991-996); else insert
  into h1 if `ridx != -1` else h0 (dict.c:556, 1028), `usedX++` (dict.c:1031), `live |= k`.
- **Del(k)** (dictGenericDelete, dict.c:1078-1108): T-step; if k ∉ live → no-op
  (dict.c:1092-1093); else clear k from its table, `usedX--` (dict.c:1097-1102),
  `live &= ~k`; shrink-if-needed → T-start (dict.c:1103 → 2316-2343). Compaction is
  modeled away; the pause gate on it (dict.c:517) is therefore vacuous — named omission §6.2.
- **Find(k)** (dict.c:1214-1240): T-step (dict.c:1228); compute result via the model of
  `findBucketForKey`: table 0 with `idx < ridx` skip (dict.c:600), then table 1
  (dict.c:595-614); assert-equivalent ghost: result ⇔ k ∈ live (this is claim C5).
- **ScanStep** (dictScanDefrag, dict.c:2201-2263, cursor state held between activations):
  guard `sdidx != -1`. If dict empty → `scur := 0`, end dict (dict.c:2211).
  `paused++` (dict.c:2213); if not rehashing: emit keys of `h0[scur & mask0]`,
  rev-increment (dict.c:2215-2227, rev dict.c:2056-2065); else emit keys of the smaller
  table at `scur & maskSmall` and of every expansion in the larger table, loop
  `while (scur & (m0 ^ m1))` (dict.c:2229-2258); callback arm: nondeterministically delete
  one just-emitted key (dict.c:2179-2187 walk semantics; kvstore.c:360); `paused--`
  (dict.c:2259). `seen |= emitted`. If `scur == 0`: C7 evaluation point, then advance
  `sdidx` to the next non-empty dict (kvstore.c:363-366) or go idle.
- **ScanStart**: pick non-empty dict, `sdidx := d`, `scur := 0`, `slive0 := live[d]`,
  `seen := 0`, `sactive := true` (kvstoreScan entry, kvstore.c:327-356; db.c:2049).
- **Pause** / **Resume** (pauser): `paused++` / `paused--` with `paused > 0` guard
  (dict.h:247-248; iterator dict.c:1699/1611; link dict.c:1429/1446).
- **CronResize** (kvstoreTryResizeDicts, kvstore.c:656-670; server.c:1387): for the dict at
  `rcursor`: shrink-if-needed else expand-if-needed (kvstore.c:663-666) → maybe T-start;
  `rcursor := (rcursor + 1) % ND` (kvstore.c:667). (CRON_DICTS_PER_DB=16 ≥ ND, so one
  transition visits all ND dicts in cursor order.)
- **CronRehash** (kvstoreIncrementallyRehash, kvstore.c:678-697; server.c:1394-1408):
  guard `rqlen > 0`; take head `rq[0]` (kvstore.c:691); migrate up to BUDGET non-empty
  buckets at/after `ridx` (dictRehashMicroseconds → dictRehash, dict.c:891-906, 865-876);
  T-complete may fire (dict.c:877 → 815-831).

Fairness: `cron` is weakly fair (every round eventually runs) — required by C10/C11;
writer ops are not fair (a dict that keeps receiving ops must still finish via cron —
the C10 shape). Pause cycles are bounded by a per-pauser budget so exhaust terminates.

## Invariant ladder (lowest lemma first; prove in declaration order)

    L1  ridx[d] ∈ {-1} ∪ [0, size(EXP0))                          (C3; assert dict.c:868;
        and rehashing ⇒ both tables allocated                     dict.c:707, 865-872)
    L2  rehashing ⇒ ∀ i < ridx[d]: h0[d][i] == 0                  (C2; lookup skip dict.c:600;
                                                                   maintained dict.c:868-875)
    L3  ∀ k: ¬(k ∈ h0[d] ∧ k ∈ h1[d])                             (C1; single move dict.c:771-812;
                                                                   insert side dict.c:556)
    L4  used0[d] + used1[d] == |live[d]| ∧ usedX counts match     (C4; dict.c:799-800, 1031,
        the per-table bit-counts                                   1102, 823-826)
    L5  ∀ k: find-result(k) ⇔ k ∈ live[d]                         (C5; findBucketForKey
        (ghost check inside Find transition)                       dict.c:590-616, skip :600)
    L6  insert while ridx != -1 lands in h1 only                  (C6; dict.c:556, 1028)
        — transition postcondition, stated as invariant on a ghost "last insert table"
    L7  scan completes (scur==0 at dict end) ⇒                    (C7; contract dict.c:2066-2155;
        ∀ k ∈ slive0 ∩ live[d]: k ∈ seen                           two-table arm dict.c:2229-2258;
                                                                   pause dict.c:2213/2259)
    L8  (d ∈ rq ⇔ ridx[d] != -1) ∧ rq has no duplicates           (C9; kvstore.c:147-176)
    L9  weakly-fair cron ⇒ ◇(rqlen == 0) from any state with      (C10; FIFO kvstore.c:691;
        bounded new resizes                                        budget ≥ 1 dict.c:891-906)
    L10 within any ND consecutive CronResize rounds, every dict   (C11; cursor kvstore.c:667)
        is visited once
    L11 ovh == Σ_{d ∈ rq} size(old table of d)                    (C12; kvstore.c:154-159,
                                                                   170-175)

Dependency order: L1→L2→L3→L4 are per-dict structural; L5 needs L1–L3; L7 needs L2–L5;
L8 needs T-start/T-complete bookkeeping only; L9 needs L1, L8; L10, L11 standalone.

## Variants with expected verdicts

| Variant | Change | Expected | Violates |
|---------|--------|----------|----------|
| `base` | faithful model | OK (all L1–L11) | — |
| `torn-move` | migrate copies key to h1 but leaves it in h0 (drop the clear in T-step) | **VIOLATED** | L3, L4 |
| `skip-bucket` | T-step advances `ridx` without migrating the bucket | **VIOLATED** | L2, then L5/L7 |
| `find-ht0-only` | Find consults only table 0 (drop the table-1 loop, dict.c:595-614) | **VIOLATED** | L5 |
| `insert-ht0` | inserts always land in h0 (drop dict.c:556) | **VIOLATED** | L6; then L3 once the bucket migrates |
| `scan-no-expansion` | rehashing arm scans only the smaller table (drop dict.c:2245-2257) | **VIOLATED** | L7 |
| `cron-lifo` | cron serves `rq[rqlen-1]` instead of head (kvstore.c:691) | **VIOLATED** | L9 (starvation under a refill stream) |
| `no-pause-scan` | ScanStep doesn't pause (drop dict.c:2213/2259) | **VIOLATED** | L7 (migration under the walk) |

(Brief-mandated negative variant = `torn-move`/`skip-bucket`.)

## Sizing estimate

Per recon §7. State product per claim set (reachable, after ladder pruning):

| Tier | Params | Est. states | Verdict tier |
|------|--------|-------------|--------------|
| L1–L6 | smoke (KEYS=3, ND=2… run per-dict ND=1 first) | 20–60k | exhaust, `--max-states 300000` |
| L1–L8 | full (KEYS=4, ND=2, +scanner) | 100–250k | exhaust; prove if >300k |
| L9–L11 | full + cron fairness | 150–300k | exhaust; ND=3 or KEYS=6 → **prove** (`DANGER_PROVE_WORK=1000000000`) |

Growth rule (AGENTS.md): params grow only along this projection — KEYS 3→4→6, then ND 2→3 —
never mid-iteration. Every counterexample read yields a model fix or a named engine hand-off
in findings.md, never a silent claim weakening.

DESIGN-COMPLETE
