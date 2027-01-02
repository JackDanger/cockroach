# kvrehash Recon — dict incremental rehash + kvstore scan/resize scheduling

**Target:** redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (checkout `/home/termag/termag/projects/redis/redis`)
**Sources:** `src/dict.c` (4185 lines), `src/dict.h` (370), `src/kvstore.c` (1185), `src/kvstore.h` (163), `src/server.c` (cron driver), `src/db.c` (SCAN path)
**Brief:** `port/briefs/kvrehash.txt` · **Design:** `docs/design/kvrehash.md` · **Model target:** `danger/redis_kvrehash.dg`
**Scope:** the incremental-rehash state machine of one dict (two tables + `rehashidx`), the kvstore multi-dict rehash/resize scheduling, and the SCAN reverse-binary cursor guarantee. SKIP: expiry values/ebuckets, defrag, prefetch, iterators-as-API, cluster slot routing, all I/O and command dispatch.

---

## 0. Why this subsystem is model-able under a single-threaded event loop

Redis's main thread is an event loop; there is no thread-level lock in `dict.c`/`kvstore.c`.
The *model-able concurrency* here is **interleaved incremental state**: a dict spends a long
window mid-rehash with two live tables (`ht[0]`, `ht[1]`, `rehashidx`), and every logical
"process" (client writes, client reads, a SCAN cursor held between calls, serverCron's
time-boxed rehashing, the resize round-robin) advances that shared state at well-defined
interleaving points (each public op runs a rehash step mid-operation, `dict.c:985,1090,1228`;
each cron round moves a bounded number of buckets, `server.c:1394-1408`). Danger procs map
1:1 onto those logical actors. The only exclusion mechanism is `pauserehash`
(`dict.h:174`), a counter that freezes entry movement — it is exactly a mutex-shaped claim
over migration steps, and SCAN depends on it.

---

## 1. Sources file map

| File | Purpose | Concurrency surface |
|------|---------|---------------------|
| `src/dict.h` | `struct dict` (`dict.h:160-178`), `dictBucket` layout (`dict.c:215-242`), pause/resize macros (`dict.h:246-255`) | two-table state, `rehashidx`, `pauserehash` |
| `src/dict.c` | add/find/delete with mid-op rehash steps; `dictRehash`/`_dictBucketRehash` migration; `dictScan` cursor; resize triggers | every interleaving point (§4) |
| `src/kvstore.c` | array of sub-dicts; rehashing FIFO list; `resize_cursor` round-robin; cursor packing for cross-dict SCAN | scheduling fairness, list membership |
| `src/server.c` | `databasesCron` (`server.c:1352-1410`): resize loop then time-boxed rehash loop | the "scheduler proc" |
| `src/db.c` | `scanGenericCommand` (`db.c:1916`), `kvstoreScan` call (`db.c:2049`), plain `dictScan` for hash/set/zset objects (`db.c:2051`) | SCAN client proc |

Out of scope sources: `src/ebuckets.c` (expire DS — the *expires kvstore* uses the identical
dict/kvstore machinery, `server.h:1276`; modeling `keys` covers it), `src/expire.c`
(active expire only *deletes via* scan callbacks — covered by the scan-with-delete variant).

---

## 2. Structures

### 2.1 `dict` (`dict.h:160-178`)

```
dict {
    dictBucket *ht_table[2];        // old & new table (dict.h:163)
    unsigned long ht_used[2];       // entries per table (dict.h:164)
    unsigned long child_buckets[2]; // overflow buckets per table (dict.h:167)
    long rehashidx;                 // -1 = not rehashing (dict.h:170)
    unsigned pauserehash;           // >0: migration AND chain compaction frozen (dict.h:174)
    signed char ht_size_exp[2];     // table size = 1<<exp buckets (dict.h:176)
    int16_t pauseAutoResize;        // >0: no auto resize (dict.h:177)
}
```

- `dictIsRehashing(d) ⇔ rehashidx != -1` (`dict.h:243`).
- Table sizes are powers of two of *buckets*; each bucket is one 64-byte cache line holding
  `DICT_BUCKET_SLOTS` (=7 on 64-bit) entries with per-slot presence bits and 1-byte hash tags
  (`dict.c:215-242`); overflow chains via a child-bucket pointer in the last slot.
- **`tableIsEmpty`** counts *child buckets too* (`dict.c:405-408`) — deletes while paused
  leave empty chained buckets behind, and the `dict.h:162-165` comment states this is
  load-bearing: a paused table with `ht_used==0` but leftover child buckets must not be freed.

### 2.2 Rehash invariants the code relies on

- Buckets `[0, rehashidx)` of `ht[0]` are **already migrated** (lookup skips them,
  `dict.c:600`: `if (table == 0 && (long)idx < d->rehashidx) continue;`).
- Note: this checkout also migrates **out of order** — `_dictRehashStepIfNeeded` rehashes
  the *visited* bucket `idx ≥ rehashidx` directly when non-empty (`dict.c:2356-2360` via
  `_dictBucketRehash`, `dict.c:918-941`). So buckets ahead of `rehashidx` may also be empty;
  the `< rehashidx ⇒ empty` direction is the invariant.
- Inserts always go to `ht[1]` while rehashing (`findBucketForInsert`, `dict.c:556`:
  `int table = dictIsRehashing(d) ? 1 : 0;`).
- Migration moves **all entries of one bucket chain** old→new, decrementing `ht_used[0]` /
  incrementing `ht_used[1]` per entry (`rehashEntriesInBucketAtIndex`, `dict.c:771-812`;
  counter updates at `dict.c:799-800`).
- Completion (`dictCheckRehashingCompleted`, `dict.c:815-831`): when `tableIsEmpty(d,0)`,
  fire `rehashingCompleted` **before** freeing `ht[0]`, then copy `ht[1]`→`ht[0]`,
  `_dictReset(d,1)`, `rehashidx = -1` (`dict.c:821-828`).

### 2.3 `kvstore` (`kvstore.c:28-44`)

```
_kvstore {
    dict **dicts;                 // num_dicts = 1<<num_dicts_bits sub-dicts
    list *rehashing;              // FIFO of dicts currently rehashing (kvstore.c:35)
    int resize_cursor;            // cron resize round-robin cursor (kvstore.c:36)
    unsigned long long key_count; // total keys (kvstore.c:39)
    fenwickTree *dict_sizes;      // per-dict cumulative sizes (kvstore.c:41)
    size_t overhead_hashtable_rehashing; // sum of old-table sizes being rehashed (kvstore.c:43)
}
```

- List membership is driven **by dict callbacks**: `kvstoreDictRehashingStarted`
  (`kvstore.c:147-160`) does `listAddNodeTail` (tail = FIFO order) and is invoked from
  `_dictResize` right after `rehashidx = 0` (`dict.c:707-709`);
  `kvstoreDictRehashingCompleted` (`kvstore.c:162-176`) does `listDelNode` and is invoked
  from `dictCheckRehashingCompleted` (`dict.c:818`), from the `_dictResize` empty-table
  fast path (`dict.c:717`), and from `kvstoreMoveDict` (`kvstore.c:566-567`).
  ⇒ intended invariant: `d ∈ rehashing ⇔ dictIsRehashing(d)`.
- `kvstoreDictMetaBase.rehashing_node` (`kvstore.h:69-71`) is the back-pointer that makes
  removal O(1).

---

## 3. Operation catalog (acquire/release/conflict paths)

### 3.1 Write path — `dictAddRaw` (`dict.c:977-1006`)

1. `_dictRehashStepIfNeeded(d, hash & mask0)` (`dict.c:985`) — **interleaving point IP-1**:
   migrates the visited bucket if it is ≥ rehashidx and non-empty, else one bucket at
   `rehashidx` (`dict.c:2352-2364`).
2. `_dictExpandIfNeeded` (`dict.c:988` → `dict.c:2309-2314` → `dictExpandIfNeeded`
   `dict.c:2279-2307`): if `used[0] ≥ slots` (or 4× under `DICT_RESIZE_AVOID`), starts a
   rehash via `_dictResize` (`dict.c:670-735`: allocates `ht[1]`, sets `rehashidx = 0`
   at `dict.c:707`, fires `rehashingStarted` at `dict.c:709`). Empty-table fast path swaps
   immediately (`dict.c:716-727`). — **IP-2**: an add can flip the dict into two-table mode.
3. `findBucketForKey` (`dict.c:991` → `dict.c:590-616`): scans table 0 (skipping
   `idx < rehashidx`, `dict.c:600`) then table 1, walking chains. — duplicate check.
4. `dictInsertKey` (`dict.c:1008-1036`): inserts into `ht[1]` if rehashing else `ht[0]`
   (table pick at `dict.c:1028` → `findBucketForInsert` `dict.c:555-571`);
   `ht_used[htidx]++` at `dict.c:1031`.

### 3.2 Delete path — `dictGenericDelete` (`dict.c:1078-1108`)

1. Rehash step (`dict.c:1090`) — **IP-1** again.
2. `findBucketForKey` both tables (`dict.c:1092`).
3. Clear presence bit (`dict.c:1097`); `compactAfterDelete` (`dict.c:1098` → `dict.c:516-524`)
   **returns early if `pauserehash != 0`** (`dict.c:517`) — holes are left while paused. — **IP-3**.
4. `ht_used[table]--` (`dict.c:1102`), then `_dictShrinkIfNeeded` (`dict.c:1103` →
   `dict.c:2344-2350` → `dictShrinkIfNeeded` `dict.c:2316-2343`): below 1/8 fill (1/32 under
   AVOID), starts a shrink rehash — **IP-2'**: a *delete* can start a rehash.

### 3.3 Read path — `dictFind`/`dictFindLinkInternal` (`dict.c:1214-1240`)

Rehash step (`dict.c:1228`) then the same two-table search with the `rehashidx` skip
(`dict.c:600`). `dictFindByHashAndPtr` repeats the pattern (`dict.c:1253-1274`, skip at
`dict.c:1260`). Two-phase unlink (`dictTwoPhaseUnlinkFind` `dict.c:1405-1431`) rehash-steps
(`dict.c:1416`), then **pauses rehashing** (`dict.c:1429`) until `dictTwoPhaseUnlinkFree`
resumes it (`dict.c:1446`) — **IP-4**: a held link freezes all entry movement across an
arbitrary caller computation; movement of the *found* entry is also pre-arranged by the
parent-swap at `dict.c:1418-1426`.

### 3.4 Migration engine — `dictRehash` (`dict.c:842-878`)

- Gates: global `dict_can_resize == DICT_RESIZE_FORBID` (`dict.c:849`), not rehashing
  (`dict.c:849`), `pauserehash` (`dict.c:850`), and the `DICT_RESIZE_AVOID` fill-ratio
  bands (`dict.c:856-863`, expand threshold ratio 4 at `dict.c:204`, shrink band 1/32).
- Loop (`dict.c:865-876`): skip empty buckets advancing `rehashidx` with an
  `empty_visits = n*10` budget (`dict.c:843,868-872`); migrate one bucket chain
  (`dict.c:874`); `rehashidx++` (`dict.c:875`).
- `_dictBucketRehash` (`dict.c:918-941`) = same gates + migrate arbitrary `idx` + completion
  check. `dictRehashMicroseconds` (`dict.c:891-906`) = time-boxed batches of 100 buckets.

### 3.5 SCAN — `dictScan`/`dictScanDefrag` (`dict.c:2157-2163`, `dict.c:2201-2263`)

- Empty dict ⇒ cursor 0 (`dict.c:2211`).
- **Pauses rehashing for the whole call** (`dict.c:2213`), resumes at `dict.c:2259`.
- Not rehashing: scan bucket `v & m0` of `ht[0]` (`dict.c:2215-2219`), then
  reverse-binary increment (`v |= ~m0; v = rev(v); v++; v = rev(v);` `dict.c:2221-2227`,
  `rev` at `dict.c:2056-2065`).
- Rehashing: scan bucket `v & m0` of the **smaller** table, then all expansions of `v`
  into the larger table (`do { … } while (v & (m0 ^ m1));`, `dict.c:2229-2258`).
- Bucket walk (`dictScanDefragBucket`, `dict.c:2165-2191`): callbacks may delete (presence
  bits cleared, no movement — guaranteed by the pause) or insert (holes may be refilled);
  after the chain, `compactBucketChain` runs only if this scan holds the *only* pause
  (`dict.c:2190`: `d->pauserehash == 1`). — **IP-5**: scan callbacks mutate the dict
  mid-iteration under the pause.
- Contract (header comment `dict.c:2066-2155`): every element present for the whole
  iteration is returned **at least once**; duplicates are allowed; iteration completes when
  the returned cursor is 0.
- Cross-dict SCAN: `kvstoreScan` (`kvstore.c:327-372`) packs the dict index in the low
  `num_dicts_bits` of the cursor (`kvstore.c:65-80`), scans one dict per call, and on
  cursor 0 advances to the next non-empty dict (`kvstore.c:363-366`);
  `freeDictIfNeeded` runs after each call (`kvstore.c:361`). `dbScan` (`db.c:3306-3308`)
  and `scanGenericCommand` (`db.c:2049`) are the entry points.

### 3.6 Cron scheduling — `databasesCron` (`server.c:1352-1410`)

- Resize round: `kvstoreTryResizeDicts` × 3 kvstores (`server.c:1387-1389`), which visits
  `CRON_DICTS_PER_DB` (=16, `server.h:142`) sub-dicts starting at `resize_cursor`, calling
  shrink-if-needed else expand-if-needed, and advances
  `resize_cursor = (didx+1) % num_dicts` (`kvstore.c:656-670`, cursor at `kvstore.c:667`).
- Rehash round (only `if (server.activerehashing)`, `server.c:1394`):
  `kvstoreIncrementallyRehash` with a shared 1 ms budget
  (`INCREMENTAL_REHASHING_THRESHOLD_US`, `server.h:165`; `server.c:1398-1405`), which
  **always serves the head of the FIFO first**
  (`while ((node = listFirst(kvs->rehashing)))`, `kvstore.c:691`) and time-boxes it with
  `dictRehashMicroseconds` (`kvstore.c:692`); a dict removes itself from the list on
  completion (callback chain §2.3). Whole loop gated on `!hasActiveChildProcess()`
  (`server.c:1375`).

---

## 4. Interleaving points (every place model-able state crosses)

| ID | Point | Cite | Why it matters |
|----|-------|------|----------------|
| IP-1 | Rehash step *inside* add/delete/find, before the lookup | `dict.c:985,1090,1228,1416` → `dict.c:2352-2364` | any op can move the very bucket it is about to search (out-of-order `_dictBucketRehash` arm, `dict.c:2356-2360`) |
| IP-2 | Resize start inside add (expand) and delete (shrink) | `dict.c:988,1103` → `dict.c:2279-2307,2316-2343` → `_dictResize` `dict.c:670-735` | an op flips the dict into two-table mode between its own step and the insert; insert must land in `ht[1]` (`dict.c:556`) |
| IP-3 | Compaction suppressed while paused; holes persist | `dict.c:517`, `dict.h:162-165`, `tableIsEmpty` `dict.c:405-408` | paused deletes leave empty child buckets; completion/free must not fire early |
| IP-4 | Held-link pause across caller computation | `dict.c:1429` ↔ `dict.c:1446` | a pause from a *different* actor composes with scan's pause (the `pauserehash == 1` checks at `dict.c:2190,1752` test exactly-one-pauser) |
| IP-5 | SCAN callback deletes/inserts under the pause | `dict.c:2213-2259`, walk `dict.c:2165-2191`; active-expire delete acknowledged at `kvstore.c:360` | scan guarantee must hold against mutation of the chain being scanned |
| IP-6 | Rehash completion swaps tables and fires `rehashingCompleted` | `dict.c:815-831` (callback before free, `dict.c:818`) | kvstore list membership flips here; ordering (callback→free→copy) is the fragile seam |
| IP-7 | Cron FIFO head-of-list service with shared time budget | `kvstore.c:691-696`, `server.c:1398-1405` | head dict consumes the budget until done ⇒ progress order is FIFO; starvation question for tail dicts |
| IP-8 | Resize round-robin cursor | `kvstore.c:667`, `server.c:1387-1389` | per-sub-dict resize fairness across cron rounds |
| IP-9 | Two-table SCAN arm (smaller + expansions) | `dict.c:2229-2258` | the only place the scan "sees" both tables; dropping it breaks the guarantee |

---

## 5. Candidate claims (all with cites)

Tier A — per-dict rehash integrity (exhaust):

- **C1 (disjointness):** while rehashing, no key is present in both tables. Migration moves
  each entry exactly once (`dict.c:771-812`); insert targets only one table (`dict.c:556`).
- **C2 (migrated-prefix):** every bucket `idx < rehashidx` of `ht[0]` holds no entries
  (relied on by the lookup skip, `dict.c:600,1260`; maintained by `dict.c:868-875`).
- **C3 (rehashidx bounds):** `-1 ≤ rehashidx < size(ht[0])` whenever rehashing
  (assert at `dict.c:868`).
- **C4 (counter exactness):** `ht_used[0] + ht_used[1] == #live keys`, and each
  `ht_used[t]` equals the number of entries actually in table `t`
  (updates: `dict.c:799-800` migrate, `dict.c:1031` insert, `dict.c:1102,1439` delete,
  swap at `dict.c:823-826`).
- **C5 (lookup completeness):** for every key k, k is findable by the two-table search
  (`dict.c:590-616`, skip `dict.c:600`) iff k is present in either table. (Find never
  misses a live entry and never finds a deleted one.)
- **C6 (insert-side discipline):** an insert performed while `rehashidx != -1` lands in
  `ht[1]` only (`dict.c:556,1028`).

Tier B — SCAN contract (exhaust):

- **C7 (scan at-least-once):** a scan started at cursor 0 and driven to completion
  (returned cursor 0) returns every key that was live for the whole scan at least once,
  under arbitrary interleaved adds/deletes/rehash steps/resizes
  (contract `dict.c:2066-2155`; machinery `dict.c:2201-2263`, two-table arm
  `dict.c:2229-2258`, pause `dict.c:2213/2259`).
- **C8 (cursor well-formedness):** intermediate cursors stay within the current mask
  progression; cursor 0 is returned only when the walk is complete
  (`dict.c:2221-2227`, `dict.c:2249-2257`; empty dict ⇒ 0, `dict.c:2211`).

Tier C — kvstore scheduling (exhaust small, prove if grown):

- **C9 (list membership):** `d ∈ kvs->rehashing ⇔ dictIsRehashing(d)`
  (add `kvstore.c:150-152` from `dict.c:709`; remove `kvstore.c:166-168` from
  `dict.c:818` / `dict.c:717` / `kvstore.c:566-567`).
- **C10 (no rehash starvation):** under repeated cron rounds with budget ≥ 1 bucket per
  round and no new resizes, every dict on the rehashing list completes within a bounded
  number of rounds (FIFO head service `kvstore.c:691`; self-removal on completion
  `kvstore.c:162-176`). Property form: every pending dict gets a step within K cron rounds.
- **C11 (resize round-robin):** within any `ceil(num_dicts / CRON_DICTS_PER_DB)` cron
  resize rounds, every sub-dict is visited once (`kvstore.c:656-670`, cursor
  `kvstore.c:667`); i.e., `kvstoreTryResizeDicts` visits the dict that fill-ratio most
  needs it within one full rotation — no sub-dict is skipped forever.
- **C12 (overhead counter):** `overhead_hashtable_rehashing` equals the sum of old-table
  bucket counts of dicts on the list (`+= from` at `kvstore.c:154-159`, `-= from` at
  `kvstore.c:170-175`; exposed by `kvstoreOverheadHashtableRehashing` `kvstore.c:703-705`).

Brief-mandated negative variant (expect-violated): torn migration — an entry copied to
`ht[1]` without clearing `ht[0]` (violates C1/C4), or `rehashidx` advanced past a
non-migrated bucket (violates C2/C7).

---

## 6. What is modeled away (each omission named)

1. **Bucket internals**: 64-byte cache-line layout, presence bitmap, 1-byte hash tags,
   `DICT_BUCKET_SLOTS=7`, pointer tagging (`dict.h:15-45`, `dict.c:215-242`). Model buckets
   as key-sets; collisions are forced by the choice of fixed key hashes.
2. **Child-bucket chains and compaction mechanics** (`dict.c:421-553`): chain walking is
   collapsed into the bucket set. *Kept*: the pauserehash gate itself and the
   `tableIsEmpty` child-bucket subtlety is dropped — named here; consequence: C4 is claimed
   on entry counts only, not on child-bucket counts.
3. **Hash function** (siphash, `dict.c:291-303`): keys carry fixed hashes chosen to place
   collisions/splits where the claims need them (e.g., two keys sharing a bucket in the
   small table but splitting in the big one — the scan-expansion case, `dict.c:2126-2130`).
4. **dictType callbacks** other than rehashingStarted/Completed/bucketChanged: keyDup,
   destructors, `resizeAllowed`, `no_value`/`keys_are_odd`, `keyFromStoredKey`
   (`dict.h:94-155`). Values are unit tokens.
5. **`dict_can_resize` global and AVOID/FORBID bands** (`dict.c:203-204,849,856-863`):
   model resize always enabled (the ENABLE arm). Named: the AVOID shrink band
   (`dict.c:858-862`) is a performance heuristic, not a safety path.
6. **`force_full_rehash`** (`dict.c:730-733`): synchronous full migration; uninteresting
   interleaving-wise (no two-table window survives it).
7. **Time-based budgets** (`dictRehashMicroseconds` `dict.c:891-906`, 1 ms cron budget
   `server.h:165`): modeled as a fixed bucket budget B per cron round; `empty_visits=n*10`
   (`dict.c:843`) collapsed into the same budget.
8. **Safe/unsafe iterators as an API** (`dict.c:1582-1777`): their only state effect is the
   pause held between `dictNext` first call (`dict.c:1699`) and reset (`dict.c:1611`) —
   folded into a generic "Pauser" proc (acquire/release of `pauserehash`). Fingerprint
   misuse detection (`dict.c:1614`) dropped.
9. **Defrag** (`dictScanDefrag` realloc arms, `dict.c:1959-2033`; `kvstoreDictLUTDefrag`
   `kvstore.c:809-835`) and the **prefetch state machine** (`dict.h:319-343`) — memory-layout
   only, no logical state.
10. **kvstore expires / blessed_keys** (`server.h:1276-1277`), **ebuckets**, `expire.c`:
    identical machinery or value-side only; the `keys` kvstore stands in.
11. **Cluster slot routing** (`resizeShouldSkip` `server.c:1340-1348`, ASM trim
    `server.c:1370`), `kvstoreMoveDict` (`kvstore.c:552-581`), slot→dict-index mapping:
    partition scheme fixed at N sub-dicts; dicts never move between kvstores.
12. **`hasActiveChildProcess()` gate** (`server.c:1375`), `server.activerehashing`
    (`server.c:1394`), multi-DB rotation (`resize_db`/`rehash_db` `server.c:1378-1408`):
    cron always runs, one DB.
13. **Cursor packing width** (48 bits + `num_dicts_bits ≤ 16`, `kvstore.c:65-80,198-200`):
    modeled as an abstract (didx, dict-cursor) pair.
14. **Random-key sampling, stats, mem usage** (`dict.c:1779-2055`, `kvstore.c:290-325`),
    `key_count`/Fenwick bookkeeping (`kvstore.c:83-99`) except where C12 needs the
    rehash-overhead counter.
15. **Event loop, command dispatch, networking, replication** — single-threaded glue with
    no interleaved state, per AGENTS.md.

---

## 7. Sizing estimate

Per-dict state (model abstraction: keys ∈ {0..3}, table sizes 2→4 buckets):

| Component | Cardinality |
|-----------|-------------|
| key placement: each of 4 keys ∈ {absent} ∪ {2 buckets ht0} ∪ {4 buckets ht1} | ≤ 7⁴ = 2401 (invariants cut hard; reachable ≈ few hundred) |
| `rehashidx` ∈ {-1,0,1} (+ completed) | 3 |
| `pauserehash` ∈ {0,1,2} (scan × pauser) | 3 |
| ht_used counters | determined by placement |
| scan cursor (≤4 bits) + returned-set per key (2⁴) + done flag | ≤ 16×16×2 = 512 |
| kvstore: list order of ≤2 dicts, resize_cursor ∈ {0,1} | ≤ 4 |

- **Tier A claims (C1–C6), 1 dict, 4 keys, 2→4 buckets, procs {Writer, CronRehash, Pauser}:**
  reachable product ≈ 2401×3×3 × (proc pc's ~6³) ≈ **≤ 5M worst case, expected 50–150k**
  after invariant pruning → **exhaust tier** at `--max-states 300000`.
- **Tier B (C7–C8), adds Scanner proc with cursor+returned-set:** ×512 ⇒ risk of crossing
  300k; run keys=3/buckets 2→4 smoke first (≈ 30–60k), then 4 keys; **exhaust tier**,
  prove tier if 4 keys exceeds budget.
- **Tier C (C9–C12), 2 dicts × 4 keys + cron scheduler:** product of two dict lattices
  (~150k² naive) is cut by the FIFO/cursor structure; expected 100–250k → **exhaust tier**;
  3 dicts or 6 keys → **prove tier** (`DANGER_PROVE_WORK=1000000000`).

Commands (from the brief):
```
bash port/run-model.sh kvrehash -- --max-states 300000
cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_kvrehash.dg
```

RECON-COMPLETE
