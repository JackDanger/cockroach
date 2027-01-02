# kvrehash Valkey Drift — dict.c→hashtable.c rewrite + kvstore scan/resize scheduling

**Target:** valkey @ `cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout `/home/termag/termag/projects/redis/valkey`)
**Recon of record:** `docs/recon/kvrehash.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`, claims C1–C12, interleaving points IP-1..IP-9)
**Model:** `danger/redis_kvrehash.dg`
**Verdict up front:** no recon claim is falsified by valkey. The model is NOT modified (header pin comment only). Valkey renamed `dict.c`→`hashtable.c` and rewrote it (Viktor Söderqvist's bucket design, same cache-line bucket + chaining + incremental two-table rehash architecture), and changed four behaviors the recon describes: (1) the out-of-order visited-bucket rehash arm is GONE, (2) a NEW shrink-abort mid-rehash direction flip exists, (3) cron rehash service is an in-order sweep that skips paused tables instead of strict head-of-list, (4) kvstore SCAN skips *importing* hashtables (cluster slot migration). Details below.

---

## 1. FILE MAP

| Redis pin file (recon cites) | Lines | Valkey file | Lines | Drift |
|---|---|---|---|---|
| `src/dict.c` | 4185 | `src/hashtable.c` (**renamed**) | 2732 | Total rewrite of the implementation; same architecture (two tables, `rehash_idx`, cache-line buckets, chaining, incremental rehash, reverse-binary scan). Function-level map in §2. |
| `src/dict.h` | 370 | `src/hashtable.h` (API/type) 195 + `src/dict.h` (thin compat wrapper over the hashtable API, header comment `dict.h:1-3`) | 195 + ~140 | `struct dict` exposed in redis → opaque `hashtable` in valkey; struct moved into `hashtable.c:312-330`. |
| `src/kvstore.c` | 1185 | `src/kvstore.c` (same name) | 981 | Rewritten around `hashtable`; same rehashing-FIFO + `resize_cursor` scheme; NEW `importing` hashtable set, `bucket_count`, `overhead_hashtable_lut` fields; `fenwickTree dict_sizes` → `hashtable_size_index` BIT (`kvstore.c:74`). |
| `src/kvstore.h` | 163 | `src/kvstore.h` | 99 | Same metadata back-pointer scheme (`kvstoreHashtableMetadata.rehashing_node`, `kvstore.c:84-88`). |
| `src/server.c` (cron driver) | — | `src/server.c` (`databasesCron` at `server.c:1384`) | 8671 | Same shape: `hasActiveChildProcess()` gate `server.c:1411`, resize round `server.c:1427-1429`, rehash round `server.c:1433-1444`. Third kvstore renamed: `keys_with_volatile_items` (redis: `expires`-adjacent set). |
| `src/db.c` (SCAN path) | — | `src/db.c` (`scanGenericCommandWithOptions` `db.c:1291`; `kvstoreScan` call `db.c:1374`; plain `hashtableScan` for hash/set/zset `db.c:1376-1377`; `dbScan` `db.c:2401-2403`) | 3268 | Same entry-point structure; scan options factored into `scanOptions`. |
| `src/server.h` (`CRON_DICTS_PER_DB`, cron constants) | — | `src/server.h` | 4776 | `CRON_DICTS_PER_DB` = 16 at `server.h:158` (redis pin: `server.h:142`). Rehash budget is now derived: `1*1000000/server.hz/100` µs (`server.c:1435`) instead of a named `INCREMENTAL_REHASHING_THRESHOLD_US`. |

New sibling files in valkey (not cited by the recon, for orientation):

- `src/cluster_migrateslots.c` / `.h` — cluster slot migration; drives the NEW kvstore *importing* state (`kvstoreSetIsImporting`, `kvstore.c:963-979`) that `kvstoreScan` skips (`kvstore.c:443`). See delta D9.
- `src/io_threads.c` / `.h` — renamed from redis `iothread.c`. Not on this subsystem's path (recon §0: single-threaded event loop; no locks in dict/kvstore).
- `src/lrulfu.c` / `.h` — eviction (LRU/LFU) factoring. Out of scope (recon §6: eviction only *deletes via* scan callbacks).
- `src/bgiteration.c` / `.h`, `src/entry.c` / `.h` — background iteration and kvstore entry plumbing; no rehash state.
- `src/hashtable_simd.c` absent — SIMD lookup lives inline in `hashtable.c` (`findKeyInBucketSSE2` `hashtable.c:853`, `findKeyInBucketNeon` `hashtable.c:888`); bucket-internals only, modeled away per recon §6.1.

---

## 2. SEMANTIC DELTAS

Function-level map for the recon's key cites (all valkey lines verified against the pin):

| Redis pin | Valkey |
|---|---|
| rehash step inside add/delete/find (`dict.c:985,1090,1228,1416` → `dict.c:2352-2364`) | `rehashStepOnReadIfNeeded` inside `findBucket` (`hashtable.c:920`; every public op funnels through `findBucket`, `hashtable.c:914-949`); write-only step under AVOID `rehashStepOnWriteIfNeeded` (`hashtable.c:741-748`, called from `insert` `hashtable.c:1101`) |
| `_dictRehashStepIfNeeded` out-of-order arm (`dict.c:2356-2360`, `_dictBucketRehash` `dict.c:918-941`) | **REMOVED** — delta D1 |
| add/delete/find bodies (`dict.c:977-1108, 1214-1240`) | `hashtableAddOrFind` `hashtable.c:1656-1670`, `hashtablePop` `hashtable.c:1744-1766`, `hashtableFind`/`hashtableFindRef` `hashtable.c:1622-1647` |
| expand/shrink triggers (`dict.c:2279-2350`) | `hashtableExpandIfNeeded` `hashtable.c:1493-1518`, `hashtableShrinkIfNeeded` `hashtable.c:1520-1540`, `hashtableRightsizeIfNeeded` `hashtable.c:1581-1591` |
| `_dictResize` (`dict.c:670-735`) | `resize` `hashtable.c:752-819` (rehash_idx=0 at `805`, `rehashingStarted` at `806`, empty-table fast path `808-811`) |
| completion (`dict.c:815-831`) | `rehashingCompleted` `hashtable.c:499-513` (callback `500` → free `501-506` → `swapTables` `508` → `resetTable` `509` → `rehash_idx=-1` `510`) — same ordering |
| migration engine (`dict.c:842-878`) | `rehashStep` `hashtable.c:721-729` → `rehashStepExpand` `649-672` / `rehashStepShrink` `688-719`, finalize `rehashStepFinalize` `602-632` |
| migration per entry (`dict.c:771-812`, counters `799-800`) | `rehashEntry` `hashtable.c:564-578` (counters `576-577`) |
| lookup skip (`dict.c:600`) | `hashtable.c:926-928` (same in `hashtableReplaceReallocatedEntry` `1790-1791`, iterator `2386`) |
| insert-side table pick (`dict.c:556`) | `findBucketForInsert` `hashtable.c:1070-1071` |
| SCAN (`dict.c:2201-2263`, `rev` `2056-2065`, contract `2066-2155`) | `hashtableScanDefrag` `hashtable.c:2138-2262` (`hashtableScan` wrapper `2088-2090`), `rev`/`nextCursor` `515-546`, contract comment `2036-2075` |
| two-phase link pause (`dict.c:1429/1446`) | `hashtableTwoPhasePopFindRef` pause `hashtable.c:1853` / `hashtableTwoPhasePopDelete` resume `1883` |
| safe-iterator pause (`dict.c:1699/1611`) | pause on first `hashtableNext` `hashtable.c:2380`, resume in `hashtableCleanupIterator` `2338` |
| `pauserehash` counter (`dict.h:174`, macros `249-250`) | `pause_rehash` field `hashtable.c:318`; `hashtablePauseRehashing`/`ResumeRehashing` `hashtable.c:1423-1434` |
| kvstore rehashing-list callbacks (`kvstore.c:147-176`) | `kvstoreHashtableRehashingStarted` `kvstore.c:234-243` (`listAddNodeTail` `237`), `kvstoreHashtableRehashingCompleted` `kvstore.c:250-263` (`listDelNode` `253-256`) |
| cron FIFO head-of-list (`kvstore.c:691-696`) | **CHANGED** — in-order sweep, `kvstore.c:734-766` — delta D7 |
| resize round-robin (`kvstore.c:656-670`, cursor `667`) | `kvstoreTryResizeHashtables` `kvstore.c:715-725`, cursor advance `723` |
| overhead counter (`kvstore.c:154-159,170-175,703-705`) | `kvstore.c:241-242` (+=), `260-261` (−=), exposed `kvstore.c:773-775` |
| cron rounds (`server.c:1387-1405`) | resize `server.c:1427-1429`, rehash `server.c:1433-1444`, `CRON_DICTS_PER_DB` `server.h:158` |

### Named deltas

**D1 — out-of-order visited-bucket rehash REMOVED.** The redis pin could migrate the
*visited* bucket `idx ≥ rehashidx` directly inside an op (`dict.c:2356-2360`); the recon
(§2.2) noted "buckets ahead of `rehashidx` may also be empty". Valkey has no such arm:
`rehashStepExpand` migrates exactly the bucket at `rehash_idx` (`hashtable.c:649-652`),
`rehashStepShrink` skips up to 10 empties from `rehash_idx` (`hashtable.c:695-701`), and
`rehashStepFinalize` clears the bucket and does `rehash_idx++` (`hashtable.c:618-621`).
⇒ The migrated-prefix invariant now holds in BOTH directions: `idx < rehash_idx ⇒ empty`
AND `idx ≥ rehash_idx ⇒ untouched`. The recon's invariant direction is unchanged, so this
*strengthens* the implementation side; no claim affected. IP-1's "out-of-order arm" rationale
is obsolete — a rehash step can no longer move the very bucket the op is about to search
(unless it IS `rehash_idx`, which the lookup then skips).

**D2 — NEW: shrink abort / mid-rehash direction flip.** `abortShrinkIfNeeded`
(`hashtable.c:1542-1578`), called from `hashtableExpandIfNeeded` (`hashtable.c:1503`) on
every insert during a shrink rehash: if `used[0]+used[1]+1` would exceed 500% hard fill of
the small target table, valkey fires `rehashingCompleted` (`1566`, → kvstore list removal),
**swaps the tables** (`1567`, partially-filled small table becomes ht[0], big old table
becomes ht[1]), resets `rehash_idx = 0` (`1570`), and fires `rehashingStarted` (`1571`, →
re-added at the rehashing-list TAIL). Rehashing continues as an *expand*. Gated on
`hashtable_can_abort_shrink` (`1544-1547`) and `ht->safe_iterators == NULL` (`1550-1553`).
Consequences:
- List membership (C9) is preserved at every interleaving boundary — the remove+re-add is
  atomic inside one step — but the dict's **FIFO position resets to tail** and its rehash
  progress restarts. Under the recon's C10 assumptions (no *new resizes*, budget ≥ 1
  bucket/round) an insert stream can still force repeated aborts of a shrink, so the real
  bound in valkey additionally needs "no shrink-abort stream". The model does not model
  abort-shrink (it barely models shrink at all — header deviation D2: the shrink window is
  unexercised at modeled params). **Named model gap candidate; no claim falsified** (see
  C10 below).
- C1–C6 survive the flip: `swapTables` swaps `tables`/`used`/`bucket_exp`/`child_buckets`
  together (`hashtable.c:489-497`), inserts still target ht[1] while rehashing
  (`hashtable.c:1071`), the lookup skip still applies (`hashtable.c:927`).

**D3 — rehash-step placement/policy.** Redis stepped on every op. Valkey: under
`HASHTABLE_RESIZE_ALLOW` the step runs on *reads* inside `findBucket` (`hashtable.c:731-737,
920`); under `AVOID` reads do NOT step and writes do (`hashtable.c:741-748`, comment
`739-740`); `FORBID` blocks resize (`hashtable.c:775-778`) and cron rehash
(`hashtable.c:1464`). The recon models the ENABLE/ALLOW arm only (§6.5) — consistent.
`dict_can_resize` global → `resize_policy` enum (`hashtable.h:87-91`).

**D4 — fill thresholds.** Expand: soft 100% / hard 500% (`MAX_FILL_PERCENT_SOFT/HARD`,
`hashtable.c:88-89`; check `hashtable.c:1511`); shrink: soft 13% / hard 3%
(`hashtable.c:91-92`; check `hashtable.c:1527`). Redis pin: expand at used ≥ slots, 4×
under AVOID; shrink at 1/8 = 12.5%, 1/32 ≈ 3.1% under AVOID. Same band structure, slightly
different numbers. Model triggers are abstract per header deviation D2 — unaffected.

**D5 — expand-vs-dup-check order REVERSED.** Redis pin: expand check (`dict.c:988`)
*precedes* the duplicate check (`dict.c:991`). Valkey: `hashtableAddOrFind` runs
`findBucket` (dup check, `hashtable.c:1661`) first; `hashtableExpandIfNeeded` runs inside
`insert` (`hashtable.c:1100`) — a duplicate add never starts a resize. Affects only the
model header's D8 commentary (which relies on the redis order); no claim references the
order.

**D6 — SCAN restated and strengthened.** Same at-least-once guarantee ("An entry that is
present in the hash table during an entire full scan will be returned at least once",
`hashtable.c:2047-2050`); pause per call (`hashtablePauseRehashing` `2143`,
`hashtableResumeRehashing` `2260`); same two-table arm over the smaller table + expansions
(`hashtable.c:2183-2256`, small/large pick `2183-2192`); same reverse-binary increment
(`nextCursor` `538-546`; call sites `2157`, `2230`); empty ⇒ 0 (`2139`). NEW:
- exactly-once guarantee when shrinking is blocked for the scan's duration
  (`hashtable.c:2052-2063`);
- callback rules tightened: the callback may delete **only the entry passed to it**, may
  insert/replace freely (`hashtable.c:2065-2073`) — redis allowed arbitrary deletes under
  the pause;
- new API `hashtableScanHasPassedKey` (`hashtable.c:2102-2129`) — reverse-binary position
  query (read-only; used by expire-type callers).
- post-walk chain compaction in scan now runs whenever the callback deleted entries
  (`hashtable.c:2180, 2219, 2253`); the redis "compact only if `pauserehash == 1`" rule
  (`dict.c:2190`) moved to the safe-iterator path (`hashtable.c:2409-2412`). Bucket-chain
  shapes are modeled away (recon §6.2); the pause GATE, which the model keeps, is intact.

**D7 — cron rehash service: head-of-list → in-order sweep.** Redis: `while ((node =
listFirst(kvs->rehashing)))` — the head consumes the shared budget until it completes.
Valkey `kvstoreIncrementallyRehash` (`kvstore.c:734-766`): starts at the head, time-boxes
each table with `hashtableRehashMicroseconds` (`kvstore.c:748`, 128-step batches
`hashtable.c:1471-1474`), then advances to the NEXT list node when the table completes or
is paused (`kvstore.c:744-745, 760-762`), stopping at budget exhaustion (`kvstore.c:755-757`)
or when the global resize policy blocks all rehashing (`kvstore.c:750-754`). A paused head
no longer blocks the tail. This is *strictly more* service than head-of-list per round, so
the FIFO-progress argument of C10 is preserved (head still served first; every unpaused
dict is served each round until the budget is gone). IP-7's description changes
accordingly. The model's `rehash_done`/`rq_age_bounded` claims were verified for the
strict-FIFO scheduler; valkey's sweep only removes blocking cases (paused head), and the
abort-reset edge (D2) is the one genuinely new starvation shape — named there.

**D8 — pause coupling.** `hashtablePauseRehashing` also pauses auto-shrink, and resume
re-checks shrink (`hashtable.c:1423-1434`; `pause_auto_shrink` field `hashtable.c:319`).
Redis: independent `pauserehash`/`pauseAutoResize` counters (`dict.h:174,177`). The model
keeps only the rehash-pause gate — unaffected.

**D9 — kvstore SCAN skips importing hashtables; scan ranges.** `kvstoreScan`
(`kvstore.c:415-475`) skips any hashtable marked *importing* by cluster slot migration
(`kvstore.c:443`; `kvstoreSetIsImporting` `kvstore.c:963-979`; the importing set is itself
a hashtable created at `kvstore.c:305`; driven by `cluster_migrateslots.c`), and supports
`first_idx`/`last_idx` range scans (`kvstore.c:428-439, 455-466`). Cursor packing
unchanged (16-bit didx + 48-bit hashtable cursor, `kvstore.c:49-51, 141-149`);
next-non-empty-dict advance and post-scan free unchanged (`kvstore.c:452-466, 447-448`).
Cross-dict SCAN can now skip a dict whose keys are mid-migration to another node — cluster
slot routing remains out of scope (recon §6.11) but the skip sits on the SCAN path, so it
is named here. Per-dict scan claims (C7/C8) unaffected.

**D10 — safe-iterator list + insert prohibition.** Safe iterators are tracked in a
per-hashtable linked list (`hashtable.c:321, 1241-1254`); insert asserts no safe iterators
(`hashtable.c:1099`; "Inserting new entries during safe iteration is NOT supported",
`hashtable.c:2295-2302`); abort-shrink refused while any safe iterator exists
(`hashtable.c:1550-1553`). Redis allowed inserts during safe iteration. The model's Pauser
proc permits insert-while-paused interleavings — a strict *superset* of valkey's legal
interleavings, so universal claims verified on the model transfer to valkey. No claim
affected.

**D11 — incremental page dismissal.** `dismissRehashedBucketsIfNeeded`
(`hashtable.c:580-599`) MADV_DONTNEEDs migrated bucket pages in 16-page batches during
rehash (called from `rehashStepFinalize` `hashtable.c:623`). Memory-layout only, same class
as redis's dismissal — modeled away per recon §6.9.

**D12 — batch/prefetch find APIs.** `hashtableIncrementalFindInit/Step/GetResult`
(`hashtable.c:1902-2010`) and `hashtableFindBatch` (`2012-2033`): software-pipelined
lookups; each step runs the same read-path rehash step (`hashtable.c:2016`). Synchronous
per caller — no new interleaving surface beyond IP-1's class. `hashtableRehashMicroseconds`
batches 128 buckets between clock reads (`hashtable.c:1471-1474`) vs redis's 100 — folded
into the budget abstraction (recon §6.7).

**D13 — `force_full_rehash` → `instant_rehashing` type flag.** `hashtableType.
instant_rehashing` (`hashtable.h:84-85`): resize loops `rehashStep` to completion
synchronously (`hashtable.c:812-815`); used by kvstore's internal `intHashtableType`
(`kvstore.c:103`, the importing set). Same "no two-table window survives" reasoning as
recon §6.6.

**D14 — `empty_visits` asymmetry.** Redis: `n*10` empty-bucket budget per `dictRehash`
call in both directions (`dict.c:843`). Valkey: expand steps migrate exactly one bucket per
step, empty or not (`rehashStepExpand`); shrink steps skip up to 10 empties
(`rehashStepShrink` `hashtable.c:695-701`). Budget modeling (recon §6.7) unaffected.

### Claim-by-claim verdict

| Claim | Verdict | Valkey cites |
|---|---|---|
| **C1** tables disjoint | **HOLDS** | `rehashEntry` moves each entry exactly once, counters paired (`hashtable.c:564-578`); insert single-table (`hashtable.c:1071`); abort-swap keeps them paired (D2, `hashtable.c:489-497`) |
| **C2** migrated-prefix | **HOLDS, strengthened** | lookup skip `hashtable.c:926-928`; finalize `hashtable.c:602-632`; out-of-order arm removed (D1) so the complement also holds |
| **C3** rehashidx bounds | **HOLDS** | assert `hashtable.c:630-631`; `rehash_idx = -1` completion `hashtable.c:510`; reset to 0 at start `805` and abort `1570` |
| **C4** counter exactness | **HOLDS** | migrate `hashtable.c:576-577`; insert `1109`; pop `1752-1753`; two-phase delete `1878-1879`; swap `489-497` |
| **C5** lookup completeness | **HOLDS** | `findBucket` two-table search `hashtable.c:914-949`, skip `927`; `hashtableSize==0` fast path `1624` |
| **C6** insert-side discipline | **HOLDS** | `findBucketForInsert` `hashtable.c:1070-1071` |
| **C7** scan at-least-once | **HOLDS** | contract `hashtable.c:2036-2075` (at-least-once unconditional; exactly-once needs shrink blocked — the model claims only at-least-once); machinery `2138-2262`; two-table arm `2183-2256`; pause `2143`/`2260`; callback delete ack `kvstore.c:447-448` |
| **C8** cursor well-formedness | **HOLDS** | `nextCursor` `hashtable.c:538-546`, call sites `2157`/`2230`; empty ⇒ 0 `2139`; cross-dict packing `kvstore.c:141-149` (importing skip is a dict-eligibility filter, not a cursor-shape change — D9) |
| **C9** list membership ⇔ rehashing | **HOLDS** | add `kvstore.c:234-243` from `hashtable.c:806` (resize) and `1571` (abort restart); remove `kvstore.c:250-263` from `hashtable.c:500` (completion) and `1566` (abort). Abort's remove+re-add is atomic within one step; FIFO position resets — see C10 |
| **C10** no rehash starvation | **HOLDS under the recon's assumptions; mechanism changed** | sweep `kvstore.c:734-766` serves head first and removes the paused-head blocking case (D7) ⇒ the verified FIFO-progress argument transfers. **Named edge:** a shrink abort (D2) restarts a dict's progress at list tail; repeated insert-driven aborts are a starvation shape outside the model (which doesn't model abort-shrink). Not a falsification — the model's claim is about the modeled scheduler; flagged as the first repair candidate if the model grows a shrink tier |
| **C11** resize round-robin | **HOLDS** | `kvstoreTryResizeHashtables` `kvstore.c:715-725`, cursor `723`, `CRON_DICTS_PER_DB` `server.h:158`, cron calls `server.c:1427-1429`; shrink-else-expand order preserved via `hashtableRightsizeIfNeeded` `hashtable.c:1581-1591` |
| **C12** overhead counter exactness | **HOLDS** | `+= from * HASHTABLE_BUCKET_SIZE` `kvstore.c:241-242`; `-=` `kvstore.c:260-261`; abort path decrements then re-increments with the new `from` inside one step (`hashtable.c:1566`/`1571` → `kvstore.c:250-263`/`234-243`); exposed `kvstore.c:773-775` |

**Model action: none.** No claim is false under valkey semantics. The three honest
follow-ups if a repair tier is ever scheduled: (1) model abort-shrink (D2) — it is a new
interleaving point (mid-rehash swap + direction flip + list-tail requeue) and the only new
starvation shape; (2) the D5 order reversal invalidates one sentence of the model header's
D8 commentary (comment only); (3) the model's insert-while-safe-iterator interleavings are
now a strict superset of valkey's (D10) — sound for universal claims, worth a comment.

### IP table re-key (valkey)

| IP | Valkey cite | Change |
|---|---|---|
| IP-1 | `hashtable.c:920` (step inside `findBucket`), write-arm `1101` | out-of-order arm removed (D1); policy gates read/write stepping (D3) |
| IP-2 | expand inside insert `hashtable.c:1100` → `1493-1518` → `resize` `752-819`; shrink inside pop `1760` → `1520-1540` | thresholds D4; dup-check order D5 |
| IP-3 | `fillBucketHole` skipped while paused `hashtable.c:1757-1761`; completion requires `used==0 && child_buckets==0` `hashtable.c:626-628` | unchanged semantics |
| IP-4 | two-phase pop `hashtable.c:1853`/`1883`; safe iterator `2380`/`2338`; `pause_rehash == 1` check now iterator-side `2409-2412` | pause counter also gates auto-shrink (D8); insert prohibited under safe iterators (D10) |
| IP-5 | scan pause `hashtable.c:2143`/`2260`; callback rules `2065-2073`; `kvstore.c:447-448` | callback may delete only the passed entry (D6) |
| IP-6 | `rehashingCompleted` `hashtable.c:499-513`; empty fast path `808-811` | same ordering; **NEW sibling seam:** abort `1542-1578` (D2) |
| IP-7 | `kvstore.c:734-766`, `server.c:1433-1444` | head-of-list → in-order sweep skipping paused tables (D7) |
| IP-8 | `kvstore.c:715-725`, cursor `723`, `server.c:1427-1429` | unchanged |
| IP-9 | `hashtable.c:2183-2256` | unchanged shape; skip condition per arm `2196`, `2233` |

VALKEY-DRIFT-COMPLETE
