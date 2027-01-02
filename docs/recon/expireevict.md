# Recon: Redis expire + eviction cycles

Target: pin 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0, `redis/` checkout (unstable == pin, clean).
Primary files: `redis/src/expire.c` (984 lines), `redis/src/evict.c` (834 lines),
`redis/src/db.c` (passive expire + delete paths). Brief: `port/briefs/expireevict.txt`.

## TL;DR model-able surface

- Redis is a single-threaded event loop: there are **no locks** on this path. The
  model-able interleaved state lives at the *cooperative scheduling boundaries*
  between (a) command execution (`processCommand`), (b) `beforeSleep` fast expire,
  (c) `databasesCron` slow expire, (d) the eviction timer proc, and (e) the only
  true parallelism: **bio lazyfree threads** that free deleted objects in the
  background while the eviction loop polls `getMaxmemoryState()` to see whether
  the frees landed yet (evict.c:767-771, evict.c:796-800).
- Two shared mutable surfaces: the per-db keyspace pair (`db->keys`, `db->expires`
  kvstores sharing `kvobj`s, expire time embedded in the kvobj) and the global
  `EvictionPoolLRU` (16 entries, **persists across `performEvictions()` calls** —
  ghost entries are the bug class, evict.c:47-50, evict.c:637-676).
- Passive expire gates *every* key lookup (`lookupKey` → `expireIfNeeded`,
  db.c:325, db.c:3135-3205); the active cycle is a budgeted incremental scan with
  cross-call static state (`current_db`, `timelimit_exit`, `last_fast_cycle`,
  expire.c:320-322).
- The eviction safety story: a key is deleted **only after** a fresh
  `kvstoreDictFind` revalidation of the pooled (dbid, slot, key) triple
  (evict.c:647) plus a re-check of the NO-EVICT blessing (evict.c:663) — the pool
  is a hint, never an authority.
- Memory-limit semantics are explicitly best-effort: `performEvictions` returns
  EVICT_OK / EVICT_RUNNING / EVICT_FAIL (server.h:4781-4783); EVICT_FAIL while
  blessed keys hold memory is tolerated up to `maxmemory + maxmemory/4`
  (evict.c:806-820, EVICTION_OVERUSE_DIVISOR evict.c:42).

## 1. Structures and state

### 1.1 Keyspace pair: `db->keys` + `db->expires` (shared kvobjs)
- `redisDb.keys` and `redisDb.expires` are kvstores (per-slot dict arrays);
  expires entries reference the *same* kvobj as keys — the expire timestamp is a
  kvobj field read by `kvobjGetExpire` (db.c:2965-2969 `getExpire`,
  db.c:2914-2963 `setExpireByLink`).
- `setExpireByLink`: if kv already has an expire, update in place
  (`kvobjSetExpire` no realloc, db.c:2926-2929); otherwise remove from subexpires,
  maybe realloc the kvobj and `kvstoreDictSetAtLink` the keys entry, then
  `kvstoreDictAddRaw` into expires (db.c:2930-2950). Realloc here is why callers
  must use the returned kv (expire.c:623 "might realloc kv").
- `removeExpire`: unlink from expires, set kvobj expire to -1 (db.c:2876-2889).
- Overwrite without keepTTL drops the TTL: `removeExpire(db, key)` in the
  ptr-swap fast path (db.c:706-707) or expire-metadata clear via
  `newKeyMetaBits &= ~KEY_META_MASK_EXPIRE` (db.c:650-652).
- `dbGenericDelete` two-phase-unlinks from keys (and expires via the shared
  kvobj metadata), removes subexpires registration, and either sync-frees or
  hands the object to a bio lazyfree thread (`dbAsyncDelete`) (db.c:913+,
  helper for sync/async delete db.c:911).

### 1.2 Expire-cycle static state (cross-call incremental progress)
- `activeExpireCycle` statics: `current_db` (next DB to test), `timelimit_exit`
  (did the previous call hit the time cap), `last_fast_cycle`
  (expire.c:320-322). `dbs_per_call` = CRON_DBS_PER_CALL=16 (server.h:141), raised
  to `server.dbnum` after a timelimit exit (expire.c:350-357).
- Per-db scan cursor `db->expires_cursor` drives `kvstoreScan` across calls
  (expire.c:447; cursor packs 16 bits dict index + 48 bits dict cursor,
  kvstore.c:198-200 comment).
- Stats: `stat_expiredkeys` / `stat_expiredkeys_active` / `stat_expired_stale_perc`
  / `stat_expired_time_cap_reached_count` / `stat_expire_cycle_time_used`
  (server.h:2314-2320); `stat_evictedkeys` (server.h:2321). `avg_ttl` EMA per db
  (expire.c:471-496, factor table expire.c:25).

### 1.3 Eviction pool
- `struct evictionPoolEntry { idle, key, cached, dbid, slot }`,
  `EVPOOL_SIZE 16` (evict.c:36-50). Ascending by `idle` (best victim at the
  right end). Entries are **not** invalidated when the underlying key is
  deleted — ghosts are expected and re-validated at use (evict.c:118-124
  header comment, evict.c:665-676).
- Populate: sample `server.maxmemory_samples` keys per db from
  `keys` (allkeys-*) or `expires` (volatile-*), skip blessed NO-EVICT keys,
  compute score per policy (LRU idle / LFU `255-LFUDecrAndReturn` /
  volatile-ttl `ULLONG_MAX - expire`), insert sorted with shift eviction of the
  worst (evict.c:139-207; insertion cases evict.c:185-207).

### 1.4 LRU clock / LFU counter
- `server.lruclock` refreshed in serverCron (server.c:1680) and at server init
  (server.c:2560); `LRU_CLOCK()` uses the cached value when resolution permits
  (evict.c:68-77). 24-bit clock: `LRU_CLOCK_MAX ((1<<LRU_BITS)-1)`,
  `LRU_CLOCK_RESOLUTION 1000` ms (object.h:95-96); wraparound handled in
  `estimateObjectIdleTime` (evict.c:80-91).
- LFU reuses the 24 bits as `16 bits ldt | 8 bits LOG_C` (evict.c:216-244);
  `LFUDecrAndReturn` decays by elapsed/`lfu_decay_time` without mutating the
  object (evict.c:312-319); `LFULogIncr` saturates at 255 (evict.c:292-298);
  `updateLFU` on access (db.c:54-59); touch path in `lookupKey` (db.c:334-340).

### 1.5 Memory accounting surface
- `getMaxmemoryState`: `mem_reported = zmalloc_used_memory()`; subtract AOF and
  replication-buffer overhead (`freeMemoryGetNotCountedMemory`, evict.c:329-391)
  to get `mem_used`; EVICT decision on `mem_used > maxmemory`
  (evict.c:395-435). `key_mem_freed` is measured around `dbGenericDelete` with
  the same not-counted subtraction (db.c:3007-3014).
- `isEvictionProcRunning` + `evictionTimeProc`: when the per-call time limit
  fires mid-eviction, an ae timer event keeps evicting across event-loop turns
  until EVICT_OK/EVICT_FAIL (evict.c:452-473, started at evict.c:776-779).

### 1.6 Lock/partition scheme
- None (single-threaded). The only partition discipline is **ownership transfer
  to bio threads**: after `dbAsyncDelete` the main thread never touches the
  object again; the lazyfree thread frees it and the main thread observes the
  effect only through `zmalloc_used_memory()` polls (evict.c:767-771) and
  `bioPendingJobsOfType(BIO_LAZY_FREE)` waits (evict.c:796-800). Sync points in
  the model: these two polls.
- `enterExecutionUnit`/`exitExecutionUnit` + `postExecutionUnitOperations`
  bracket deletions so each expire/evict DEL propagates individually rather
  than batched into MULTI/EXEC (expire.c:43-50, evict.c:740-748, db.c:3040-3058
  comment). Propagation payload itself has no model-able interleaved state
  (modeled away, §7).

## 2. Concurrency model: where interleaving happens

Single thread ⇒ every "interleaving point" is a cooperative yield between
coarse procs. Enumerated, with the shared state crossed:

1. **Command boundary / lookup**: every key lookup runs `expireIfNeeded`
   (db.c:325) which may *mutate* the keyspace (passive delete +
   DEL propagation, db.c:3196-3203) before the command reads. Two commands
   interleave arbitrarily at this boundary; the second command's view differs
   by the first command's lazy deletions.
2. **`processCommand` → `performEvictions`** before each command
   (server.c:4954-4955): eviction may delete keys (including, in principle,
   ones the command was about to touch — it re-looks-up afterwards) and may
   reject with OOM if EVICT_FAIL (server.c:4966-4969).
3. **`beforeSleep` fast expire** (server.c:2058) — gated by
   `timelimit_exit`/stale-perc and by `last_fast_cycle` (expire.c:337-346).
4. **`databasesCron` slow expire** at `server.hz` (server.c:1352-1359) —
   budgeted by `timelimit = config_cycle_slow_time_perc*1000000/server.hz/100`
   (expire.c:363), checked every 16 iterations (expire.c:497-504).
5. **`evictionTimeProc` ae timer** (evict.c:453-466): extra eviction rounds
   between command executions while EVICT_RUNNING.
6. **bio lazyfree threads** (true parallelism, partitioned by ownership):
   frees land asynchronously; observed only via memory polls (§1.6). Modeled
   as a reaper proc that may complete a pending free at any poll point.
7. **Inside `performEvictions`**, every 16 freed keys: flush slaves, re-poll
   memory (lazyfree may have finished), check the tenacity time limit
   (evict.c:753-779). This is the inner yield that makes eviction itself
   incremental across event-loop turns.

## 3. Passive expire path (read safety)

- `lookupKey` (db.c:304-370): `dbFindByLink`, then `expireIfNeeded` with flags
  derived from LOOKUP_WRITE/NOEXPIRE/ACCESS_EXPIRED (db.c:316-325); non-KEY_VALID
  ⇒ NULL result + keymiss notification + miss stat (db.c:326-331, db.c:355-361).
- `expireIfNeeded` (db.c:3135-3205):
  - trim-job (ASM) gate first (db.c:3143-3151) — modeled away (§7);
  - `EXPIRE_ALLOW_ACCESS_EXPIRED` or `!keyIsExpired` ⇒ KEY_VALID (db.c:3153-3155);
  - replica/cluster gates: master-client ⇒ KEY_VALID; replica without FORCE ⇒
    KEY_EXPIRED but **no delete** (db.c:3174-3179) — master role only in model;
  - `confAllowsExpireDel` nested-command config gate (db.c:3182-3184,
    db.c:3091-3100);
  - EXPIRE_AVOID_DELETE_EXPIRED ⇒ KEY_EXPIRED, no delete (db.c:3187-3189);
  - pause gate `PAUSE_ACTION_EXPIRE` ⇒ KEY_EXPIRED (db.c:3193);
  - else `deleteExpiredKeyAndPropagate` ⇒ KEY_DELETED (db.c:3196-3203).
- `keyIsExpired`: loading/allow_access_expired suppress; `now > when` strict
  (db.c:3077-3088). `checkAlreadyExpired` for EXPIRE-in-the-past ⇒ immediate
  delete on the command path (expire.c:551-556, expire.c:607-620).
- Deletion core `deleteKeyAndPropagate` (db.c:2978-3026): `dbGenericDelete`
  (sync or lazy per `lazyfree_lazy_expire`/`lazyfree_lazy_eviction`), notify,
  `propagateDeletion` DEL/UNLINK (db.c:3061-3074), stat bump.

## 4. Active expire cycle (budget discipline)

- Constants: `ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP 20`,
  `ACTIVE_EXPIRE_CYCLE_FAST_DURATION 1000`µs,
  `ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC 25`,
  `ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE 10` (expire.c:96-99), scaled by
  `active_expire_effort` 1..10 (expire.c:307-318).
- Structure: outer loop over dbs bounded by `dbs_per_call` and
  `timelimit_exit` (expire.c:384); `current_db++` *before* work so a mid-db
  timeout resumes at the next db (expire.c:399); per-db `do..while(repeat)`
  inner loop samples up to `config_keys_per_loop` expires entries via the
  kvstore cursor (expire.c:412-468); `repeat` iff scan not done AND
  (sampled==0 OR expired% > acceptable_stale) (expire.c:463);
  time check every 16 iterations ⇒ `timelimit_exit=1`, stat bump, break
  (expire.c:497-507).
- Try-expire: `activeExpireCycleTryExpire` compares `now < kvobjGetExpire`
  and deletes + propagates (expire.c:40-51); scan callback also accumulates
  ttl stats (expire.c:114-127).
- Fast-cycle gate: skip if previous cycle didn't time out AND stale-perc <
  acceptable; throttle by `2×config_cycle_fast_duration` (expire.c:337-346).
  `stat_expired_stale_perc` EMA updated at cycle end (expire.c:514-521).
- Sparsity skip `expirySamplingShouldSkipDict` (<1% filled slots) and
  cluster slot-migration skip (expire.c:130-143) — modeled away (§7).
- Subexpires interleave `activeSubexpiresCycle(type)` (expire.c:403,
  expire.c:244-301) — separate subsystem, modeled away (§7).

## 5. Eviction path

- Entry points: `processCommand` pre-check (server.c:4954-4955) and
  `evictionTimeProc` (evict.c:453-466). Safety gate `isSafeToPerformEvictions`:
  script-timeout, loading, replica-ignore-maxmemory, ASM import client,
  PAUSE_ACTION_EVICT (evict.c:479-500).
- Policy dispatch: pool path for LRU/LFU/LRM/volatile-ttl (evict.c:585-696);
  random path for allkeys-random/volatile-random with `next_db` static
  round-robin (evict.c:698-736). Model covers the pool path (LRU score);
  random path modeled away (§7).
- Pool loop (per `while (mem_freed < mem_tofree)` iteration, evict.c:579):
  sample every db (evict.c:600-633) → `!total_keys` break (evict.c:634) →
  scan pool best→worst, `kvstoreDictFind(kvs, slot, key)` revalidate, pop
  entry regardless, bless re-check, first live unblessed key wins
  (evict.c:637-676) → `!total_sampled_keys` break (evict.c:680) → all-blessed
  retry up to `EVICTION_MAX_BLESSED_ONLY_ROUNDS 8` then `blessed_blocked`
  (evict.c:682-693, evict.c:38).
- Delete + accounting: `deleteEvictedKeyAndPropagate` (evict.c:744,
  db.c:3034-3036); `mem_freed += key_mem_freed`; every 16 keys: flush slaves,
  lazyfree re-poll `getMaxmemoryState` early-exit, tenacity time limit ⇒
  `startEvictionTimeProc()` + break (evict.c:753-779).
- `cant_free`: bounded wait on pending lazyfree jobs with memory re-polls
  (evict.c:789-800); blessed tolerance: EVICT_FAIL + `blessed_blocked` ⇒
  EVICT_OK if `tofree ≤ maxmemory/EVICTION_OVERUSE_DIVISOR` (evict.c:806-820).
- Result mapping: `(isEvictionProcRunning) ? EVICT_RUNNING : EVICT_OK` after
  the loop (evict.c:787); metrics at evict.c:823-832.
- `evictionTimeLimitUs`: 0..500µs linear ≤10, 15% geometric <100, unlimited
  at tenacity 100 (evict.c:502-514).

## 6. Candidate claims (sized exhaust-feasible; cites per claim)

Params from brief: POOL=8, DBS=3, KEYS=6, memory as u16 (small units),
cycle as cron daemon. "§2 n" refers to the interleaving point exercised.

| # | Claim (safety unless noted) | Key cites | Interleaving |
|---|------------------------------|-----------|--------------|
| C1 | A command never observes a value for a key whose TTL has passed (master role): every read path goes through expireIfNeeded and treats !KEY_VALID as missing | db.c:325, db.c:3135-3205, db.c:3077-3088 | §2.1 |
| C2 | After an expire/evict deletion, the key is unreachable: absent from `keys` and `expires`, and a subsequent lookup is a miss | db.c:2978-3026, db.c:913+ | §2.1-2.4 |
| C3 | The active cycle always terminates within its budget: iteration counter ≤ cap ⇒ `timelimit_exit` set or all dbs done; cycle state (current_db) advances monotonically mod dbnum | expire.c:384, expire.c:399, expire.c:497-507 | §2.3/2.4 |
| C4 | Eventual expiry (liveness): under weak fairness on the cron daemon, `exists expired key ⇒ ◇ removed` within N=KEYS·DBS cycle steps | expire.c:384-508, expire.c:40-51 | §2.3/2.4 |
| C5 | Eviction deletes only keys that were sampled into the pool in the current-or-earlier round AND re-validated by a fresh lookup at delete time (ghost safety; a re-created same-name key with fresh TTL is still a legal victim only because the re-lookup sees it — state the claim as "delete ⇒ key existed at delete time", never name-based) | evict.c:637-676, evict.c:647, evict.c:663-673 | §2.2/2.5 |
| C6 | Quiescence (best-effort exactly): if performEvictions returns EVICT_OK with no eviction timer running and no lazyfree jobs pending, then `mem_used ≤ maxmemory`; EVICT_FAIL ⇒ no unblessed evictable key remains, or blessed-tolerance bound `mem_used ≤ maxmemory + maxmemory/4` holds while commands proceed | evict.c:543-560, evict.c:787, evict.c:806-820, evict.c:395-435 | §2.2/2.5/2.6 |
| C7 | Pool structural invariant: ascending `idle` order; every non-empty entry's (dbid, slot) is in range; pop always clears (`key=NULL, idle=0`) | evict.c:185-207, evict.c:650-654 | §2.2/2.5 |
| C8 | lru/clock discipline: `server.lruclock` only advances (mod 2^24); an object's lru is only ever set to the current clock (LRU) or decayed-then-incremented within [0,255] (LFU); idle estimate is wrap-safe | evict.c:60-91, db.c:334-340, db.c:54-59, evict.c:292-319 | §2.1-2.5 |
| C9 | Blessed keys are never evicted (sampled: skip; pooled-then-blessed: skip at revalidate) — until the EVICTION_OVERUSE escape, which still never *deletes* a blessed key | evict.c:157, evict.c:663, evict.c:806-820 | §2.2/2.5 |
| C10 | No eviction when policy is noeviction / not safe (loading, paused): result is EVICT_OK-without-work or EVICT_FAIL, keyspace unchanged | evict.c:546, evict.c:479-500, evict.c:562-565 | §2.2 |

Claim-set note: C1-C3, C7-C10 are plain safety → exhaust tier. C4 is `leads_to`
→ prove tier or a bounded-cycle re-encoding ("expired for > N daemon steps is
impossible") that stays exhaustable. C6 is safety stated at quiescence →
exhaust tier with a quiescence detector proc.

## 7. What is modeled away (each omission named)

1. **Subexpires** (hash-field/set-member TTLs): ebuckets DS, `activeSubexpiresCycle`
   (expire.c:244-301, called expire.c:403), estore registration in
   `setExpireByLink`/`dbGenericDelete`. Separate subsystem; key-level model.
2. **Replication role machinery**: replica non-delete semantics (db.c:3174-3179),
   `expireSlaveKeys`/`rememberSlaveKeyWithExpire` (expire.c:564-643),
   `checkAlreadyExpired`'s CLIENT_MASTER branch (expire.c:551-556),
   `repl_slave_ignore_maxmemory` (evict.c:486-487). Model is a single master.
3. **Cluster ASM slot migration**: skip callbacks (expire.c:130-143,
   evict.c:92-95, db.c:3143-3151), ASM-import eviction disable (evict.c:490-493).
4. **Propagation payloads**: `propagateDeletion` DEL/UNLINK into AOF/repl
   (db.c:3061-3074), execution-unit batching (db.c:3040-3058),
   `flushSlavesOutputBuffers` (evict.c:758). Ordering of propagation has no
   model-able interleaved state in a single-node model.
5. **Notifications/stats exact values**: keyspace events, latency monitors,
   `avg_ttl` EMA (expire.c:471-496), `stat_expired_stale_perc` EMA
   (expire.c:514-521) — the fast-cycle gate keeps only a 3-valued stale flag.
6. **Real time**: ustime/mstime and CPU-percent budgets (expire.c:363-368,
   evict.c:502-514) → discrete tick clock + bounded iteration counters.
   TTLs drawn from a small tick domain; `now` advances only at tick procs.
7. **Allocator fidelity**: `zmalloc_used_memory`, per-object real sizes,
   `freeMemoryGetNotCountedMemory` overhead (evict.c:329-391) → abstract u16
   units; each key has a small size; overhead constant 0.
8. **kvstore/dict internals**: bit-reversed cursor scan, rehash-pause, bucket
   geometry (expire.c:438-445, kvstore.c) → fair nondeterministic sampling with
   a full-sweep progress guarantee (needed for C4).
9. **RANDOM eviction policies** (evict.c:698-736) and volatile-ttl score
   (evict.c:174-176): pool path modeled with LRU score only; policy is a param.
10. **`evictionTimeLimitUs` tenacity curve** → a small bounded constant.
11. **`confAllowsExpireDel` nested-command suppression** (db.c:3091-3100) and
    `EXPIRE_AVOID_DELETE_EXPIRED`/`LOOKUP_NOEXPIRE` callers (RANDOMKEY, SCAN,
    GEOSearch) — model uses the default delete-on-access behavior.
12. **Client eviction** (`evictClients`, server.c:~4942) and command OOM
    rejection policy (server.c:4966-4969) — out of subsystem scope.
13. **Pause actions** (`isPausedActionsWithUpdate`, expire.c:332, db.c:3193,
    evict.c:496) — modeled as a boolean env input only if a claim needs it;
    default unpaused.

## 8. Sizing estimate (state-space product per claim/param set)

Params: DBS=3, KEYS=6, POOL=8, TTL domain {none, t1, t2} + derived expired (4),
LRU domain 3, size domain {1,2}, MEM budget 8 units, procs: 2 Clients +
ExpireDaemon + Evictor + LazyReaper.

Raw per-key domain: db(3) × alive(2) × ttl(4) × lru(3) × size(2) × blessed(2)
= 288 ⇒ 288^6 ≈ 5.7e11; ÷ key-permutation symmetry (6!) ≈ 7.9e8.
Pool: 8 slots × {empty} ∪ (6 keys × 3 idle) with ascending-order constraint ⇒
sorted multisets C(19+8-1, 8) ≈ 7.6e5 worst case (usually far less reachable).
Daemon/evictor control state: ~10^2. Upper product ≈ 6e16 — the *reachable*
subset from constrained init (start with ≤4 keys live, clients create lazily)
collapses this by orders of magnitude; brief target ~100k states is plausible
for smoke, 1-5M for full.

Per-claim tier:

| Claim | Procs needed | Est. reachable states | Tier |
|-------|--------------|-----------------------|------|
| C1, C2 | Client×2 + Daemon | ~1e5-1e6 | exhaust (`--max-states 300000` smoke; 5M full) |
| C3 | Daemon alone | ~1e4 | exhaust |
| C4 | Client + Daemon, bounded-cycle encoding | ~1e6 | exhaust; `leads_to` form → prove |
| C5, C7, C9 | Evictor + Client (bless toggle) | ~1e5-2e6 | exhaust |
| C6 | Evictor + Client + LazyReaper | ~1e6-5e6 | exhaust; prove fallback |
| C8 | Client×2 + Daemon | ~1e5 | exhaust |
| C10 | Evictor + env flag | ~1e4 | exhaust |

Overall: **exhaust-tier model** at brief params (pool 8, 3 dbs, 6 keys,
~100k-5M states); keep `DANGER_PROVE_WORK=1000000000 danger prove` as the
tier for C4-as-leads_to and any claim that outgrows `--max-states 20000000`.
Commands per brief:
`bash port/run-model.sh expireevict -- --max-states 300000`,
`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_expireevict.dg`.

RECON-COMPLETE
