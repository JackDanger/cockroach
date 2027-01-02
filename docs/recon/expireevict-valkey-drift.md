# Valkey drift check: expireevict

- Target pin: **valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd** (checkout `valkey/`, clean at pin).
- Recon of record: `docs/recon/expireevict.md` (redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0; claims C1-C10 cite redis paths:lines).
- Model: `danger/redis_expireevict.dg` (header pin updated to valkey with redis provenance kept).
- Verdict: **no claim is falsified by valkey behavior** under the model's stated scope
  (single primary, `import_mode` off, `lazy_expire_disabled` off, default lookup flags).
  Two redis features the recon modeled (blessed/NO-EVICT keys, the overuse tolerance
  escape) are **absent in valkey**, making C9 vacuous and one C6 disjunct vacuous —
  the claims become strictly stronger, not false. **No model fix required.**

## 1. FILE MAP

Files the recon cites, and their valkey counterparts (line counts redis → valkey,
changed-line counts via `diff`):

| Recon cite (redis) | Valkey file | Drift |
|---|---|---|
| `src/expire.c` (984 ln) | `src/expire.c` (1039 ln) | ~979 changed lines. Restructured: `activeExpireCycle` split into `activeExpireCycle` + per-type `activeExpireCycleJob(KEYS/FIELDS)`; per-job static state array; expiry policy logic moved here as `getExpirationPolicyWithFlags`. |
| `src/evict.c` (834 ln) | `src/evict.c` (669 ln) | ~531 changed lines. All LRU/LFU clock/counter code **split out to NEW `src/lrulfu.c`** (180 ln + `src/lrulfu.h` 86 ln). Blessed/NO-EVICT machinery **deleted** (no bless skip in populate, no bless re-check, no `EVICTION_MAX_BLESSED_ONLY_ROUNDS`, no `EVICTION_OVERUSE_DIVISOR`). Single-key delete factored into `evictSingleKey`. |
| `src/db.c` (4166 ln) | `src/db.c` (3268 ln) | ~4134 changed lines. `redisDb`→`serverDb`; kvobj→`robj` with embedded key + expire (`objectGetKey`/`objectGetExpire`/`objectSetExpire`, object.c:421/440/452); `*WithDictIndex` variants threaded everywhere; hotkeys/bgiteration bookkeeping added; `confAllowsExpireDel` nested-command gate **removed**. |
| `src/kvstore.c` (1185 ln) | `src/kvstore.c` (981 ln) | ~1566 changed lines. dict→hashtable API rename: `kvstoreDictFind`→`kvstoreHashtableFind`, `kvstoreDictAddRaw`→`kvstoreHashtableAdd`, etc. (kvstore.h:12-34). |
| `src/server.h` (5220 ln) | `src/server.h` (4776 ln) | ~6054 changed lines. `redisDb`→`serverDb` (server.h:998-1018); per-db `expires_cursor` → per-**type** `db->expiry[KEYS/FIELDS].cursor` (server.h:1010-1013); new third kvstore `keys_with_volatile_items` (server.h:1001); EVICT defines server.h:4340-4342 (redis: 4781-4783). |
| `src/server.c` (8851 ln) | `src/server.c` (8671 ln) | ~8780 changed lines. Same call sites: databasesCron slow expire server.c:1392, beforeSleep fast expire server.c:2045, processCommand performEvictions server.c:5014, LRU clock refresh server.c:1458. |
| `src/object.h` (LRU_BITS etc.) | `src/lrulfu.h` | LRU constants **moved**: `LRULFU_BITS 24` (lrulfu.h:36); object.h no longer carries them. |
| `src/dict.c` (transitive, via kvstore comments) | `src/hashtable.c` | **Renamed** dict.c→hashtable.c (2732 ln); `dict.h` shim remains. Only a transitive cite — no recon claim cites dict.c directly. |
| — (redis `src/bless.c`, `src/cluster_asm.c`) | **REMOVED** | No valkey counterpart. Valkey's slot-migration story is NEW `src/cluster_migrateslots.c/.h` (`import_mode`, `slot_migration_job` client, slot-export buffers). |
| — (redis `src/ebuckets.c`, `src/estore.c`) | **REMOVED** | Subexpires replaced by valkey "volatile items" (field-level TTLs): `src/fbtree.c`, `keys_with_volatile_items` kvstore, FIELDS expiry job. |
| — | NEW `src/lrulfu.c/.h` | LRU clock + LFU counter, split from evict.c (see C8). |
| — | NEW `src/entry.c/.h`, `src/hotkeys.c/.h`, `src/bgiteration.c/.h` | Entry/embed-key machinery, hot-key tracking, background iteration — bookkeeping surfaces, not on the expire/evict interleaving path. |
| — (redis `src/iothread.c`) | `src/io_threads.c` | **Renamed** (the canonical iothread.c→io_threads.c rename); not cited by this subsystem's recon or model header. |

The model header's citation list (`expire.c`, `evict.c`, `db.c`, `kvstore.c`,
`server.c`) contains **no renamed file**; nothing in the header needed a path rewrite.

## 2. SEMANTIC DELTAS (per recon claim)

Shared structural deltas (affect all cites):
- `redisDb` → `serverDb`; kvobj → `robj` with key and expire embedded in the object
  (`objectGetExpire`, object.c:440; `objectSetExpire` may realloc and returns the new
  pointer, object.c:452-461 — same "use the returned pointer" discipline as redis's
  kvobj realloc, cf. setExpire db.c:2018-2057).
- Expire timestamp comparison now goes through `timestampIsExpired` (expire.c:975-984),
  which reads `commandTimeSnapshot()` — a per-command cached `now`. Still `now > when`
  strict. The model's discrete tick clock remains a sound abstraction.
- Expire policy gates are **centralized** into `getExpirationPolicyWithFlags`
  (expire.c:988-1035): loading ⇒ IGNORE (expire.c:990); replica ⇒ KEEP_EXPIRED unless
  FORCE (expire.c:1004-1006); primary's client from the primary ⇒ IGNORE
  (expire.c:1005); **slot-migration client treated like a primary** (expire.c:1008-1010,
  NEW); **`import_mode` primary ⇒ KEEP_EXPIRED / import_source client ⇒ IGNORE**
  (expire.c:1011-1026, NEW — the valkey analog of redis's ASM trim gate); AVOID_DELETE
  ⇒ KEEP (expire.c:1030); PAUSE_ACTION_EXPIRE ⇒ KEEP (expire.c:1034).
- New config gate `server.lazy_expire_disabled` (server.h:2174): when set,
  `expireIfNeededWithDictIndex` returns KEY_VALID **without even checking** the TTL
  (db.c:2268) — expired keys become observable. Off by default; outside model scope.
- The redis `confAllowsExpireDel` nested-command suppression (recon §3, §7.11) has
  **no valkey equivalent** — the omission is now trivially satisfied.

### C1 — expired key never observed (primary role): **VALID**
- `lookupKey` gates every lookup through `expireIfNeededWithDictIndex` (valkey
  db.c:87-146, gate at db.c:104); non-VALID ⇒ NULL + keymiss (db.c:105-108, 129-131).
- `expireIfNeededWithDictIndex` db.c:2267-2290; `expireIfNeeded` db.c:2327-2331;
  `objectIsExpired` db.c:2232-2240; `keyIsExpiredWithDictIndexImpl` db.c:2242-2248;
  `keyIsExpired` db.c:2261-2264. Delete path ⇒ `deleteExpiredKeyAndPropagateWithDictIndex`
  db.c:2284 → db.c:2081-2095.
- Delta: policy gates centralized (above); replica non-delete semantics now expressed
  as POLICY_KEEP_EXPIRED. On a single primary with defaults the claim holds unchanged.
- `checkAlreadyExpired` (EXPIRE-in-the-past) still present: expire.c:669, used
  expire.c:859.

### C2 — deleted key unreachable: **VALID**
- `deleteExpiredKeyAndPropagateWithDictIndex` db.c:2081-2095 →
  `dbGenericDeleteWithDictIndex` db.c:498-553: two-phase unlink from `keys`
  (kvstoreHashtableTwoPhasePopDelete db.c:521) and from `expires` when the object
  carries an expire (db.c:522-527); sync `decrRefCount` or async `freeObjAsync`
  (db.c:533-535); `dbAsyncDelete` db.c:578-580.
- Delta: also un-tracks hashes from `keys_with_volatile_items` (db.c:529-531) and
  does hotkeys/bgiteration bookkeeping — no new interleaved state on this path.

### C3 — active cycle terminates within budget; state advances: **VALID**
- `activeExpireCycleJob` expire.c:206-436. Cross-call statics now per-job-type
  `_expire_state[KEYS,FIELDS]` holding `current_db` + `timelimit_exit`
  (expire.c:216-219); `last_fast_cycle_start_time` lives in the wrapper
  `activeExpireCycle` (expire.c:482-486).
- `dbs_per_call` raised to `server.created_db_count` after a timelimit exit
  (expire.c:247); `current_db++` **before** work, mod `created_db_count`
  (expire.c:270) — valkey iterates only *created* DBs via `server.created_db_ids`,
  which matches the model's mod-DBS fold (D2) even more closely than redis did.
- Time check every 16 iterations for KEYS (every iteration for FIELDS),
  `timelimit_exit=1` + stat + break (expire.c:409-416).
- Constants unchanged (expire.c:124-127); effort scaling expire.c:209-211.

### C4 — eventual expiry (liveness): **VALID** (one behavior delta noted)
- Per-db scan cursor is now per-type `db->expiry[jobType].cursor` (server.h:1010-1013),
  driven by `kvstoreScan` (expire.c:348-350); sweep completes when the cursor wraps
  to 0 (expire.c:352-355); `current_db` advances mod created_db_count (expire.c:270).
- **Delta:** the cursor is persisted only when `!data.has_more_expired_entries`
  (expire.c:351) — a scan interrupted mid-table with expired entries still pending
  *restarts that table's cursor* rather than resuming. Since each interrupted pass
  still deletes the expired entries it found, restarts require new expired entries to
  appear; under the model's weak fairness + bounded TTL domain this cannot starve the
  sweep forever. The recon §7.8 abstraction (fair nondeterministic sampling with a
  full-sweep progress guarantee) over-approximates valkey's cursor exactly as it did
  redis's — claim holds; worth a design note if the model is ever re-derived.
- Fast-cycle gate: skip unless previous cycle timed out or stale-perc ≥ acceptable
  (expire.c:232-236); throttle by 2×fast duration (expire.c:484-486). Slow cycle
  timelimit from `config_cycle_slow_time_perc` (expire.c:493-495). Try-expire
  `activeExpireCycleTryExpire` compares `now > objectGetExpire` and deletes +
  propagates (expire.c:67-84). Stale-perc EMA per job type (expire.c:425-435).

### C5 — ghost safety (delete ⇒ key existed at delete time): **VALID**
- Pool scan best→worst (evict.c:530); fresh `kvstoreHashtableFind(kvs, slot, key)`
  revalidation (evict.c:543); pool entry popped **regardless** (key=NULL, idle=0,
  evict.c:546-549); ghosts skipped with a comment (evict.c:556-558); first live key
  wins (evict.c:551-555).
- **Delta:** redis's second delete-time gate — the NO-EVICT bless re-check — does not
  exist in valkey. The name-based pool entry is still only a hint re-validated by a
  fresh lookup, so the claim as stated holds unchanged; the model's bless arm is
  simply never exercised by valkey behavior.

### C6 — quiescence: **VALID** (one disjunct vacuous in valkey)
- `getMaxmemoryState` evict.c:273-305: `mem_used = zmalloc_used_memory() −
  freeMemoryGetNotCountedMemory()`; C_OK iff `mem_used ≤ maxmemory`.
- Result mapping `(isEvictionProcRunning) ? EVICT_RUNNING : EVICT_OK` evict.c:634;
  `cant_free` bounded wait on `bioPendingJobsOfType(BIO_LAZY_FREE)` with memory
  re-polls evict.c:637-649; per-16-keys flush + lazyfree re-poll + tenacity limit ⇒
  `startEvictionTimeProc()` evict.c:598-625; EVICT defines server.h:4340-4342.
- **Delta:** the blessed-tolerance escape (EVICT_FAIL + blessed_blocked ⇒ EVICT_OK
  when `tofree ≤ maxmemory/4`, redis evict.c:806-820) is **removed** — valkey has no
  blessed keys and no overuse divisor. In valkey, EVICT_FAIL strictly means "no
  evictable key remains after the lazyfree wait" — the claim's first disjunct, now
  unconditional. Strictly stronger; not false. No model fix.

### C7 — pool structural invariant: **VALID**
- `EVPOOL_SIZE 16` evict.c:56; entry struct {idle, key, cached, dbid, slot}
  evict.c:58-64; pool persists across calls (static `EvictionPoolLRU` evict.c:66,
  header comment evict.c:46-54); insertion cases ascending-by-idle with shift
  eviction of the worst (evict.c:143-172); populate sets dbid/slot (evict.c:187-189);
  pop clears `key=NULL, idle=0` (evict.c:546-549). Identical semantics to redis.

### C8 — LRU/LFU discipline: **VALID** (code moved to lrulfu.c)
- 24-bit clock: `LRULFU_BITS 24` lrulfu.h:36, `LRULFU_MASK` lrulfu.c:4,
  `LRU_CLOCK_RESOLUTION 1000` lrulfu.c:15, storage `lru_clock` lrulfu.c:20.
- Clock only advances mod 2^24: `lrulfu_updateClockAndPolicy` lrulfu.c:140-145
  (`lru_clock = (mstime/RESOLUTION) & MASK`), called once per cron at server.c:1458.
- Wrap-safe idle: `lru_getIdleSecs` lrulfu.c:42-47 (`(now − lru) & MASK`).
- LFU: `LFU_INIT_VAL 5` lrulfu.c:84; non-mutating decay `LFUDecay` lrulfu.c:99-111
  via `lfu_getFrequency` lrulfu.c:131-136; saturating `LFULogIncr` lrulfu.c:113-122;
  `lfu_touch` lrulfu.c:124-128. Unified `lrulfu_touch` lrulfu.c:174-180 sets the
  object lru only to the current clock (LRU) or decayed-then-incremented [0,255]
  (LFU); called on the lookup touch path db.c:118-121.
- Eviction score via `lrulfu_getIdleness` (lrulfu.c:164-172: LRU idle seconds /
  `UINT8_MAX − freq` for LFU) through `objectGetIdleness` (object.c:1827);
  volatile-ttl score `ULLONG_MAX − objectGetExpire` (evict.c:134-136).

### C9 — blessed keys never evicted: **VACUOUS IN VALKEY (feature removed)**
- Valkey has **no** blessed/NO-EVICT key concept: redis `src/bless.c` has no
  counterpart; `evictionPoolPopulate` has no bless skip (evict.c:115-190); the pool
  loop has no bless re-check (evict.c:530-559); `EVICTION_MAX_BLESSED_ONLY_ROUNDS`
  and `EVICTION_OVERUSE_DIVISOR` are gone.
- Nearest valkey analogs: a primary in `import_mode` refuses eviction **entirely**
  (evict.c:467-469), and slot-export buffers are excluded from counted memory
  (`freeMemoryGetNotCountedMemory` evict.c, via cluster_migrateslots.c). Both
  behaviors *reduce* what eviction deletes; neither can make eviction delete a key
  the model's bless arm would protect.
- Claim cannot be falsified in valkey → **no model fix** (the bless arm is
  redis-provenance; keep or mark vacuous-for-valkey at the next repair pass).

### C10 — no eviction when noeviction/unsafe: **VALID**
- `MAXMEMORY_NO_EVICTION` ⇒ EVICT_FAIL without touching the keyspace (evict.c:467-469;
  same branch covers the NEW `iAmPrimary() && server.import_mode` refusal).
- `isSafeToPerformEvictions` evict.c:355-369: long-command/script timeout
  (`isInsideYieldingLongCommand`), loading, replica `repl_replica_ignore_maxmemory`,
  `PAUSE_ACTION_EVICT` — redis's ASM-import-client clause is replaced by the
  import_mode check above. Fake EVICT_OK early return (evict.c:453-454).
- RANDOM-policy path unchanged in shape (evict.c:565-584; still modeled away).

## Interleaving points (recon §2) — all still present

1. Command boundary / `lookupKey` passive expire: db.c:87-146.
2. `processCommand` → `performEvictions` pre-check: server.c:5014 (OOM reject at
   server.c:5014-5020).
3. `beforeSleep` fast expire: server.c:2045.
4. `databasesCron` slow expire at server.hz: server.c:1384-1392.
5. `evictionTimeProc` ae timer: evict.c:331-341, armed evict.c:344-349, started
   evict.c:622-624.
6. bio lazyfree reaper: ownership transfer `freeObjAsync` (db.c:534); observed only
   via `getMaxmemoryState` re-poll (evict.c:614-617) and
   `bioPendingJobsOfType(BIO_LAZY_FREE)` wait (evict.c:641).
7. Inner eviction yield every 16 freed keys: evict.c:598-625.
Execution-unit bracketing of individual DEL propagation unchanged
(expire.c:71-77, db.c:2204-2220, evict.c:408-421).

## Modeled-away list (recon §7) — delta notes

1. **Subexpires → volatile items**: redis's ebuckets/estore/`activeSubexpiresCycle`
   is replaced by field-level TTLs tracked in a third kvstore
   `keys_with_volatile_items` (server.h:1001) over fbtree.c, expired by the FIELDS
   job of `activeExpireCycleJob` (expire.c:290, 504-508). Still a separate subsystem;
   still modeled away (rename the omission when the model is next touched).
2. **Replication roles**: `expireSlaveKeys`→`expireReplicaKeys` (expire.c:556),
   `rememberSlaveKeyWithExpire`→`rememberReplicaKeyWithExpire` (expire.c:617).
   Single-primary model unchanged.
3. **Cluster ASM → slot migration**: `src/cluster_migrateslots.c/.h`,
   `import_mode` / `slot_migration_job` gates (expire.c:1008-1026, db.c:2235-2238,
   evict.c:467-469). Still modeled away; same §7.3 bucket.
4. **Propagation payloads**: `propagateDeletion` unchanged in role (db.c:2092,
   evict.c:421); still modeled away.
6. **Real time**: `timestampIsExpired` uses `commandTimeSnapshot()` (expire.c:977) —
   per-command cached now; discrete-tick abstraction still sound.
8. **kvstore internals**: dict→hashtable rename throughout
   (`kvstoreHashtable*` API); §7.8 abstraction unchanged.
11. **`confAllowsExpireDel`**: removed upstream; omission now trivially satisfied.
12. **Client eviction / OOM rejection**: server.c:5014-5020; still out of scope.

## 3. Model impact

- **No claim is false under valkey behavior.** C1-C8, C10 hold with the valkey
  path:line cites above; C9 is vacuous (feature absent); C6 loses its
  blessed-tolerance disjunct (absent) and is strictly stronger.
- **No model edit required.** Only the header pin comment of
  `danger/redis_expireevict.dg` was updated (valkey pin + redis provenance; the
  header cites no renamed file — dict.c→hashtable.c and iothread.c→io_threads.c do
  not appear in it — and its line numbers are marked as redis@2c5cf6d provenance,
  with valkey equivalents recorded here).
- Follow-ups for a future repair pass (optional, not correctness-blocking): mark the
  L5 bless arm / C9 as redis-provenance-only; note the expire cursor-restart
  behavior (expire.c:351) against the §7.8 sampling abstraction.

VALKEY-DRIFT-COMPLETE
