# Design: Redis expire + eviction cycles → `danger/redis_expireevict.dg`

Target: pin 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0 (`redis/`, clean).
Recon: `docs/recon/expireevict.md`. Idioms: `~/danger/examples/postgres_*.dg`
(daemon-proc + counter-budget pattern), `~/danger/docs/syntax-v3.md`,
`docs/PORT-COOKBOOK.md` (sizing-first, lemma ladder, every transition cites C).

## 1. What the model is about

Redis is single-threaded; the model's concurrency is the *cooperative
interleaving* of five procs over the shared keyspace pair (`keys`, `expires`
with the TTL embedded in the key object) and the persistent eviction pool:

- **Clients** create/overwrite/read/persist/bless keys; every read passes the
  passive-expire gate (`expireIfNeeded`, db.c:3135-3205) which may *delete*
  before the read observes anything.
- **ExpireDaemon** runs the budgeted incremental active cycle in slow and fast
  flavors (expire.c:303-523), carrying cross-call cursor state.
- **Evictor** runs `performEvictions` (evict.c:543-832): sample → pool →
  revalidate → delete, incremental across event-loop turns via the eviction
  timer proc.
- **LazyReaper** completes background frees (bio lazyfree), visible only
  through the memory counter the Evictor polls (evict.c:767-771,
  evict.c:796-800).

Safety story under test: (a) the passive gate makes expired keys unobservable;
(b) the eviction pool is a *hint* — deletion only after a fresh revalidation
(evict.c:647, evict.c:663); (c) budgets always terminate; (d) the maxmemory
contract is exactly best-effort (EVICT_OK/FAIL/RUNNING + the blessed-key
overuse escape, evict.c:806-820). A single master node; replication, cluster
slot migration, subexpires and propagation payloads are modeled away (recon §7,
each omission restated in the model header per cookbook §4).

## 2. Params

    param DBS:   usize = 3;     // databases (brief; server.dbnum)
    param KEYS:  usize = 6;     // key identities, symmetric (brief)
    param POOL:  usize = 8;     // eviction pool slots (EVPOOL_SIZE 16 halved, evict.c:36;
                                //   grow to 16 only in prove tier if claims need it)
    param TTL:   u64   = 3;     // tick domain of TTL values {t1,t2} + NONE sentinel
    param LRU:   u64   = 3;     // reduced lru clock domain (object.h:95-96 collapsed)
    param KEYSZ: u64   = 2;     // per-key size domain {1,2} abstract units
    param MEM:   u64   = 8;     // maxmemory in abstract units (u16 per brief)
    param BUDGET: u64  = 4;     // per-cycle iteration budget (ACTIVE_EXPIRE_CYCLE_*
                                //   constants expire.c:96-99 → bounded counter)
    param SAMPLES: u64 = 2;     // maxmemory_samples per populate (evict.c:148)

Time is discrete ticks; `now` advances only at a tick action of the daemon
(models `commandTimeSnapshot`/`mstime`, recon §7.6).

## 3. State

    struct Key {                  // kvobj reduced to what expire/evict read
        db:      u64,             // home db (set at creation; dbAddInternal db.c:440)
        alive:   bool,            // present in db->keys (dbGenericDelete db.c:913+)
        in_exp:  bool,            // present in db->expires (setExpireByLink db.c:2946-2950)
        expire:  u64,             // TTL tick or NONE (kvobjGetExpire db.c:2965-2969)
        lru:     u64,             // access clock word (lookupKey touch db.c:334-340)
        size:    u64,             // abstract allocation units
        blessed: bool,            // NO-EVICT bit (blessIsNoEvict checks evict.c:157,663)
    }

    struct PoolEnt {              // evictionPoolEntry (evict.c:43-50)
        key:  i64,                // -1 empty | key id (sds name → identity here)
        idle: u64,                // score, ascending order (evict.c:44-46)
        dbid: u64,                // (evict.c:47)
    }

    shared keys:   [Key; KEYS]
    shared pool:   [PoolEnt; POOL]  // EvictionPoolLRU, persists across calls (evict.c:51)
    shared now:    u64              // tick clock (server.lruclock refresh server.c:1680)
    shared mem_used: u64            // zmalloc_used_memory − overhead, abstract (evict.c:395-435)
    shared pending_lazy: u64        // bytes owned by bio lazyfree threads (db.c:911 async arm)
    shared cur_db: u64              // activeExpireCycle static current_db (expire.c:320)
    shared timelimit_exit: bool     // static (expire.c:321)
    shared last_fast: u64           // static last_fast_cycle (expire.c:322)
    shared evict_timer: bool        // isEvictionProcRunning (evict.c:452)
    shared cursor_swept: [bool; DBS]// per-db full-sweep marker: kvstoreScan fairness
                                    //   abstraction (expire.c:447 → guarantees C4)
    aux ghost_deleted: [bool; KEYS] // witness: key was deleted while pooled (C5 witness)
    aux observed_expired: bool      // witness: a read saw an expired-live key (C1)

### derived predicates (pure, mirror C 1:1)

    fn expired(k: Key) -> bool            // k.alive && k.in_exp && k.expire != NONE
                                          //   && now > k.expire   (keyIsExpired db.c:3077-3088)
    fn over_limit() -> bool               // mem_used > MEM   (getMaxmemoryState C_ERR arm,
                                          //   evict.c:424-432)
    fn evictable(k: Key) -> bool          // k.alive && !k.blessed (evict.c:157, evict.c:663)

## 4. Procs

    proc Client[2]      // commands: create, overwrite, read, persist, bless
    proc ExpireDaemon   // cron slow cycle + beforeSleep fast cycle (server.c:1357, 2058)
    proc Evictor        // performEvictions incl. timer-proc resumption (server.c:4955,
                        //   evict.c:453-466)
    proc LazyReaper     // completes pending lazyfree bytes (bio threads, recon §1.6)

Weak fairness: ExpireDaemon and LazyReaper (needed by C4/C6). Clients are
adversarial. Interleaving at every transition (event-loop yields, recon §2).

## 5. Transitions (each cites the redis path:line)

### Client[c]

- **create**: pick dead key k; set db, alive, size, lru=now, expire ∈ {NONE,t1,t2};
  if expire: in_exp=1; mem_used += size. Nondet TTL = EXPIRE-family
  (dbAddInternal db.c:440-477; setExpireByLink db.c:2914-2950; the
  already-expired-EXPIRE fast delete expire.c:607-620 collapses to
  "create with past TTL ⇒ immediately dead", covered by the read gate).
- **overwrite**: pick live k; size redrawn; if !keepTTL: expire=NONE, in_exp=0
  (db.c:706-707, db.c:650-652); lru kept (db.c:704 "val->lru = old->lru").
- **read**: pick k; **gate**: if expired(k): delete k (alive=0, in_exp=0,
  mem_used -= size *or* pending_lazy += size nondet per lazyfree_lazy_expire)
  and observe MISS (db.c:325 gate, db.c:3135-3205, delete arm db.c:3196-3203);
  else observe value, lru=now (touch db.c:334-340). A read that observes a
  value for expired(k) sets `observed_expired` (claim C1 witness — must be
  unreachable).
- **persist**: live k with in_exp ⇒ expire=NONE, in_exp=0 (removeExpire
  db.c:2876-2889; persistCommand expire.c:836-852).
- **bless/unbless**: toggle k.blessed (models blessSetNoEvict behind
  evict.c:157/663; the pooled-then-blessed race, evict.c:656-663 comment).

### ExpireDaemon

- **tick**: now += 1 (bounded by TTL domain; server.c:1680 lruclock refresh).
- **slow_step**: one inner-loop iteration of the slow cycle: pick db =
  cur_db % DBS (expire.c:386, advance at expire.c:399); sample one in_exp key
  of that db (kvstoreScan fairness ⇒ also flip cursor_swept[db] when a full
  sweep completes, expire.c:447-461); if expired: delete + stat
  (activeExpireCycleTryExpire expire.c:40-51); decrement iteration budget;
  at budget 0 ⇒ timelimit_exit=1, stop (expire.c:497-507); when a db's sweep
  completes with expired% ≤ acceptable ⇒ move to next db (repeat condition
  expire.c:463).
- **fast_step**: enabled only if timelimit_exit || stale_flag
  (gate expire.c:337-346, stale = 3-valued stat_expired_stale_perc abstraction,
  recon §7.5); budget FAST=BUDGET/2 (ACTIVE_EXPIRE_CYCLE_FAST_DURATION
  expire.c:97); same body as slow_step.
- **cycle_reset**: refill budget ← BUDGET (slow) on cycle start
  (timelimit compute expire.c:363-368), clear timelimit_exit on completion
  (expire.c:365 "timelimit_exit = 0").

### Evictor

- **enter**: enabled when over_limit() && !noeviction-policy && !paused
  (server.c:4954-4955, isSafeToPerformEvictions evict.c:479-500).
- **populate**: per db, sample ≤SAMPLES evictable keys; score idle =
  (now − k.lru) mod 2^LRU (estimateObjectIdleTime evict.c:80-91, wrap-safe);
  insert ascending with worst-shift (evict.c:139-207; insertion cases
  evict.c:185-207); blessed sampled keys skipped and counted separately
  (evict.c:157, candidates accounting evict.c:622-626).
- **select**: scan pool best→worst; pop entry (clear key/idle,
  evict.c:650-654); revalidate: keys[id].alive && keys[id].db == dbid
  (kvstoreDictFind evict.c:647) && !blessed (evict.c:663) ⇒ victim; ghost ⇒
  next entry, set ghost_deleted[id] witness (evict.c:665-676).
- **evict**: delete victim (alive=0, in_exp=0); mem_used -= size *or*
  pending_lazy += size (lazyfree_lazy_eviction, db.c:2999-3014,
  deleteEvictedKeyAndPropagate db.c:3034-3036); every bounded batch: if
  over_limit() resolved via reaper, early-exit (evict.c:767-771); at tenacity
  limit: evict_timer=1, yield (evict.c:776-779, startEvictionTimeProc
  evict.c:467-473).
- **resume**: evict_timer ⇒ re-enter while over_limit(); clear timer on
  EVICT_OK/EVICT_FAIL (evictionTimeProc evict.c:453-466).
- **cant_free**: no victim && pending_lazy>0 ⇒ wait-for-reaper step
  (evict.c:789-800); no victim && pending_lazy==0 ⇒ EVICT_FAIL; then
  blessed-escape: if blessed_blocked && mem_used ≤ MEM + MEM/4 ⇒ EVICT_OK,
  commands proceed (evict.c:806-820, EVICTION_OVERUSE_DIVISOR evict.c:42).

### LazyReaper

- **reap**: pending_lazy > 0 ⇒ mem_used -= pending_lazy, pending_lazy = 0
  (bio thread completing dbAsyncDelete frees; observed at evict.c:767-771 and
  evict.c:796-800 polls).

## 6. Invariant ladder (lowest lemma first; prove in declaration order)

    L1 pool_shape:      pool idle ascending; empty ⇒ idle==0; dbid < DBS;
                        key ∈ {-1..KEYS-1}                       // evict.c:185-207, 650-654 (C7)
    L2 expires_consistent: k.in_exp ⇒ k.alive && k.expire != NONE
                        // setExpireByLink db.c:2914-2950, removeExpire db.c:2876-2889,
                        //   dbGenericDelete db.c:913+           (feeds C2)
    L3 mem_accounting:  mem_used == Σ size of alive keys − (Σ size handed to reaper
                        already reaped); pending_lazy ≤ Σ size of dead-but-unreaped
                        // db.c:3007-3014, evict.c:395-435       (feeds C6)
    L4 lru_discipline:  k.lru ≤ now; idle estimates wrap-safe (mod 2^LRU)
                        // evict.c:60-91, db.c:334-340           (C8)
    L5 evict_validated: Evictor deletes k only in a transition where k.alive &&
                        !k.blessed hold *at that transition* (fresh revalidation;
                        ghost_deleted witness shows ghosts are skipped, not deleted)
                        // evict.c:647, evict.c:663-673          (C5, C9)
    L6 expired_unobserved: !observed_expired — no read returns a value for a key
                        with now > expire                         // db.c:325, 3135-3205 (C1)
    L7 deleted_unreachable: dead key never becomes alive except via Client.create
                        (which resets all fields); lookup of dead key is MISS
                        // db.c:2978-3026                        (C2)
    L8 cycle_terminates: every daemon cycle ends with budget==0 ⇒ timelimit_exit
                        ∨ all dbs swept; cur_db advances mod DBS across cycles
                        // expire.c:384, 399, 497-507            (C3)
    L9 evict_quiescent: evict_timer==0 ∧ pending_lazy==0 ∧ Evictor idle ⇒
                        mem_used ≤ MEM ∨ no evictable key exists
                        ∨ mem_used ≤ MEM + MEM/4 (blessed escape, exactly best-effort)
                        // evict.c:787, 806-820                  (C6)
    L10 eventual_expire (leads_to): exists expired key  ⇒  ◇ no expired key
                        // expire.c:384-508 under daemon fairness (C4)
                        // exhaust-encoded twin: "a key expired for > KEYS*DBS
                        //   daemon steps" is unreachable

Ladder note (cookbook §3): L1-L4 are structural enablers; L5-L9 are the safety
claims; L10 last. Each lemma must prove before the ones above consume it.

## 7. Variants (each with expected verdict)

    V1 no_passive_gate       // expireIfNeeded returns VALID always (db.c:3153-3155 cut)
        expect: L6 FAIL — read observes expired-live key. Counterexample should be
        2 transitions: create-with-TTL, tick, read.
    V2 pool_no_revalidate    // select deletes by pooled id without alive/blessed
                             //   recheck (evict.c:647,663 cut)
        expect: L5 FAIL — ghost delete of a re-created key with fresh TTL
        (ghost_deleted witness fires, victim dead at delete time). This is the
        bug the revalidation exists for.
    V3 no_lazyfree_repoll    // evict.c:767-771 early-exit cut: evictor never sees
                             //   reaper progress mid-loop
        expect: L9 FAIL or over-eviction witness (more keys dead than needed to
        reach MEM) — documents why the 16-key poll exists.
    V4 fast_gate_off         // fast cycle allowed without timelimit_exit/stale
                             //   (expire.c:337-346 cut)
        expect: all PASS — the gate is a CPU-throttle heuristic, not safety;
        serves as the negative control proving the claims aren't vacuous.
    V5 blessed_no_escape     // evict.c:806-820 tolerance cut: EVICT_FAIL while
                             //   blessed keys hold the memory
        expect: L9-weakened FAIL (mem_used > MEM at quiescence with only blessed
        keys) — pins the overuse semantics exactly; the model's L9 must be the
        *with-escape* form.

## 8. Sizing estimate

Per-claim reachable-state estimates (recon §8, derivation there):

| Lemmas | Procs | Est. states | Tier |
|--------|-------|-------------|------|
| L1, L5 | Evictor + 1 Client | ~1e5-2e6 | exhaust |
| L2, L6, L7 | 2 Clients + Daemon | ~1e5-1e6 | exhaust |
| L3, L9 | Evictor + Client + Reaper | ~1e6-5e6 | exhaust, prove fallback |
| L4 | 2 Clients + Daemon | ~1e5 | exhaust |
| L8 | Daemon | ~1e4 | exhaust |
| L10 | Client + Daemon | ~1e6 | exhaust (bounded twin) + prove (leads_to) |

Full model at brief params (POOL=8, DBS=3, KEYS=6): raw product ≈ 6e16
(recon §8) but reachable-from-init ≈ 1e5-5e6 ⇒ **exhaust tier** with
`--max-states 300000` smoke, 20M ceiling; prove tier
(`DANGER_PROVE_WORK=1000000000`) reserved for L10 and any lemma outgrowing
the exhaust ceiling. Smoke params for syntax turns: KEYS=3, DBS=2, POOL=4.

Commands:

    # syntax turns
    cd ~/danger && ./target/release/danger fast danger/redis_expireevict.dg

    # smoke exhaust
    bash port/run-model.sh expireevict -- --max-states 300000

    # full exhaust
    cd ~/danger && nice -n 10 DANGER_STATE_MEMORY_MB=8192 \
      ./target/release/danger check danger/redis_expireevict.dg -- --max-states 20000000

    # prove tier (L10 first)
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
      ./target/release/danger prove danger/redis_expireevict.dg
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
      ./target/release/danger prove danger/redis_expireevict.dg --only eventual_expire

    # variants (expect per §7)
    for v in no_passive_gate pool_no_revalidate no_lazyfree_repoll fast_gate_off blessed_no_escape; do
      nice -n 10 ./target/release/danger check danger/redis_expireevict.dg --variant $v
    done

## 9. Modeled away (mirrors recon §7, named for the model header)

Subexpires; replication roles + expireSlaveKeys; cluster ASM migration;
propagation payloads/execution units; notifications and EMA stats (stale-perc
kept 3-valued); real time (ticks + counter budgets); allocator fidelity
(abstract units, zero overhead); kvstore cursor internals (fair-sweep
abstraction); RANDOM policies and volatile-ttl scoring (LRU pool path only);
tenacity curve (constant); nested-command expire suppression; client eviction
and OOM command rejection; pause actions (env boolean, default unpaused).

DESIGN-COMPLETE
