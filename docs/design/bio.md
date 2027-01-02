# Design — Redis bio: background I/O threads + lazyfree (`danger/redis_bio.dg`)

**status:** design-complete · **target:** `danger/redis_bio.dg` · **recon:** `docs/recon/bio.md` (RECON-COMPLETE)
**sources:** `redis/src` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: one bio worker queue (the lazyfree worker) with its mutex/cond,
per-type pending counters, submit from concurrent producers, the worker's
unlock-during-processing loop, the fused completion-request mechanism (comp
list + main-thread callback drain), `bioDrainWorker`, the lazyfree submission
gate + refcount word, and the `lazyfree_objects`/`lazyfreed_objects` accounting.

Named abstractions (each a deviation from source, with the reason):

1. **One worker, two job kinds.** Three workers/queues exist (bio.c:66-73), but
   queues are independent (separate mutexes); cross-worker interaction is nil.
   The lazyfree worker's queue carries `BIO_LAZY_FREE` + `BIO_COMP_RQ_LAZY_FREE`
   (bio.c:59-67) — enough to exercise FIFO, counters, drain, and comp-rq. The
   AOF worker's two-counter read (`bioHasPendingAofFsyncJobs`, bio.c:388-395) is
   a variant, not the core model.
2. **`BIO_LAZY_FREE` job kinds folded into one.** `lazyfreeFreeObject`
   (lazyfree.c:14-19) and `lazyfreeFreeKvs` (lazyfree.c:24-48) differ only in
   the freed-unit count (1 vs `numkeys`) and in whether a refcount word is
   touched; the model job record carries `n ∈ {1, K}` and an `obj` field that
   is `none` for KVS jobs (detached containers have no refcount word).
3. **Cond variables → `lock … until`.** `pthread_cond_wait` (bio.c:290, 403)
   folds into Danger's `lock q = queue until <pred>` (linear_queue.dg idiom);
   the signals (bio.c:191, 371) are subsumed — waiters recheck the predicate
   under the mutex.
4. **The pipe and event loop vanish.** The worker's pipe write (bio.c:358) and
   the readable-event registration (bio.c:156-157) are notification glue
   (recon §6.2). The model's comp-reader proc drains `bio_comp_list` under
   `bio_mutex_comp` exactly as `bioPipeReadJobCompList` does (bio.c:442-459).
5. **Callback payloads are ghost flags.** `kvsAsyncFreeDoneCB` (db.c:1348-1353)
   and `asmBackgroundTrimDoneCB` (cluster_asm.c:3490) become a per-comp-rq
   `fired` ghost; client blocking/unblocking (db.c:1335-1344) is not modeled.
6. **Refcount word is plain, guarded by assumption.** `robj.refcount` is a
   22-bit non-atomic bitfield (object.h:99-118). The model keeps it a plain
   word and *asserts* the discipline the source establishes structurally
   (`protectClientReplyObjects`, IO-thread deferral — recon §6.7): only the
   main-thread procs and the bio worker write it, and the bio worker writes it
   only for objects the submitter proved `refcount == 1` (lazyfree.c:219).
   `OBJ_SHARED_REFCOUNT` objects (object.c:148-151) are a variant, not the
   core: the gate excludes them by construction.
7. **Effort → boolean.** `lazyfreeGetFreeEffort` + threshold (lazyfree.c:131,
   137-211, 219) collapse to a nondeterministic `big` chosen at submit time.
8. **`lazyfreeResetStats` excluded** (lazyfree.c:122-125) so the cumulative
   NoLeak claim is well-formed (recon §6.15).
9. **Job identity by sequence number.** C has no seq; the model tags each job
   with a monotone per-worker `seq` assigned under the mutex at submit — the
   ghost needed to state FIFO and CompAfterComplete. `seq` order == list order
   by construction (tail-append under the mutex, bio.c:189).

## 1. Params

    param PRODUCERS: usize = 2;   // main-thread submitters (db delete, flush, set/zset store frees: db.c:762,957, t_set.c:3661,3673, t_zset.c:3753)
    param OBJS:      usize = 3;   // distinct objects; projection to 5 per brief
    param QCAP:      usize = 3;   // FIFO ring capacity (array-packed per brief)
    param JOBS_EACH: usize = 2;   // max submissions per producer (bounds total jobs ≤ 4)
    param K:         usize = 2;   // KVS batch size domain {1..K} (kvstoreSize, lazyfree.c:341)
    param REFMAX:    usize = 2;   // refcount domain 1..REFMAX (gate needs exactly 1)

Model blocks:

    model        { PRODUCERS = 2; OBJS = 3; QCAP = 3; JOBS_EACH = 2; K = 2; REFMAX = 2;
        constraint PRODUCERS == 2; constraint OBJS <= 5; constraint QCAP <= 4;
        constraint JOBS_EACH <= 3; constraint K <= 2; constraint REFMAX == 2; }
    model smoke  { ...same... }                          // exhaust default
    model wide   { PRODUCERS = 2; OBJS = 5; QCAP = 4; JOBS_EACH = 3; ... }  // prove-tier projection
    model audit  { PRODUCERS = 2; OBJS = 2; QCAP = 2; JOBS_EACH = 2; K = 1; ... }  // reduced for `danger audit`

`PRODUCERS` and `REFMAX` are pinned by constraint: two concurrent submitters
suffice to race the queue; the refcount gate only needs to distinguish 1 from
>1. Growth is projection-only after the ladder proves (§7).

## 2. Shared state

    // The worker queue: ring buffer as an array + head/len, ONE mutex (bio.c:68-73)
    shared q: Mutex<{ buf: [Job; QCAP], head: usize, len: usize,
                      counter_free: usize, counter_comp: usize }>
    // Job = { kind ∈ {FREE, FREE_KVS, COMP}, seq: usize, obj: usize (0 = none), n: usize }
    // counter_* == bio_jobs_counter[BIO_LAZY_FREE / BIO_COMP_RQ_LAZY_FREE] (bio.c:73)

    shared refcount: [usize; OBJS]      // plain word (object.h:104-118); 0 = freed
    shared obj_live: [bool; OBJS]       // ghost: reachable from main-thread state

    shared lazyfree_objects: usize      // redisAtomic (lazyfree.c:9)
    shared lazyfreed_objects: usize     // redisAtomic (lazyfree.c:10)

    shared comp: Mutex<{ list: [usize; QCAP], len: usize }>  // bio_comp_list + bio_mutex_comp (bio.c:75-79)
                                                            // holds comp job seqs in FIFO order

Ghosts: per-job `executed ∈ {0,1}` and `callback_fired ∈ {0,1}` (bounded by
PRODUCERS×JOBS_EACH), worker `last_deq_seq`, drain waiter `blocked_since_len`
snapshot set, per-object `submitted_count` / `decremented_count`.

## 3. Procs and transitions (each cites redis path:line)

### 3.1 `proc producer[p in 0..PRODUCERS]` — main-thread submitters

Loop ≤ JOBS_EACH times, nondeterministic choice of arm:

- **`submit_free(obj)`** — `freeObjAsync` async arm (lazyfree.c:213-226):
  *guard* `obj_live[obj] ∧ refcount[obj] == 1 ∧ big` where `big` is chosen
  nondeterministically (abstraction 7). Then, in order:
  1. `obj_live[obj] = false` — the unlink that precedes every async free
     (db.c:957-958 + `kvstoreDictSetAtLink(... NULL ...)`, db.c:959-960).
  2. `fetch lazyfree_objects += 1` — lazyfree.c:220.
  3. `lock q { if q.len < QCAP { push({FREE, seq_next++, obj, 1}); q.counter_free++ } }`
     — bio.c:185-193 (`listAddNodeTail` bio.c:189, counter++ bio.c:190).
  Queue-full arm instead drops to the sync path below (bounded-queue
  abstraction; C lists are unbounded — named: QCAP bounds pending depth, the
  contention the model explores is unchanged).
- **`submit_sync(obj)`** — the `else` arm: `decrRefCount(obj)` inline
  (lazyfree.c:223 → object.c:650-697): assert `refcount[obj] > 0`
  (object.c:654-657 panic), `refcount[obj] -= 1`.
- **`incr_ref(obj)`** — main-thread retain (object.c:636-648): guard
  `obj_live[obj] ∧ refcount[obj] < REFMAX`; `refcount[obj] += 1`. Races the
  gate check of other producers — this is what makes RefcountSafe non-vacuous.
- **`submit_kvs()`** — `emptyDbDataAsync` (lazyfree.c:336-344): pick `n ∈ 1..K`;
  `fetch lazyfree_objects += n` (lazyfree.c:341), then
  `lock q { push({FREE_KVS, seq_next++, 0, n}); q.counter_free++ }`
  (bio.c:185-193 via bioCreateLazyFreeJob lazyfree.c:342). Models the
  FLUSHALL-async single-job batch (db.c:1425-1427 context).
- **`submit_comp()`** — `bioCreateCompRq` (bio.c:210-231):
  `lock q { push({COMP, seq_next++, 0, 0}); q.counter_comp++ }` (bio.c:230 →
  185-193). Used after `submit_kvs` by the flush/trim flows (db.c:1426,
  cluster_asm.c:3490) — the producer may choose this arm only after at least
  one of its own FREE submissions, to keep CompAfterComplete interesting.
- **`drain_wait()`** — `bioDrainWorker` (bio.c:398-406): snapshot
  `blocked_set = {seqs currently in q.buf}`, then
  `lock q = queue until q.len == 0 { }`; on exit set ghost `drain_released`.

### 3.2 `proc worker` — `bioProcessBackgroundJobs` (bio.c:261-373)

Three transitions; the split **is** the unlock-during-processing interleaving
(bio.c:294-298):

- **`take`**: `lock q = queue until q.len > 0 { job := q.buf[q.head] }` —
  bio.c:288-294 (`cond_wait` 290, `listFirst` 294) + the unlock at bio.c:298.
  `job` is a proc-local; the node stays in the ring.
- **`process`** (no lock):
  - `FREE`: assert `refcount[job.obj] == 1` (the gate's postcondition,
    lazyfree.c:219); `refcount[job.obj] = 0` — `decrRefCount` free at 0
    (lazyfree.c:16 → object.c:659); ghost `decremented_count[job.obj]++`;
    `fetch lazyfree_objects -= 1; fetch lazyfreed_objects += 1` —
    lazyfree.c:17-18.
  - `FREE_KVS`: `fetch lazyfree_objects -= job.n; fetch lazyfreed_objects += job.n`
    — lazyfree.c:43-44 (`numkeys` read at lazyfree.c:40 is the same detached
    size the submitter counted, lazyfree.c:341).
  - `COMP`: `lock c = comp { c.list[c.len++] = job.seq }` — bio.c:354-356;
    the pipe write (bio.c:358) is abstraction 4.
  - ghost `executed[job]++`, `last_deq_seq := job.seq`.
- **`finish`**: `lock q { pop head; q.len--; if job.kind == COMP { q.counter_comp-- } else { q.counter_free-- } }`
  — bio.c:368-371 (`listDelNode` 369, counter-- 370; the popped node must be
  the same node `take` read — assert `q.buf[q.head].seq == job.seq`, validating
  that `listDelNode(ln)` removes the taken node).

### 3.3 `proc comp_reader` — `bioPipeReadJobCompList` (bio.c:431-459)

- **`drain_comp`**: `lock c = comp until c.len > 0 { snapshot := c.list; c.len := 0 }`
  — the list swap under `bio_mutex_comp` (bio.c:442-447); then, in FIFO order,
  for each seq: ghost `callback_fired[seq]++` — bio.c:449-459. Callback
  payloads (client unblock) are ghost (abstraction 5).

## 4. Invariant ladder (lowest lemma first)

Prove in declaration order; each uses only lemmas below it (cookbook §3).

### L1 `counter_consistent` (bottom)

    invariant counter_consistent {
        // whenever the queue mutex is free: counters mirror ring contents
        q.counter_free == count of {FREE, FREE_KVS} jobs in q.buf[0..q.len)  ∧
        q.counter_comp == count of COMP jobs in q.buf[0..q.len)
    }

**Proof plan:** increment at submit under the lock (bio.c:190) and decrement
bundled with pop under the lock (bio.c:369-370) are the only writers.

### L2 `no_loss_no_dup`

    invariant no_loss_no_dup {
        ∀ job. executed[job] ≤ 1  ∧
        (∀ o. decremented_count[o] ≤ submitted_count[o])
    }

**Proof plan:** single consumer; `take` reads the head and `finish` pops that
same node before the next `take` (worker is one proc); L1.

### L3 `fifo`

    invariant fifo {
        // worker dequeue seqs strictly increase
        ∀ consecutive dequeues a before b. a.seq < b.seq   // via worker.last_deq_seq
    }

**Proof plan:** tail-append under the mutex (bio.c:189) vs head-pop
(bio.c:294, 369); seq assigned at append under the same lock (abstraction 9).

### L4 `refcount_safe`

    invariant refcount_safe {
        // bio decr only on unreachable refcount-1 objects; no underflow; no double-free
        (∀ o. refcount[o] = 0 ⇒ ¬obj_live[o])  ∧
        (∀ o. obj_live[o] ⇒ refcount[o] ≥ 1)  ∧
        (worker in process(FREE,o) ⇒ refcount[o] == 1 ∧ ¬obj_live[o])
    }

**Proof plan:** submission gate (lazyfree.c:219) + unlink-before-submit
(db.c:957-960) + assumption 6 (no IO/module-thread writer). The
object.c:654-657 underflow panic is an `assert!` in `submit_sync`/`process`.

### L5 `no_leak` (accounting)

    invariant no_leak {
        lazyfree_objects ≥ 0  ∧  lazyfreed_objects ≤ submitted_units_total  ∧
        (q.len == 0 ∧ worker idle ⇒ lazyfree_objects == 0 ∧ lazyfreed_objects == submitted_units_total)
    }

**Proof plan:** submit-side `fetch += n` before enqueue (lazyfree.c:220, 341)
matched by worker-side `fetch -= n` / `fetch += n` in `process`
(lazyfree.c:17-18, 43-44) + L2 (each job processed exactly once).

### L6 `drain_release` 

    invariant drain_release {
        drain_released[p] ⇒ every seq in blocked_set[p] has executed
    }

**Proof plan:** `until q.len == 0` + in-flight node stays linked
(bio.c:294-298) + pop only after `process` (bio.c:369); L3.

### L7 `comp_after_complete` (top safety)

    invariant comp_after_complete {
        ∀ seq. callback_fired[seq] ≥ 1 ⇒
            (∀ j. j.seq < seq ∧ j on this worker ⇒ executed[j] == 1)  ∧
        ∀ seq. callback_fired[seq] ≤ 1
    }

**Proof plan:** comp item enters `comp.list` only when the worker `process`es
the COMP job (bio.c:354-356), which L3 orders after all earlier-seq jobs; the
reader drains FIFO (bio.c:449-459); L2 for the ≤ 1.

### L8/L9 liveness (proved after the safety ladder)

    leads_to job_completes: submitted(j) ~> executed(j) == 1
        [fair on worker.take / worker.process / worker.finish]
    leads_to drain_terminates: (blocked ∧ no further submits) ~> drain_released
        [same fairness]

**Proof plan:** weak fairness on the worker loop + `until q.len == 0`
recheck; producers bounded by JOBS_EACH so "no further submits" is reachable.

## 5. Variants with expected verdicts

    variant lifo_bug;          // worker finish pops the tail instead of the head
    variant early_pop_bug;     // worker pops the node BEFORE process (node gone while processing)
    variant double_decr_bug;   // worker runs decrRefCount twice for a FREE job
    variant shared_free_bug;   // submit_free gate drops the refcount==1 conjunct (lazyfree.c:219 violated)
    variant skip_account_bug;  // submit path omits fetch lazyfree_objects += n
    variant comp_direct_bug;   // worker hands comp item to comp.list without FIFO position (jump the queue)

Expected verdicts (`expect` lines in the model header):

    expect []                 => pass;                              // full ladder, smoke block
    expect [lifo_bug]         => violates fifo;                     // and comp_after_complete
    expect [early_pop_bug]    => violates drain_release;            // drain can release while processing
    expect [double_decr_bug]  => violates refcount_safe;            // underflow assert / dec 0-object
    expect [shared_free_bug]  => violates refcount_safe;            // bio decr on refcount>1 reachable object
    expect [skip_account_bug] => violates no_leak;                  // lazyfree_objects underflows
    expect [comp_direct_bug]  => violates comp_after_complete;

## 6. Ghost/aux table

| ghost | type | purpose | constrained |
|---|---|---|---|
| `seq_next` | usize | next per-worker seq (abstraction 9) | monotone, ≤ PRODUCERS×JOBS_EACH |
| `executed[job]` | u8 | per-job handler-run count | ≤ 1 (L2) |
| `callback_fired[seq]` | u8 | per-comp-rq callback count | ≤ 1 (L7) |
| `last_deq_seq` | usize | worker dequeue history (L3) | — |
| `blocked_set[p]` | seq set (≤ QCAP) | drain snapshot at block time (L6) | ⊆ seqs in ring at snapshot |
| `submitted_count[o]` / `decremented_count[o]` | u8 | per-object submit/decr totals | dec ≤ sub (L2) |
| `submitted_units_total` | usize | Σ n over all submissions (L5) | — |
| `obj_live[o]` | bool | reachability from main-thread state | transitions only in producer procs |

## 7. Sizing estimate (exhaust vs prove)

### 7.1 State-space product (smoke block)

| field | domain | count |
|---|---|---|
| ring `buf` | ≤ QCAP=3 slots × (3 kinds × (OBJS+1) obj × K n) ≈ 24 per slot, len ≤ 3, submissions ≤ 4 total | ≈ 24³ ≈ 14k worst, ≤ ~500 after submit-bound pruning |
| counters | definitional given L1 | 1 |
| `refcount[OBJS]` | {0..REFMAX}³ | 27 |
| `obj_live` | 2³ | 8 |
| lazyfree atomics | (0..4)² | 25 |
| comp list | len ≤ 2, FIFO of comp seqs | ~8 |
| program counters | 2 producers × ~5, worker 3, reader 2 | ≈ 2⁷ |
| ghosts | mostly definitional | small factor |

Worst-case product ≈ 500 × 27 × 8 × 25 × 8 × 128 ≈ **28M**; with L1
definitional pruning, submit bounds, and job-must-reference-live-object
constraints the reachable set projects to **~10–30k states per claim** —
matches the brief's ~30k estimate.

### 7.2 Tier recommendation

- **Exhaust tier (smoke block, default):** `bash port/run-model.sh bio --
  --max-states 250000` with `DANGER_STATE_MEMORY_MB=8192`,
  `DANGER_CHECK_THREADS=4`, `nice -n 10`. Expected to settle C1–C7 (L1–L7)
  exhaustively at ~30k states.
- **Liveness (L8/L9):** `leads_to` + `fair` claims run in the same exhaust
  pass if the engine admits them; otherwise per-claim
  `danger check F --only job_completes`.
- **Prove tier (wide block + full bundle):** the brief directs prove for FIFO +
  released-when-done if the projection stays < 2^21. Smoke projects ~2^15;
  wide (OBJS=5, QCAP=4, JOBS_EACH=3) projects ≈ 2^19–2^20 — under the 2^21
  bar, so: `cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000
  ./target/release/danger prove danger/redis_bio.dg`. Seed facts, if needed,
  go in `danger/redis_bio.proof` (a `.dg` seed is silently ignored — cookbook
  §3).
- Syntax turns with `danger fast danger/redis_bio.dg` before any full check.

DESIGN-COMPLETE
