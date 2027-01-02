# Recon — Redis bio: background I/O threads + lazyfree (`src/bio.c` + `src/lazyfree.c`)

**status:** recon-complete · **target:** bio · **model target:** `danger/redis_bio.dg`
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git log --oneline -1` in the checkout)
**brief:** `port/briefs/bio.txt` (wave-1 subsystem)

**Brief-name → pinned-source mapping (the brief predates this pin):**
- `bioWaitStepOfType` / `bioCreateFuseEdge` do **not exist** at this pin. The waiter
  mechanisms that do exist are `bioDrainWorker` (bio.c:398) and the completion-request
  mechanism `bioCreateCompRq` + fused `BIO_COMP_RQ_*` job types (bio.c:210, bio.h:26-29).
  The brief's "newer fused-mode queue" is exactly this: completion-request jobs are
  *fused into the same per-worker job queue* as the work they complete
  (`bio_job_to_worker[]`, bio.c:59-67).
- `lazyFreeDatabase` / `lazyFreeSlotsObjects` do **not exist** at this pin. Their
  current form is `emptyDbAsync` (lazyfree.c:312) → `emptyDbDataAsync`
  (lazyfree.c:336) → `lazyfreeFreeKvs` (lazyfree.c:24).
- `src/lazyfree.h` does not exist; lazyfree declarations live in `src/server.h`.

## Summary bullets

- Three worker threads, each owning one FIFO job queue protected by
  `bio_mutex[worker]` + `bio_newjob_cond[worker]` (bio.c:68-73); job *types* map
  onto workers (bio.c:59-67, bio.h:21-30), so a queue holds jobs of several types
  (e.g. the AOF worker carries `BIO_AOF_FSYNC`, `BIO_CLOSE_AOF`,
  `BIO_COMP_RQ_AOF_FSYNC`). Per-worker FIFO (older first) is a documented design
  guarantee (bio.c:23-27).
- The worker loop's critical interleaving: it takes the queue head **and unlocks
  the mutex while processing** (bio.c:294-298), then relocks to
  `listDelNode` + `bio_jobs_counter[job_type]--` + `pthread_cond_signal`
  (bio.c:368-371). The node stays linked during processing, so pending counters
  and drain waiters observe in-flight jobs as still-pending.
- Waiter release mechanism #1: `bioDrainWorker` waits under the worker mutex until
  the *whole worker queue* is empty (bio.c:398-406); used before AOF rewrite
  switches (aof.c:3389) and on AOF config changes (config.c:3540).
- Waiter release mechanism #2: `bioCreateCompRq` (bio.c:210-231) enqueues a
  completion-request job on the same worker queue; the worker rewrites it into
  `bio_comp_list` under `bio_mutex_comp` and pokes a non-blocking pipe
  (bio.c:348-360); the main thread's `bioPipeReadJobCompList` swaps the list under
  `bio_mutex_comp` and fires callbacks FIFO (bio.c:431-459). Used by blocking
  async FLUSH (db.c:1425-1427) and cluster-ASM background trim
  (cluster_asm.c:3490). FIFO per worker ⇒ the callback fires only after every
  job submitted before the comp-rq on that worker has completed.
- Lazyfree submission gate: `freeObjAsync` lazy-frees only when
  `free_effort > LAZYFREE_THRESHOLD && obj->refcount == 1` (lazyfree.c:219);
  otherwise it `decrRefCount`s inline (lazyfree.c:223). The refcount word is a
  plain 22-bit bitfield (`OBJ_REFCOUNT_BITS`, object.h:99-101; struct redisObject
  object.h:104-118) — **not atomic**; `incrRefCount`/`decrRefCount` are plain
  read-modify-write (object.c:636-697). Cross-thread safety is *structural*, not
  atomic: the bio thread only ever touches an object whose last reference was
  provably dropped on the submitting thread.
- Lazyfree accounting: `lazyfree_objects` incremented by the *submitter* before
  enqueue (lazyfree.c:220, 341, 351, 363, 374, 384, 397), decremented by the
  *worker* inside each free_fn (lazyfree.c:17, 43, 60, 69, 80, 92, 104);
  `lazyfreed_objects` incremented in the same critical section (e.g.
  lazyfree.c:18, 44). Both are `redisAtomic size_t` (lazyfree.c:9-10) read
  lock-free by INFO (server.c:6990-6991) and by the eviction spin (evict.c:796
  via bioPendingJobsOfType — actually the counter path, see §4).

## 1. Structures (model state and its C correspondents)

| model field | source | cited |
|---|---|---|
| job queue (FIFO ring, array-packed) per worker | `list *bio_jobs[BIO_WORKER_NUM]` | bio.c:71; init bio.c:135-140 |
| queue mutex + cond per worker | `bio_mutex[]`, `bio_newjob_cond[]` | bio.c:69-70 |
| per-type pending counter | `unsigned long bio_jobs_counter[BIO_NUM_OPS]` | bio.c:73 |
| job record: `{kind, seq, obj_id, n}` | `union bio_job` (tag first member in every arm) | bio.c:90-117; free arm bio.c:106-110; comp arm bio.c:111-116 |
| type→worker map (fused comp-rq types) | `bio_job_to_worker[]` | bio.c:59-67; enum bio.h:21-30 |
| completion response list + its mutex | `bio_comp_list`, `bio_mutex_comp` | bio.c:75-79, init bio.c:141-142 |
| wakeup pipe (notification glue) | `job_comp_pipe[2]` | bio.c:80, created bio.c:149 |
| comp item `{fn, arg, ptr}` | `struct bio_comp_item` | bio.c:82-86 |
| object refcount word (22-bit, plain) | `struct redisObject.refcount` | object.h:99-118 |
| shared-object sentinel | `OBJ_SHARED_REFCOUNT` (immutable refcount) | object.h:100; honored object.c:640-641, 651-652; set object.c:148-151 |
| lazyfree pending/freed atomics | `redisAtomic size_t lazyfree_objects, lazyfreed_objects` | lazyfree.c:9-10 |
| free-effort threshold | `LAZYFREE_THRESHOLD` = 64 | lazyfree.c:131 |
| callback payload (client id / trim job) | `bioCreateCompRq(func, user_data, user_ptr)` | bio.c:210-231; db.c:1426; cluster_asm.c:3490 |

## 2. Interaction surface (every interleaving point where model-able state crosses threads)

1. **Submit** — `bioSubmitJob` (bio.c:185-193): caller (main thread, or module
   thread under GIL — folded into main, see §6) takes `bio_mutex[worker]`,
   `listAddNodeTail`, `bio_jobs_counter[type]++`, `pthread_cond_signal`, unlock.
   Submissions from multiple producers are serialized by the mutex; tail-append
   vs worker head-pop is the FIFO edge.
2. **Worker take** — `bioProcessBackgroundJobs` (bio.c:288-300): lock; if queue
   empty `pthread_cond_wait` (bio.c:289-291); `ln = listFirst` (bio.c:294);
   **unlock before processing** (bio.c:298). The in-flight job's node remains
   linked — this is the load-bearing interleaving for drain/pending observers.
3. **Worker process** (lock-free) — dispatch on `job->header.type`
   (bio.c:302-362): `BIO_LAZY_FREE` runs `free_fn` (bio.c:338-339), i.e.
   `lazyfreeFreeObject` (lazyfree.c:14-19) or `lazyfreeFreeKvs` (lazyfree.c:24-48);
   `BIO_COMP_RQ_*` allocates a `bio_comp_item`, appends to `bio_comp_list` under
   `bio_mutex_comp` (bio.c:354-356), writes 1 byte to the pipe (bio.c:358-360).
4. **Worker finish** — relock (bio.c:368), `listDelNode(bio_jobs[worker], ln)`
   (bio.c:369), `bio_jobs_counter[job_type]--` (bio.c:370), `pthread_cond_signal`
   (bio.c:371). Deletion and decrement are atomic w.r.t. other mutex holders.
5. **Pending readers** — `bioPendingJobsOfType` (bio.c:376-385) reads
   `bio_jobs_counter[type]` under the worker mutex; called from the eviction
   spin (evict.c:796), AOF fsync-in-progress test (aof.c:1247), INFO
   (server.c:7052). `bioHasPendingAofFsyncJobs` (bio.c:388-395) reads *two* type
   counters under one lock hold (aof.c:1473).
6. **Drain waiter** — `bioDrainWorker` (bio.c:398-406): `while
   (listLength(bio_jobs[worker]) > 0) pthread_cond_wait(...)`. Woken by both the
   submit signal (bio.c:191) and the finish signal (bio.c:371); the predicate
   recheck under the mutex subsumes spurious wakeups. Callers: aof.c:3389,
   config.c:3540.
7. **Comp handoff to main thread** — worker appends under `bio_mutex_comp`
   (bio.c:354-356); main-thread `bioPipeReadJobCompList` locks the same mutex and
   swaps `bio_comp_list` for a fresh list (bio.c:442-447), then fires callbacks
   in list order without the lock (bio.c:449-459).
8. **Lazyfree atomics** — submitter-side `atomicIncr(lazyfree_objects, N)`
   *before* enqueue (lazyfree.c:220 for single object, lazyfree.c:341 for a
   whole DB's `kvstoreSize(keys)`); worker-side `atomicDecr` + `atomicIncr` of
   `lazyfreed_objects` with the *same* N (lazyfree.c:17-18; lazyfree.c:40-44 with
   `numkeys = kvstoreSize(da1)`). INFO reads both without any lock
   (server.c:6990-6991); `lazyfreeResetStats` zeroes only `lazyfreed_objects`
   (lazyfree.c:122-125).
9. **Refcount word crossing** — main thread `incrRefCount`/`decrRefCount`
   (object.c:636-648, 650-697) vs bio-thread `decrRefCount` inside
   `lazyfreeFreeObject` (lazyfree.c:16). `decrRefCount` panics on
   `refcount <= 0` (object.c:654-657) and frees at 0 (object.c:659+). The only
   protection is the submission gate (lazyfree.c:219) plus
   `protectClientReplyObjects` (lazyfree.c:233-306), which duplicates any
   reply-buffer string refs (pausing IO threads, lazyfree.c:247-252) before
   `emptyDbAsync` hands the old kvstores to the bio thread (lazyfree.c:328-330).
   IO-thread-queued object frees are funneled back to the main thread via
   `freeClientIODeferredObjects` (networking.c:1905-1913; called iothread.c:237,
   668, lazyfree.c:302).
10. **DB swap before async free** — `emptyDbAsync` (lazyfree.c:312-333) replaces
    `db->keys/expires/subexpires/stream_idmp_keys/blessed_keys` with fresh
    containers *on the main thread*, then detaches the old ones into a single
    `lazyfreeFreeKvs` job (lazyfree.c:330-331 → 336-344). After the swap, only
    the bio worker touches the detached containers.

## 3. Job-queue path (→ claims FIFO, NoLossNoDup, CounterConsistent)

- FIFO is per **worker queue**, not per type: head-pop `listFirst` (bio.c:294)
  vs tail-append `listAddNodeTail` (bio.c:189), single consumer per queue
  (bio.c:24-27 documents older-first). The AOF worker queue interleaves three
  types; the model needs only the lazyfree worker's queue (types `BIO_LAZY_FREE`
  + `BIO_COMP_RQ_LAZY_FREE`) to exercise the same machinery.
- No loss: every submitted node is popped exactly once (single consumer; delete
  only at bio.c:369 with the same `ln` taken at bio.c:294). No duplication:
  `listDelNode` under the mutex before the loop re-checks the head.
- Counter consistency: increment at submit (bio.c:190) and decrement bundled
  with the node deletion (bio.c:369-370) are both inside `bio_mutex[worker]`
  critical sections ⇒ at any mutex-observed state,
  `bio_jobs_counter[t] == #nodes of type t in bio_jobs[worker]`. The in-flight
  job is counted until `listDelNode`, so "pending" includes "processing".
- **Claim FIFO**: per worker, dequeue sequence numbers are strictly increasing.
- **Claim NoLossNoDup**: every submitted job executes its handler exactly once
  (ghost per-job executed-count ≤ 1; submitted == executed at quiescence).
- **Claim CounterConsistent**: `counter[t] == queued[t]` at all states where the
  mutex is free.

## 4. Waiter paths (→ claims DrainRelease, CompAfterComplete, liveness)

- `bioDrainWorker` (bio.c:398-406) releases only when the whole queue is empty.
  Because in-flight nodes stay linked (bio.c:294-298), release ⇒ the job that
  was in flight at any point has also finished. The aof.c:3389 caller relies on
  exactly this before switching AOF state.
- `bioCreateCompRq` (bio.c:210-231) inherits FIFO: the comp-rq job is processed
  after every job enqueued before it on the same worker; the callback fires
  later on the main thread (bio.c:449-459) but *after* the worker processed the
  marker. db.c:1425-1427 blocks the client (`blockClientForAsyncFlush`,
  db.c:1335-1344) and unblocks it in `kvsAsyncFreeDoneCB` (db.c:1348-1353);
  cluster_asm.c:3490 does the same for trim jobs. Callback payload is ghost data
  in the model (a fired-flag).
- **Claim DrainRelease**: a released drain waiter implies every job present in
  the queue when the waiter first blocked has completed. (Converse direction —
  drain while producers still submit may wait on later jobs too; the claim is
  one-directional.)
- **Claim CompAfterComplete**: comp callback fired ⇒ all jobs with smaller
  sequence numbers on that worker have completed; callback fires at most once
  per comp-rq.
- **Claim JobCompletes (liveness)**: under weak fairness on the worker step,
  every enqueued job eventually completes — `leads_to` with `fair` on the worker
  transitions. **Claim DrainTerminates**: if submissions stop, a blocked drain
  waiter is eventually released (same fairness premise).

## 5. Lazyfree refcount + accounting paths (→ claims RefcountSafe, NoLeak)

- Submission gate (lazyfree.c:219): `free_effort > LAZYFREE_THRESHOLD &&
  obj->refcount == 1`. Callers unlink the object from the DB first; the
  db.c:943-957 async delete path explicitly `decrRefCount`s *before*
  `freeObjAsync` so the refcount is exactly 1 at the gate (db.c:943-944
  comment). Other producers: db.c:762, t_set.c:3661, t_set.c:3673,
  t_zset.c:3753.
- Shared objects: `OBJ_SHARED_REFCOUNT` is immutable (object.c:640-641,
  651-652), so a shared object (e.g. `shared.integers`) can never be
  lazy-freed — the `refcount == 1` gate excludes it by construction
  (object.h:100, makeObjectShared object.c:148-151).
- Worker side: `lazyfreeFreeObject` does exactly one `decrRefCount`
  (lazyfree.c:16) then `atomicDecr(lazyfree_objects,1)` /
  `atomicIncr(lazyfreed_objects,1)` (lazyfree.c:17-18). DB jobs:
  `lazyfreeFreeKvs` computes `numkeys = kvstoreSize(da1)` (lazyfree.c:40) and
  dec/inc by `numkeys` (lazyfree.c:43-44), matching the submitter's
  `atomicIncr(lazyfree_objects, kvstoreSize(keys))` (lazyfree.c:341) — the
  kvstore is detached between those two reads, so both see the same size.
- The decrRefCount race the code *prevents* (named assumption, §6.7): IO
  threads defer object frees to the main thread (networking.c:1905-1913), and
  `protectClientReplyObjects` copies reply refs before async DB frees
  (lazyfree.c:233-306) — so the refcount word is only ever written by the main
  thread and by the bio worker on objects the main thread has fully released.
- **Claim RefcountSafe**: the bio worker's `decrRefCount` only runs on objects
  with `refcount == 1` that no live reference can reach; `decrRefCount` never
  underflows (the object.c:654-657 panic is unreachable); a submitted object is
  decremented exactly once per submission.
- **Claim NoLeak (accounting)**: `lazyfree_objects ≥ 0`,
  `lazyfreed_objects ≤ submitted_total`, and at quiescence (queue empty)
  `lazyfree_objects == 0 ∧ lazyfreed_objects == submitted_total` — every
  enqueued free unit is eventually freed (freed count == enqueued count at
  quiescence).

## 6. What is modeled away (each omission named)

1. **`BIO_CLOSE_FILE` / `BIO_AOF_FSYNC` / `BIO_CLOSE_AOF` payload effects** —
   fsync/close/page-cache-reclaim syscalls and the `aof_bio_fsync_status`,
   `aof_bio_fsync_errno`, `fsynced_reploff_pending` atomics (bio.c:304-336).
   Separate worker/queue from lazyfree; the fsynced-offset publication protocol
   belongs to the replication/AOF subsystem. The queue machinery they exercise
   is identical to the modeled queue.
2. **The wakeup pipe and event-loop registration** (bio.c:80, 149-157, 358-360,
   read loop bio.c:438) — pure notification glue. The `bio_comp_list` is the
   state; a lost pipe byte cannot lose a comp item (the reader drains whatever
   is in the list, bio.c:442-447). Non-blocking write failure is a no-op by
   design (bio.c:358-360).
3. **Thread setup** — signal masking, CPU affinity, stack sizing, titles,
   `makeThreadKillable` (bio.c:131-179, 264-273): no shared state.
4. **`bioKillThreads`** (bio.c:408-429) — crash-only path.
5. **Allocator behavior** — `zmalloc`/`zfree` of jobs and comp items
   (bio.c:197, 364, 350, 458), jemalloc tcache flush/purge (lazyfree.c:46-51):
   memory management, not protocol state.
6. **Contents of the freed structures** — `lazyfreeFreeKvs` releases kvstores,
   estore, idmp dict (lazyfree.c:36-41); collapsed to the unit count `numkeys`.
   The detached structures are single-owner, so the release loop has no
   interleaved state.
7. **`protectClientReplyObjects` + IO-thread pause machinery** (lazyfree.c:233-306;
   pauseAllIOThreads/resumeAllIOThreads) — modeled as a *named assumption*: no
   IO thread or client reply buffer holds a reference to a bio-freed object.
   The model asserts the property this machinery establishes rather than
   modeling client buffers.
8. **Module threads** — module code runs under the GIL
   (`moduleThreadHoldsGIL`, lazyfree.c:251); serialized with the main thread, so
   module-thread submitters/decrRefCounts fold into the main-thread procs.
9. **The eviction spin** (evict.c:790-804) — a best-effort bounded-time poll of
   `bioPendingJobsOfType(BIO_LAZY_FREE)` with `usleep`; it adds no
   synchronization (its only effect is giving the worker wall-clock time).
10. **INFO/latency readers** (server.c:6990-6991, 7052; evict.c:795-803 latency
    monitor) — read-only observers.
11. **Effort estimation** — `lazyfreeGetFreeEffort` (lazyfree.c:137-211) and the
    `LAZYFREE_THRESHOLD` comparison (lazyfree.c:219) collapse to a
    nondeterministic boolean `big` per object.
12. **The DB pointer swap itself** (lazyfree.c:316-327) — main-thread-only,
    single atomic step in the model; only detach-then-submit crosses threads.
13. **Encoding/type dispatch** in `decrRefCount`'s free switch
    (object.c:668-693) and kvobj metadata (object.c:670-676) — the free target
    is opaque; only the refcount word is modeled.
14. **Cond-variable wakeups as events** — `pthread_cond_signal` at bio.c:191 and
    bio.c:371 fold into the model's `lock … until` wait semantics; spurious
    wakeups are subsumed by predicate recheck under the mutex.
15. **`lazyfreeResetStats`** (lazyfree.c:122-125) — debug-only reset of the
    cumulative counter; excluded so NoLeak's cumulative claim stays well-formed.

## 7. Candidate claims (scoped, with exhaust sizing)

Per brief: small — 1 worker queue (lazyfree), 2 job kinds (FREE, COMP_RQ),
producers = 2, objects = 3 (smoke) → 5 (projection), queue cap = 3 (ring as
array), KVS batch size ∈ {1,2}, drain waiters = 1, comp-rqs ≤ 2.

| # | claim | type | cites | est. states (smoke) |
|---|---|---|---|---|
| C1 | **CounterConsistent**: `counter[t] == queued[t]` whenever the worker mutex is free | safety | bio.c:190, 369-370, 380 | ~10k |
| C2 | **NoLossNoDup**: each submitted job's handler runs exactly once | safety | bio.c:294, 338-339, 369 | ~15k |
| C3 | **FIFO**: per-worker dequeue seqs strictly increasing | safety | bio.c:24-27, 189, 294 | ~15k |
| C4 | **RefcountSafe**: bio `decrRefCount` only on refcount==1 unreachable objects; never underflows; exactly-once per submission | safety | lazyfree.c:16, 219; object.c:654-659 | ~20k |
| C5 | **NoLeak**: `lazyfree_objects ≥ 0`; `lazyfreed ≤ submitted`; at quiescence `lazyfree_objects == 0 ∧ lazyfreed == submitted` | safety (+quiescence predicate) | lazyfree.c:17-18, 43-44, 220, 341 | ~20k |
| C6 | **DrainRelease**: drain released ⇒ all jobs present at block-time completed | safety | bio.c:398-406, 294-298, 369 | ~25k |
| C7 | **CompAfterComplete**: comp callback fired ⇒ all earlier-seq jobs on the worker completed; callback fires ≤ once | safety | bio.c:210-231, 348-360, 449-459; db.c:1425-1427 | ~25k |
| C8 | **JobCompletes**: every enqueued job eventually completes (weak fairness on worker step) | `leads_to` + `fair` | bio.c:286-371 | liveness pass |
| C9 | **DrainTerminates**: submissions stopped ⇒ blocked drain waiter eventually released | `leads_to` + `fair` | bio.c:398-406 | liveness pass |

Sizing basis (state-space product, smoke): queue array ≤ 3 slots × (2 kinds × 4
obj-ids × 2 batch sizes) ≈ 16³ ≈ 4k configurations, counters definitional once
C1 holds; refcounts 3³ = 27; lazyfree atomics (0..4)² = 25; program counters ≈
2⁶ = 64. Worst-case product ≈ 170M, but submission bounds (≤ 2 jobs/producer,
≤ 4 jobs total) and job-must-reference-live-object constraints cut it to
≈ 10–30k per claim — **exhaust-feasible** per claim with
`bash port/run-model.sh bio -- --max-states 250000`. C8/C9 and the full
9-claim bundle: **prove tier**
(`cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_bio.dg`)
if the design projects < 2^21, per the brief.

RECON-COMPLETE
