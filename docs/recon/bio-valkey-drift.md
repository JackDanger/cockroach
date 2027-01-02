# Valkey drift check — bio (background I/O threads + lazyfree)

**status:** drift-complete · **subsystem:** bio · **model:** `danger/redis_bio.dg`
**valkey pin:** `cd9f4b3eaea82038df1914373461ef10e7d15afd` (verified: `git log -1` in
`/home/termag/termag/projects/redis/valkey`)
**recon of record:** `docs/recon/bio.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`,
checkout `redis/`)
**sources inspected:** `valkey/src/bio.c`, `valkey/src/bio.h`, `valkey/src/lazyfree.c`,
plus `mutexqueue.c/h`, `fifo.h`, `server.h` (robj), `object.c`, `db.c`, `io_threads.c`,
`evict.c`, `aof.c`, `config.c`, `server.c`, `scripting_engine.c`, `cluster_legacy.c`,
`cluster_migrateslots.c`, `reply_blocking.c`, `post_commit_task.c` for cross-references.

**Headline:** valkey rewrote `bio.c` around a `mutexQueue` abstraction (new sibling
`src/mutexqueue.c/h` over `src/fifo.c/h`), grew 3 workers to 6, turned
`bio_jobs_counter[]` into `_Atomic` counters updated **outside** the queue lock, turned
`bioDrainWorker` into a **per-type busy poll**, and **deleted the entire
completion-request mechanism** (`BIO_COMP_RQ_*`, `bioCreateCompRq`, `bio_comp_list`,
`bio_mutex_comp`, the wakeup pipe, `bioPipeReadJobCompList`, and the blocking
async-FLUSH protocol that consumed it). The lazyfree gate, accounting shape, and
refcount discipline survived nearly intact. **No claim is falsified for the lazyfree
worker under valkey's thread discipline → no model-body fix; header re-pinned with
provenance marks.**

## 1. FILE MAP (every file the recon cites → valkey)

| redis @ 2c5cf6d (cited) | lines | valkey @ cd9f4b3 | lines | drift |
|---|---|---|---|---|
| `src/bio.c` | 460 | `src/bio.c` | 485 | **total rewrite**: list+mutex+cond → `mutexQueue`; 3→6 workers; counters `_Atomic` and updated outside the lock; comp-rq mechanism removed; drain = per-type poll; new job types (RDB_SAVE, TLS_RELOAD, CLUSTER_SAVE, AOF-flush offload) |
| `src/bio.h` | 49 | `src/bio.h` | 62 | rewritten: 7 job types, no `BIO_COMP_RQ_*` (redis bio.h:29-31 gone), no `bioCreateCompRq` (redis bio.h:45 gone); `bioDrainWorker(int job_type)` signature changed from worker to type |
| `src/lazyfree.c` | 403 | `src/lazyfree.c` | 312 | same skeleton; `emptyDbAsync` frees 3 kvstores (redis: 5 containers incl. subexpires/stream_idmp/blessed); new free arms (tracking rax, errors rax, eval scripts, functions ctx, repl backlog, replicaKeysWithExpire, pendingReplDataBuf); `protectClientReplyObjects` **removed** (redis lazyfree.c:233-306); `OBJ_PATH_HASH` effort arm added (lazyfree.c:184-186) |
| `src/object.h` | 222 | **merged into `src/server.h`** | — | robj is `struct serverObject` (server.h:917-925); refcount still a plain bitfield (server.h:924) but `OBJ_REFCOUNT_BITS` 22→**29** (server.h:874); new `OBJ_STATIC_REFCOUNT`/`OBJ_FIRST_SPECIAL_REFCOUNT` (server.h:876-877); `OBJ_SHARED_REFCOUNT` kept (server.h:875) |
| `src/object.c` | 2052 | `src/object.c` | 2102 | small drift: incr/decrRefCount at object.c:760-794 (redis 636-697); underflow panic kept (object.c:789); shared-refcount immutability kept (object.c:764, 790); `makeObjectShared` object.c:263-266; new `OBJ_STATIC_REFCOUNT` panic in incrRefCount |
| `src/db.c` | 4166 | `src/db.c` | 3268 | large drift: `blockClientForAsyncFlush`/`kvsAsyncFreeDoneCB` and the comp-rq flush unblock (redis db.c:1335-1353, 1425-1427) **gone**; `emptyDbStructure`→`emptyDbAsync` at db.c:658-659; async delete path db.c:498-548 (freeObjAsync at 534); **new** `tryOffloadFreeObjToIOThreads` ahead of freeObjAsync (db.c:407-413); flush completion now signaled via `replyBlockingSignalFlushedDb` (db.c:824 → `post_commit_task.c:167`), a replication-ACK mechanism, not bio |
| `src/aof.c` | 4199 | `src/aof.c` | 4552 | moderate: drain callers aof.c:1428, 1935, 4217 (redis 3389); fsync-pending test aof.c:1215 (redis 1247); new appendfsync=always offload pair `bioCreateAofFsyncNotifyJob`/`bioProcessAofFlushOffload` (bio.c:277-335) with `aof_pipe` + `aof_bio_flush_*` atomics — AOF subsystem surface |
| `src/config.c` | 4929 | `src/config.c` | 4096 | drain caller config.c:2916 (redis 3540) |
| `src/evict.c` | 834 | `src/evict.c` | 669 | eviction spin evict.c:643 (redis 790-804), still best-effort `bioPendingJobsOfType(BIO_LAZY_FREE)` poll; new sibling `src/lrulfu.c/h` (LFU, no bio interaction) |
| `src/server.c` | 8851 | `src/server.c` | 8671 | INFO readers server.c:6905-6906 (lazyfree), 6982 (aof pending) — redis 6990-6991, 7052 |
| `src/networking.c` | 6272 | `src/networking.c` | 7532 | `freeClientIODeferredObjects` (redis 1905-1913) **gone**; IO-thread free handling moved into `io_threads.c` offload protocol |
| `src/iothread.c` | 1105 | **renamed → `src/io_threads.c`** (+ `.h`) | 1372 | rewritten around SPSC/SPMC inboxes; **IO threads now free objects cross-thread**: `tryOffloadFreeObjToIOThreads` (io_threads.c:1088-1102), `tryOffloadFreeArgvToIOThreads` (io_threads.c:1036-1082), refcount-0 sentinel dance (io_threads.c:1017-1020, 1069-1072) |
| `src/cluster_asm.c` | 4223 | **does not exist** | — | redis atomic slot migration (incl. `asmBackgroundTrimDoneCB` comp-rq user, redis cluster_asm.c:3490) has no valkey counterpart; nearest new sibling `src/cluster_migrateslots.c` (2964 lines) includes bio.h but submits **no** bio jobs — nothing to map |
| `src/t_set.c` | 4508 | `src/t_set.c` | 1728 | shrunk (moved to vset.c etc.); freeObjAsync producers not individually re-verified — gate semantics unchanged (recon cites t_set.c:3661, 3673 are redis@2c5cf6d lines) |
| `src/t_zset.c` | 6327 | `src/t_zset.c` | 3938 | same note (redis t_zset.c:3753 is a redis@2c5cf6d line) |
| `src/dict.c` (indirect: "idmp dict", dictSize in lazyfree arms) | — | **renamed → `src/hashtable.c`** (+ `.h`) | 2732 | valkey lazyfree still calls `dictSize`/`dictRelease` on `dict *` (lazyFreeEvalScripts lazyfree.c:50-58 etc. — valkey keeps the `dict` API name over the hashtable implementation); the redis "idmp dict" container is gone with the idmp feature |
| `src/kvstore.c` | 1185 | `src/kvstore.c` | 981 | `kvstoreSize` (kvstore.c:356) / `kvstoreRelease` (kvstore.c:338) unchanged in role |

**New valkey siblings adjacent to this subsystem** (none cited by the recon; listed
per the drift-check brief): `src/mutexqueue.c/h` (the queue the model now abstracts),
`src/fifo.c/h`, `src/io_threads.c/h` (rename of iothread.c), `src/hashtable.c/h`
(rename of dict.c), `src/cluster_migrateslots.c/h`, `src/lrulfu.c/h`,
`src/scripting_engine.c/h` (new `bioDrainWorker(BIO_LAZY_FREE)` caller,
scripting_engine.c:189), `src/post_commit_task.c/h` (flush-completion signaling,
replaces the bio comp-rq flush flow), `src/reply_blocking.c/h`, `src/bgiteration.c/h`.

## 2. SEMANTIC DELTAS (claim by claim)

### Structural deltas that cut across claims

- **D-a. Queue is pop-at-take, not pop-at-finish.** Redis kept the taken node linked
  during processing (redis bio.c:294-298; recon's "load-bearing interleaving").
  Valkey's `mutexQueuePop` **removes** the node under the queue mutex and returns it
  (mutexqueue.c:117-140, fifoPop at 131-135); the worker processes the detached job
  and just `zfree`s it (bio.c:372, 447). "In-flight ⇒ still queued" is dead; the
  in-flight signal moved to the counter (see D-b).
- **D-b. Counters left the critical section.** `bio_jobs_counter[]` is
  `_Atomic unsigned long` (bio.c:111); `++` runs **after** `mutexQueueAdd` returns
  (bio.c:204-205) and `--` runs after `zfree`, lock-free (bio.c:447-448).
  `bioPendingJobsOfType` is a plain atomic load (bio.c:452-455). Consequence: at a
  queue-mutex-free instant, `counter[t] == queued[t] + processing[t] +
  submit_window[t]` (submit_window ∈ {0,1} per producer between Add and `++`). The
  strong redis equality (counter == queued whenever the mutex is free) is **not a
  valkey invariant**. What survives: counter > 0 covers every job from just-before-
  enqueue until after processing, so `counter == 0 ⇒ nothing queued or processing`
  (the decrement is post-processing), provided no producer is mid-submit.
- **D-c. Drain is per-type polling, not per-queue cond wait.** `bioDrainWorker(int
  type)` busy-polls `bioPendingJobsOfType(type)` with `usleep(100)` (bio.c:457-461).
  Scope narrowed (one *type*, not the whole worker queue) and the release evidence
  changed (counter, not list length). Callers: aof.c:1428, 1935, 4217;
  config.c:2916; cluster_legacy.c:1814, 7347, 7769, 9107; replication.c:5265;
  debug.c:1221; and the modeled worker's own caller scripting_engine.c:189
  (`BIO_LAZY_FREE`, main thread, GIL released across the poll).
- **D-d. Completion requests are gone.** No `BIO_COMP_RQ_*`, `bioCreateCompRq`,
  `bio_comp_list`, `bio_mutex_comp`, wakeup pipe, or `bioPipeReadJobCompList` anywhere
  in the valkey tree (grep: zero hits). Their two redis consumers are gone too: the
  blocking async FLUSH (redis db.c:1335-1353, 1425-1427) — valkey's flush is
  fire-and-forget with `replyBlockingSignalFlushedDb` (db.c:824,
  post_commit_task.c:167) — and cluster ASM trim (redis cluster_asm.c:3490 — file
  absent).
- **D-e. IO threads now write refcount words.** The recon's named assumption
  (§6.7/§2.9: IO-thread frees funneled back to main via
  `freeClientIODeferredObjects`, redis networking.c:1905-1913; reply refs protected
  by `protectClientReplyObjects`, redis lazyfree.c:233-306) is replaced by valkey's
  offload protocol: the main thread hands an object to an IO thread **only** at
  `refcount == 1` (io_threads.c:1093) through the SPMC/SPSC inboxes
  (io_threads.c:1088-1102, 1036-1082), and the IO thread `decrRefCount`s it there
  (io_threads.c:1017-1027). The refcount word is still a plain non-atomic bitfield
  (server.h:924); cross-thread safety is still *structural* (queue handoff with
  release/acquire, refcount==1 precondition), now spanning IO threads as well as the
  bio worker.
- **D-f. Six workers, seven job types.** `bio_job_to_worker[]` (bio.c:78-86) adds
  `BIO_RDB_SAVE`, `BIO_TLS_RELOAD`, `BIO_CLUSTER_SAVE` (bio.h:53-58) plus the
  AOF-flush offload (bio.c:277-335). Each worker still owns an independent queue —
  cross-worker interaction remains nil, so modeling one worker stays sound.
- **D-g. FIFO preserved, with a caveat.** The older-first guarantee is still
  documented (bio.c:30-32) and bio.c submits only via `mutexQueueAdd` (normal fifo,
  tail push, mutexqueue.c:85-96). `mutexQueue` also has a priority fifo
  (`mutexQueuePushPriority`, mutexqueue.h:39-41) that bio.c never calls — strict
  FIFO holds for bio jobs today, but the queue abstraction no longer *enforces* it.
- **D-h. `emptyDbAsync` container set changed.** Valkey swaps/frees 3 kvstores
  (keys, expires, keys_with_volatile_items; lazyfree.c:215-228, 25-36); redis had 5
  (incl. subexpires/stream_idmp/blessed). The accounting invariant is unchanged:
  charge `kvstoreSize(oldkeys)` at submit (lazyfree.c:226), worker dec/inc by
  `numkeys = kvstoreSize(da1)` of the same detached store (lazyfree.c:30, 34-35).
- **D-i. Refcount word widened.** `OBJ_REFCOUNT_BITS` 22→29 (server.h:874); new
  `OBJ_STATIC_REFCOUNT` special value (server.h:876, panic on retain, object.c:766).
  No model impact (REFMAX domain already collapsed).

### Claim-by-claim verdict

| claim | verdict | valkey evidence | model fix? |
|---|---|---|---|
| C1 CounterConsistent | **CHANGED — holds only in weakened form** | counter updates outside the lock (bio.c:205, 448); atomic lock-free read (bio.c:453) | **No.** Reasoning below. |
| C2 NoLossNoDup | VALID | single consumer per worker; pop removes exactly the returned node under the mutex (mutexqueue.c:117-140); handler runs once per pop (bio.c:372-448) | No |
| C3 FIFO | VALID (caveat D-g) | bio.c:30-32; tail-add mutexqueue.c:85-96; head-pop mutexqueue.c:131-135; priority fifo unused by bio.c | No |
| C4 RefcountSafe | VALID (assumption re-anchored, D-e) | gate `free_effort > LAZYFREE_THRESHOLD && obj->refcount == 1` (lazyfree.c:204, threshold lazyfree.c:128); underflow panic object.c:789; shared immutable object.c:764, 790 / server.h:875; bio-worker decr lazyfree.c:17; IO-offload refcount==1 precondition io_threads.c:1093 | No |
| C5 NoLeak | VALID | charge-before-enqueue lazyfree.c:205, 226; worker dec/inc lazyfree.c:18-19, 34-35; INFO readers server.c:6905-6906; `lazyfreeResetStats` still zeroes only the cumulative counter (lazyfree.c:119-121) | No |
| C6 DrainRelease | **CHANGED — still true, narrower scope, new evidence** | per-type poll (bio.c:457-461); decrement is post-processing (bio.c:447-448) so release ⇒ counted jobs finished; `BIO_LAZY_FREE` drain caller is main-thread (scripting_engine.c:189), same as all its submitters ⇒ the D-b submit window is unreachable for the modeled worker | No |
| C7 CompAfterComplete | **N/A in valkey — mechanism removed (D-d)** | grep: no `BIO_COMP_RQ`/`bioCreateCompRq`/`bio_comp_list` in tree | **No** (vacuous, not false; model keeps it as redis@2c5cf6d provenance — see header marks) |
| C8 JobCompletes | VALID | blocking `mutexQueuePop` waits on `notify_cv` (mutexqueue.c:122-126), signaled on empty→non-empty add (mutexqueue.c:90-92) | No |
| C9 DrainTerminates | VALID | bounded submissions ⇒ post-processing decrements drive the counter to 0; the usleep poll (bio.c:459) cannot miss it (no cond-wait to lose) | No |

**Why C1 gets no model fix although its literal form is not a valkey invariant.**
The model bundles counter `++`/`--` into the queue critical sections. Against valkey
that overstates synchronization, but in the *safe* direction for every consumer of
the claim: the model's counter is ≥ valkey's at every corresponding state, and the
only claims that read the counter are no_leak's quiescence conjunct and
drain_release, both of which need "0 ⇒ settled", which valkey preserves through the
post-processing decrement (bio.c:447-448) and main-thread serialization of the
lazyfree submitter+drainer pair (D-b, D-c). A faithful valkey remodel (split counter
updates, pop-at-take, per-type drain on the counter) would falsify the *stated*
invariant and cascade into no_leak's quiescence predicate (queue-empty no longer
implies worker-idle) — that is a re-targeting project, not a drift repair, and the
task rule is to touch the model only where a claim is now false. None is. Flagged
here as the first thing to re-anchor if the model is ever re-targeted to valkey
semantics proper.

**New valkey surface the recon never covered** (for the next re-target, not claims
here): the appendfsync=always offload state machine (`aof_bio_flush_*` atomics +
`aof_pipe`, bio.c:277-335); `BIO_RDB_SAVE` (replicaReceiveRDBFromPrimaryToDisk,
bio.c:233-239, 421-424 — belongs to the replication subsystem);
`BIO_CLUSTER_SAVE` (bio.c:338-345, 426-440); `BIO_TLS_RELOAD` (bio.c:241-244);
the IO-thread free-offload protocol (io_threads.c:1010-1102); seven new lazyfree
arms (lazyfree.c:38-106, 230-311) including the `freeFunctionsAsync` engine-race
comment that forces a synchronous fallback (lazyfree.c:264-272); `inBioThread()`
(bio.c:483-485).

## 3. MODEL HEADER NOTE

Applied to `danger/redis_bio.dg`: the pin comment now reads valkey @
`cd9f4b3eaea82038df1914373461ef10e7d15afd` with the redis @ 2c5cf6d provenance note
kept; the header citation list is renumbered against valkey where verified
(bio.c:201-206, 351-449, 457-461; lazyfree.c:15-20, 25-36, 198-210, 215-228) and the
removed comp-rq entries are marked `(redis@2c5cf6d …)` instead of renumbered; the
`object.h` citation follows the merge into `server.h` with the redis line marked;
the IO-thread-deferral citation follows the iothread.c → io_threads.c rename with the
replacement mechanism named. No model body, claim, variant, or param was touched —
per the drift rule, a claim gets a model fix only when valkey falsifies it, and none
does (§2 table).

VALKEY-DRIFT-COMPLETE
