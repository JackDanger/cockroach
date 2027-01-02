# Valkey Drift — iothreads

**Valkey pin:** `cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout `/home/termag/termag/projects/redis/valkey`)
**Recon of record:** `docs/recon/iothreads.md` (redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`)
**Model:** `danger/redis_iothreads.dg` (header pin updated; provenance note kept)

**Headline:** valkey did not drift the redis-8 threaded-IO design — it *never adopted
it*. Valkey's `src/io_threads.c` is the valkey-8 **job-queue offload** design: clients
are owned by the main thread at all times, IO threads only execute socket read/write
syscalls as tagged jobs pulled from lock-free queues, and results return on an MPSC
outbox processed by main. Of the recon's eight claims, only **C7 (ThreadsManager)**
is portable and still valid. C1–C6 and C8 describe mechanisms that **do not exist in
valkey** (removed/replaced, not weakened) — they are retired for a valkey target, and
none is *false* of valkey behavior, so per the drift rule the model logic is unchanged;
the model remains a faithful redis@2c5cf6d model with the header pin + citations
annotated (§3).

---

## 1. FILE MAP

| redis@2c5cf6d file (recon-cited) | valkey@cd9f4b3 file | Drift size | Notes |
|---|---|---|---|
| `src/iothread.c` (1105 lines) | **`src/io_threads.c`** (1372 lines) — renamed | **total rewrite** | Different design (§2). New siblings: `src/io_threads.h` (job tag enums, :11-40), `src/queues.c/.h` (lock-free `mpscQueue`/`spmcQueue`/`spscQueue`, queues.h:45/:82/:112), `src/mutexqueue.c/.h` |
| `src/threads_mngr.c` (171) | `src/threads_mngr.c` (179) | **near-identical** | License header, `redisAtomic` → C11 `<stdatomic.h>` (relaxed orderings), formatting. Semantics line-for-line preserved (see C7) |
| `src/networking.c` (6272) | `src/networking.c` (7532) | **large** | io_flags gates replaced by `io_read_state`/`io_write_state` + postpone mask; `readQueryFromClient` offloads via `postponeClientRead` (:5037); `writeToClient` offloads via `trySendWriteToIOThreads` (:2716); `processClientIOReadsDone` (:7278) / `processClientIOWriteDone` (:3865) consume outbox responses |
| `src/server.c` (8851) | `src/server.c` (8671) | **large** | beforeSleep fan-in/fan-out replaced: `processIOThreadsResponses` (:1985, :2000, :2009, :2117), `IOThreadsBeforeSleep` (:2172), `IOThreadsAfterSleep` (:2227), `trySendPollJobToIOThreads` (:1970). No `running` double-check, no `handleClientsFromIOThread` |
| `src/replication.c` (5667) | `src/replication.c` (6684) | **large** | `putReplicasInPendingClientsToIOThreads` **absent** (no replica return path — replicas never leave main). Replica write offload lives in `io_threads.c:762-776` |
| `src/server.h` (5220) | `src/server.h` (4776) | **large** | `IOThread` struct, `tid`/`running_tid`, `io_flags`, `PausedIOThreads` **all absent**. New: `clientIOState` enum (:1223-1227), `io_read_state`/`io_write_state` volatile fields (:1506-1507), `clientConnPostponeMaskFromIOState` (:1570-1573), flag bitfield with `pending_read` (:1253) |
| `src/atomicvar.h` (223) | **REMOVED** | deleted | valkey uses C11 `<stdatomic.h>` directly (e.g. threads_mngr.c:40, io_threads.c) |
| `src/ae.c` (549), `src/ae_epoll.c` (119) | `src/ae.c` (784), `src/ae_epoll.c` (140) | medium | Modeled away in the recon (§7.1); not re-audited |
| `src/client_comp.c` (883) | **REMOVED** | deleted | valkey compression lives in `src/compression*.c` (different offload design); the `compression_clients` IO-thread list is gone |
| (not cited) `src/dict.c` | **`src/hashtable.c`** — renamed | n/a | General valkey rename; not on the iothreads concurrency surface |
| — | **new: `src/cluster_migrateslots.c/.h`** | new sibling | Relevant: slot-migration export clients are excluded from read/write offload (`io_threads.c:766-768`, :725-728) |
| — | **new: `src/lrulfu.c/.h`** | new sibling | Eviction (LRU/LFU); no iothreads interaction |
| — | **new: cluster-bus offload** | new surface | `trySendClusterReadToIOThreads` / `...ClusterWrite...` / `...ClusterAccept...` (`io_threads.c:849-1008`) — valkey-only concurrency surface, no redis counterpart |

---

## 2. SEMANTIC DELTAS (per recon claim)

### The replacement design in one paragraph (valkey, cited)

Main sends work with `trySendReadToIOThreads` (`io_threads.c:701-751`: sets
`io_read_state = CLIENT_PENDING_IO` :735, postpones conn event updates :736,
`spmcEnqueue` :739, `pending_read = 1` :746) and `trySendWriteToIOThreads`
(`io_threads.c:753-848`). IO threads spin in `IOThreadMain` (`io_threads.c:380-462`)
draining a private SPSC inbox then shared SPMC queues, bump `io_jobs_finished`
(:441-443), and when inactive block on `io_threads_mutex[id]` (:455-456) until main
unlocks it (:199, :216, :255). Read completion: IO thread sets
`io_read_state = CLIENT_COMPLETED_IO` with a release fence (`networking.c:7473-7475`)
and posts to the MPSC outbox (`sendToMainThread` `io_threads.c:1164`); main processes
responses in `processIOThreadsResponses` (`io_threads.c:1351`) →
`processClientIOReadsDone` (`networking.c:7278-7290`, clears `pending_read` :7286,
state → IDLE :7287) / `processClientIOWriteDone` (`networking.c:3865`). Main reaches
an in-flight client only after `waitForClientIO` (`io_threads.c:138-154`, acquire-spin
on the io states) or a full `drainIOThreadsQueue` (`io_threads.c:124-131`).

### C1 — Pause handshake role discipline + state graph — **RETIRED (mechanism absent)**

Valkey has **no** `IOThread.paused`, no `pauseIOThreadsRange`/`resumeIOThreadsRange`/
`handlePauseAndResume`, no `PausedIOThreads[]` (grep: zero hits in `valkey/src`).
There is nothing to pause: clients never leave main ownership, so the pause consumers
(unbind/free/resize/CLIENT command) don't need it. Replacements:
- safe main access to a client with in-flight IO: `waitForClientIO` spin on
  `io_read_state`/`io_write_state` (`io_threads.c:138-154`; states `server.h:1223-1227`,
  fields `server.h:1506-1507`);
- thread activation gating: `io_threads_mutex[]` (`io_threads.c:42`, created locked
  :476-477; thread blocks :455-456; main unlocks to activate :199/:216/:255).

**Model claim still holds?** Vacuous for valkey — the 4-state variable does not exist.
The claim remains true of redis@2c5cf6d (what the model models). **No model fix** (the
claim is not false of valkey; the mechanism was engineered away). A valkey port needs a
new claim on the io-state graph (IDLE→PENDING_IO→COMPLETED_IO→IDLE, role split
main/IO/main per `networking.c:735`, :7475, :7287).

### C2 — Pause nesting correctness — **RETIRED (mechanism absent)**

`PausedIOThreads[]` does not exist; valkey has no nested pause scopes. The nearest
analog is re-entrant `waitForClientIO`, which is stateless (a pure spin,
`io_threads.c:138-154`) and needs no counter. **No model fix.**

### C3 — Pause barrier liveness — **RETIRED (mechanism absent)**

No pause barrier. The liveness analog is `waitForClientIO`/`drainIOThreadsQueue`
termination (`io_threads.c:124-154`): an active IO thread always finishes a dequeued
job and posts the response (release-store `io_jobs_finished` `io_threads.c:441-443`,
`CLIENT_COMPLETED_IO` `networking.c:7473-7475`), and an inactive thread holds no jobs
it cannot see (scale-down refuses with non-empty queues, `io_threads.c:266-270`).
**No model fix.**

### C4 — Exclusive client ownership — **HOLDS IN SPIRIT, mechanism replaced (strengthened)**

The recon's ownership split (`tid`/`running_tid`, owner-only `io_flags` mutation,
clear-before-handoff) is gone — `server.h` has no `tid`/`running_tid`/`io_flags`.
Valkey is stronger by construction: **main owns every client struct always**; an IO
thread may touch only the conn/query-buffer while `CLIENT_PENDING_IO`, and the event
mask is postponed so the main event loop won't fire handlers mid-job
(`clientConnPostponeMaskFromIOState` `server.h:1570-1573`;
`connSetPostponeUpdateState` at `io_threads.c:736`, :1228; re-armed after response
processing `io_threads.c:1270-1276`). Exclusion is enforced by `waitForClientIO`
(`io_threads.c:138-154`) before main mutates in-flight clients, and by
`resetClientIOState` on the free/reuse path (`networking.c:4012-4015`).

**Model claim still holds?** The valkey analog (one mutator at a time, gated by the
io-state pair + postpone mask) holds per the cites above; the model's claim as stated
(about `running_tid`) is vacuous for valkey. **No model fix.**

### C5 — No client dropped or duplicated (list conservation) — **RETIRED (mechanism absent)**

The 8-list ring does not exist. The conservation analog is job/request pairing across
`io_shared_inbox` SPMC + `io_private_inbox` SPSC + MPSC outbox (`queues.h:45/:82/:112`;
tag enums `io_threads.h:11-40`), witnessed by counters `io_jobs_submitted` vs
`io_jobs_finished` (`io_threads.c:113-116`, :441-443) and `stat_io_reads_pending` /
`stat_io_writes_pending` (decrement asserts `io_threads.c:1249-1251`, :1284-1286).
Verifying *that* is a new recon target (valkey's `queues.c` lock-free queues).
**No model fix.**

### C6 — No lost wakeup (quiescence) — **RETIRED (hazard class engineered away)**

Valkey has **no event notifiers** in the IO path (no `eventNotifier`/eventfd in
`io_threads.c`). Active IO threads **busy-poll** the queues — a thread that never
sleeps cannot miss a wakeup. Inactive threads block on `io_threads_mutex[id]`
(`io_threads.c:455-456`) held by main; jobs enqueued while inactive are drained on
activation (unlock `io_threads.c:199`/:216/:255), and scale-down is refused while
work remains (:266-270). Main side: responses are polled in beforeSleep
(`server.c:1985`, :2000, :2009, :2117) and SPSC visibility is forced by
`commitIOJobs` (`io_threads.c:106-111`, called from `IOThreadsBeforeSleep` :159).
The redis `running`-flag double-check + re-drain pattern has no valkey counterpart.
**Model claim still holds?** Vacuous for valkey; the lost-wakeup window the claim
guards does not exist in this design. **No model fix.**

### C7 — ThreadsManager run integrity — **STILL VALID (ported cites)**

`threads_mngr.c` is line-for-line the same algorithm: `runOnThreads`
(`threads_mngr.c:78-107`), `test_and_start` atomic exchange (:113-119), `tgkill`
SIGUSR2 fan-out (:96-99), `invoke_callback` (:121-130, NULL-callback skip :127-129),
`wait_threads` spin with 2 s timeout (:132-155), `ThreadsManager_cleanups`
(:157-163). Both documented hazards carry over verbatim: the timeout/straggler
counter-poisoning comment (:88-93) and the NULL-callback no-increment hang
(:127-129).
**Delta:** memory orderings changed from seq_cst `redisAtomic` to C11 **relaxed**
ops + plain volatile `g_callback`/`g_tids_len` (`threads_mngr.c:47-49`, :115, :126,
:148, :158-163). Claim (a) non-reentrancy is unaffected (a single RMW exchange,
:115). Claim (b)/(c) structure is unchanged; the relaxed ordering *widens* the
straggler-visibility window the recon already names as the hazard (model variant
`tm_late_signal`), it does not create a new claim shape.
**Model claim still holds?** **Yes.** The model's seq_cst TM atomics over-approximate
valkey's relaxed ones for the proven safety claims (non-reentrancy, exactly-once,
cleanup order); the one behavior relaxed ordering adds (later callback visibility)
is already the named hazard variant. **No model fix.** Header citations renumbered
to valkey lines (§3).

### C8 — pending_read survives the main-thread detour — **RETIRED (detour impossible)**

The replica detour cannot happen in valkey: replica reads are **never offloaded**
(`io_threads.c:712-713`), the primary link never is either (:715-718), and replica
*writes* are offloaded with a replication send-limit snapshot (`io_threads.c:762-776`)
while the client stays main-owned. There is no
`putReplicasInPendingClientsToIOThreads` (grep: absent) and no `pending_read` atomic
field. `pending_read` survives only as a flag bit (`server.h:1253`) meaning "a read
was offloaded and its response is pending": set in `trySendReadToIOThreads`
(`io_threads.c:746`) and cluster-accept offload (:1228), cleared by main in
`processClientIOReadsDone` (`networking.c:7286`). The "no read event lost" analog:
postponed read events (`CONN_POSTPONE_READ`, `server.h:1571`) stay masked until the
outbox response is processed (`io_threads.c:1248-1277`, `networking.c:7278-7290`).
**Model claim still holds?** Vacuous for valkey as stated; the underlying safety
property (no lost read) is preserved by a different mechanism. **No model fix.**

### New valkey surface with no recon/model counterpart (gaps for a valkey port)

1. Lock-free queues themselves (`queues.c`: SPMC/SPSC/MPSC linearizability).
2. Thread auto-scaling ignition/cooldown (`IOThreadsAfterSleep` `io_threads.c:192-280`,
   `updateIOThreads` :551-606) — activation-count vs mutex discipline.
3. Cluster-bus offload (`io_threads.c:849-1008`) and accept offload (:1184-1247).
4. Free offload (`ioThreadFreeArgv`/`tryOffloadFreeObjToIOThreads` :1009-1105).
5. Slot-migration write gating (`io_threads.c:766-768` ↔ `cluster_migrateslots.c`).

---

## 3. Model header note (`danger/redis_iothreads.dg`)

Done (no git operations, no model-logic changes — no claim was found *false* of
valkey, only retired/vacuous or still-valid):

- Header pin comment now reads **"Target pin: valkey @
  cd9f4b3eaea82038df1914373461ef10e7d15afd"** with the **redis @ 2c5cf6d provenance
  note kept** and a pointer to this document.
- Renamed-path citations in the header list: `iothread.c` → **`io_threads.c`**
  (5 sites); every such line number is annotated (blanket note in the pin comment)
  as a **(redis@2c5cf6d line)** — none could be renumbered because valkey's
  `io_threads.c` is a different design. `dict.c` is not cited by this model.
- **Renumbered against valkey** (verified): the `threads_mngr.c` citation block →
  `runOnThreads :78-107`, `test-and-set :113-119`, `stores :85-93`, `tgkill :96-99`,
  `wait :132-155`, `cleanups :157-163`, `invoke_callback :121-130`, tagged "valkey
  lines".
- `atomicvar.h:111-115` cite annotated: **valkey removed `atomicvar.h`** (C11
  `<stdatomic.h>` directly; relaxed orderings in threads_mngr.c).
- Body (non-header) comments citing redis paths were left untouched — they document
  the modeled redis mechanism and are covered by the header provenance note.

VALKEY-DRIFT-COMPLETE
