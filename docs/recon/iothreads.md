# IO Threads (threaded I/O) Recon — redis_iothreads

**Target:** `/home/termag/termag/projects/redis/redis` (checkout, pinned)
**Commit:** `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (unstable)
**Sources:** `src/iothread.c` (1105 lines), `src/threads_mngr.c`, `src/networking.c`
(readQueryFromClient / writeToClient / freeClientAsync glue), `src/server.c`
(beforeSleep), `src/replication.c` (replica return path), `src/server.h`,
`src/atomicvar.h`
**Brief:** `port/briefs/iothreads.txt` · **Design:** `docs/design/iothreads.md`
**Model target:** `danger/redis_iothreads.dg`

---

## 0. Brief-vs-source divergence (read first)

The brief scopes an "IOM state machine (v2 mode): IO_IDLE → IO_READERS →
IO_WRITERS → IO_DONE" with `ioThreadGetState` / an `IOM_*` enum. **None of
that exists at the pinned commit** (grep: no `IOM_`, no `ioThreadGetState`,
no `IO_READERS/IO_WRITERS` anywhere in `src/`). That was the pre-8.0
fan-out/fan-in design. The pinned tree uses the **new threaded-IO design**
(one full `aeEventLoop` per IO thread, clients handed between threads through
mutex-protected lists + event notifiers). The brief's four candidate claims
map onto the real code as follows, and this recon scopes the real code:

| Brief claim | Actual mechanism at pin |
|---|---|
| IOM state machine per thread | `IOThread.paused` atomic 4-state handshake (UNPAUSED/PAUSING/PAUSED/RESUMING, `server.h:783-786`) + `IOThread.running` atomic bool (`server.h:1815-1816`) |
| Main-thread waiting / barriers close | beforeSleep `dont_sleep` double-check (`server.c:2129-2140`, `iothread.c:892-898`) + pause barrier spins (`iothread.c:449-454`, `471-479`) |
| Client buffer ownership | `running_tid`/`tid` ownership split (`server.h:1597-1599`) + `CLIENT_IO_READ/WRITE_ENABLED` gating (`server.h:505-506`, `networking.c:2971`, `4073`) + list-handoff protocol |
| Executor sharded, no dropped wakeup | notifier + `pending==0 && !running` trigger elision (`iothread.c:34-50`, `604-621`) + sleep-time re-drain (`iothread.c:894-897`) |

---

## 1. Sources File Map

| File | Concurrency surface | Sync primitives |
|------|--------------------|-----------------|
| `src/iothread.c` | All handoff lists, pause/resume protocol, IO thread loop | 2 mutexes per thread, 2 event notifiers per thread, 2 atomics per thread (`paused`, `running`), 1 global atomic (`server.running`) |
| `src/threads_mngr.c` | `ThreadsManager_runOnThreads` — signal-based "run callback on all threads" barrier | `g_in_progress` atomic flag (test-and-set), `g_num_threads_done` atomic counter, SIGUSR2 (`THREADS_SIGNAL`) |
| `src/networking.c` | `writeToClient` (:2970), `readQueryFromClient` (:4062), `freeClientAsync` (:2505) — the io_flags gate checks on the hot path | io_flags bit tests, `pending_read` atomic (`server.h:1793`) |
| `src/server.c` | `beforeSleep` (:2129-2161) main-side fan-in/fan-out; `afterSleep` `server.running=1` (:2256) | `server.running` atomic |
| `src/replication.c` | `putReplicasInPendingClientsToIOThreads` (:153) — replica return-to-IO-thread path | reads `pending_read` atomic (:142-147) |
| `src/atomicvar.h` | Memory orderings | `atomicGet/SetWithSync` = **seq_cst** load/store (:111-115); `atomicIncr` = relaxed (:100); `atomicSetRelease` = release (:117) |

**Hand-rolled memory-ordering abstractions (brief rule — named here, kept in
the model):**
1. `atomicGetWithSync` / `atomicSetWithSync` → seq_cst load/store
   (`atomicvar.h:111-115`). Used for `paused`, `running`, `server.running`,
   `pending_read`.
2. `atomicIncr` on `io_reads_processed`/`io_writes_processed` → relaxed
   (`atomicvar.h:100`, `networking.c:2973`, `4085`). Metrics only — modeled away.
3. `PausedIOThreads[]` (`iothread.c:420`) — **plain int array, main-thread
   (or GIL holder) only**; not atomic. Model as main-owned state.
4. List handoffs: `listJoin` under `pending_clients_mutex`
   (`iothread.c:534-537`, `609-612`, `802-804`) and
   `mainThreadPendingClientsMutexes` (`iothread.c:36-39`, `630-632`).
5. Event notifiers (`createEventNotifier`/`triggerEventNotifier`) — eventfd
   wakeup. Model as a boolean pending-notification flag (spurious wakeups
   are harmless by design, so flag-OR is the right abstraction).

---

## 2. Structures

### IOThread (`server.h:1811-1829`)
```
uint8_t id;                        // :1813
pthread_t tid;                     // :1815
redisAtomic int paused;            // :1816  UNPAUSED/PAUSING/PAUSED/RESUMING
redisAtomic int running;           // :1817  wakeup-elision flag
aeEventLoop *el;                   // :1818  per-thread event loop
list *pending_clients;             // :1819  main→IO handoff (mutex-protected)
list *processing_clients;          // :1820  IO-thread-owned drain of pending_clients
eventNotifier *pending_clients_notifier;  // :1821 main→IO wakeup
pthread_mutex_t pending_clients_mutex;    // :1822 guards pending_clients
list *pending_clients_to_main_thread;     // :1823 IO→main staging (IO-thread-owned)
list *clients;                     // :1824  IO-thread-managed clients
list *compression_clients;         // :1827  (modeled away — compression)
```

### Main-thread side (`iothread.c:22-28`)
```
mainThreadPendingClientsToIOThreads[128]  // main-owned staging → IO (no mutex; main-only writer/reader)
mainThreadProcessingClients[128]          // main-owned drain
mainThreadPendingClients[128]             // IO→main handoff (mutex-protected)
mainThreadPendingClientsMutexes[128]      // guards the above
mainThreadPendingClientsNotifiers[128]    // IO→main wakeup
```

### Per-client handoff state (`server.h:1597-1599`, `505-511`, `1793`)
```
uint8_t tid;          // owning thread (0 = main)
uint8_t running_tid;  // thread currently allowed to touch the client
uint8_t io_flags;     // CLIENT_IO_READ_ENABLED(505) | WRITE_ENABLED(506)
                      // | PENDING_COMMAND(507) | CLOSE_ASAP(509)
                      // | PENDING_CRON(510) | COMPRESSION_ENABLED(511)
redisAtomic int pending_read;  // :1793 read event arrived while client in main
```

### The 8 client lists (per io thread t) — the handoff ring
```
(main)  mainThreadPendingClientsToIOThreads[t]  ──sendPendingClientsToIOThreads :528 / ...IfNeeded :592──▶
(io t)  t->pending_clients            [mutex t->pending_clients_mutex]
(io t)  t->processing_clients         (drain, :802-804)
(io t)  t->clients                    (managed set, :820-822)
(io t)  t->pending_clients_to_main_thread  (staging, enqueuePendingClientsToMainThread :116)
(main)  mainThreadPendingClients[t]   [mutex mainThreadPendingClientsMutexes[t]] (:36-39)
(main)  mainThreadProcessingClients[t]     (drain, :630-632)
(main)  ──process :628-742──▶ back to mainThreadPendingClientsToIOThreads[t] (:724)
```

---

## 3. Lock / partition scheme

- **Partition by thread, not by lock:** each client is *owned* by exactly one
  thread at a time (`tid`/`running_tid`). The owner touches `io_flags`,
  query buffer, reply list with no lock. Handoff = unlink from owner's list,
  link into a mutex-protected transfer list, with `io_flags` READ/WRITE bits
  cleared *before* the move (`iothread.c:134`).
- **Two mutexes per thread pair:** `t->pending_clients_mutex` (main→IO list)
  and `mainThreadPendingClientsMutexes[t]` (IO→main list). Held only for
  `listJoin`/length check — never across client processing.
- **Pause protocol** for main-thread access to IO-thread-owned data outside
  the lists (unbind, free, resize): main sets `PAUSING`, busy-waits for
  `PAUSED` (`iothread.c:449-454`); io thread flips `PAUSING→PAUSED` then
  spins for `RESUMING`, flips to `UNPAUSED` (`iothread.c:486-500`).
  Nesting counter `PausedIOThreads[]` is main-only plain memory
  (`iothread.c:420`, incremented :432, decremented :465).
- **ThreadsManager**: `g_in_progress` test-and-set flag
  (`threads_mngr.c:94-101`) serializes runs; SIGUSR2 to each tid
  (:79-83); handler runs callback and `atomicIncr(g_num_threads_done)`
  (:104-115); main spins on counter vs `g_tids_len` with a 2-clock-second
  timeout (:117-146); cleanup resets all globals (:148-156).

---

## 4. Acquire / release / conflict paths

### Main → IO (fan-out)
1. `assignClientToIOThread` (`iothread.c:351-381`): pick least-loaded thread,
   unbind conn, clear io_flags (:375), `enqueuePendingClienstToIOThreads`
   (:147-193) → link onto `mainThreadPendingClientsToIOThreads[tid]` (:190).
2. `sendPendingClientsToIOThreads` (`iothread.c:528-547`) /
   `sendPendingClientsToIOThreadIfNeeded` (:592-625): lock mutex, `listJoin`
   into `t->pending_clients`, **read `pending` length and `t->running`
   atomically, trigger notifier only if `!running && !pending`** (:612-621).
   Called from beforeSleep (`server.c:2161`) and inline during fan-in (:728, :736).
3. IO thread receives via `handleClientsFromMainThread` (`iothread.c:782-799`)
   or polls in `IOThreadBeforeSleep` (:886): `processClientsFromMainThread`
   (:801-870): lock, `listJoin` to `processing_clients` (:802-804), unlock,
   then per client: assert io_flags clear (:813), link into `t->clients`
   (:820-822), **re-enable READ|WRITE** (:834), write pending replies via
   `writeToClient(c,0)` (:848). Asserts drain complete (:868).

### IO → main (fan-in)
1. In `readQueryFromClient` on the IO thread: full command parsed → set
   `CLIENT_IO_PENDING_COMMAND`, `enqueuePendingClientsToMainThread(c,0)`
   (`networking.c:4011-4014`); fatal read error → same (:3997-4000).
2. `enqueuePendingClientsToMainThread` (`iothread.c:116-145`): optionally
   unbind conn (:121-124), flush staging first (:131-133), **clear
   READ|WRITE_ENABLED (:134)**, unlink from `t->clients`, link to
   `t->pending_clients_to_main_thread` (:137-138).
3. `sendPendingClientsToMainThreadIfNeeded` (`iothread.c:31-52`): lock
   `mainThreadPendingClientsMutexes[t]`, `listJoin` into
   `mainThreadPendingClients[t]`, unlock, **trigger notifier only if
   `!running && !pending`** where `running = server.running` (:41-50).
4. Main receives via `handleClientsFromIOThread` (`iothread.c:745-758`) or
   polls in beforeSleep (`server.c:2129`): `processClientsFromIOThread`
   (:628-742): lock, `listJoin` to `mainThreadProcessingClients[t]`
   (:630-632), unlock; per client: assert io_flags clear (:661), set
   `running_tid = MAIN` (:665), free/execute/keep-or-return:
   - close: `freeClient` (:679)
   - keep: `keepClientInMainThread` (:222-244)
   - return: link onto `mainThreadPendingClientsToIOThreads[tid]` (:724).

### Pause / resume (main reaching into an IO thread)
- `pauseIOThreadsRange` (`iothread.c:425-457`): nesting count++ (:432);
  first level: assert UNPAUSED (:441), store PAUSING seq_cst (:442),
  trigger notifier to wake a polling io thread (:446); then spin until
  PAUSED (:449-454).
- `handlePauseAndResume` (`iothread.c:486-500`), called from
  `IOThreadBeforeSleep` (:902): if PAUSING → store PAUSED (:490), spin for
  RESUMING (:491-494), store UNPAUSED (:495).
- `resumeIOThreadsRange` (`iothread.c:459-484`): nesting count-- (:465);
  last level: assert PAUSED (:471), store RESUMING (:472), spin until
  UNPAUSED (:473-477).
- Consumers: `unbindClientFromIOThreadEventLoop` (:196-220),
  `fetchClientFromIOThread` (:246-291), `freeClientAsync`
  (`networking.c:2505-2517`), `resizeAllIOThreadsEventLoops` (:383-398),
  CLIENT command pause (`networking.c:5995-6017`).

### Conflict points (where the same state is touched by two threads)
| State | Threads | Protection |
|---|---|---|
| `t->pending_clients` | main (join :534, :610) vs io (drain :802) | `pending_clients_mutex` |
| `mainThreadPendingClients[t]` | io (join :38) vs main (drain :631) | `mainThreadPendingClientsMutexes[t]` |
| `t->paused` | main stores PAUSING/RESUMING (:442,:472); io stores PAUSED/UNPAUSED (:490,:495) | seq_cst + role split |
| `t->running` / `server.running` | io stores own (:894,:914); main reads (:612); main stores own (`server.c:2135,:2256`); io reads (`iothread.c:41`) | seq_cst + double-check-before-sleep |
| `c->io_flags` | owner-only by protocol; races prevented by clearing before handoff (:134, :375) + asserts (:661, :813) | protocol invariant |
| `c->pending_read` | io stores 0/1 (`networking.c:4074-4078`); main reads (`replication.c:145`) | seq_cst |
| ThreadsManager globals | main (run/cleanup) vs all threads (signal handler :104-115) | atomic flag + counter; timeout races noted in comment :73-76 |

---

## 5. Interleaving points (model-able)

1. **Lost wakeup, main→IO:** main enqueues into `t->pending_clients` between
   the io thread's last drain and its `running=0` store. Closed by
   `IOThreadBeforeSleep`: store `running=0` (seq_cst, :894) **then re-drain**
   (:896). Main's trigger condition reads `running` after the mutex-protected
   join (:612-621). Removing the re-drain is a real lost-wakeup.
2. **Lost wakeup, IO→main:** mirror image via `server.running`
   (`iothread.c:41-50` vs `server.c:2135-2140`).
3. **Pause vs io-thread mid-processing:** main may store PAUSING any time;
   io thread only observes it in beforeSleep (:902). Main's pause must
   guarantee the io thread is not inside `processClientsFromMainThread` /
   a read/write handler when main touches conn state (`networking.c:2511`).
4. **Nested pause:** two main-thread pause scopes overlap (e.g.
   `fetchClientFromIOThread` inside code that already paused); count must
   gate both signal (:432-434) and resume (:465-467).
5. **io_flags vs writeToClient:** `writeToClient` early-returns if
   WRITE_ENABLED clear (`networking.c:2971`); `readQueryFromClient` if
   READ_ENABLED clear (:4073, stashing `pending_read=1` instead). A handoff
   that forgets the flag clear lets the IO thread touch a client main is
   processing — the ownership race the asserts at :661/:813 guard.
6. **Spurious/extra notifier triggers:** trigger is elided when
   `running || pending` (:47-50, :619-621); the receiver must tolerate both
   missing triggers (covered by beforeSleep polls :886, `server.c:2129`) and
   duplicate ones.
7. **ThreadsManager run vs slow thread:** timeout in `wait_threads`
   (:137-143) lets `ThreadsManager_cleanups` reset `g_num_threads_done`
   while a late signal handler later increments it (:113-114) — the comment
   at :73-76 acknowledges this; a new run's counter can be poisoned by a
   straggler from the previous run. Also: signal delivered before
   `g_callback` store is visible → handler logs NULL callback and **never
   increments** (:109-112) → `wait_threads` hangs to timeout.
8. **Reentrancy:** `processClientsFromIOThread` is reentrant via
   `processEventsWhileBlocked` (`server.c:2016`, comment :619-627) — the
   one-node-at-a-time pop (:655-658) exists for this.
9. **Replica return race:** replica back in main while new repl data
   accumulates; main re-hands it to IO via
   `putReplicasInPendingClientsToIOThreads` (`replication.c:153-198`)
   checking `CLIENT_PENDING_WRITE | pending replies | pending_read |
   compression flush` (:186-191).

---

## 6. Candidate claims (all sized exhaust-feasible)

### C1 — Pause handshake role discipline + state graph
> `paused[i]` only ever cycles UNPAUSED→PAUSING→PAUSED→RESUMING→UNPAUSED;
> PAUSING/RESUMING stored only by main, PAUSED/UNPAUSED only by io thread i;
> after `pauseIOThreadsRange` returns, `paused[i]==PAUSED`; while
> `PausedIOThreads[i]>0` the io thread performs no client-list transition.

**Cites:** `iothread.c:441-442` (PAUSING store), `:472` (RESUMING), `:490`,
`:495` (io-side stores), `:449-454` (barrier), `server.h:783-786`.
**Sizing:** 2 io threads; per-thread paused(4) × counter(0..2) × pc(~6) ≈
2^6/thread → ≈ 2^13 with main pc. **Exhaust.**

### C2 — Pause nesting correctness
> `PausedIOThreads[i]` counts matched pause/resume scopes: the PAUSING signal
> is sent iff count goes 0→1 (:432-434) and RESUMING iff 1→0 (:465-467); a
> resume never fires while count>0, and a pause never double-signals.

**Cites:** `iothread.c:420`, `:432-434`, `:465-467`, asserts `:471`, `:441`.
**Sizing:** folded into C1's model (counter is already there). **Exhaust.**

### C3 — Pause barrier liveness (no deadlock)
> Main's spin at :449-454 always terminates: the io thread reaches
> `handlePauseAndResume` (it is called every `IOThreadBeforeSleep`, :902)
> provided main's PAUSING store is followed by a notifier trigger (:446) so
> a sleeping io thread wakes. The io thread's spin at :491-494 terminates
> because main is obliged to resume.

**Cites:** `iothread.c:446`, `:486-500`, `:902`.
**Sizing:** same state as C1; needs `leads_to`. **Exhaust w/ fairness.**

### C4 — Exclusive client ownership
> A client is mutated by exactly the thread in `running_tid`: whenever a
> client sits in any handoff list its READ|WRITE_ENABLED bits are clear
> (set :134/:375, asserted :661/:813), and `running_tid` is only changed by
> the current owner (`iothread.c:186`, `:665`, `:723`; `networking.c:145-146`).

**Cites:** as above + gate checks `networking.c:2971`, `:4073`.
**Sizing:** 2 io + main, 3 clients: per-client loc(~12 lists) × flags(2^4) ×
running_tid(3) ≈ 2^9.2 → 3 clients ≈ 2^28 worst; ownership protocol prunes
hard (only legal handoff paths reachable) → expected ≤ 2^20. **Exhaust.**

### C5 — No client dropped or duplicated (list conservation)
> Across the 8 lists a client appears on exactly one list (or is being
> freed/created); every enqueue is paired with exactly one dequeue; no job
> (pending command) is executed twice. Drain asserts: `processing_clients`
> empty at end of `processClientsFromMainThread` (:868); one-at-a-time pop
> in `processClientsFromIOThread` (:655-658).

**Cites:** handoff ring §2; asserts `iothread.c:813`, `:820`, `:868`.
**Sizing:** same model as C4; conservation is a count invariant over the
loc domain. **Exhaust.**

### C6 — No lost wakeup, either direction (the quiescence claim)
> At quiescence (all event loops about to sleep): if `t->pending_clients`
> is non-empty and the io thread sleeps, `pending_clients_notifier` was
> triggered; if `mainThreadPendingClients[t]` is non-empty and main sleeps,
> `mainThreadPendingClientsNotifiers[t]` was triggered. Equivalently: no
> client is stranded in a transfer list with no pending notification.

**Cites:** trigger conditions `iothread.c:47-50`, `:619-621`; sleep-time
re-drains `iothread.c:894-897`, `server.c:2135-2140`; notifier registration
`iothread.c:1052-1057`, `:1073-1078`.
**Sizing:** C4 model + 2 notifier flags + running bits: ×2^4. **Exhaust**
(expected ≤ 2^22 at 3 clients; grow clients only via prove tier).

### C7 — ThreadsManager run integrity
> (a) `runOnThreads` is non-reentrant: concurrent invokers get 0
> (`test_and_start`, :94-101). (b) In a run without timeout, the callback
> fires exactly once per target tid and `g_num_threads_done` reaches
> `g_tids_len` before return (:124-138). (c) After `ThreadsManager_cleanups`
> (:148-156) all globals are reset for the next run.

**Cites:** `threads_mngr.c:59-156`; timeout/straggler hazard `:73-76`,
`:113-114`, NULL-callback hazard `:109-112`.
**Sizing:** 2-3 target threads; per-thread {signaled, done} × globals
(flag, callback-set, done-count ≤3) ≈ 2^4/thread + 2^4 → ≤ 2^16.
**Exhaust** (model timeout only as a named variant — see design).

### C8 — pending_read survives the main-thread detour
> If a read event fires while the replica client is in main
> (`readQueryFromClient` sets `pending_read=1`, `networking.c:4073-4075`),
> the replica is eventually returned to its IO thread
> (`replication.c:186-191` checks it) and the read is retried there
> (cleared :4077-4078). No read event is lost.

**Cites:** `networking.c:4073-4078`, `replication.c:142-147`, `:186-191`,
`server.h:1793`.
**Sizing:** 1 replica client + 1 io thread + main: tiny, ≤ 2^10. **Exhaust**
(fold into main model as a claim on the flags/loc state).

---

## 7. What is modeled away (each omission named)

1. **aeEventLoop / epoll mechanics** (`ae.c`, `ae_epoll.c`) — single-threaded
   per-loop glue; events modeled as nondeterministic proc steps.
2. **Event notifier transport** (eventfd/pipe write+read,
   `createEventNotifier` used at `iothread.c:1052`, `:1073`) — modeled as a
   pending-notification boolean; duplicate triggers harmless by design.
3. **Command parsing/execution** (`processInputBuffer` `networking.c:3857`,
   `processPendingCommandAndInputBuffer`) — modeled as "command ready"
   boolean; the parser itself has no interleaved state.
4. **Reply buffer internals** (`_writeToClientNonSlave`, reply list,
   `networking.c:2989-3020`) — modeled as a `has_pending_replies` boolean.
5. **Replication backlog / replBufBlock refcounting**
   (`updateClientDataFromIOThread` `iothread.c:55-88`,
   `_writeToClientSlave` `networking.c:2926-2957`) — replication subsystem;
   only the *handoff ordering* (refcount move under main ownership) is noted.
6. **Compression** (`compression_clients`, `IOThreadCompressionCron`
   `iothread.c:938-981`, `client_comp.c`) — separate surface; flag bit kept
   only where it gates handoffs.
7. **TLS pending data** (`connTypeProcessPendingData`, `iothread.c:875-881`).
8. **Client cron** (`IOThreadClientsCron` :918-936) — same enqueue path as
   reads; folded into the read-event step.
9. **Prefetch** (`prefetchIOThreadCommands` :549-589) — pure cache perf.
10. **Metrics** (`io_reads_processed`, `io_writes_processed`,
    `networking.c:2973`, `4085`) — relaxed counters, no ordering role.
11. **AOF fsync gating** in `sendPendingClientsToIOThreadIfNeeded`
    (`iothread.c:601-607`) — control-flow gate on main-only state.
12. **`killIOThreads`** (`iothread.c:1088-1105`) — pthread_cancel teardown,
    no protocol.
13. **`initThreadedIO`** (:1016-1086) — single-threaded bootstrap.
14. **Module GIL pauser** (`moduleThreadHoldsGIL`, `iothread.c:430`,
    `networking.c:2508-2510`) — treated as main-thread-equivalent.
15. **`resizeAllIOThreadsEventLoops`** (:383-398) — a pause/resume consumer;
    folded into a generic "main critical section while paused" step.
16. **`freeClient` internals** (`networking.c:2303`) — modeled as client
    leaving the system.
17. **ThreadsManager timeout** (`RUN_ON_THREADS_TIMEOUT`
    `threads_mngr.c:26`, :117-146) — time is not model-able; the straggler
    race it enables is a named variant, not a claim.
18. **`zmalloc` reserved slots / memory accounting** (`iothread.c:1005`).

---

## 8. Sizing estimate

Model: procs = main + 2 io threads (+ ThreadsManager signal steps fused into
io procs); 3 clients; ROUNDS bounded at 3 in the model block.

| Component | Domain | log2 |
|---|---|---|
| per-client: list loc (12) × io_flags relevant bits (2^4) × running_tid (3) | ≈ 576 | 9.2 ×3 clients = 27.5 |
| per-io-thread: paused (4) × running (2) × pc (~8) | 64 | 6 ×2 = 12 |
| main pc (~10), PausedIOThreads counters (3^2) | 90 | 6.5 |
| notifier flags (4) + server.running (2) + TM globals (~2^5) | 2^10 | 10 |
| **Worst-case product** | | **≈ 2^56** |

Reachability pruning on the handoff protocol (lmgr/locktable analog: 4–6
orders removed — only protocol-legal list placements and flag combinations
are reachable, drains are deterministic) → **expected 2^19–2^22 at smoke
size (IOT=2, CLIENTS=3, ROUNDS=3)**.

**Tier recommendation:** **exhaust tier** at smoke size with
`--max-states 300000` first pass (brief), cap 8M with
`DANGER_STATE_MEMORY_MB=8192`; if the explorer exceeds ~2^22, the model is
**prove tier** — lemma ladder C1→C2→C4→C5→C6 (C3, C8 liveness via
`leads_to`), `DANGER_PROVE_WORK=1000000000`, per-claim `--only` iteration.
Growth knob is CLIENTS (loc domain is linear per client); IOT=3 adds a
thread (~2^6 × cross terms) — attempt only after smoke exhausts clean.

RECON-COMPLETE
