# IO Threads Design — redis_iothreads.dg

**Target:** `src/iothread.c`, `src/threads_mngr.c`, `src/networking.c` (glue) @
`2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`
**Recon:** `docs/recon/iothreads.md` (claims C1–C8) · **Model:** `danger/redis_iothreads.dg`
(authored by a later chain — this doc is the spec)

## Scope

Modeled: the client-handoff protocol between main and IO threads (the 8-list
ring of recon §2), the `paused` 4-state pause/resume handshake with nesting
counters, the `running`/`server.running` wakeup-elision protocol with
sleep-time re-drains, per-client `io_flags` READ/WRITE gating and
`running_tid` ownership, the `pending_read` replica flag, and the
ThreadsManager signal barrier (flag, callback-set bit, done-counter).

Named omissions (recon §7, abridged): event-loop/epoll and notifier transport
(boolean pending flag instead); command parse/exec and reply buffer internals
(booleans `cmd_ready`, `has_replies`); replication backlog refcounting,
compression, TLS pending data, prefetch, metrics counters, AOF gating,
kill/init paths, module GIL pauser (= main), freeClient internals (client
leaves the system), ThreadsManager wall-clock timeout (variant only).

Memory orderings kept (recon §1): `paused`, `running`, `server.running`,
`pending_read`, TM globals are **seq_cst** Danger atomics; list joins are
mutex sections (`pending_clients_mutex`, `mainThreadPendingClientsMutexes[t]`);
`PausedIOThreads[]` is main-owned plain state; client fields move only under
the ownership protocol.

## Params

    param IOT:     u64 = 2;     // io threads (full tier: 3)
    param CLIENTS: u64 = 3;     // clients in flight (growth knob)
    param ROUNDS:  u64 = 3;     // bounded in model block (brief)
    model { IOT = 2; CLIENTS = 3; ROUNDS = 3; }          // smoke / exhaust tier
    model full { IOT = 3; CLIENTS = 4; ROUNDS = 3; }     // prove-tier candidate

Client roles: client 0 is the replica (exercises `pending_read` /
`putReplicasInPendingClientsToIOThreads`, `replication.c:153-198`); clients
1..CLIENTS-1 are normal. One replica suffices — the flag protocol is
per-client and identical in shape for the others.

## State

Per io thread `t in 1..IOT` (0 = main), all atomics seq_cst:

    paused:     [u64; IOT+1]   // 0 UNPAUSED / 1 PAUSING / 2 PAUSED / 3 RESUMING
                               // (server.h:783-786)
    running:    [bool; IOT+1]  // t->running (server.h:1817); running[0] = server.running
    pause_cnt:  [u64; IOT+1]   // PausedIOThreads[] (iothread.c:420), main-owned plain

Client handoff ring (list = compacted array + len, lmgr idiom):

    main_pend2io: [list; IOT+1]  // mainThreadPendingClientsToIOThreads (iothread.c:24)
    pend:         [list; IOT+1]  // t->pending_clients          [mutex pend_mu[t]]
    proc:         [list; IOT+1]  // t->processing_clients       (io-owned drain)
    managed:      [list; IOT+1]  // t->clients                  (io-owned)
    pend2main:    [list; IOT+1]  // t->pending_clients_to_main_thread (io-owned)
    main_pend:    [list; IOT+1]  // mainThreadPendingClients    [mutex mpend_mu[t]]
    main_proc:    [list; IOT+1]  // mainThreadProcessingClients (main-owned drain)

    pend_mu:  [mutex; IOT+1]     // t->pending_clients_mutex (server.h:1822)
    mpend_mu: [mutex; IOT+1]     // mainThreadPendingClientsMutexes (iothread.c:27)
    notif_io:   [bool; IOT+1]    // pending_clients_notifier pending flag
    notif_main: [bool; IOT+1]    // mainThreadPendingClientsNotifiers flag

Per client `c in 0..CLIENTS`:

    loc:      [u64; CLIENTS]     // which of the 7 lists (+ FREE, NEW)
    flags:    [u64; CLIENTS]     // bit0 READ_EN / bit1 WRITE_EN (server.h:505-506)
                                 // bit2 PENDING_COMMAND (:507) / bit3 CLOSE_ASAP (:509)
    run_tid:  [u64; CLIENTS]     // running_tid (server.h:1598)
    home_tid: [u64; CLIENTS]     // tid — the owning io thread (server.h:1597)
    pend_read:[bool; CLIENTS]    // pending_read atomic (server.h:1793)
    has_replies: [bool; CLIENTS] // clientHasPendingReplies abstraction

ThreadsManager globals (`threads_mngr.c:27-33`):

    tm_inprog: bool (atomic flag, test-and-set)   // g_in_progress
    tm_cb_set: bool                               // g_callback != NULL
    tm_len:    u64                                // g_tids_len (= IOT)
    tm_done:   u64                                // g_num_threads_done
    tm_sig:    [bool; IOT+1]                      // SIGUSR2 in flight per tid (:79-83)
    tm_fired:  [bool; IOT+1]                      // callback ran this run (:108-110)

## Procs

`proc main` — one beforeSleep cycle per round, plus pause scopes and one
ThreadsManager run per round:

1. **fan-in poll** (`processClientsOfAllIOThreads` `iothread.c:771-779`,
   called at `server.c:2129`): per t: lock `mpend_mu[t]`, join
   `main_pend[t] → main_proc[t]` (`iothread.c:630-632`), unlock; pop one at a
   time (:655-658); assert flags bit0|bit1 clear (:661); `run_tid = 0` (:665);
   then per client nondet (mirroring :668-724):
   - CLOSE_ASAP → free (`freeClient` :679): loc = FREE.
   - keep (main-only types, `isClientMustHandledByMainThread` :293-349):
     loc = managed-by-main terminal for the round.
   - return: clear PENDING_COMMAND, `run_tid = home_tid` (:723), push
     `main_pend2io[home_tid]` (:724).
2. **replica return** (`putReplicasInPendingClientsToIOThreads`
   `replication.c:153-198`): if client 0 is in main with
   `has_replies | pend_read` (:186-190) → `enqueuePendingClienstToIOThreads`
   (`iothread.c:147-193`): clear flags, `run_tid = home_tid` (:186), push
   `main_pend2io[home_tid]` (:190).
3. **fan-out** (`sendPendingClientsToIOThreads` `iothread.c:528-547`, called
   at `server.c:2161`): per t: if `main_pend2io[t]` nonempty: lock
   `pend_mu[t]`, join into `pend[t]`, record old len (:609-612), unlock;
   if `old_len==0 && !running[t]` → `notif_io[t] = true` (:619-621).
4. **sleep commit** (`server.c:2133-2140`): if nothing processed: store
   `running[0] = false` (:2135), **re-run fan-in poll** (:2138); if still
   nothing, sleep (round step boundary) until any `notif_main[t]`.
5. **pause scope** (any point, `pauseIOThread`/`resumeIOThread`
   `iothread.c:507-515`): pause: `pause_cnt[t]++` (:432); if 0→1: assert
   `paused[t]==UNPAUSED` (:441), store PAUSING (:442), `notif_io[t] = true`
   (:446); spin until `paused[t]==PAUSED` (:449-454). Critical section:
   mutate a paused thread's client (unbind / freeClientAsync /
   `networking.c:2511-2516` — set CLOSE_ASAP + enqueue to main under pause).
   Resume: `pause_cnt[t]--` (:465); if 1→0: assert PAUSED (:471), store
   RESUMING (:472), spin until UNPAUSED (:473-477).
6. **ThreadsManager run** (`ThreadsManager_runOnThreads`
   `threads_mngr.c:59-90`): test-and-set `tm_inprog` (:94-101) — if set,
   skip; store `tm_cb_set`, `tm_len = IOT`, `tm_done = 0` (:67-77); raise
   `tm_sig[t]` for all t (:79-83); spin until `tm_done == tm_len` (:124-138,
   timeout omitted — named); cleanup: clear cb_set/len/done, then
   `tm_inprog = false` (:148-156).

`proc io[t in 1..IOT]` — one event-loop iteration per step:

1. **notifier drain** (`handleClientsFromMainThread` `iothread.c:782-799`):
   if `notif_io[t]`: clear it, goto fan-out drain.
2. **fan-out drain** (`processClientsFromMainThread` :801-870, also polled
   from beforeSleep :886): lock `pend_mu[t]`, join `pend[t] → proc[t]`
   (:802-804), unlock; per client: assert flags clear (:813); move
   `proc[t] → managed[t]` (:820-822); if CLOSE_ASAP → enqueue to main
   (:838-840); else set READ_EN|WRITE_EN (:834), clear PENDING_COMMAND;
   `has_replies` → write (consumes replies, may leave some).
3. **read event** (nondet per managed client with READ_EN, ≤1 per iteration):
   `readQueryFromClient` (`networking.c:4062`): if READ_EN clear →
   `pend_read = true` (:4073-4075); else `pend_read = false` (:4077-4078);
   nondet "full command parsed" → set PENDING_COMMAND +
   `enqueuePendingClientsToMainThread(c,0)` (:4011-4014).
4. **enqueue to main** (`enqueuePendingClientsToMainThread`
   `iothread.c:116-145`): flush staging via step 5 (size-check :131-133);
   **clear READ_EN|WRITE_EN (:134)**; move `managed[t] → pend2main[t]`
   (:136-138).
5. **staging flush** (`sendPendingClientsToMainThreadIfNeeded` :31-52): lock
   `mpend_mu[t]`, join `pend2main[t] → main_pend[t]`, record old len
   (:36-40), unlock; if `old_len==0 && !running[0]` → `notif_main[t] = true`
   (:47-50).
6. **beforeSleep** (`IOThreadBeforeSleep` :872-907): run step 2; if empty:
   store `running[t] = false` (:894), **re-run step 2** (:896); then
   **pause handshake** (`handlePauseAndResume` :486-500, called :902): if
   `paused[t]==PAUSING` → store PAUSED (:490), spin for RESUMING (:491-494),
   store UNPAUSED (:495); flush staging unconditionally (:905); sleep until
   `notif_io[t]`.
7. **afterSleep** (:909-916): store `running[t] = true` (:914).
8. **signal handler** (`invoke_callback` `threads_mngr.c:104-115`): enabled
   whenever `tm_sig[t]`; clear `tm_sig[t]`; if `tm_cb_set`: `tm_fired[t] =
   true`, `tm_done++` (:108-111) — else nothing (:112-114, the NULL-callback
   hazard). Async: may interleave between any two steps above.

All mutex sections are single model steps (fused critical sections, lmgr
idiom); spin-waits are modeled as blocking awaits on the awaited atomic, not
as busy-loop steps.

## Invariant ladder (declare bottom-up; each proves before the ones above)

    L1 flag_safety      C4: client in any of {main_pend2io, pend, proc,
                        pend2main, main_pend, main_proc} ⟹ READ_EN|WRITE_EN clear
                        (set iothread.c:134/:375; asserted :661/:813)
    L2 conservation     C5: Σ membership over the 7 lists + managed + FREE +
                        main-kept == CLIENTS; no client on two lists
                        (ring of recon §2; drain assert :868)
    L3 ownership        C4: client in managed[t]/proc[t]/pend2main[t] ⟹
                        run_tid == t; client in main lists ⟹ run_tid == 0;
                        run_tid stores only at :186/:665/:723 (owner-only)
    L4 pause_graph      C1/C2: paused[t] ∈ {0..3} follows only
                        0→1→2→3→0; PAUSING/RESUMING stored only by main steps,
                        PAUSED/UNPAUSED only by io[t]; pause_cnt[t]>0 ⟹
                        paused[t] ∈ {PAUSING, PAUSED} (gate at :432-434/:465-467)
    L5 no_lost_wakeup   C6: pend[t] ≠ ∅ ∧ io[t] asleep ⟹ notif_io[t];
                        main_pend[t] ≠ ∅ ∧ main asleep ⟹ notif_main[t]
                        (trigger conditions :619-621/:47-50 vs re-drains
                        :894-897, server.c:2135-2140)
    L6 tm_barrier       C7: tm_done ≤ tm_len; tm_fired[t] ⟹ (a run is in
                        progress or done this run); per run, each t fires ≤1;
                        after cleanup, tm_inprog == false ∧ tm_done == 0
                        (threads_mngr.c:67-77, :108-111, :148-156)
    L7 round_closure    THE CRUX (C5+C6): at quiescence after ROUNDS, no
                        client sits in a transfer list with its direction's
                        notifier clear and the receiver asleep — every round
                        with jobs ends with all clients back in managed[*]
                        or main-kept, and enqueued == consumed per client.

    property pause_completes for t in 1..IOT:     // C3, liveness
        main.at(paused_spin[t]) leads_to main.at(paused_done[t]);
    property cmd_eventually_processed for c in 0..CLIENTS:  // C6/C8, liveness
        (flags[c] & PENDING_COMMAND) != 0 leads_to (flags[c] & PENDING_COMMAND) == 0;
        pend_read[c] leads_to !pend_read[c];      // replica read not lost (C8)

## Variants (deliberate breaks; proof the checks are live)

    no_redrain_io    drop the running=false→re-drain at iothread.c:894-897
                     → main enqueues into the gap, notifier elided by stale
                     running → violates L5 / cmd_eventually_processed
    no_redrain_main  drop server.c:2135-2140 re-poll → mirror violation of L5
    skip_flag_clear  enqueuePendingClientsToMainThread skips :134 flag clear
                     → violates L1 (and would pass :661's assert in C —
                     the claim catches what the assert guards)
    notify_always    trigger notifiers unconditionally (remove :47-50/:619-621
                     elision) → expected PASS: spurious wakeups are safe;
                     proves L5 robust to extra triggers (perf-only delta)
    resume_early     resume fires while pause_cnt>0 (drop :465-467 gate)
                     → io thread unpauses under a live scope → violates L4
    tm_late_signal   signal handled after tm_done reset by a timed-out
                     previous run (threads_mngr.c:73-76 hazard, timeout
                     forced) → tm_done can exceed/poison the next run →
                     violates L6 (expected FINDING, documented hazard, not a
                     claim on the production path: timeout is 2 clock secs)

## Sizing projection (cookbook §2: sizing FIRST)

Worst-case domain product (recon §8): per-client loc(9) × flags(2^4) ×
run_tid(3) × pend_read(2) ≈ 2^9.1 → ×3 clients ≈ 2^27.3; per-io-thread
paused(4) × running(2) × pc(8) ≈ 2^6 → ×2 ≈ 2^12; main pc(10) × pause_cnt(3^2)
≈ 2^6.5; notifiers + server.running + TM globals ≈ 2^10. Worst ≈ 2^56.
Reachability pruning (protocol-legal placements only; drains deterministic;
fused mutex sections) removes 4–6 orders per the lmgr/locktable analogs →
**expected 2^19–2^22** at smoke size.

- **Smoke (model: IOT=2, CLIENTS=3, ROUNDS=3):** expected ≤ 2^22 →
  **exhaust tier**. First pass `--max-states 300000` (brief), then 8M cap.
- **Full (model full: IOT=3, CLIENTS=4):** expected 2^24–2^28 → **prove tier**:
  `danger prove` with the ladder L1→L7, per-claim `--only` iteration.
  Decision recorded after smoke exhaust.

## Engine commands

    danger fast danger/redis_iothreads.dg                                # syntax turns
    bash port/run-model.sh iothreads -- --max-states 300000              # smoke exhaust (brief)
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
      ./target/release/danger prove danger/redis_iothreads.dg            # induction tier

DESIGN-COMPLETE
