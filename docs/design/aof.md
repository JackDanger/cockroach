# Design — Redis AOF: state machine, rewrite switching, manifest, fsync policies, WAITAOF (`danger/redis_aof.dg`)

**status:** design-complete · **target:** `danger/redis_aof.dg` (+ `danger/redis_aof.proof` seed if prove tier is reached) · **recon:** `docs/recon/aof.md` (RECON-COMPLETE)
**sources:** `redis/src` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: the AOF on/off/rewrite state machine (`startAppendOnly`/`stopAppendOnly`/`applyAppendOnlyConfig`), command feeding and the flush/fsync policy machine (`feedAppendOnlyFile`/`flushAppendOnlyFile` + BIO worker), the background-rewrite handshake (`rewriteAppendOnlyFileBackground`/child/`backgroundRewriteDoneHandler`), the multi-part manifest (dup-modify-persist-swap + crash points), and WAITAOF local+replica ack accounting.

Named abstractions (each is a deviation from source, with the reason):

1. **One main proc for the whole event loop.** Redis is single-threaded; command execution, beforeSleep flush, and serverCron are handlers of one `main` machine. Interleaving = the checker's choice of which enabled handler fires (feed, flush, cron, reap, config toggle, BGREWRITEAOF, WAITAOF). This is exactly the real nondeterminism: unbounded wall-clock/BIO latency between loop turns (`src/server.c:2105-2106`, `src/server.c:1730-1816`).
2. **Writes are offset tokens, not bytes.** A fed command is `w_k` with offset `k` (`master_repl_offset` increments once per feed, mirroring `propagateNow` + `woff` snapshot, `src/server.c:3887,4543-4545`). AOF payload content, SELECT tracking, and RESP framing are recon §9.2.
3. **Files are (name-seq, fsynced-prefix) pairs.** A file's content is summarized by `len` (written) and `synced` (durable) offsets; manifest = `{base_seq?, incr[](seq), hist_count, dirty}` plus an on-disk copy for the crash transition. Serialization of BASE contents is recon §9.3; the child's snapshot is "contains all `w_k` with `k ≤ fork_offset`" — precisely what CoW fork guarantees (`src/aof.c:3395-3412`).
4. **BIO worker = one FIFO mailbox proc.** Job kinds: `Fsync{off}`, `FsyncClose{off}` (`src/bio.c:242-259`). Processing a `Fsync` sets the shared atomic `pending = off` or latches `bio_status = ERR` under failure injection (`src/bio.c:317-333`). FIFO order of one worker keeps `pending` monotone — this *is* the C-FS1 argument (`src/bio.c:333` + submit sites `src/aof.c:1252-1259,1662`).
5. **Child = one-shot proc.** `start` carries `fork_offset`; the child nondeterministically completes as `Ok | Fail | Killed` (kill only via `stopAppendOnly`, SIGUSR1, `src/aof.c:1262-1277`). Completion is reaped by main's `reap` handler — the waitpid dispatch (`src/server.c:1491-1505`). The child-info pipe is telemetry (recon §9.7).
6. **Crash = explicit transition at named points.** Reset volatile state (buf, fd, in-memory manifest pointer, child, pending/fsynced), keep the last *persisted* manifest and each file's `synced` prefix, then run an abstract load: loaded data = all writes `≤ synced` of every file the persisted manifest references. Crash points: between any two steps of the done-handler switch sequence (`src/aof.c:4029-4091`), of `openNewIncrAofForAppend` (`src/aof.c:1103-1134`), of the manifest write itself (`src/aof.c:566-607`). Rename atomicity is assumed (POSIX); torn *manifest content* is therefore impossible — C-MF1 checks the model never persists a manifest referencing un-renamed or un-fsynced artifacts.
7. **Clocks are 3-valued.** `last_fsync`/`postponed_start`/cron periods become `{lt_1s, ge_1s}` and `{none, lt_2s, ge_2s}` — the only comparisons in the source are against 1000 ms and 2000 ms (`src/aof.c:1487,1524,1657`).
8. **Replicas = monotone FACK oracles.** Each replica's `aof_ack` can advance to any value `≤ min(master_repl_offset seen, replica.fsynced)`; FACK emission gated on `fsynced != -1` (`src/replication.c:4682-4690`). The replication stream itself is recon §9.13.
9. **No `restarts N` builtin; no BACKUP lifecycle; no RDB saveparams.** Crash is transition (6); backup is folded into "an external actor may set/clear `rewrite_scheduled` and block fork" (recon §9.4); auto-rewrite trigger is nondeterministic cron instead of growth arithmetic (`src/server.c:1784-1792`).
10. **`aof_last_write_errno`, `aof_cmd_duration`, limiter backoff, INFO counters** — dropped (recon §9.9-9.10). `aofRewriteLimited` is folded into the nondeterministic cron trigger.

Out of scope (recon §9): pipe-ACK mechanism (absent at pin), payload (de)serialization, rewrite emitters, BACKUP lifecycle, upgrade/preload, truncated-tail recovery, child-info pipe, history-unlink timing, syscall internals, I/O threads, replication stream, cluster trim/dismiss.

## 1. Params

    param WRITES:    usize = 3;   // fed write tokens w1..wK (bounded feeds)
    param REWRITES:  usize = 1;   // max rewrite rounds (start attempts that fork)
    param REPLICAS:  usize = 2;   // FACK oracles for WAITAOF
    param WAITERS:   usize = 2;   // blocked WAITAOF clients
    param FSYNC:     usize = 1;   // 0=NO 1=ALWAYS 2=EVERYSEC (server.h:700-702)
    param CRASH:     usize = 1;   // crash transitions allowed (0 in smoke)
    param FAILBIO:   usize = 0;   // injected bio fsync failures (variant, §6)
    param FAILWRITE: usize = 0;   // injected main-thread write errors (variant)

Model blocks:

    model         { WRITES=3; REWRITES=1; REPLICAS=2; WAITERS=2; FSYNC=2; CRASH=0;
        constraint WRITES <= 4; constraint REWRITES <= 2; constraint REPLICAS <= 2;
        constraint WAITERS <= 2; constraint CRASH <= 1; constraint FAILBIO+FAILWRITE <= 1; }
    model always  { ... FSYNC=1; CRASH=0; ... }
    model crash   { ... FSYNC=2; CRASH=1; ... }              // C-MF1/C-RW4 tier
    model failbio { ... FSYNC=2; FAILBIO=1; CRASH=0; ... }   // brief's fsync-failure variant
    model prove4  { WRITES=4; REWRITES=2; FSYNC=2; CRASH=1; ... }  // prove tier only

## 2. State

    machine main daemon {
      aof_state: {OFF, ON, WAIT_RW};              // server.h:2466,387-389
      fd: {CLOSED, OLD_INCR, CUR_INCR, TEMP_INCR};// aof_fd binding; swap aof.c:1121-1126
      buf: seq<w>;                                // aof_buf, |buf| <= WRITES (aof.c:1771-1775)
      write_err: bool;                            // aof_last_write_status (aof.c:1596,1607-1611)
      postponed: {NONE, WAITING, FORCED};         // aof_flush_postponed_start (aof.c:1514-1530)
      fsync_clock: {LT1S, GE1S};                  // mstime - aof_last_fsync (aof.c:1487,1657)
      rewrite_scheduled: bool;                    // aof_rewrite_scheduled (aof.c:4157-4161)
      rewrites_left: usize;                       // REWRITES budget
      // manifest (in-memory) + persisted copy for crash (aof.c:410-437,627-639)
      mem_mf, disk_mf: { base: option<seq>, incr: list<seq>, hist: nat };
      next_base_seq, next_incr_seq: nat;          // curr_*_file_seq (aof.c:458-459,478-484)
      // files: seq -> {len, synced}; temp_base_ok: bool; temp_incr: option<{len,synced}>
      master_off: nat;                            // master_repl_offset
      pending: nat;                               // fsynced_reploff_pending (atomic, bio-written)
      fsynced: int;                               // fsynced_reploff (-1 sentinel, aof.c:1298; server.c:3103)
      bio_status: {OK, ERR};                      // aof_bio_fsync_status (bio.c:321-332)
      waiters: set<(woff, need_local, need_rep, replied?)>;  // clients_waiting_acks (blocked.c:690-696)
    }
    machine bio daemon mailbox<Job>(fifo) { }     // Job = Fsync{off} | FsyncClose{off}
    machine child oneshot { st: {NONE, RUN, DONE_OK, DONE_FAIL, DONE_KILLED}; fork_off: nat; }
    machine replica[REPLICAS] daemon { aof_ack: nat; }  // repl_aof_off (replication.c:1569-1573)

`fsynced = -1` is modeled as `fsynced = SENTINEL`; FACK emission and the
beforeSleep apply gate are SENTINEL-aware exactly as `!= -1` guards are
(`src/server.c:2115`, `src/replication.c:4682`).

## 3. Transitions (each cites the redis path:line)

Main-proc handlers (atomic steps):

- **T1 feed(w)** — enabled when `aof_state==ON ∨ (aof_state==WAIT_RW ∧ child.st==RUN)` and feeds remain; appends `w` to `buf`, `master_off++` (`src/aof.c:1771-1775`; caller `src/server.c:3865-3887,4543-4545`).
- **T2 flush(force?)** — beforeSleep form (`src/server.c:2105-2106`):
  - empty buf: if `synced(cur) == len(cur)` and no pending bio AOF job → `pending = master_off` (`src/aof.c:1467-1479`); elif EVERYSEC ∧ clock GE1S ∧ no fsync in flight → goto fsync-arm (`src/aof.c:1481-1493`); ALWAYS → fsync-arm (`src/aof.c:1495-1498`).
  - non-empty buf, EVERYSEC, !force: if fsync in flight → postpone: NONE→WAITING (return), WAITING∧clock<2s → return, WAITING∧ge_2s → FORCED, write anyway (`src/aof.c:1505-1530`).
  - write step: FAILWRITE variant or nondet-failure → ftruncate-back or partial-keep, `write_err = true`, return (ALWAYS → model-terminate per `exit(1)`, `src/aof.c:1590-1593`) (`src/aof.c:1558-1604`); success → `len(cur) += |buf|`, buf cleared, `write_err = false` (`src/aof.c:1607-1624`).
  - fsync-arm: ALWAYS → `synced(cur) = len(cur)`; `pending = master_off` (`src/aof.c:1641-1654`). EVERYSEC ∧ GE1S ∧ !in_flight → send `Fsync{master_off}` to bio, `synced`-arm marker, clock reset (`src/aof.c:1656-1664`; submit `src/aof.c:1252-1254`).
  - no_fsync_on_rewrite ∧ child RUN → skip fsync-arm (`src/aof.c:1635-1637`) — config-fixed per model block.
- **T3 cron_tick** — nondeterministic choice of (`src/server.c:1730-1816`):
  - scheduled rewrite pickup: if `child.st==NONE ∧ rewrite_scheduled` → T5 (`src/server.c:1740-1746`);
  - auto rewrite: if `aof_state==ON ∧ child.st==NONE` → T5 (`src/server.c:1784-1792`);
  - postponed flush retry: if `postponed != NONE` → T2(force=false) (`src/server.c:1800-1804`);
  - write-error retry: if `write_err` → T2(force=false) (`src/server.c:1808-1816`);
  - reap: if `child.st ∈ {DONE_*}` → T8 (`src/server.c:1491-1505`);
  - wake waiters: T11.
- **T4 start_aof** — OFF→WAIT_RW; if child slot busy or "in_exec" flag → `rewrite_scheduled = true` else immediate T5 (temp-incr branch) (`src/aof.c:1313-1340`); on T5 failure → back to OFF (`src/aof.c:1331-1335`); clears stale `bio_status`/`write_err` (`src/aof.c:1342-1355`).
- **T5 rewrite_start** — guards: child NONE, rewrites_left>0 (`src/aof.c:3339`); force-flush (T2 force=true); **if buf non-empty → abort, failure counted** (`src/aof.c:3353-3372`); open new incr: ON → dup manifest, append fresh `next_incr_seq++` to mem_mf.incr, persist (disk_mf = mem_mf) — *crash point* — then close-swap fd OLD→CUR, send `FsyncClose{pending}` for old fd (`src/aof.c:1092-1134,1257-1259`); WAIT_RW → open TEMP_INCR, record `temp_start_off = master_off` (`src/aof.c:1082-1090`); WAIT_RW extra: **drain bio** (bio mailbox emptied synchronously), `pending = master_off`, `fsynced = 0` (`src/aof.c:3378-3387`); fork: `child.st = RUN, fork_off = master_off`, `rewrites_left--` (`src/aof.c:3395-3430`).
- **T6 stop_aof** — ON/WAIT_RW: if fd ≠ CLOSED: T2(force=true), `synced(cur) = len(cur)` (fsync; FAILBIO can't block this — synchronous), close fd (`src/aof.c:1284-1292`); record end_offset bookkeeping (dropped, recon §9); state = OFF; clear buf, `rewrite_scheduled = false`, `fsynced = SENTINEL`, `pending = 0` (`src/aof.c:1293-1308`); if child RUN → child.st = DONE_KILLED and reap *synchronously* (killAppendOnlyChild waits, `src/aof.c:1262-1277,1301`).
- **T7 child completes** (child proc internal) — RUN → DONE_OK | DONE_FAIL nondeterministically (DONE_KILLED only from T6) (`src/aof.c:3405-3411`; signal path `src/aof.c:4133-4141`); on DONE_OK the temp BASE is durable: `temp_base_ok = true` (`src/aof.c:3258-3334` temp→fsync→rename inside child).
- **T8 reap (done handler)** — `backgroundRewriteDoneHandler` (`src/aof.c:4011-4188`; dispatch `src/server.c:1495-1504`):
  - DONE_OK: dup manifest; new BASE name (old base → hist) (`src/aof.c:446-472,4023-4027`); rename temp BASE — *crash point* (`src/aof.c:4029-4042`); if WAIT_RW: rename TEMP_INCR to fresh `next_incr_seq++` with start=`temp_start_off` — *crash point* — failure here unlinks the new base and aborts (`src/aof.c:4043-4073`); mark rewritten incrs as hist **except the one bound to fd** (`src/aof.c:514-546,530-534`); persist manifest — *crash point*; on persist failure unlink new artifacts, keep old manifest (`src/aof.c:4076-4089`); swap mem pointer (`src/aof.c:4091`); gc hist (set change only) (`src/aof.c:4097-4100`); if WAIT_RW → state = ON, `fsynced = pending` (`src/aof.c:4075-4084`).
  - DONE_FAIL/DONE_KILLED: status/stats; if WAIT_RW: drop buf, delete TEMP_INCR (`src/aof.c:4144-4149`); if WAIT_RW ∧ config-enabled → `rewrite_scheduled = true` (`src/aof.c:4157-4161`).
  - either way: child.st = NONE (resetChildState, `src/server.c:1504,838`).
- **T9 crash** (CRASH budget, enabled at crash points and between loop turns) — volatile reset: buf := ∅, fd := CLOSED, mem_mf := disk_mf, child := NONE, write_err := false, postponed := NONE; `master_off` := loaded offset = max over disk_mf.incr of `min(len, synced)`-style bound; waiters cleared; then startup open: last disk_mf.incr (or fresh seq with O_TRUNC+fsync **before** persist, `src/aof.c:783-799`) (`src/aof.c:2183-2292,742-807`).
- **T10 waitaof(c)** — fast reply `[fsynced ≥ woff, #{r: aof_ack_r ≥ woff}]` or insert into `waiters` with `(woff, need_local, need_rep)` (`src/replication.c:4998-5035`; `src/blocked.c:690-696`).
- **T11 wake_waiters** — scan: a waiter is replied-success and removed iff `#{r: aof_ack_r ≥ woff} ≥ need_rep ∧ (fsynced ≥ woff) ≥ need_local` in the same step (`src/replication.c:5051-5114`); timeout replies current truth without removing criteria (`src/blocked.c:256-260`); if aof disabled while waiting with need_local → error-remove (`src/replication.c:5067-5072`).
- **T12 fack_advance(r)** — replica: `aof_ack_r :=` any value in `[aof_ack_r, fsynced]` when `fsynced ≠ SENTINEL` (monotone bump is the `offset > repl_aof_off` guard, `src/replication.c:1569-1573`; FACK source `src/replication.c:4682-4690`).

Bio-proc handlers:

- **T13 bio_fsync(Fsync{off})** — FAILBIO injection or nondet failure → `bio_status = ERR` (`src/bio.c:318-327`); else `synced(cur) = len(cur)` at submit snapshot, `pending = off`, `bio_status = OK` (`src/bio.c:332-333`). FIFO mailbox = single-worker ordering.
- **T14 bio_fsync_close(FsyncClose{off})** — same then fd-close (`src/bio.c:317-344`); the empty-buf fast path's `bioHasPendingAofFsyncJobs` gate (T2) sees this job until processed (`src/aof.c:1472-1478`, `src/bio.c:388-396`).

BeforeSleep apply step (folded into T2's tail): if `aof_state==ON ∧ fsynced ≠ SENTINEL` → `fsynced = pending` (`src/server.c:2115-2118`).

## 4. Invariant ladder (lowest lemma first; declare in this order)

- **L1 FdStateAgree** — `fd ≠ CLOSED ⟺ aof_state ≠ OFF`; `aof_state == OFF ⟹ buf == ∅` (`src/aof.c:1287-1308`). Type-level lemma; every later proof assumes it.
- **L2 PendingBound** — `fsynced ≤ pending ≤ master_off` whenever `fsynced ≠ SENTINEL`; `pending` and `fsynced` never decrease within an ON/WAIT_RW epoch (`src/bio.c:333`; submit `src/aof.c:1252-1254`; apply `src/server.c:2115-2118`; epoch resets `src/aof.c:1298-1299,3386-3387` are *re-initialization*, which the ladder states explicitly: decreases only at OFF entry or WAIT_RW rewrite start, where fsynced is SENTINEL/0).
- **L3 ManifestShape** — mem_mf and disk_mf each have ≤1 base, strictly increasing incr seqs, and `hist` entries distinct from base∪incr; the seq counters `next_*` never regress (`src/aof.c:349-367,446-488,903-922`).
- **L4 SingleWriter** — at most one incr file has `fd` bound; a new incr's fd replaces the old in the same step as (or after) its manifest persist (`src/aof.c:1103-1134`); the fd-bound incr is the last of mem_mf.incr (ON) or TEMP (WAIT_RW) (`src/aof.c:496-512,1082-1090`).
- **L5 BufCoverage** — every fed `w_k` is in exactly one of: {child snapshot (`k ≤ fork_off`), old-incr `len`, buf, cur/temp-incr `len`}; and `k ≤ fork_off ∧ k ∈ buf` is impossible at rewrite start (the T5 refusal, `src/aof.c:3361-3372`). Depends on L1.
- **L6 SwitchAtomicity** — after a successful reap: disk_mf references exactly {new base} ∪ {fresh incr (WAIT_RW) } ∪ {surviving cur incr (ON)}, all referenced files exist (renames precede persist), and no pre-rewrite incr except the fd-bound one remains type-INCR (`src/aof.c:4029-4091,530-534`). Depends on L3, L4.
- **L7 NoStrand** — `aof_state == WAIT_RW ∧ child.st == NONE ∧ config_enabled ⟹ rewrite_scheduled`; equivalently every WAIT_RW epoch terminates (to ON via T8-OK or OFF via T6) (`src/aof.c:4157-4161,4075-4076`; pickup `src/server.c:1740-1746`). Depends on L1.
- **L8 StopDurability** — on every ON→OFF step, `synced(last_incr) == len(last_incr)` before fd close, and all fed writes `≤ master_off` are in `synced` of some disk_mf file (`src/aof.c:1284-1292`). Depends on L1, L5.
- **L9 NoFalseLocalAck** — any WAITAOF reply with `acklocal = 1` (fast, wake, or timeout path) has `fsynced ≥ woff`; and `fsynced` only reaches values that were submitted with a completed fsync job (T13) or a synchronous fsync (T2-ALWAYS, T6) (`src/replication.c:5021,5106`; `src/blocked.c:258`; set sites `src/bio.c:332-333`, `src/aof.c:1653,1476`, `src/server.c:2115-2118`). Depends on L2.
- **L10 NoFalseReplicaAck** — replied `ackreplicas` equals the true count of replicas with `aof_ack ≥ woff`, and each `aof_ack` only reaches values `≤ fsynced`-at-FACK-time (`src/replication.c:4947-4961,1569-1573,4682-4690`). Depends on L9 (replica's own fsynced obeys L9 inductively — one hop, folded).
- **L11 CrashConsistency** (CRASH=1 blocks) — after any T9: loaded writes ⊆ {`w_k` : `k ≤ synced(f)` for some disk_mf file `f`}; disk_mf is a shape-valid manifest (L3) referencing only fully-renamed files; a torn manifest never loads (`src/aof.c:548-619,594-607`; loader rejection `src/aof.c:271-408`; ordering `src/aof.c:783-799,4029-4089`). Depends on L3, L6.
- **Top: AofSafety** — conjunction: every acknowledged (WAITAOF-replied or ALWAYS-flushed) write survives any subsequent crash; no write is replayed twice after a rewrite switch; every WAIT_RW epoch ends. (`C-FS2` ∧ `C-RW2` ∧ `C-RW4` ∧ `C-WA1` ∧ `C-MF1`.)

## 5. Variants with expected verdicts

| variant | change | expected verdict |
|---|---|---|
| base (FSYNC=2, CRASH=0) | as §1-§4 | all L1–L10 hold (exhaust) |
| `always` | FSYNC=1 | L1–L10 hold; L2 strengthens to `pending == master_off` after each flush (`src/aof.c:1653`) |
| `crash` | CRASH=1 | L1–L11 hold |
| `failbio` | FAILBIO=1 | L1–L10 still hold (**safety**: no false acks — pending stalls, `src/bio.c:318-327`); WAITAOF *liveness* fails by design — expected, documented, not a claim |
| `failwrite` | FAILWRITE=1, FSYNC=2 | L1–L10 hold; write availability degrades (error latch, `src/aof.c:1596-1604`) — not a claim |
| **V-buf (bug injection)** | delete the T5 `buf ≠ ∅` refusal (`src/aof.c:3361-3372`) | **L5 BufCoverage violated** — `w_k` both in snapshot and new incr (double replay); counterexample expected |
| **V-rename (bug injection)** | persist manifest directly, no temp+rename (`src/aof.c:566-607`) | **L11 violated** — torn manifest loadable after T9 |
| **V-skiplast (bug injection)** | remove the fd-bound-incr skip in markRewritten (`src/aof.c:530-534`) | **L6/L4 violated** — current-writing file marked HISTORY and gc'd under the fd |
| **V-drain (bug injection)** | remove the WAIT_RW `bioDrainWorker` (`src/aof.c:3384`) | **L2 violated** — stale pending from the old fd applies to the new epoch (`src/aof.c:3378-3383` comment) |

A counterexample in any V-* variant is an expected-fail control (validates the claim is non-vacuous — the cookbook's shadowed-let trap); base/crash/failbio/failwrite must all pass.

## 6. Sizing estimate

Per-claim product at smoke bounds (WRITES=3, REWRITES=1, REPLICAS=2, WAITERS=2), from recon §10:

- main skeleton ≈ 5.2×10⁴ raw (state×fd×buf×flags×clocks×manifest-shapes×child), reachable ≈ 10–20%;
- bio ≈ 54; replicas ≈ 4²; waiters ≈ 8²; crash copy doubles the manifest dimension only in `crash` blocks.

| claim set | est. explored states | tier |
|---|---|---|
| L1–L4 (state/fd/manifest shape) | 10³–10⁴ | exhaust |
| L5, L6, L7 (rewrite handshake, brief's ~50k) | 3×10⁴–8×10⁴ | exhaust |
| L2, L8, L9, L10 (+bio, +waiters, +replicas) | 10⁵–4×10⁵ | exhaust at bound |
| L11 (crash blocks) | 2×10⁵–5×10⁵ | exhaust at `--max-states 400000`, borderline |
| `prove4` projection (WRITES=4, REWRITES=2, CRASH=1) | ≥10⁶ raw | **prove**: `DANGER_PROVE_WORK=1000000000`, ladder order §4 |

Engine commands:

    bash port/run-model.sh aof -- --max-states 400000
    DANGER_STATE_MEMORY_MB=2048 DANGER_CHECK_THREADS=4 danger check danger/redis_aof.dg -- --max-states 400000
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_aof.dg
    # per-claim iteration once a .proof seed exists:
    danger prove --only L5 danger/redis_aof.dg

`--max-states` goes **after** `--`; lemma ladder proves in declaration order (§4 order is load-bearing); smoke (CRASH=0, FSYNC=2, WRITES=3) must exhaust clean before `prove4` is attempted.

## 7. References

- Source: `redis/src` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (aof.c, server.h, server.c, bio.c, replication.c, blocked.c, childinfo.c)
- Recon: `docs/recon/aof.md` (RECON-COMPLETE) — §9 lists every omission by name
- Brief: `port/briefs/aof.txt` — pipe-ACK items superseded at this pin (recon §9.1)
- Cookbook: `docs/PORT-COOKBOOK.md` (exhaust-vs-prove rule, counterexample discipline)
- N-proc / mailbox idioms: `~/danger/examples/paxos.dg`; lemma-ladder pattern: `~/danger/examples/postgres_deadlock.proof`

DESIGN-COMPLETE
