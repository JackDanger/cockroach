# Recon — Redis AOF: state machine, rewrite switching, manifest, fsync policies, WAITAOF (`src/aof.c`)

**status:** recon-complete · **target:** aof · **sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git -C redis log --oneline -1` → `2c5cf6da3 Add tls-groups-mode ...`)
**scope:** `src/aof.c` (4199 lines, read in full) + AOF fields of `src/server.h` + the call sites that interleave with it: `src/server.c` (beforeSleep/serverCron/checkChildrenDone), `src/bio.c` (fsync worker), `src/replication.c` (WAITAOF + FACK), `src/blocked.c` (blockForAofFsync), `src/childinfo.c` (child telemetry pipe).

## Summary bullets

- Redis is single-threaded; the AOF subsystem's **only true shared-memory concurrency** is main-thread ↔ BIO fsync worker: the worker sets `fsynced_reploff_pending` and `aof_bio_fsync_status` atomically from another thread (`src/bio.c:317-333`), the main thread reads them in beforeSleep (`src/server.c:2115-2118`) and polls job queues (`src/aof.c:1243-1249`). Everything else is event-loop interleaving (beforeSleep flush vs serverCron vs command execution), which is still model-able interleaved state because the flush/cron/command steps interleave nondeterministically around unbounded BIO latency.
- The AOF state machine is 3 states (`AOF_OFF/AOF_ON/AOF_WAIT_REWRITE`, `src/server.h:387-389`). Every transition is in `aof.c`: OFF→WAIT_REWRITE `startAppendOnly` (`src/aof.c:1313-1316`), WAIT_REWRITE→OFF on rewrite-start failure (`src/aof.c:1331-1335`) or `stopAppendOnly` (`src/aof.c:1279-1308`), ON→OFF `stopAppendOnly` (`src/aof.c:1304`), WAIT_REWRITE→ON in the done handler (`src/aof.c:4075-4076`), WAIT_REWRITE→WAIT_REWRITE(retry) via `aof_rewrite_scheduled=1` (`src/aof.c:4160-4161`).
- **The brief's pipe-ACK mechanism does not exist at this pin.** `aofPipeWriteAck`/`aofPipeReadAck`/`aof_rewrite_pipe_buffers`/`aofRewriteCompletionWrite`/`sendReplyToClientACK` match nothing in the tree (grep over `src/`). MP-AOF (7.0-style, this fork) replaced the child→parent diff pipe with **parent-side accumulation**: during `AOF_WAIT_REWRITE` the parent appends to a *temporary INCR file* (`src/aof.c:1082-1090`) fed by `feedAppendOnlyFile` (`src/aof.c:1771-1775`), renamed into place by the done handler (`src/aof.c:4043-4073`). The parent/child handshake at this pin is exactly: **exit code + temp files + waitpid dispatch** (`src/server.c:1470-1505`). The child-info pipe is telemetry only (`src/childinfo.c:49-99`).
- Rewrite-start safety is a *refusal*, not a lock: `rewriteAppendOnlyFileBackground` flushes with force then **aborts the rewrite if `aof_buf` is non-empty** (`src/aof.c:3353-3372`) so a command can never be both unflushed in the old INCR and inside the child's snapshot (double replay) or split across files.
- Manifest updates are copy-modify-swap in memory (`aofManifestDup`/`aofManifestFreeAndUpdate`, `src/aof.c:410-437`) and temp-write→fsync→rename→dir-fsync on disk (`src/aof.c:548-619`); the loader fails the whole process on any malformation, duplicate BASE, or non-monotonic INCR seq (`src/aof.c:271-408`, seq check `src/aof.c:362-367`).
- WAITAOF local durability is two counters and one blocked-client list: `fsynced_reploff` (main, `src/server.h:2590`) only advances from `fsynced_reploff_pending` (atomic, set by the BIO worker, `src/bio.c:333`) while `aof_state == AOF_ON` (`src/server.c:2115-2118`), or once at rewrite completion (`src/aof.c:4077-4083`). Replica acks are `repl_aof_off` per slave, monotone (`src/replication.c:1569-1573`).

## 1. Structures (model state and its C correspondents)

| model field | source | cited |
|---|---|---|
| `aof_state ∈ {OFF, ON, WAIT_REWRITE}` | `server.aof_state` | `src/server.h:2466`; defines `src/server.h:387-389` |
| `fd_open` / which file fd binds | `server.aof_fd` | `src/server.h:2483`; swap `src/aof.c:1121-1126` |
| `aof_buf` (bounded queue of write tokens) | `server.aof_buf` | `src/server.h:2482`; append `src/aof.c:1771-1775`; clear `src/aof.c:1618-1624` |
| `aof_selected_db` | `server.aof_selected_db` | `src/server.h:2484`; reset to force SELECT `src/aof.c:3349-3351` (folded away, §9) |
| `fsync_policy ∈ {NO, ALWAYS, EVERYSEC}` | `server.aof_fsync` | `src/server.h:2467`; defines `src/server.h:700-702` |
| `last_incr_size`, `last_incr_fsync_offset` | `server.aof_last_incr_size`, `server.aof_last_incr_fsync_offset` | `src/server.h:2475-2477`; updated `src/aof.c:1614-1615,1651,1661` |
| `last_write_status ∈ {OK, ERR}` | `server.aof_last_write_status` | `src/server.h:2495`; set/clear `src/aof.c:1596,1607-1611` |
| `flush_postponed` (2s bounded clock) | `server.aof_flush_postponed_start` | `src/server.h:2485`; postpone window `src/aof.c:1514-1530` |
| `last_fsync` tick | `server.aof_last_fsync` | `src/server.h:2486`; everysec gate `src/aof.c:1656-1664` |
| `rewrite_scheduled` | `server.aof_rewrite_scheduled` | `src/server.h:2481`; cron pickup `src/server.c:1740-1746` |
| `child ∈ {none, AOF(running), done(ok/fail/killed)}` | `server.child_type`, `server.child_pid` | `src/server.h:2231-2232`; `CHILD_TYPE_AOF` `src/server.h:2159`; dispatch `src/server.c:1491-1505` |
| manifest: `base?`, `incr[] (seqs, start_off, end_off?)`, `hist[]`, `curr_base_seq`, `curr_incr_seq`, `dirty` | `aofManifest`, `aofInfo` | `src/server.h:2122-2145`; create `src/aof.c:160-170` |
| `master_repl_offset` (monotone write clock) | `server.master_repl_offset` | `src/server.h:2529` (area); client `woff` snapshot `src/server.c:4543-4545` |
| `fsynced_pending` (atomic, worker-written) | `server.fsynced_reploff_pending` | `src/server.h:2586-2589`; set `src/bio.c:333`, `src/aof.c:3386,1476,1653` |
| `fsynced` (main-only) | `server.fsynced_reploff` | `src/server.h:2590`; applied `src/server.c:2115-2118`, `src/aof.c:4077-4083` |
| `bio_fsync_status ∈ {OK, ERR}` (atomic) | `server.aof_bio_fsync_status` | `src/server.h:2501`; set `src/bio.c:321-327,332`; consumed `src/server.c:5572-5577`, cleared on reopen `src/aof.c:1342-1348` |
| per-replica `aof_ack` (monotone) | `slave->repl_aof_off` | `src/server.h:1679`; bump `src/replication.c:1569-1573`; counted `src/replication.c:4947-4961` |
| WAITAOF blocked set: `(woff, numlocal, numreplicas)` | `server.clients_waiting_acks`, `c->bstate` | `src/server.h:2663,1388-1390`; block `src/blocked.c:690-696` |
| child→parent channel | **exit code only** via `waitpid` | `src/server.c:1471-1505`; telemetry pipe `src/childinfo.c:49-99` |

On-disk artifacts the crash model needs: manifest file (atomic rename, `src/aof.c:594-607`), BASE file (temp→rename `src/aof.c:4029-4042`), INCR files (fsync'd prefixes), temp INCR (`src/aof.c:1084-1090`, renamed `src/aof.c:4043-4073`, deleted on failure `src/aof.c:4144-4148`).

## 2. Interaction surface (the interleaving points)

All main-thread steps are atomic in the model (single event loop); the interleavings that matter are (a) which main-thread step runs next, and (b) where the BIO worker's completion lands relative to them:

1. **Command execution → propagate → `feedAppendOnlyFile`** — buffer append only when `aof_state == AOF_ON` **or** (`AOF_WAIT_REWRITE` ∧ `child_type == CHILD_TYPE_AOF`) (`src/aof.c:1771-1775`); called from `propagateNow` (`src/server.c:3887`); client `woff` snapshot after propagation (`src/server.c:4543-4545`).
2. **beforeSleep flush** — `flushAppendOnlyFile(0)` every loop turn when state ∈ {ON, WAIT_REWRITE} (`src/server.c:2105-2106`); then `fsynced ← pending` gate (`src/server.c:2115-2124`).
3. **serverCron** — scheduled-rewrite pickup (`src/server.c:1740-1746`), growth-triggered auto rewrite (`src/server.c:1784-1792`), postponed-flush retry (`src/server.c:1800-1804`), write-error retry once/sec (`src/server.c:1808-1816`), `checkChildrenDone` → `backgroundRewriteDoneHandler` (`src/server.c:1491-1505`).
4. **BIO worker completions** — fsync job sets `aof_bio_fsync_status` and `fsynced_reploff_pending` (`src/bio.c:317-333`); pending-job count polled by `aofFsyncInProgress` (`src/aof.c:1243-1249` via `src/bio.c:376-386`) and `bioHasPendingAofFsyncJobs` (`src/bio.c:388-396`, used at `src/aof.c:1476`); full drain at WAIT_REWRITE rewrite start (`bioDrainWorker`, `src/aof.c:3384`, `src/bio.c:398`) — the race it prevents is documented at `src/aof.c:3378-3383` (stale pending from the old fd jumping the ack offset).
5. **Child lifecycle** — `redisFork(CHILD_TYPE_AOF)` (`src/aof.c:3395`; `src/server.c:7918`), child writes temp BASE and exits 0/1 (`src/aof.c:3396-3412`); kill path `killAppendOnlyChild` (SIGUSR1 + blocking waitpid + temp cleanup, `src/aof.c:1262-1277`); parent reaps in `checkChildrenDone` (`src/server.c:1470-1505`) → `backgroundRewriteDoneHandler(exitcode, bysignal)` (`src/aof.c:4011-4188`), then `resetChildState` (`src/server.c:1504`, def `src/server.c:838`).
6. **Config toggles** — `applyAppendOnlyConfig` → `stopAppendOnly`/`startAppendOnlyWithRetry` (`src/aof.c:1358-1366`); `BGREWRITEAOF` command (`src/aof.c:3436-3455`).
7. **WAITAOF** — command fast path or block (`src/replication.c:4998-5035`), wake-up scan `processClientsWaitingReplicas` (`src/replication.c:5051-5114`), timeout reply (`src/blocked.c:256-260`), replica FACK arrival bumps `repl_aof_off` (`src/replication.c:1560-1574`), FACK sent only when `fsynced_reploff != -1` (`src/replication.c:4682-4690`).

## 3. AOF state machine (→ claims C-SM1..C-SM3)

Transition table, each with its only call site:

| from → to | where | cited |
|---|---|---|
| OFF → WAIT_REWRITE | `startAppendOnly` first statement | `src/aof.c:1313-1316` |
| WAIT_REWRITE → OFF | rewrite trigger failed in `startAppendOnly` | `src/aof.c:1330-1335` |
| WAIT_REWRITE → OFF | `stopAppendOnly` (fd may be -1 or bound to temp INCR) | `src/aof.c:1279-1308` (fd guard `1283-1292`) |
| ON → OFF | `stopAppendOnly`: force-flush, fsync, **close**, then state=OFF | `src/aof.c:1284-1304` |
| WAIT_REWRITE → ON | done handler success tail + `fsynced ← pending` | `src/aof.c:4075-4084` |
| WAIT_REWRITE → WAIT_REWRITE | child failed/killed → `aof_rewrite_scheduled = 1` (only if `aof_enabled`) | `src/aof.c:4157-4161` |
| (no transition) ON → ON | rewrite failure while ON: state untouched, status/stats set | `src/aof.c:4130-4141` |

Claims:
- **C-SM1 (state/fd agreement).** `aof_fd != -1 ⟹ aof_state ≠ OFF`; `aof_state == OFF ⟹ aof_fd == -1` after `stopAppendOnly` returns (`src/aof.c:1287-1296`). And: entering OFF happens at most once per ON/WAIT_REWRITE epoch and only via `stopAppendOnly` or failed `startAppendOnly`.
- **C-SM2 (no stranded WAIT_REWRITE).** After every done-handler exit: `aof_state == WAIT_REWRITE ∧ aof_enabled ⟹ aof_rewrite_scheduled == 1 ∨ child == AOF` (`src/aof.c:4157-4161` vs success `src/aof.c:4075-4076`); combined with cron pickup (`src/server.c:1740-1746`) WAIT_REWRITE is always exited or re-armed. Child failure (any exitcode/bysignal) cannot strand the parent — the brief's "children termination check" concern is discharged by the waitpid dispatch reaching `backgroundRewriteDoneHandler` unconditionally (`src/server.c:1495-1505`) and the unconditional cleanup block (`src/aof.c:4143-4188`).
- **C-SM3 (stop durability).** ON→OFF: `flushAppendOnlyFile(1)` then `redis_fsync` then `close` happen before `aof_state = AOF_OFF` and before `aof_buf` is freed (`src/aof.c:1284-1308`); every command fed while ON is on disk (fsynced) before the fd closes — no acknowledged write is lost at turn-off. (fsync failure is logged, not fatal, `src/aof.c:1288-1291` — model variant V-stop-nofsync below.)

## 4. Flush/fsync policy machine (→ claims C-FS1..C-FS4)

`flushAppendOnlyFile(force)` (`src/aof.c:1455-1700`), called from beforeSleep (`src/server.c:2105-2106`), cron retries (`src/server.c:1800-1816`), forced at rewrite start (`src/aof.c:3353`), stop (`src/aof.c:1285`), backup seal (`src/aof.c:3866`):

- **Empty-buffer fast path:** if `last_incr_fsync_offset == last_incr_size` and no pending BIO AOF job, lift `pending` to `master_repl_offset` (`src/aof.c:1467-1479`) — this is the WAITAOF anti-hang fix for `RM_Call NO_AOF`; note the gate also waits for `BIO_CLOSE_AOF` jobs (`src/aof.c:1472-1478`).
- **EVERYSEC postpone:** if a BIO fsync is in flight and !force, postpone; after 2000 ms postpone budget, fall through and write anyway, `aof_delayed_fsync++` (`src/aof.c:1505-1530`).
- **Write error:** short write → `ftruncate` back to `last_incr_size`; unrecoverable-trim → keep partial, set `aof_last_write_status = C_ERR` and **stop accepting writes** (error check at write time is `writeCommandsGetDiskErrorMessage`, `src/server.c:5566-5577`); ALWAYS policy → `exit(1)` (`src/aof.c:1558-1604`). Recovery on next successful write (`src/aof.c:1607-1611`).
- **ALWAYS fsync:** synchronous `redis_fsync` on every flush, failure → `exit(1)`; sets `last_incr_fsync_offset`, `last_fsync`, `pending = master_repl_offset` (`src/aof.c:1641-1654`).
- **EVERYSEC fsync:** if ≥1000 ms since `last_fsync` and no fsync in flight, submit `aof_background_fsync` (job carries `master_repl_offset`, `src/aof.c:1252-1254` → `src/bio.c:252`), set `last_incr_fsync_offset` at submit time; `last_fsync` updated even if the job was already in flight (`src/aof.c:1656-1664`).
- **no-appendfsync-on-rewrite:** skips the fsync section while any child active (`src/aof.c:1635-1637`).
- Test fault injection exists (`DEBUG AOF-FLUSH-FORCE error|stall`, `src/aof.c:1409-1432`) — the model's failure-injection variants mirror exactly these two knobs.

Claims:
- **C-FS1 (pending/fsynced monotone & bounded).** `fsynced_reploff` and `fsynced_reploff_pending` never decrease and never exceed `master_repl_offset` (worker sets pending only to job offsets recorded at submit, `src/bio.c:333` + `src/aof.c:1252-1254`; FIFO per worker keeps submissions ordered; drain at rewrite start prevents cross-fd stale offsets, `src/aof.c:3378-3387`; apply gate `src/server.c:2115-2118`; rewrite-completion apply `src/aof.c:4077-4083`). `fsynced ≤ pending ≤ master_repl_offset` invariant.
- **C-FS2 (ALWAYS ⇒ write-then-fsync before reply).** With `AOF_FSYNC_ALWAYS`, when flush returns successfully, every byte of `aof_buf` is written and fsynced and `pending == master_repl_offset` before the event loop replies to clients (`src/aof.c:1614-1654`, call ordering `src/server.c:2100-2106` comment 2101-2104).
- **C-FS3 (EVERYSEC window).** At most one BIO fsync job for the current fd in flight (submit gated by `!sync_in_progress`, `src/aof.c:1658-1660`); a non-empty buffer is postponed at most one 2 s budget before an unconditional write (`src/aof.c:1514-1530`); empty-but-unfsynced page-cache data triggers fsync on the ≥1 s gate even with an empty buffer (`src/aof.c:1481-1493`). The delayed-fsync window never overlaps two write windows incorrectly: `last_incr_fsync_offset` is set only at submit (`src/aof.c:1661`) or after synchronous fsync (`src/aof.c:1651`), and the empty-buf fast path re-checks `bioHasPendingAofFsyncJobs` before lifting pending (`src/aof.c:1472-1478`).
- **C-FS4 (error latches writes, not data).** After a write error with policy ≠ ALWAYS: `aof_last_write_status == C_ERR` until a flush fully succeeds (`src/aof.c:1596-1611`); buffered commands are never dropped from `aof_buf` except via successful write (`src/aof.c:1614-1624`) or the WAIT_REWRITE failure cleanup (`src/aof.c:4144-4148`).

## 5. Parent/child rewrite handshake (→ claims C-RW1..C-RW5)

Start path `rewriteAppendOnlyFileBackground` (`src/aof.c:3338-3434`):

1. Exclusion guards: `hasActiveChildProcess()` (`src/aof.c:3339`), backup snapshot states (`src/aof.c:3340-3344`).
2. Force SELECT refresh + force flush (`src/aof.c:3349-3353`); **refuse if `aof_buf` non-empty** — rationale in the comment: buffered commands are in the child's snapshot, so rotating now would replay them twice or split a command across files (`src/aof.c:3355-3372`); counted as a failure for the backoff limiter (`src/aof.c:3369-3371`, limiter `src/aof.c:1205-1240`).
3. `openNewIncrAofForAppend()` (`src/aof.c:1073-1139`): in `AOF_WAIT_REWRITE` open the **temp INCR** and record `tempIncAofStartReplOffset` (`src/aof.c:1082-1090`); in `AOF_ON` dup-manifest → `getNewIncrAofName` (`src/aof.c:474-488`) → open → persist manifest → only then fsync+close old fd in background and swap `aof_fd` (`src/aof.c:1103-1134`). Rollback on any failure (`src/aof.c:1136-1139`).
4. WAIT_REWRITE-only: `bioDrainWorker(BIO_AOF_FSYNC)` then `pending = master_repl_offset`, `fsynced = 0` (`src/aof.c:3378-3387`).
5. Fork; child writes `temp-rewriteaof-bg-<pid>.aof` via `rewriteAppendOnlyFile` (`src/aof.c:3258-3334`, temp→fsync→rename-to-tempfile-name is inside; final rename is the parent's) and `exitFromChild(0|1)` (`src/aof.c:3396-3412`); parent records `aof_rewrite_time_start` (`src/aof.c:3421-3430`).

Completion path `backgroundRewriteDoneHandler` (`src/aof.c:4011-4188`):

- Success: dup manifest (`src/aof.c:4023-4025`) → new BASE name + old BASE→HISTORY (`getNewBaseFileNameAndMarkPreAsHistory`, `src/aof.c:446-472`) → rename temp BASE (`src/aof.c:4029-4042`) → if WAIT_REWRITE rename temp INCR to a fresh INCR name carrying `tempIncAofStartReplOffset` (`src/aof.c:4043-4073`) → `markRewrittenIncrAofAsHistory` (**skips the last INCR when `aof_fd != -1`** because it is still being written, `src/aof.c:514-546`, skip at `530-534`) → `persistAofManifest` (`src/aof.c:4076-4089`) → atomic pointer swap (`src/aof.c:4091`) → size bookkeeping → `aofDelHistoryFiles` (async, failure benign, `src/aof.c:4100`, `697-722`) → WAIT_REWRITE→ON + `fsynced ← pending` (`src/aof.c:4075-4084`).
- Failure (exit≠0 or signal): status/stats (`src/aof.c:4130-4141`); cleanup: remove child temp files (`src/aof.c:4144`, `aofRemoveTempFile` `src/aof.c:3457-3466`); if WAIT_REWRITE: drop `aof_buf` + delete temp INCR (`src/aof.c:4145-4149`) and re-arm `aof_rewrite_scheduled` when enabled (`src/aof.c:4157-4161`).
- Kill path: `stopAppendOnly`→`killAppendOnlyChild` reaps synchronously, so the done handler is never invoked for that child (`src/aof.c:1262-1277,1301`; `resetChildState` `src/server.c:838`).

Claims:
- **C-RW1 (rewrite exclusion).** At most one AOFRW child exists at any time; `child_type` is a single slot (`src/server.h:2231-2232`) guarded by `hasActiveChildProcess` at every fork site (`src/aof.c:3339`; scheduling funnels through cron `src/server.c:1740-1746` and command `src/aof.c:3440-3444`).
- **C-RW2 (buffer coverage / no double replay).** A rewrite starts only with an empty `aof_buf` (`src/aof.c:3361-3372`); hence every fed command is in exactly one of {child snapshot (pre-fork), old INCR (flushed), aof_buf/new INCR (post-fork)} — never replayed twice, never lost at the switch. **Handoff diff is never empty at switch**: commands fed during rewrite land in aof_buf→(temp) INCR via `feedAppendOnlyFile`'s WAIT_REWRITE+child condition (`src/aof.c:1771-1775`) and the temp INCR is renamed, not dropped (`src/aof.c:4043-4073`). (This replaces the brief's "diff never empty at handoff (aof_rewrite_pipe_buffers)" — pipe removed at this pin, see §9.)
- **C-RW3 (completion handled exactly once, no strand).** `checkChildrenDone` dispatches on `pid == server.child_pid` and calls `resetChildState` right after (`src/server.c:1491-1505`); every done-handler exit leaves the pair (state, scheduled) consistent per C-SM2; a killed child (SIGUSR1) is not misreported as failure (`src/aof.c:4133-4141`, `src/server.c:1482-1487`).
- **C-RW4 (switch atomicity at the manifest level).** On success: BASE rename happens **before** INCR-rename and **before** manifest persist, and the in-memory swap happens only after persist succeeds (`src/aof.c:4029-4091`); any intermediate failure unlinks the new artifacts and leaves the old manifest/live set untouched (`src/aof.c:4033-4041,4056-4071,4078-4089`). A crash therefore sees either the full old set or the full new set (plus possibly orphan temp/new files the loader never references).
- **C-RW5 (current-writing file survives GC).** `markRewrittenIncrAofAsHistory` never marks the INCR bound to `aof_fd` (`src/aof.c:530-534`); `aofDelHistoryFiles` only deletes HISTORY entries (`src/aof.c:706-720`); ⇒ the file being appended is never unlinked from under the fd.

## 6. Multi-part manifest (→ claims C-MF1..C-MF4)

- In-memory: single `server.aof_manifest` pointer; mutations are dup→modify→persist→swap (`src/aof.c:410-437`; used at `src/aof.c:1092-1134` and `src/aof.c:4023-4091`). `dirty` gates persistence (`src/aof.c:627-639`).
- On-disk write: temp file → full write → `redis_fsync` → `rename` → `fsyncFileDir` (`src/aof.c:548-619`); on failure the temp file is bg-unlinked (`src/aof.c:614-616`).
- Load: strict, process-fatal on any error (`exit(1)`, `src/aof.c:395-408`): duplicate BASE rejected (`src/aof.c:349-353`), non-monotonic INCR seq rejected (`src/aof.c:362-367`), missing fields rejected (`src/aof.c:338-342`), unknown type rejected (`src/aof.c:369-372`), empty manifest rejected (`src/aof.c:292-297`).
- "incr file started while another is OPEN fails closed": at this pin the guard is structural, not an fopen check — a second live INCR can only be created through `openNewIncrAofForAppend`, which closes the old fd in the same step (`src/aof.c:1121-1126`), and through the done-handler rename which targets a *fresh* seq name (`src/aof.c:4046-4050`); `getNewIncrAofName` skips any name already referenced (`src/aof.c:478-484` via `aofManifestReferencesFile` `src/aof.c:903-922`). The crash-side ordering at startup is explicit: new INCR is opened O_TRUNC, **fsynced, and only then** the manifest naming it is persisted (`src/aof.c:783-799`).
- Load-side combination validity: BASE then INCRs in seq order (`loadAppendOnlyFiles`, `src/aof.c:2183-2292`); a truncated/broken file is only tolerated when it is the **last** file (`src/aof.c:2224-2237,2259-2272`); a manifest-referenced file missing on disk is fatal (`src/aof.c:2198-2204`).
- Replication offsets: last INCR `start_offset`/`end_offset` bookkeeping (`updateCurIncrAofEndOffset` `src/aof.c:1141-1155`, `updateReplOffsetAndResetEndOffset` `src/aof.c:1157-1182`) keeps `master_repl_offset` monotone across restart.

Claims:
- **C-MF1 (manifest crash atomicity).** Any crash leaves either the old or the new manifest file, never a torn one (rename atomicity, `src/aof.c:594-607`); load of either succeeds (old set is still complete because new artifacts are never referenced before persist, and history GC runs after persist, `src/aof.c:4100`).
- **C-MF2 (shape invariants).** ≤1 BASE (`src/aof.c:349-353`, `446-472`); INCR seqs strictly increasing (`src/aof.c:362-367`, `478-484`); exactly one open-for-append INCR at a time (fd swap `src/aof.c:1121-1126`); HISTORY ∩ (BASE ∪ INCR) = ∅ by construction (`src/aof.c:451,530-546`).
- **C-MF3 (fail-closed second INCR).** There is never a moment when two manifest-referenced INCR files are both open for append; the new fd replaces the old in one step and the old fd is fsync+close'd via `aof_background_fsync_and_close` (`src/aof.c:1121-1126,1257-1259`).
- **C-MF4 (startup truncation ordering).** A leftover file at a new INCR's name is truncated and fsynced **before** the manifest referencing it is persisted (`src/aof.c:783-799`); post-load repl offset never regresses below the last INCR's end/start+size (`src/aof.c:1157-1182`).

## 7. WAITAOF (→ claims C-WA1..C-WA3)

- Client `woff` = `master_repl_offset` after its last propagating write (`src/server.c:4543-4545`).
- `waitaofCommand`: fast path replies `[fsynced ≥ woff, countAOFReplicas(woff)]` (`src/replication.c:5019-5027`); else `blockForAofFsync` (`src/blocked.c:690-696`) and force an ack round (`src/replication.c:5033-5035`).
- Wake scan `processClientsWaitingReplicas`: memoized counting, local gate `fsynced_reploff ≥ reploffset` checked **before** reply+unblock (`src/replication.c:5104-5114`); timeout path replies with the *current* truth (`src/blocked.c:256-260`).
- Replica side: master sends `REPLCONF ACK <off> FACK <fsynced>` only when `fsynced != -1` (`src/replication.c:4682-4690`); master records `repl_aof_off` monotone (`src/replication.c:1569-1573`); counting skips non-online replicas (`src/replication.c:4947-4961`).
- `-1` sentinel discipline: `stopAppendOnly` sets `fsynced = -1`, `pending = 0` (`src/aof.c:1298-1299`); boot sets `fsynced = aof_enabled ? 0 : -1` (`src/server.c:3103`); blocked numlocal clients are force-errored if appendonly is turned off while waiting (`src/replication.c:5067-5072`).

Claims:
- **C-WA1 (no false local ack).** A WAITAOF reply (fast path, unblock, or timeout) reports `acklocal = 1` only if `fsynced_reploff ≥ woff` at reply time (`src/replication.c:5021,5106,` `src/blocked.c:258`); `fsynced_reploff` only advances to values submitted with a real fsync job (`src/bio.c:318-333`) or set after a synchronous fsync (`src/aof.c:1650-1654`) or the empty-buf all-synced fast path (`src/aof.c:1467-1479`).
- **C-WA2 (no false replica ack).** `replicationCountAOFAcksByOffset` counts replica `r` only if `r.repl_aof_off ≥ offset`, and `repl_aof_off` is monotone and only sourced from a FACK the replica computed from *its own* `fsynced_reploff` (`src/replication.c:1569-1573,4682-4690,4947-4961`).
- **C-WA3 (wake consistency).** A blocked client is unblocked with success iff both gates pass in the same scan (`src/replication.c:5085-5114`); the beforeSleep `dont_sleep` hint on `fsynced` change (`src/server.c:2120-2124`) makes the wake prompt (liveness note, not safety).

## 8. Candidate claims — sized exhaust-feasible

Tier rule (cookbook): product ≤ ~500k states → exhaust; else `danger prove` with the lemma ladder. Sizes below assume the design's params: WRITES=3 clients' writes (bounded tokens), 1 rewrite round (REWRITES=1), REPLICAS∈{0,2}, FSYNC∈{always,everysec}, BIO queue ≤2.

| claim | scope (procs × state) | rough product | tier |
|---|---|---|---|
| C-SM1..C-SM3 state/stop | main × child(4) × buf(0..3) × fd(3) | ~10³–10⁴ | exhaust |
| C-FS1 pending/fsynced monotone | main × bio(FIFO≤2) × offsets(0..3)³ | ~10⁴–10⁵ | exhaust |
| C-FS2 ALWAYS before-reply | main only + bio | ~10³ | exhaust |
| C-FS3 EVERYSEC window | main × bio(≤1 in flight for cur fd) × clocks(3) | ~10⁴–10⁵ | exhaust |
| C-RW1..C-RW5 handshake | main × child × manifest shapes(≤6) × buf | ~5×10⁴ (brief estimate ~50k, agrees) | exhaust (3 writes + 1 child) |
| C-MF1..C-MF4 manifest | main × crash points(≤4) × shapes | ~10⁴–10⁵ | exhaust; crash-point injection variant |
| C-WA1..C-WA3 | main × bio × replicas(2) × waiters(2) × offsets(0..3) | ~10⁵–4×10⁵ | exhaust at bound, borderline → prove for 4 writes |
| full model (all claims) | above combined | ~5×10⁴–4×10⁵ | **exhaust** at WRITES=3/REWRITES=1 per brief; `--max-states 400000`; prove tier for WRITES=4+ / 2 rewrite rounds (`DANGER_PROVE_WORK=1000000000`) |

Failure-injection variants (from the brief + in-tree knobs): bio fsync failure (`aofFlushFaultInjection`-style stall, `src/aof.c:1425-1429`; worker error path `src/bio.c:318-327`), write error (`src/aof.c:1417-1423`), child killed mid-rewrite (`src/aof.c:1262-1277`), crash between manifest rename points (`src/aof.c:566-607`) and between BASE/INCR renames (`src/aof.c:4029-4073`).

## 9. What is modeled away (each omission named)

1. **Child→parent accumulation pipe (aof_rewrite_pipe_buffers, aofPipeWriteAck/ReadAck, aofRewriteCompletionWrite, sendReplyToClientACK):** named in the brief but **absent at this pin** (grep over `src/` finds nothing). Superseded by parent-side temp-INCR accumulation (§5). Not modeled because it does not exist; the brief's "diff never empty at handoff" claim is re-expressed as C-RW2.
2. **AOF payload serialization/parsing:** `catAppendOnlyGenericCommand` (`src/aof.c:1703-1719`), `loadSingleAppendOnlyFile`'s RESP parser (`src/aof.c:1854-2160`), SELECT tracking (`aof_selected_db`, `src/aof.c:1739-1751`), timestamp annotations (`src/aof.c:1703-1720`). Parsers/formatters: no interleaved state. Writes are opaque tokens with offsets.
3. **Dataset rewrite serialization:** `rewriteAppendOnlyFileRio` + all `rewrite*Object` emitters (`src/aof.c:2314-3256`), `rdbSaveRio` preamble (`src/aof.c:3286-3295`), `aof_use_rdb_preamble`. Child-local, sequential, single-threaded.
4. **The BACKUP command state machine** (`src/aof.c:3548-3991`): interacts with AOFRW only through guard bits (`backupIsInProgress` gates at `src/server.c:1742,1787`, `src/aof.c:3340-3344,3437`) and the post-completion hooks (`src/aof.c:4182-4187`). Named as a boundary: the model treats backup as "another actor that can suppress/schedule rewrites", folded into the existing scheduled-rewrite nondeterminism. Full backup lifecycle is a separate subsystem.
5. **Upgrade/preload paths:** `aofUpgradePrepare`/`upgradeAofIfNeeded` (`src/aof.c:649-695,2161-2181`), preload-file install (`src/aof.c:809-1051`). Startup-only, single-threaded, before any concurrent actor exists.
6. **Truncated/corrupt-tail recovery** (`aof-load-truncated`, `aof_load_corrupt_tail_max_size`, `src/aof.c:2103-2155`) and `redis-check-aof`: operator recovery tooling, no runtime interleaving.
7. **Child-info pipe** (`src/childinfo.c:49-163`): CoW/progress telemetry; the parent's `receiveChildInfo` (`src/server.c:1498-1503`) mutates only stats. The *only* load-bearing child→parent channel is the exit code (§5).
8. **History-file deletion timing** (`bg_unlink` via `aofDelHistoryFiles`, `src/aof.c:697-722`): async unlink of files no longer referenced; failure is explicitly benign (`src/aof.c:4097-4100`). Modeled only as the set-membership change (C-MF2/C-RW5), not as a bio process.
9. **Backoff limiter and size accounting:** `aofRewriteLimited` exponential delay (`src/aof.c:1205-1240`), `aof_current_size`/growth trigger (`src/server.c:1784-1792`), `aof_cmd_duration` estimate (`src/aof.c:43-46,4150-4156`). Heuristics/stats; the model's rewrite trigger is nondeterministic instead of size-driven.
10. **Latency monitors, INFO fields, `aof_delayed_fsync` counter, `aof_flush_sleep`:** observability only.
11. **Real syscall semantics of write/fsync/rename:** modeled as atomic steps with success/failure/injected-crash outcomes; page-cache timing inside the kernel is out of scope (the fsync *protocol* is in scope).
12. **I/O threads / TLS pending-data glue** (`src/server.c:2026-2046`): the ordering requirement (flush before client writes, `src/server.c:2100-2106`) is kept; the threading is not modeled (I/O threads don't touch AOF state).
13. **Replication stream machinery** (backlog, PSYNC, online transition): replicas are abstract monotone FACK oracles bounded by the master's offset (C-WA2); the stream itself is the replication subsystem's recon.
14. **Module/key-notification replay glue** in the loader (`firePerKeyJobsBetweenSubcommands` etc., `src/aof.c:2034-2064`): replay-internal, single-threaded.
15. **Cluster slot-trim / CoW page dismissal** in the rewrite loop (`src/aof.c:3185-3194,3215-3219`): memory management inside the child.

## 10. Sizing estimate (state-space product per claim/param set)

Per-proc variable counts at the smoke bound (WRITES=3, REWRITES=1, REPLICAS=2, FSYNC=2 policies run separately):

- main: aof_state(3) × fd(3: closed/old/new) × buf(2⁰..2³ occupancy ⇒ ≤8, but monotone append⇒4) × scheduled(2) × write_err(2) × postponed(3: none/<2s/forced) × manifest shape(≤6: ∅, B, B+I, B+I+I, B+I+H, B+H+I') × child(4: none/run/ok/fail+killed) ≈ 3·3·4·2·2·3·6·4 ≈ **5.2×10⁴** upper skeleton, heavily pruned by reachability (realistic reachable ≈ 10–20%).
- bio: queue length(0..2) × job offsets(≤3²) × status(2) ≈ 54.
- replica ×2: aof_ack(0..3) each ⇒ 16.
- waiters ×2: (woff 0..3, satisfied 2) each ⇒ 16.

Combined worst-case product ≈ 5.2×10⁴ · 54 · 16 · 16 ≈ **7×10⁸ raw**, but the interleaving semantics collapse most combinations (single main proc; bio steps only at job boundaries; offsets move monotonically). Expected explored state count ≈ **3×10⁴–4×10⁵** — matches the brief's "~50k states ⇒ exhaust ok with 3 clients + 1 child" and fits `--max-states 400000` (`port/run-model.sh aof -- --max-states 400000`).

**Recommendation:** exhaust tier at (WRITES=3, REWRITES=1, REPLICAS=2) for all C-* claims; go to `danger prove` (`DANGER_PROVE_WORK=1000000000`, lemma ladder in design §5) only for the WRITES=4 / REWRITES=2 projection, where the manifest-shape × offset product crosses ~10⁶.

RECON-COMPLETE
