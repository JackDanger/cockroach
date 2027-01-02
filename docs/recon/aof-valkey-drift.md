# Valkey drift — AOF subsystem (recon of record: `docs/recon/aof.md`)

**target pin:** valkey @ `cd9f4b3eaea82038df1914373461ef10e7d15afd`
(checkout `/home/termag/termag/projects/redis/valkey`, verified
`git log -1` → `cd9f4b3eaea Skip the redundant delete in GETDEL ...`)
**recon of record:** redis @ `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`
(`docs/recon/aof.md`, RECON-COMPLETE; model `danger/redis_aof.dg`)
**sources inspected:** `src/aof.c` (read at all claim-bearing regions),
`src/childinfo.c`, plus the recon's other cited surfaces (`src/server.h`,
`src/server.c`, `src/bio.c`, `src/replication.c`, `src/blocked.c`,
`src/config.c` for defaults).

## 1. FILE MAP

None of the recon's cited files was renamed. The valkey tree's renames/new
siblings (`io_threads.c`, `hashtable.c`, `cluster_migrateslots.c`,
`lrulfu.c`) are not part of the AOF citation set.

| recon cites (redis@2c5cf6d) | valkey file | rename? | drift size (lines redis → valkey) |
|---|---|---|---|
| `src/aof.c` (4199) | `src/aof.c` | no | 4199 → 4552 (+353; offload flush, retry buf, headers/integrity, sync-RDB adopt, repl-offset tracking) |
| `src/server.h` | `src/server.h` | no | 5220 → 4776 (valkey forked 7.2.4; AOF field block intact, `slave`→replica `repl_data` nesting) |
| `src/server.c` | `src/server.c` | no | 8851 → 8671 (beforeSleep/cron/checkChildrenDone intact; offload reply-blocking hooks added) |
| `src/bio.c` | `src/bio.c` | no | 460 → 485 (+offload flush job processor; fsync/close job semantics unchanged) |
| `src/replication.c` | `src/replication.c` | no | 5667 → 6684 (WAITAOF intact; `repl_aof_off` moved under `repl_data`; block helper renamed) |
| `src/blocked.c` | `src/blocked.c` | no | 854 → 1075 (`blockForAofFsync` → `blockClientForReplicaAck`) |
| `src/childinfo.c` | `src/childinfo.c` | no | 163 → 188 (same telemetry-pipe role; valkey adds fields/types only) |

Recon §9.12 mentions "I/O threads / TLS pending-data glue (`src/server.c`)"
— the I/O-thread file itself (`iothread.c` → `io_threads.c`) is not cited
anywhere in the recon or the model. `dict.c` → `hashtable.c` is likewise
not cited. New sibling `src/cluster_migrateslots.c` adds
`CHILD_TYPE_SLOT_MIGRATION`, which shares the single `child_type` slot
(dispatch: `valkey/src/server.c:1541`) — relevant to C-RW1 only as another
occupant of the same slot. `src/lrulfu.c` is cache policy, no AOF contact.

## 2. SEMANTIC DELTAS (per recon claim)

Valkey-line citations below are against the pin. Redis-line references are
marked (redis@2c5cf6d line).

### State machine (C-SM1..C-SM3) — VALID, widened start path

- The 3-state machine and its transition sites are unchanged in shape:
  defines `server.h:333-335`; OFF→WAIT_REWRITE `aof.c:1286-1289`;
  WAIT_REWRITE→OFF on rewrite-trigger failure `aof.c:1316-1323`;
  stop force-flush→fsync→close→OFF `aof.c:1250-1261`; fd guard
  `aof.c:1249-1252`; WAIT_REWRITE→ON + `fsynced ← pending`
  `aof.c:4508-4516`; failure re-arm `aof.c:4548-4551`.
- **Delta (behavior added, claims hold):** `startAppendOnly` gained two
  *schedule-instead-of-fork* branches — another save/child active
  (`aof.c:1296-1300`) and `in_exec` (`aof.c:1301-1304`) — and cancels an
  in-progress forkless replica sync to avoid a durability deadlock
  (`aof.c:1290-1295`). The state machine itself is unchanged; the
  scheduled path was already nondeterministic in the model.
- **C-SM1 VALID:** `stopAppendOnly` still closes the fd before OFF
  (`aof.c:1249-1263`); note D2's fd-bound-to-temp-INCR nuance is intact
  (temp INCR opened `aof.c:1081-1085`, old fd closed only on the next
  `openNewIncrAofForAppend` `aof.c:1117-1122`).
- **C-SM2 VALID, strengthened:** the done handler's cleanup is still
  unconditional (`aof.c:4536-4551`) and re-arms `aof_rewrite_scheduled`
  for stranded WAIT_REWRITE (`aof.c:4548-4551`), *plus* a new re-arm when
  `aof_state == AOF_ON ∧ aof-integrity-check ∧ !aofManifestAllIntegrity`
  (same lines) — a superset of the redis-pin condition, so NoStrand still
  holds. Cron pickup `server.c:1714-1717`; waitpid dispatch unconditional
  `server.c:1508-1547`.
- **C-SM3 VALID:** stop ordering intact (`aof.c:1250-1261`, state=OFF at
  `aof.c:1261`, `fsynced=-1`/`pending=0` at `aof.c:1268,1272`). **O2 window
  extended:** besides freeing `aof_buf`, valkey's stop also drops the new
  partial-write retry buffer (`aofResetRetryBuf`, `aof.c:1278`) —
  same loss window class as note O2, no new claim impact.
- **BACKUP actor gone:** the redis pin's BACKUP-command guard bits
  (redis@2c5cf6d `aof.c:3340-3344`) do not exist in valkey; recon §9.4's
  boundary actor has no valkey correspondent. Claim-neutral: the model
  already folded backup into rewrite-scheduling nondeterminism.

### Flush/fsync policy (C-FS1..C-FS4) — VALID at default config; two real mechanism changes

- **Delta F1 (empty-buf fast-path gate weakened).** Redis pin gates the
  pending lift on `!bioHasPendingAofFsyncJobs()` — fsync *and* close jobs
  (redis@2c5cf6d `aof.c:1472-1475`, `bio.c:388-396`). Valkey has no
  `bioHasPendingAofFsyncJobs`; its fast path lifts
  `fsynced_reploff_pending` gated only on `aofFsyncInProgress()` —
  BIO_AOF_FSYNC jobs only, close jobs explicitly excluded
  (`aof.c:1211-1216`, lift at `aof.c:1970-1976`) — and never checks
  `aof_bio_fsync_status`. Consequences: (a) pending can lift while the
  previous INCR's close-fsync job is still in flight; (b) the **B2**
  mechanism (failed fsync treated as completed by the fast path) is
  intact and slightly wider; (c) the **B1** chain (stale close job
  unconditionally publishing an older offset, `bio.c:407-408`; ON rotation
  queues the close job with no drain, `aof.c:1117-1122` → `bio.c:241`)
  is intact. No claim is newly false — PendingMonotone/PendingBound are
  already stated with the B1 exception and JustifiedDurable already fails
  under FAILBIO — but the model's fast-path `q_close` gate is *stronger*
  than valkey. **Model not changed** (safe direction; recorded here).
- **Delta F2 (BIO flush offload — new opt-in mode).**
  `bio-aof-offload-enabled` (default **0**, `server.c:2503`,
  `config.c:3584`): when enabled with `AOF_FSYNC_ALWAYS` on a primary,
  `flushAppendOnlyFile(!force)` hands write+fsync to the BIO worker and
  returns early (`aof.c:2007-2015`, `tryOffloadAofFlushToBio`
  `aof.c:1871+`, job `bioCreateAofFsyncNotifyJob` `aof.c:1898`, worker
  `bioProcessAofFlushOffload` `bio.c:295-336`). The *flush-returns ⇒
  durable* reading of **C-FS2** is false in this mode; the user-visible
  contract (no reply before fsync) is preserved by holding replies via
  the reply-blocking machinery (`server.c:4163,4207,4286,4551`,
  `aof_sync_next_flush`, `aof.c:1950,2006`). Forced callers drain the
  worker synchronously (`aof.c:1931-1936`). **Model claim holds at the
  default config; model not changed** — named as a future variant if the
  offload mode is ever in scope.
- **Delta F3 (partial-write retry buffer).** An unrecoverable short write
  no longer keeps its remainder in `aof_buf`; it moves header+remainder
  to `aof_retry_buf` and clears `aof_buf` (`aof.c:2150-2162`), retried
  first on the next flush (`aof.c:1945`, `aofWriteRetryBuf` `aof.c:1557+`),
  included in the rewrite-start refusal (`aof.c:4197-4202`), and dropped
  on the WAIT_REWRITE failure cleanup (`aof.c:4540-4543`) and stop
  (`aof.c:1278`). **C-FS4 holds** — data is never silently dropped;
  "the buffer" now means `aof_buf + aof_retry_buf`. Error latch/recovery
  unchanged (`aof.c:2140` / `aof.c:2167-2171`); write-error →
  `exit(1)` under ALWAYS unchanged (`aof.c:2126-2136`).
- Rest of the policy machine is unchanged: EVERYSEC 2 s postpone
  (`aof.c:1982-2002`), ≥1 s submit gate with `last_incr_fsync_offset`
  set at submit (`aof.c:2214-2218`), ALWAYS sync fsync + pending publish
  (`aof.c:2196-2213`), `no-appendfsync-on-rewrite` skip (`aof.c:2189`),
  empty-buf page-cache gate (`aof.c:1955-1959`), beforeSleep flush+apply
  gate (`server.c:2091,2101-2107`), cron retries
  (`server.c:1767-1781`). So **C-FS1** (modulo B1), **C-FS2** (default
  config), **C-FS3** hold.
- **Fault-injection knobs gone:** the redis pin's `DEBUG AOF-FLUSH-FORCE`
  (`aofFlushFaultInjection`, redis@2c5cf6d `aof.c:1460-1462`) has no valkey
  equivalent (grep over `aof.c`/`debug.c`). The model's FAILWRITE/FAILBIO
  params are now purely model-level injections; note D13's "no DEBUG knob
  for bio" is now true of both knobs.

### Rewrite handshake (C-RW1..C-RW5) — VALID

- Start path unchanged in shape: guard `hasActiveSaveOrChild()`
  (`aof.c:4186`; = `hasActiveChildProcess() || isSaveInProgress()`,
  `server.c:929-937` — *stronger* than the redis pin's guard, also
  excluding forkless saves); force flush + SELECT refresh
  (`aof.c:4195-4196`); **refusal now also covers `aof_retry_buf`**
  (`aof.c:4197-4202`) — C-RW2's empty-buffer precondition is intact,
  widened; temp-INCR open in WAIT_REWRITE (`aof.c:1081-1085`);
  WAIT_REWRITE-only drain + pending reset (`aof.c:4213-4222`;
  `bioDrainWorker` still drains the whole worker queue, `bio.c:458-461`;
  both AOF job types map to worker 1, `bio.c:78-82`); fork
  `serverFork(CHILD_TYPE_AOF)` (`aof.c:4232`; `redisFork`→`serverFork`
  rename, `server.h:3690`).
- Completion path order preserved: dup manifest (`aof.c:4397`) →
  BASE rename (`aof.c:4407`) → temp-INCR rename
  (`aof.c:4432`) → history marking with **fd-bound skip**
  (`aof.c:4456` via `aof.c:706-738`, skip at `aof.c:717-721`) →
  persist (`aof.c:4469`) → pointer swap (`aof.c:4485`) → history GC
  after persist (`aof.c:4493-4495`) → WAIT_REWRITE→ON + `fsynced ←
  pending` (`aof.c:4508-4516`); failure unlinks new artifacts
  (`aof.c:4411-4413,4438-4445,4469-4475`); failure cleanup drops
  buf+retry buf+temp INCR (`aof.c:4540-4543`, extends note O3's window
  to the retry buf); SIGUSR1 whitelist (`aof.c:4526-4531`).
- So: **C-RW1** (single slot; new co-tenant `CHILD_TYPE_SLOT_MIGRATION`,
  `server.c:1541`), **C-RW2**, **C-RW3** (`checkChildrenDone`
  `server.c:1508-1547`, `resetChildState` `server.c:939,1546`),
  **C-RW4**, **C-RW5** all VALID.
- **Delta R1:** the redis pin's `tempIncAofStartReplOffset` (start offset
  carried into the renamed INCR, redis@2c5cf6d `aof.c:1082-1090,4043-4073`)
  does not exist — valkey's `getTempIncrAofName`/`getNewIncrAofName`
  record no repl offset (`aof.c:669-685`). Manifest-offset bookkeeping
  moved into opt-in in-file headers (see C-MF4). Model D4's temp-slot
  treatment is unaffected.
- **Delta R2 (new manifest mutator):** `restartAOFWithSyncRdb`
  (`aof.c:1351-1462`) adopts a replica full-sync RDB as the new BASE
  (rename → mark history → new INCR → persist → swap), avoiding the
  initial rewrite after forkless sync. Startup/role-transition-only,
  single-threaded, while `aof_state == AOF_OFF`; same dup-persist-swap
  discipline. No claim covers AOF-off manifest mutation (model note D17
  already scopes this out).

### Manifest (C-MF1..C-MF4) — VALID; C-MF4 offset mechanism replaced

- **C-MF1 VALID, strengthened:** `writeAofManifestFile`
  (`aof.c:765-835`) does temp-write → fsync → **dir-fsync before rename**
  (new, `aof.c:809-811`) → rename (`aof.c:818`) → dir-fsync after
  (`aof.c:826-828`). In-memory dup-modify-persist-swap unchanged
  (`aof.c:606-640`).
- **C-MF2 VALID:** load still fails the process on any malformation
  (`exit(1)` paths `aof.c:298-404`); ≤1 BASE; INCR seqs strictly
  increasing by the persisted monotone `curr_incr_file_seq`
  (`aof.c:669-679`). **Delta M1:** the redis pin's skip-names-already-
  referenced loop in `getNewIncrAofName` (`aofManifestReferencesFile`,
  redis@2c5cf6d `aof.c:478-484`) is absent — the monotone counter alone
  keeps seqs fresh; the claim's invariant is unaffected.
- **C-MF3 VALID:** one-step fd swap, old fd fsync+closed in background
  (`aof.c:1117-1122`, `aof_background_fsync_and_close` `aof.c:1225-1228`).
- **C-MF4 CHANGED (mechanism, claim not falsified):** startup truncation
  ordering is intact — new INCR opened with `O_TRUNC` and persisted after
  open (`aofOpenIfNeededOnServerStart` `aof.c:1032-1046`). But the recon's
  "post-load repl offset never regresses" mechanism — manifest
  `start_offset`/`end_offset` bookkeeping (`updateCurIncrAofEndOffset`,
  `updateReplOffsetAndResetEndOffset`, redis@2c5cf6d `aof.c:1141-1182`) —
  is **gone**. Valkey's replacement is the opt-in `aof-replication-offset`
  feature (default **0**, `config.c:3555`): block headers carry
  replid/reploff (`aof.c:1618-1690,2033-2047`, tracker
  `loadAppendOnlyFiles` `aof.c:3261+`, applied `server.c:7886`), with
  suspension/divergence bookkeeping across rewrites
  (`aof_repl_offsets_suspended`/`aof_repl_diverged_during_rewrite`,
  `aof.c:1602-1607,4238,4500-4503`). The model already drops this
  bookkeeping (note D11 names the regression window), so **no model
  change**; the claim reads the same at both pins.

### WAITAOF (C-WA1..C-WA3) — VALID

- Fast path `replication.c:5993-6003`; block via
  `blockClientForReplicaAck` (`replication.c:6010`, def `blocked.c:710`
  — renamed from the redis pin's `blockForAofFsync`); wake scan with
  same-scan local gate before reply (`replication.c:6030-6097`, local
  gate `6081-6085`); timeout replies with current truth
  (`blocked.c:320-323`); AOF-off force-error of blocked numlocal waiters
  (`replication.c:6047-6051`); `woff` snapshot
  (`server.c:4555`, read via `getClientWriteOffset`
  `replication.c:5894-5898`); `dont_sleep` hint (`server.c:2105-2107`);
  boot sentinel `fsynced = aof_enabled ? 0 : -1` (`server.c:3170`).
- **Delta W1 (structural):** `slave->repl_aof_off` is now
  `c->repl_data->repl_aof_off` (`server.h:1372`), bumped monotonically on
  FACK arrival (`replication.c:2038`); FACK sent only when
  `fsynced_reploff != -1` (`replication.c:5620-5628`); counting skips
  non-online replicas (`replication.c:5920-5935`). `master_repl_offset`
  is renamed `primary_repl_offset` throughout; `atomicSet` →
  `atomic_store_explicit`. **C-WA1..C-WA3 hold verbatim.**

### Child-info pipe — VALID

- Still telemetry only: `child_info_data` + nonblocking pipe
  (`childinfo.c:36-55`), progress/CoW sends from the rewrite child
  (`aof.c:4045-4050,4240`), parent consume in `checkChildrenDone`/cron
  (`server.c:1536,1721`). The only load-bearing child→parent channel
  remains the exit code.

## 3. Model header note

`danger/redis_aof.dg` header updated: pin comment now reads
**valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd**, with the
redis @ 2c5cf6d provenance kept. No cited path was renamed
(`iothread.c`/`dict.c` are not cited in the model), so no path
substitutions were needed; all in-file path:line citations are marked as
**(redis@2c5cf6d line)** with a pointer to this document for the valkey
mapping. No claim was found newly false at the valkey pin, so no model
transition, claim, or variant was changed.

### Delta summary (all named; none forces a model fix)

| # | delta | claim contact | verdict |
|---|---|---|---|
| F1 | fast-path gate drops close-job wait + status check | C-FS3 / B1 / B2 | model stronger than source; safe direction, not changed |
| F2 | BIO flush offload (`bio-aof-offload-enabled`, default 0) | C-FS2 | claim holds at default; new mode named |
| F3 | `aof_retry_buf` for partial writes | C-FS4, O2/O3 | holds; "buffer" = aof_buf + retry_buf |
| M1 | no skip-referenced loop in `getNewIncrAofName` | C-MF2 | holds (monotone seq counter) |
| M2 | start/end_offset bookkeeping gone; `aof-replication-offset` headers (default 0) | C-MF4 | mechanism replaced; already folded (D11) |
| R1 | no `tempIncAofStartReplOffset` | recon §5 detail | cosmetic |
| R2 | `restartAOFWithSyncRdb` (adopt sync RDB as BASE) | none (AOF-off path, D17 scope) | named boundary |
| S1 | `startAppendOnly` schedule branches + forkless cancel; `hasActiveSaveOrChild` guards | C-SM1/C-RW1 | holds (stronger guards) |
| S2 | done-handler extra re-arm (integrity incomplete) | C-SM2 | holds (superset) |
| S3 | AOF integrity/checksum chains (default 0), `aof-disable-auto-gc` + history prune | C-MF2/C-RW5 | opt-in features; defaults preserve recon semantics |
| W1 | `repl_data` nesting, `blockClientForReplicaAck`, `primary_repl_offset` renames | C-WA1..3 | holds verbatim |
| G1 | BACKUP command absent; `DEBUG AOF-FLUSH-FORCE` absent | recon §9.4 / D13 | claim-neutral; injection knobs now model-only |

VALKEY-DRIFT-COMPLETE
