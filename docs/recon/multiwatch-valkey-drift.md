# Valkey drift check: multiwatch — MULTI/EXEC + WATCH

**Valkey pin:** `cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout:
`/home/termag/termag/projects/redis/valkey`, verified `git rev-parse HEAD`)
**Redis pin of record:** `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (checkout:
`/home/termag/termag/projects/redis/redis`)
**Recon of record:** `docs/recon/multiwatch.md` (RECON-COMPLETE; claims cite redis paths)
**Model:** `danger/redis_multiwatch.dg` — header re-pinned to valkey, one claim
fixed (D-1 below), all other claims re-cited and standing.

Line counts are `wc -l` at the respective pins. All valkey `path:line` cites below
were verified against the pinned checkout during this pass.

---

## 1. FILE MAP

| Recon-cited redis file | Valkey file | Drift (lines) | Notes |
|---|---|---|---|
| `src/multi.c` (546) | `src/multi.c` (731) | +185 | Largest semantic drift: EXEC conditions, per-db watch hashtable, mstate lifecycle rework, queue-reset-on-dirty, recreate-break removal |
| `src/db.c` (4166) | `src/db.c` (3268) | −898 | kvstore/dict-index API rework; `keyModified` → `signalModifiedKey` (:798); `deleteExpiredKeyAndPropagate` → `...WithDictIndex` (:2081); new `deleteExpiredKeyFromOverwriteAndPropagate` (:2097) |
| `src/server.c` (8851) | `src/server.c` (8671) | −180 | `processCommand` queueing predicate now at :5175-5179; `rejectCommand*` at :4574-4611; CMD_NO_MULTI reject at :4884-4888 |
| `src/server.h` (5220) | `src/server.h` (4776) | −444 | `CLIENT_*` bitmasks → `ClientFlags` bitfield struct (:1229-1242); `redisDb` → `serverDb` (`watched_keys` :1007); `multiState` :1046-1063 absorbs `watched_keys` (:1057), adds `watched_keys_by_db` (:1059) and `transaction_db_id` (:1062); `client.mstate` now a pointer |
| `src/expire.c` (984) | `src/expire.c` (1039) | +55 | Signals: set-expire :865, expired-overwrite delete :860, PERSIST :954 |
| `src/blocked.c` (854) | `src/blocked.c` (1075) | +221 | `processUnblockedClients` :159, `queueClientForReprocessing` :220, `unblockClient` :231; module clients now re-enter via `moduleCallCommandUnblockedHandler` (:172-176) |
| `src/module.c` (16582) | `src/module.c` (16231) | −351 | `moduleUnblockedClientsMutex`+list :317-318; `moduleUnblockClientByHandle` :9220-9231; `moduleHandleBlockedClients` :9332+ |
| `src/networking.c` (6272) | `src/networking.c` (7532) | +1260 | `discardTransaction` in connection-state clear :2411; `freeClientMultiState` in `freeClient` :2576; `resetCommand` :5391; `quitCommand` :5411 |
| `src/commands.def` (13837) | `src/commands.def` (13065) | −772 | **multi :13061 and watch :13063 gained `CMD_NO_MULTI`** (behavioral, D-3/D-4); unwatch :13062 unchanged (no `CMD_NO_MULTI`) |
| `src/t_string.c` (1697, cited for write-path signal sites) | `src/t_string.c` (1390) | −307 | Same funnel: `signalModifiedKey` call sites (:339, :424, :429, :455, :538, :795, :848, :1097, :1163, …) |

**Renames the recon did not cite (recorded per the drift protocol):**
`iothread.c` → `io_threads.c` (I/O-thread glue; recon omission 1 territory —
the model header had no iothread.c cite to update); `dict.c` → `hashtable.c` +
`hashtable.h` (the new per-client per-db watch index uses the new hashtable,
`multi.c:462-475`; the per-DB `watched_keys` index is still a `dict`,
`server.h:1007`, `multi.c:517-526`). **New siblings:** `cluster_migrateslots.c`
(the slot-migration engine; valkey's `touchAllWatchedKeysInDb` lost the redis
`slots` parameter — whole-DB callers are `signalFlushedDb` db.c:821, SWAPDB
db.c:1865-1866, diskless-replication end db.c:1926), `lrulfu.c` (eviction; no
WATCH overlap), `bgiteration.c` (new `bgIteration_keyModified` hook in the
signal funnel, db.c:800 — a parallel observer, no feedback into WATCH state).

## 2. SEMANTIC DELTAS

### Claims still valid — with valkey cites

**C1 / L6 exec_atomicity — HOLDS.** Same step order in `execCommand`
(multi.c:314-435): not-in-MULTI error :318-321; EXEC-time expiry check :326-328;
dirty check :336-345 with EXECABORT precedence :338-340; abort discards, zero
applied :343-344; `unwatchAllKeys` before the apply loop :362; apply loop
:371-431 (per-subcommand `call` :407-410, `serverAssert(!blocked)` :411);
`discardTransaction` :433. **New but non-breaking:** EXEC conditions
(IFEQ/IFNE/NX/XX — `checkExecConditions` :260-312, invoked :347-353) add a
*third* zero-apply outcome (mismatch → null-array + discard). The zero-or-all,
in-queue-order, contiguous contract is unchanged. Also new: `transaction_db_id`
reset :368 and AOF-client `CMD_CALL_NONE` :407-409 — reply/dispatch level.

**C2 / L5 dirty_precision — HOLDS** (see D-2 for the mechanism divergence that
does *not* falsify it). Single-key funnel: `signalModifiedKey` db.c:798-806 →
`touchWatchedKey` :799 → multi.c:600-643; dirty+unwatch :626-636; expired-at-WATCH
absent-skip :617-624; EXEC-time expiry check :326-328 via `isWatchedKeyExpired`
:583-597 (already-expired-at-WATCH exemption :591). Expiry signal sites:
`deleteExpiredKeyAndPropagateWithDictIndex` db.c:2081-2095 (signals :2090),
`deleteExpiredKeyFromOverwriteAndPropagate` db.c:2097-2110 (signals :2105),
set-expire expire.c:865, PERSIST expire.c:954. Whole-DB funnel:
`touchAllWatchedKeysInDb` multi.c:645-687, dirty WITHOUT unwatch :678-683
(same UAF rationale :680-682), `wk->expired` matrix :663-677.

**C3 / L4 reset_clean — HOLDS.** `discardTransaction` multi.c:146-153:
`resetClientMultiState` (:147; count=0, flags-word zeroed) + clear
multi/dirty_cas/dirty_exec :148-150 + `unwatchAllKeys` :151. Reached from EXEC
abort :343, EXEC success :433, DISCARD :170-175, `execCommandAbort` :185.
UNWATCH: multi.c:704-708 (unwatch + clear dirty_cas :706). RESET/free:
networking.c:2411 (`discardTransaction`), :2576 (`freeClientMultiState` →
`unwatchAllKeys`, multi.c:69-77). `!MULTI ∧ !DIRTY ∧ watches empty ∧ count==0`
after any of them — unchanged.

**C5 / L1 watcher_bipartite — HOLDS.** The dual linkage is intact:
construction `watchForKey` multi.c:496-543 (client-list TAIL append :535 +
`watchedKeyLinkToClients` :536); teardown `unwatchAllKeys` :545-580 (O(1)
embedded-node unlink, dict entry dropped when the last watcher leaves);
touch-driven unwatch :626-636; flush keeps both halves :678-683. **New third
index:** per-client per-db hashtable `watched_keys_by_db` (server.h:1059;
lazily allocated multi.c:503-511, dedup probe :513, insert :540, emptied in
`unwatchAllKeys` :573-580, freed in `freeClientMultiWatchedKeysByDB` :56-66) —
it replaces the linear dedup scan, is written at exactly the acquire/teardown
points the model already synchronizes, and adds no new interleaving surface.

**C6 (self-immunity) / L2, L2b, L2s — HOLD.** Unwatch-before-apply :362 keeps
own-writes-can't-self-dirty; dirtying and unwatching remain one step in
`touchWatchedKey` :626-636 (L2); flush still dirties without unwatching :678-683
(L2s guardrail unchanged — v6 still breaks it); `watchCommand`'s dirty no-op
:693-696 keeps a dirty client's watch set frozen (L2b; note valkey, like redis,
checks only `dirty_cas` here, so a `dirty_exec`-only client may still grow
watches — same as modeled).

**C7 — HOLDS, evidence relocated.** UNWATCH is still queued inside MULTI: the
queueing predicate server.c:5175-5179 excludes only {exec, discard, quit,
reset}; `commands.def:13062` has no `CMD_NO_MULTI`; the dirty check :336-345
runs before any subcommand :371-431. A queued UNWATCH can still never rescue a
dirty EXEC. (Caveat: the exclusion list *shrank* — redis also excluded `multi`
and `watch` by proc; valkey covers those via `CMD_NO_MULTI` instead, which is
why D-3/D-4 abort the transaction now.)

**C8 / L7 module_order — HOLDS.** Identical hand-off: `moduleUnblockedClients`
list under `moduleUnblockedClientsMutex` (module.c:317-318);
`moduleUnblockClientByHandle` appends TAIL under the mutex :9220-9231
(:9221 lock, :9229 append, :9230 unlock); `moduleHandleBlockedClients` drains
head-first on the main thread :9332+ (lock released around the per-client
body); `unblockClient` blocked.c:231-288 → `queueClientForReprocessing`
:220-229 (TAIL append, dedup via flag) → `processUnblockedClients` :159-217
reprocesses buffered input in FIFO order. Append order == drain order.

### Claims CHANGED by valkey behavior

**D-1 — C4 / L3 queue_shape: claim was FALSE under valkey → MODEL FIXED.**
- *Redis behavior:* the dirty short-circuit (redis@2c5cf6d multi.c:38-40) left
  the already-queued commands in place — `mstate.count` *froze* at its dirty-time
  value until EXEC/DISCARD discarded the queue.
- *Valkey behavior:* every dirty-setter **except the EXEC-time expiry check**
  now resets the queue at dirty time: `flagTransaction` multi.c:156-161
  (`resetClientMultiState` :159), `touchWatchedKey` :627,
  `touchAllWatchedKeysInDb` :679 → `resetClientMultiState` :79-89 (commands
  freed, `count = 0`). The EXEC-time expiry dirty (multi.c:326-328) sets the
  flag only; its EXEC aborts and discards in the same atomic step.
  New invariant: **dirty ⇒ count == 0** (at every interleaving point).
- *Model fix (applied):* all twelve touch/flush transitions now set
  `qcount[c] = 0` when dirtying (cites valkey multi.c:627, :679); T5
  (flagTransaction) resets `qcount` (valkey multi.c:159); L3's clause
  `dirty ⇒ qcount == frozen_at` became `dirty ⇒ qcount == 0`; the `frozen_at`
  ghost was removed. T6's EXEC-time expiry dirty deliberately does NOT reset —
  matching valkey. Recorded as deviation D10 in the model header.
- *Consequence re-reasoned (expected verdicts unchanged):*
  `v3_apply_despite_dirty`'s `exec_atomicity` violation is now reachable only
  through the expiry-dirty path — the one dirty-setter whose queue survives to
  the dirty check (multi.c:326-328) — still live at TICKS=1, so
  `expect [v3_apply_despite_dirty] => violates exec_atomicity` stands. All
  other variant expectations are untouched by the drift.
- *Verification:* `danger fast` clean; `port/run-model.sh multiwatch --model
  audit2 -- --max-states 250000` → **RESULT: PASS, 91,000 states, 12/12 claims
  settled** (log `port/logs/multiwatch-20270101T160526Z.out`). Full smoke-tier
  re-run (57M states) deferred to the repair phase per the drift budget.

**D-2 — C2/L5 mechanism divergence: recreate-break REMOVED in valkey; NO claim
false → model not changed.**
- *Redis behavior:* a recreate of an expired-watched key `break`ed the touch
  loop (redis@2c5cf6d multi.c:442): watchers behind the first expired-watcher
  in the key's list were NOT dirtied — order-dependent dirtying (model
  observation O1, deviation D2).
- *Valkey behavior:* the break is gone (multi.c:600-643); only the
  expired-then-absent case skips, via `goto skip_client` :617-624. A recreate
  now dirties the expired-watcher **and every watcher behind it**.
- *Claim status:* dirty precision still holds in valkey — the exemption family
  only *shrinks* (valkey dirties strictly more, and every dirtying is backed by
  a real touch). No model claim is falsified, so per the drift protocol the
  model keeps the redis break; the divergence (model permits a successful EXEC
  that valkey would abort) is recorded as **O1-valkey** in the model header and
  queued for the repair phase.

**D-3 — WATCH inside MULTI now ABORTS the transaction (no claim falsified).**
- *Redis:* reply-only error, no dirty flag, transaction survives
  (redis@2c5cf6d multi.c:516-520; verified at the pin).
- *Valkey:* WATCH gained `CMD_NO_MULTI` (commands.def:13063) → rejected at
  server.c:4884-4888 via `rejectCommandSds` → `flagTransaction` → dirty_exec +
  queue reset → EXEC will EXECABORT. `watchCommand` itself lost the check
  (multi.c:689-702).
- *Model:* the driver's watch phase precedes MULTI and the `!in_multi` guard
  made WATCH-in-MULTI a no-op skip; under valkey that command aborts the
  transaction. No claim quantifies over WATCH-in-MULTI outcomes, so nothing is
  false — noted for the repair phase (a reject-via-CMD_NO_MULTI arm would
  subsume D-3 and D-4).

**D-4 — nested MULTI now ABORTS the transaction (no claim falsified).**
- *Redis:* reply-only error, transaction survives (redis@2c5cf6d multi.c:91-99;
  `multiCommand` was proc-excluded from queueing).
- *Valkey:* MULTI gained `CMD_NO_MULTI` (commands.def:13061) → same abort path
  (server.c:4884-4888). `multiCommand` :163-168 no longer checks.
- *Model:* T3's nested-MULTI skip arm under-approximates; no claim falsified
  (`dirty_exec ⇒ in_multi` etc. still hold).

**D-5 — EXEC conditions (new feature; C1 unaffected).** `EXEC [IFEQ k v |
IFNE k v | NX k | XX k]*`: `parseExecCondition` multi.c:196-230, `execGetKeys`
:233-258 (ACL/cluster key extraction), `checkExecConditions` :260-312, invoked
after the dirty check :347-353. Mismatch → null-array + discard (zero applied);
syntax error → EXECABORT. This is a third zero-apply outcome; the atomicity
contract (C1/L6) is unchanged. The model's EXEC is no-arg — conditions sit in
the same omission class as cluster slots (recon omission 8); recorded here.

**D-6 — mechanical renames/reshapes (no claim impact).** `keyModified` →
`signalModifiedKey` (db.c:798-806; touch runs immediately at :799, tracking
invalidation may be reply-blocked :802-805 — reply-level); `bgIteration_keyModified`
hook db.c:800 (parallel observer); `redisDb` → `serverDb`; `CLIENT_*` bitmasks →
`ClientFlags` bitfields (server.h:1229-1242); `client.mstate` now lazily
allocated (multi.c:36-40) with `watched_keys` moved inside (server.h:1057);
`multiCmd` replaces `pendingCommand` (argv copied, not moved — omission 2
territory); `transaction_db_id` (server.h:1062; queueMultiCommand :118-133)
makes SELECT queueable inside MULTI — multi-DB transactions, one-DB omission
(9) stands; `touchAllWatchedKeysInDb` lost the `slots` param (multi.c:645;
migration engine now `cluster_migrateslots.c`); `watching_clients`/
`watched_keys_mem` accounting (multi.c:500, :537, :710-731 — omission 12 class).

## 3. MODEL HEADER NOTE (task 3 record)

`danger/redis_multiwatch.dg` header updated:
- Pin comment now reads **valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd**
  with the **redis @ 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0** provenance note
  retained, and a pointer to this drift document.
- The header citation list is renumbered to valkey `path:line` (every entry
  verified against the pinned valkey checkout during this pass). Cites that
  exist only in the redis pin are marked `(redis@2c5cf6d ...)`: the
  recreate-break multi.c:442, the reply-only nested-MULTI multi.c:91-99, and
  `keyModified` db.c:1253-1260 (renamed, not relocated).
- No cited file was renamed away: the recon/model header cite only multi.c,
  db.c, server.c, expire.c, blocked.c, module.c — all still present under the
  same names (the iothread.c→io_threads.c and dict.c→hashtable.c renames touch
  no header citation; the `keyModified`→`signalModifiedKey` *function* rename
  is annotated in place).
- Transition-body comments untouched by the D10 fix still carry redis@2c5cf6d
  line numbers (stated in the header); the C7-load-bearing comments
  (queueing predicate, UNWATCH queued, T2, T5) were renumbered to valkey.

**Checks run this pass:** `danger fast danger/redis_multiwatch.dg` — clean;
`bash port/run-model.sh multiwatch --model audit2 -- --max-states 250000` —
RESULT: PASS, 91,000 states, 12/12 claims settled (log
`port/logs/multiwatch-20270101T160526Z.out`). No git operations performed.

VALKEY-DRIFT-COMPLETE
