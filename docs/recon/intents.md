# Recon — intent resolution & transaction coordination (`intentresolver`)

Sources: `crdb/pkg/kv/kvserver/intentresolver/`, `batcheval/{cmd_push_txn,cmd_end_transaction,
cmd_resolve_intent,cmd_resolve_intent_range,cmd_recover_txn,transaction}.go`, `replica_tscache.go`,
`replica_write.go`, `txnwait/queue.go`, `concurrency/{lock_table_waiter,lock_table}.go`,
`storage/mvcc.go`.
Pin: cockroach @ `11147ab57483aac4bd8bf18193ff0492f409db6` (crdb/.git/packed-refs:2).

# 1. What this subsystem is

The IntentResolver turns a transaction's *final status* into *removal/rewrite of its intents*,
across 4 entry points (domain doc: `intentresolver/doc.go:17,30,38,45`), always via the pipeline
push → resolve → GC-record (`doc.go:57-64`):

1. Foreground: `ResolveIntent`/`ResolveIntents` from the lock-table waiter on the critical path
   (`lock_table_waiter.go:630,808`); point intents bypass batching (`intent_resolver.go:1060-1077`).
2. Post-commit/abort: `CleanupTxnIntentsAsync` off the apply path of EndTxn proposals
   (`replica_write.go:216-237`), semi-synchronous (`intent_resolver.go:530-568`).
3. Encountered intents: `CleanupIntentsAsync` from inconsistent reads / SKIP LOCKED, PUSH_TOUCH
   (`intent_resolver.go:571-597`).
4. MVCC GC: `CleanupTxnIntentsOnGCAsync` (`intent_resolver.go:745-845`), skips under pressure.

Calls that arbitrate concurrent work per txn ID:
- `inFlightPushes` refcount map (`intent_resolver.go:216-222`), incremented/decremented around
  `MaybePushTransactions` (`456-476`), released before responses are mapped (`469-472`).
- `inFlightTxnCleanups` set (`224-227`), via `lockInFlightTxnCleanup` (`717-738`), used by both
  the EndTxn-cleanup path (`695`) and the GC path (`779`).
- `txnStatusCache` in the lock-table waiter: 8-entry LRUs of finalized + pending push results
  (`lock_table_waiter.go:865-892`, `899-967`, `973-1050`), consulted by
  `pendingPushedTransactionCanBeResolved` (`lock_table.go:1096-1109`) to skip locks whose
  owner is already known-pushed/know-finalized.

# 2. State space

- **Intents**: per key, `free | intent(owner,epoch,ts) | committed-value`. Matching requirement:
  resolution must match txn ID (`mvcc.go:5291` MatchTxnID; `5500-5501` else error).
- **Txn record** (single per txn, at txn.Key): `none | pending(ts) | staging | prepared |
  committed(ts) | aborted(ts)`; created only by its own coordinator (`cmd_push_txn.go:127-131`).
- **tsCache markers** (record-home range, lease-scoped): tombstone marker
  (`replica_tscache.go:701-704,133-141,237-246`) and push marker (`674-684,246-287`) — the
  substitute durable state when a txn has no record.
- **AbortSpan** entries per (range,txn), written/cleared during ABORTED resolutions
  (`transaction.go:79-115`, commanded by `WriteAbortSpanOnResolve` `54-67`).
- **Lease/low-water**: entries below a new lease's start can be dropped
  (`replica_tscache.go:60-95`; `CanCreateTxnRecord` acknowledges the new-lease case `641-648`).
- **Dedup state**: inFlightPushes/inFlightTxnCleanups + async-task send/non-send outcomes.

# 3. Acquire/release/conflict paths (interleaving points)

- **Push** (`PushTxn` eval): read record (`cmd_push_txn.go:125-137`); missing →
  `SynthesizeTxnFromMeta`, possibly ABORTED+`AmbiguousAbort=true` (uncommittable) with
  *no record write* (`166-192`); expired→PUSH_ABORT override (`222-231`); priority push
  (`233-239`); STAGING guard → IndeterminateCommitError or PUSH_TIMESTAMP→ABORT upgrade
  (`258-296`); PUSH_ABORT writes record only if it existed (`305-338`).
- **Push dedup + batch**: `MaybePushTransactions` refcounts, one batch push
  (`intent_resolver.go:443-525`); response-per-txn uniqueness fatal (`512-518`).
- **Push→resolve ordering**: `pushLockTxn` resolves the lock from the push result and adds to
  txnStatusCache (`lock_table_waiter.go:438-577`, cache add `499-504`); lock-table guard may
  carry resolution virtually (`570-575`).
- **Resolve** (`ResolveIntent`/`ResolveIntentRange`): `mvccResolveWriteIntent` gates:
  COMMITTED requires epoch match + ts≥ (`mvcc.go:5537-5543`); newer-epoch / older-TS intents
  treated uncommitted (`5547-5560`); PENDING only rewrites forward (`5567-5568,5626-5640`);
  timestamp-regression is a fatal assertion (`5644-5650`).
- **EndTxn**: status machine (`cmd_end_transaction.go:340-397`), commit/staging/abort writes
  (`446-476,516-524`); local locks resolved in the same Raft batch with the rest external
  (`528-543,660-793`); async cleanup is post-Raft (`replica_write.go:216-237`) and even fires
  on client context cancelation for EndTxn batches (`350-363`); `alwaysReturn=false` on the
  success path — below-Raft commit failure must not resolve locks (`cmd_end_transaction.go:562-567`).
- **GC of record**: after async resolution, GC record w/ timeout (`intent_resolver.go:900-958`)
  — external actors are forbidden to GC a coordinator's record (`678-686` WARNING).
- **AbortSpan poisoning**: pusher-side resolutions and non-EndTxn cleanup poison ≥ always
  (Poison:true at `intent_resolver.go:661`, `lock_table_waiter.go:630,808`, `replica_rangefeed.go:160`);
  GC-side resolution clears entries (Poison:false, `intent_resolver.go:841`).
- **Queue push** (`txnwait/queue.go`): `isPushed` semantics (`160-164`), expiry threshold
  (`167-171`), pushee polling + broadcast `UpdateTxn` on observed ABORTED (`700-731`).

# 4. Candidate claims (call-suggested, refined & cited)

- **INT-C1 push locks after txn status recorded** (status-consistent resolution).
  Formalize: every applied resolution either (a) COMMITTED with epoch match && intent_ts <=
  final_ts, (b) rewrite forward only (never regression), or (c) ABORTED removal; any other shape
  is a no-op — the engine already fatals on regression (`mvcc.go:5644-5650`), our claim is the
  no-exception version. Cites: `mvcc.go:5537-5543,5547-5568,5626-5650`.
- **INT-C2 resolved-status provenance**: every LockUpdate status comes from a PushTxn response
  or an authoritative EndTxn/Recover status, never invented locally: `updateIntentTxnStatus`
  fatals on unmapped intents unless skipIfInFlight deliberately skipped them
  (`intent_resolver.go:367-384`); skip only under PUSH_TOUCH+async callers
  (`599-647`,`426-429`); duplicate responses fatal (`508-518`).
- **INT-C3 no lost abort record**: once T is abort-finalized via PushTxn: (i) record existed →
  record rewritten ABORTED durably (`cmd_push_txn.go:325-334`); (ii) record did not exist →
  tombstone marker at MinTimestamp in the record-range tsCache (`replica_tscache.go:237-287`),
  consulted by any later record creation (`598-659`) and by `SynthesizeTxnFromMeta`
  (`cmd_push_txn.go:166-192`). Lease transfer is the known cache-clearing event — model it as an
  explicit transition to decide whether the claim holds only "while the tombstone is live"
  (exhaust-feasible) or across lease transfer (expected to expose the documented
  `ABORT_REASON_NEW_LEASE_PREVENTS_TXN` window, `replica_tscache.go:641-648`).
- **INT-C4 resolution agrees with every involved txn's status**: for each txn in the system,
  no intent of T is resolved ABORTED while any later-proof commit path exists, and never
  resolved COMMITTED if T later aborts. Grounded by: STAGING records are untouchable by pushers
  (`cmd_push_txn.go:258-271`), recovery only finalizes STAGING txns (`cmd_recover_txn.go:100-130`),
  and a COMMITTED-endpoint GC leaves the "already resolved intents" precondition
  (`cmd_recover_txn.go:82-90`; `transaction.go:118-127`).
- **INT-C5 poison conservation**: ABORTED resolutions with made-up/pushed status poison iff
  intents were actually removed (`transaction.go:54-67`, call sites `cmd_resolve_intent.go:117-127`,
  `cmd_end_transaction.go:788-791`); clear (unpoison) only on EndTxn-experienced or GC-side
  resolution (`intent_resolver.go:841`).
- **INT-C6 single-flight conservation**: at most one cleanup task per txn at a time
  (`lockInFlightTxnCleanup` atomic CAS-shaped set, `intenresolver:717-738`) and inFlightPushes
  refcount can never underflow (delete-at-zero, `456-476`) — both simple conservation claims.

- **INT-L1 (liveness, prove-tier)**: a finalized txn's intents are eventually all resolved
  (via own-path cleanup, contender pushing, or GC retry) — the state must not depend on any
  single fire-and-forget path succeeding.
- **INT-L2 (liveness)**: `CleanupIntents` chunk loop (`intent_resolver.go:624-647`) makes
  progress: each iteration resolves ≥1 intent or terminates; in-flight skips are re-attempted
  next chunk, not lost.

# 5. Sizing

| Tier | Params | Estimate |
|---|---|---|
| Smoke (exhaust) | 2 keys, 2 txns, ts∈{0..2}, 1 lease epoch, no STAGING | ~2–5·10⁵ states · 3 procs — exhaust-feasible |
| Full (prove) | ts∈{0..3}, epochs{0,1}, lease transfer w/ cache invalidation, batches/async-loss fault injection | > 2^23 — run `danger prove` |

Projections to grow only post-smoke (design doc): keys 2→3, txns 2→3, ts 3→4, epochs, ASYNC_LOSS events.
Per `docs/PORT-COOKBOOK.md` §2, prove tier is the expected landing spot for INT-C1/C3/C4 full forms.

RECON-COMPLETE
