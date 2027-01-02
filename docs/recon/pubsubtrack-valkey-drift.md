# Valkey drift check — pubsubtrack

**recon of record:** `docs/recon/pubsubtrack.md` (redis pin `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`)
**target pin:** `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd` (checkout `valkey/`, verified `git rev-parse HEAD`)
**model:** `danger/redis_pubsubtrack.dg` (header pin comment updated by this pass)
**sources inspected:** `src/pubsub.c` (874 lines, was 1021), `src/tracking.c` (1097 lines, was 802) in full; call-site glue in `src/server.c`, `src/db.c`, `src/networking.c`, `src/notify.c`, `src/server.h`, `src/acl.c`, `src/cluster_legacy.c` spot-read.

**Verdict up front:** all ten safety claims (C1–C10) and both liveness probes (L1, L2) still hold against the valkey pin. No claim is falsified; no model fix is required. Valkey renames/regroups structures (dict→hashtable, per-client state into `ClientPubSubData`), adds two new mechanisms the recon did not know — a **scheduled dead-ID sweep** of the tracking table and, in this checkout, a **reply-blocking durability hold** on all push traffic — and *removes* two things the recon modeled away anyway (pubsub ACL provenance stamping, flush-before-reauth). Every line citation in the model header that could be verified against valkey was renumbered; the rest are marked `(redis@2c5cf6d line)`.

## 1. FILE MAP

| redis file cited by recon | valkey file | drift |
|---|---|---|
| `src/pubsub.c` (1021 lines) | `src/pubsub.c` (874 lines) | **large rework, same semantics**: dict→hashtable for all client-side and channel-side subscriber structures; per-client state grouped into lazily-allocated `c->pubsub_data` (`initClientPubSubData`/`freeClientPubSubData` pubsub.c:258-288); `clearClientPubSubState` **gone** (replaced by `freeClientPubSubData`); ACL user stamping / `pubsubStampCurrentUser` / reauth reconcile (redis pubsub.c:88-233, 407-460) **removed entirely**; new reply-blocking hold layer (`pubsub_hold_offset`, `pubsubAddMessage`, `pubsubPublishMessageHeld` pubsub.c:525-624); `pubsubPublishMessageAndPropagateToCluster` wrapper pubsub.c:697-713 |
| `src/tracking.c` (802 lines) | `src/tracking.c` (1097 lines) | **grew**: new `PrefixesToBroadcast` bookkeeping rax (tracking.c:56-58); `trackingBcastInvalidationsForPrefix` **inlined** into `trackingBroadcastInvalidationMessages` (847-917); new scheduled **dead-ID sweep** (`trackingSweepStep` 649-751, `trackingSweepFull` 753-756, `trackingSweepDeadClients` 768-800); new **reply-blocking held invalidations** (`tracking_push_hold_offset` 270-282, `trackingInvalidateKeyHeld`/`...OnFlushHeld` 532-556); dead-redirect detection widened (291); IO-thread pause around redirect sends **gone**; `trackingBroadcastFlushClientPrefixes` (flush-before-reauth) **removed**; defrag support 919+ |
| `src/notify.c` (299 lines) | `src/notify.c` (183 lines) | `notifyKeyspaceEventImpl` renamed back to `notifyKeyspaceEvent` (107-183); publishes now go through `pubsubPublishMessageHeld` with a durability hold computed at 140-144; new inline module notification + deferred-reply commit (114-136) |
| `src/server.c` | `src/server.c` (8671 lines) | `call()` at 4298+ (`executing_command` set 4333, cleared 4386); read-path remember gate 4520-4528; afterCommand flush block 4632-4644 (now gated on `hasPostExecutionUnitPendingWork()`, joins a **new** `server.pending_push_messages` list at 4644); beforeSleep asserts + BCAST flush 2074-2079; serverCron drives `trackingLimitUsedSlots` (1816) and the **new** `trackingSweepDeadClients` (1823); pre-command eviction flush 5020, slot limit 5046; pubsub structures init 3266-3271 |
| `src/db.c` | `src/db.c` (3268 lines) | `keyModified` is `signalModifiedKey` (799-807) with a new reply-blocking gate (803-805) before `trackingInvalidateKey` (806); `signalFlushedDb` (809-833) gated likewise (825-828); `keyModified` name no longer exists here |
| `src/networking.c` | `src/networking.c` (7532 lines) | `disableTracking` on close/reset at 2376, 2401; `freeClientPubSubData` at 2412 (connection reset) and 2526 (freeClient); `lookupClientByID` 2764-2770; CLIENT TRACKING parse/on/off 6278-6390 |
| `src/server.h` | `src/server.h` (4776 lines) | `CLIENT_*` flag macros **replaced by a `ClientFlags` bitfield struct** (`c->flag.*`): pubsub 1248, executing_command 1262, tracking* 1264-1270; per-client pubsub/tracking fields moved into `ClientPubSubData` (1326-1339), hung off `client.pubsub_data` (1475); server fields `tracking_clients`/`tracking_pending_keys`/**`pending_push_messages`** 2484-2487, `pubsub_clients` 2523 |
| `src/acl.c` (cited redis acl.c:548, §5.6/§8.1) | `src/acl.c` | tracking flush-before-reauth hook **removed** — no tracking references in valkey acl.c at all |
| `src/cluster.c` (cited redis cluster.c:934, §8.2) | `src/cluster.c` + `src/cluster_legacy.c` + **`src/cluster_migrateslots.c`** (new sibling) | shard-slot mass-unsubscribe caller now `cluster_legacy.c:8445`; cluster split into legacy/migrateslots; still out of scope (§8.2) |
| — (recon §8.3 "IO threads") | redis `iothread.c` → **`src/io_threads.c`** + **`src/threads_mngr.c`** | threading rework; the `pauseIOThread`/`resumeIOThread` bracketing in `sendTrackingMessage` no longer exists — nothing left to model away in that path |
| — (dict) | redis `dict.c` → **`src/hashtable.c`** (`dict.h` remains as compat shim; `server.pubsub_patterns` is still a `dict` whose values are hashtables, server.c:3270) | the subsystem's subscriber structures are all hashtables now |
| — | **`src/reply_blocking.c/h`** (new, this checkout's durability feature), `src/lrulfu.c` (new sibling, eviction — out of scope §8.7) | see D1 |

## 2. SEMANTIC DELTAS

### D1 — Reply blocking: pushes are held in the output until the write is durable (NEW, this checkout)

`isPrimaryReplyBlockingEnabled()` (reply_blocking.c:144) gates a hold layer over **every** push path the recon covers:

- Publish: `pubsubAddMessage` (pubsub.c:533-549) writes each message immediately, as before, then holds it in the recipient's output at the write's replication offset (`replyBlockingHoldPush`); a self-subscribed publisher's boundary is raised instead (`replyBlockingHoldCurrentCommandAt`, 537-540). `pubsubPublishMessageHeld` (615-624) and `pubsubPublishMessageAndPropagateToCluster` (697-713) set the hold offset.
- Keyspace events: same dispatch, hold computed at notify.c:140-144, held publishes at notify.c:166,180.
- Tracking invalidations: `tracking_push_hold_offset` (tracking.c:270-282); `sendTrackingMessage` brackets the append with `replyBlockingBeforePush`/`replyBlockingHoldPush` (tracking.c:316,340); `trackingInvalidateKeyHeld`/`trackingInvalidateKeysOnFlushHeld` (532-556); `signalModifiedKey`/`signalFlushedDb` divert to the held variants under reply blocking (db.c:803-805, 825-827); the beforeSleep BCAST flush holds at the current offset (tracking.c:856).
- New deferral channel: `server.pending_push_messages` (server.h:2487), joined into the client reply after the tracking pending flush (server.c:4644); beforeSleep asserts *both* deferral lists empty (server.c:2074-2075).

**Claim impact:** none falsified. Held messages occupy their normal FIFO position ("held like a reply"); the hold delays *wire visibility*, not buffer order or contents, and only when the durability feature is enabled. C2/C3/C4 (publish), C5/C6/C8 (invalidation order vs. command reply — the afterCommand ordering "reply to client before invalidating cache" is still explicit at server.c:4635-4640) all quantify over buffer order, which is unchanged. The model has no durability notion; this is named out of scope alongside replication/AOF (recon §8.8). If a future variant models reply blocking, *visibility* claims would need a "durable" precondition — order claims would not.

### D2 — TrackingTable stale IDs are now actively swept (CHANGED; recon bullet outdated, claims intact)

Recon said: *"Stale client IDs are never eagerly removed from TrackingTable"*. In valkey that is no longer the whole truth: `disableTracking` itself still leaves IDs stale (tracking.c:62-68 comment, function 69-107 — the model's A8 wording about `disableTracking` remains exact), but a scheduled incremental reaper, `trackingSweepDeadClients` (tracking.c:768-800, driven every serverCron tick at server.c:1823, adaptive 100ms–60s period), walks the table in 100µs steps (`trackingSweepStep`, 649-751) and removes any ID with `lookupClientByID(id) == NULL` (700-706), silently reclaiming keys whose ID set empties (733-737).

**Claim impact:** none. The sweep removes *only dead clients'* IDs (IDs are never reused; a live client's ID always looks up). C6 is conditioned on the target being alive, so its `c.id ∈ track_table[k]` precondition is never destroyed by the sweep. C5/C7-C10 don't quantify over stale IDs. I8's "un-cached in between" nondeterminism survives with the same observable outcome: after disconnect, a write to k finds the ID either still-stale (skip, tracking.c:414) or swept (absent, tracking.c:399-400) — both deliver nothing. The model's disconnect arm (leave stale IDs, skip at invalidation) is a sound over-approximation: it covers the pre-sweep window, and post-sweep states are a subset. **No model fix.** Note for a future variant: modeling the sweep would *shrink* `track_table` states, not add behaviors.

### D3 — Dead-redirect detection widened (CHANGED; C9 holds)

`sendTrackingMessage` now treats a redirect target marked `close_after_reply` or `close_asap` as dead, not only a NULL lookup (tracking.c:291). BROKEN_REDIR + one-time notify of the original (tracking.c:292-305) is unchanged, as are RESP3 push (317-319), RESP2 redirect-to-pubsub (320-324), and the designed silent drop for RESP2 non-redirect (325-335). **C9 holds**: the claim is "never silently dropped *when a route exists*"; valkey only enlarged the no-route set, which is the conservative direction. The IO-thread pause bracketing is gone (D-from-renames; was modeled away, recon §8.3).

### D4 — BCAST flush iterates `PrefixesToBroadcast`; per-prefix function inlined (CHANGED shape, same semantics)

Redis iterated the whole `PrefixTable` each beforeSleep via `trackingBcastInvalidationsForPrefix`. Valkey records touched prefixes in a new `PrefixesToBroadcast` rax at accumulation time (tracking.c:354-356) and the flush (`trackingBroadcastInvalidationMessages`, 847-917) iterates that set, tolerating prefixes deleted mid-cycle (guard 865-867). Per-client NOLOOP filtering is unchanged — personal proto excluding keys whose **last writer** is the client (trackingBuildBroadcastReply 802-845: count filter 813, skip-self 832, empty→NULL 817; per-client arm 879-888) — as is the cycle reset (`raxFree(bs->keys); bs->keys = raxNew()` 897-898, `PrefixesToBroadcast` reset 901-902). **C7-BCAST, C10, L2 hold**; last-writer overwrite at accumulation is still a plain `raxInsert(bs->keys, ..., ctx->c, ...)` (tracking.c:359), exactly I11's semantics.

### D5 — Structure regrouping: hashtables + `ClientPubSubData` (RENAME; C1–C3 hold)

All mirror operations are structurally identical, one command step, both halves asserted:

- subscribe: pubsub.c:291-331 — client-side position check 300, server side find-or-create 304-321, `serverAssert(hashtableAdd(clients, c))` 322, client insert 323.
- unsubscribe: pubsub.c:334-371 — client pop 343, server find/assert 352-353, asserted delete 355, **channel GC** on empty 356-360.
- patterns: pubsub.c:406-461 (subscribe 406-434, unsubscribe 436-461; pattern GC 448-452).
- publish: pubsub.c:551-606 — channel lookup 562, dispatch loop appends + `receivers++` 563-574, shard early-return (patterns never match shard channels) 576-579, pattern scan 582-604 with `stringmatchlen` gate 588 and `receivers++` 598; PUBLISH replies receivers (pubsub.c:727).
- disconnect: `freeClientPubSubData` (pubsub.c:269-288) does the silent mass-unsub (272-274) and tracking teardown (282-285), called from networking.c:2412 (reset) and 2526 (freeClient); `clearClientPubSubState` no longer exists.

**C1 (SubMirror), C2 (AtMostOnce + receivers==appends), C3 (atomicity), C4 (FIFO), I13 (GC edge) hold** with the valkey cites above. `markClientAsPubSub`/`unmarkClientAsPubSub` still command-end only (pubsub.c:641/656/676/689/836/851).

### D6 — Valkey *removed* pubsub ACL stamping and flush-before-reauth (REMOVAL; shrinks recon §8)

- `pubsubStampCurrentUser`, `CLIENT_PUBSUB_REAUTHED`, ACL LOAD reconcile and DELUSER scan (redis pubsub.c:88-233, 407-460, server.h:492-494): **no valkey correspondent** — grep-clean.
- `trackingBroadcastFlushClientPrefixes` (redis tracking.c:744-767, called acl.c:548): **no valkey correspondent** — valkey acl.c has no tracking references.
- Per-user BCAST proto cache + ACL key filter (redis tracking.c:603-665, 690-706): **gone** — `trackingBuildBroadcastReply` (tracking.c:802-845) has NOLOOP filtering only.

These were all modeled away (recon §8.1, model note A4); valkey simply makes the single-user model match the source exactly. The re-auth flush ordering point the recon named as "representable if a later variant wants it" **no longer exists in valkey** — a follow-up variant cannot reintroduce it against this pin. No claim referenced it; nothing to fix.

### D7 — Smaller drifts (all noted, none claim-relevant)

- `trackingLimitUsedSlots` retained, now time-bounded (`TRACKING_EVICTION_TIME_LIMIT_US`, tracking.c:544-546, function 558-621; called server.c:1816, 5046) — still an over-invalidation source, still out of scope (A5); claims are per-write-event so it cannot falsify them.
- `trackingRememberKeys` unchanged in semantics (tracking.c:225-267): OPTIN/OPTOUT+CACHING gate 229-232, pubsub-command exclusion 237, insert 254-264. Call gate server.c:4520-4528 (BCAST clients excluded 4524-4526).
- Pending self-invalidation path unchanged: defer under `executing_command` (tracking.c:425-429; flag set/cleared server.c:4333/4386), drain with `execution_nesting` guard (tracking.c:456) and alive check (466), FIFO, after the command reply (server.c:4637-4640). New fast-path gate `trackingHasPendingKeyInvalidations` (tracking.c:447-449, used server.c:4632-4634) — perf only.
- `trackingInvalidateKeysOnFlush` unchanged (tracking.c:495-529): NULL to every TRACKING client, self deferred (505), table reclaimed (517-521).
- CLIENT TRACKING on/off parse: networking.c:6278-6390 (prefix-collision check 6375, `enableTracking` 6381, off→`disableTracking` 6383).
- Shard-slot mass-unsub caller moved redis `cluster.c:934` → `cluster_legacy.c:8445` (`pubsubShardUnsubscribeAllChannelsInSlot` pubsub.c:374-403). Cluster remains out of scope.

### Claim-by-claim verdicts

| claim | verdict | valkey cites |
|---|---|---|
| C1 SubMirror | **holds** | pubsub.c:291-331 (both halves, assert 322), 334-371 (pop 343, asserted delete 355, GC 356-360) |
| C2 PublishAtMostOnce | **holds** | pubsub.c:562-574 (channel), 582-604 (pattern), receivers 571/598, reply 727 |
| C3 SubPublishAtomicity | **holds** | pubsub.c:562 (lookup at step start); step atomicity unchanged (server.c:4333/4386) |
| C4 PublishFIFO | **holds** | pubsub.c:108-121 append; holds keep FIFO position under reply blocking (533-549, D1) |
| C5 TrackAtMostOncePerWrite | **holds** | tracking.c:404-433 single pass; defer 425-429 vs send 431 mutually exclusive; consume 438-440 |
| C6 TrackNoMissWhileCached (conditional) | **holds** | tracking.c:399-440; route condition 317-335; sweep removes only dead IDs (700-706), never a live cached client (D2) |
| C7 NoLoopSelf | **holds** | exact-key tracking.c:420; BCAST last-writer 359, per-client filter 813/832, empty-proto skip 817 (I11 intact, D4) |
| C8 PendingAfterReply | **holds** | tracking.c:425-429, 451-483; server.c:4635-4640 (reply-before-invalidation ordering comment intact), beforeSleep asserts 2074-2075 |
| C9 RespRoute | **holds** | tracking.c:284-349; dead-target set *widened* (291) — conservative direction (D3); silent drop only RESP2 non-redirect (325-335) |
| C10 BcastPrefixIsolation | **holds** | prefix gate tracking.c:369-377; per-prefix clients 157-181; flush per prefix per client 858-892 |
| L1 TrackEventuallyConsumed | **holds** | tracking.c:438-440 |
| L2 BcastEventuallyFlushed | **holds** | tracking.c:897-902 (driven server.c:2079) |

**Claims falsified by valkey: none. Model edits required: none** (header citation renumbering only, §3).

## 3. Model header note

`danger/redis_pubsubtrack.dg` header updated by this pass:

- Pin comment now reads `valkey @ cd9f4b3eaea82038df1914373461ef10e7d15afd` with the `redis @ 2c5cf6d` provenance note kept, and a pointer to this document.
- Every header citation verified against the valkey checkout was renumbered (subscribe/unsubscribe/publish/notify/tracking on-off/remember/invalidate/pending-flush/routing/bcast-flush/flushall/disconnect blocks, and notes A2, A3, A5, A6, A8, A9, A11).
- New header rows added for the two mechanisms the recon predates: the dead-ID sweep (D2) and the reply-blocking hold layer (D1), each marked as behavior the model intentionally does not represent, with the reason no claim is affected.
- Renamed-path updates: no header citation referenced `iothread.c` or `dict.c` directly; the `clearClientPubSubState`/`keyModified`/`trackingBcastInvalidationsForPrefix` names that *disappeared* in valkey were replaced by their valkey successors (`freeClientPubSubData`, `signalModifiedKey`, inlined flush).
- Citations with no valkey correspondent (the removed ACL machinery in note A4) are marked `(redis@2c5cf6d line)` rather than renumbered.

VALKEY-DRIFT-COMPLETE
