# Recon — Redis Pub/Sub + client-side-caching tracking invalidation (pubsubtrack)

**status:** recon-complete · **target:** `danger/redis_pubsubtrack.dg` · **brief:** `port/briefs/pubsubtrack.txt` (wave-1)
**sources:** `/home/termag/termag/projects/redis/redis` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0` (verified: `git rev-parse HEAD`)
**scope:** `src/pubsub.c` (1021 lines), `src/tracking.c` (802 lines), `src/notify.c` (299 lines, keyspace events as a publish producer), plus the call-site glue in `src/server.c` (call/afterCommand/beforeSleep/processCommand), `src/db.c` (keyModified), `src/networking.c` (clientCommand/freeClient/lookupClientByID), `src/server.h` (client flags, client/server fields). ACL provenance stamping, cluster shard-slot migration, IO-thread pausing, and replication/AOF propagation are **named out of scope** (§8).

## Summary bullets

- Redis is single-threaded at command granularity: every interleaving point in this subsystem is a **command boundary**, a **beforeSleep BCAST flush**, or a **lazy-cleaned stale reference**. The model collapses the event loop; each client command is one atomic step; per-client reply buffers are FIFOs.
- Pub/Sub subscription state is kept **in two mirrored places** — `c->pubsub_channels` (client→channels) and `server.pubsub_channels` (channel→clients dict) — updated together in `pubsubSubscribeChannel` (`pubsub.c:463-511`) and `pubsubUnsubscribeChannel` (`pubsub.c:513-555`); the channel entry is GC'd when its clients dict empties (`pubsub.c:538-543`). The mirror invariant is the core safety property.
- `pubsubPublishMessageInternal` (`pubsub.c:718-779`) snapshots nothing: it iterates the channel's clients dict and appends a reply per client in one command step (`pubsub.c:728-745`), then scans all patterns (`pubsub.c:763-777`). Delivery is at-most-once per (client, publish) per subscription kind, and per-client FIFO gives publish order.
- Tracking state is a **rax of key → rax of client IDs** (`TrackingTable`, `tracking.c:14-24`), populated lazily on reads (`trackingRememberKeys`, `tracking.c:244-297`, called from `server.c:4493-4501`) and **consumed destructively** on writes: `trackingInvalidateKey` (`tracking.c:415-472`) sends/defers one invalidation per remembered client, then removes the key entry (`tracking.c:469-471`). A client must re-read to be re-tracked.
- Two interleaving subtleties carry the whole subsystem: (1) **self-writes** — an invalidation targeting the currently-executing client is deferred to `server.tracking_pending_keys` (`tracking.c:456-460`) and flushed only after the command reply (`server.c:4614-4619`), guarded by `CLIENT_EXECUTING_COMMAND` (`server.c:4303-4307`, `server.h:451`); (2) **NOLOOP** — skips invalidations to the writer itself (`tracking.c:449-452`), and in BCAST mode the filter is per-key **last writer in the cycle** (`tracking.c:394`, `tracking.c:619-620`), not any-writer.
- BCAST mode decouples production from delivery: writes accumulate key→last-writer into per-prefix `bcastState.keys` (`tracking.c:381-403`); `beforeSleep` flushes them per prefix per client (`trackingBroadcastInvalidationMessages`, `tracking.c:770-788`, called at `server.c:2093`), then resets the key set (`tracking.c:727-728`). Flush-before-reauth (`trackingBroadcastFlushClientPrefixes`, `tracking.c:744-767`, called at `acl.c:548`) is an ordering point under ACL change — modeled away with the ACL itself (§8).
- Stale client IDs are **never eagerly removed** from `TrackingTable` (`disableTracking`, `tracking.c:47-84`); invalidation skips freed/!TRACKING/BCAST targets (`tracking.c:440-443`). This "un-cached in between" nondeterminism must be encoded, not assumed away.
- Delivery routing in `sendTrackingMessage` (`tracking.c:300-378`): RESP3 push (`tracking.c:337-339`), or RESP2 only when redirected to a Pub/Sub client via `__redis__:invalidate` (`tracking.c:340-345`), otherwise silently dropped (`tracking.c:347-353`); a dead redirect target sets `CLIENT_TRACKING_BROKEN_REDIR` and notifies the original client once (`tracking.c:307-320`).

## 1. Sources file map

| File | Purpose | Concurrency surface |
|---|---|---|
| `src/pubsub.c` | subscribe/unsubscribe (channels, shard channels, patterns), publish dispatch, per-client replies, mirror-dict bookkeeping | server kvstore + client dicts mutated in one command step; publish iterates live subscriber set |
| `src/tracking.c` | TrackingTable/PrefixTable, remember-on-read, invalidate-on-write, deferred self-invalidation, BCAST accumulate/flush, send routing | cross-client state: writer mutates other clients' reply buffers; beforeSleep flush phase |
| `src/notify.c` | keyspace event channel synthesis + `pubsubPublishMessage` calls (`notify.c:168-198`) | just another publisher; no new state |
| `src/server.c` | `call()` flag/dance (`server.c:4303-4335`), read-path remember (`server.c:4493-4501`), `afterCommandEx` pending flush (`server.c:4614-4619`), `beforeSleep` BCAST flush (`server.c:2085-2093`), eviction pre-command flush (`server.c:4955-4961`), slot limit (`server.c:4982`) | defines the step boundaries of the collapsed event loop |
| `src/db.c` | `keyModified` → `trackingInvalidateKey(c,key,1)` (`db.c:1253-1258`); `signalFlushedDb` → flush invalidation (`db.c:1275`) | write/flush producers |
| `src/networking.c` | CLIENT TRACKING parsing (`networking.c:4875-4996`), `disableTracking` on close/reset (`networking.c:2079,2179,2217`), `clearClientPubSubState` (`networking.c:2144-2159`), `lookupClientByID` (`networking.c:2596-2602`) | disconnect = unsubscribe-all + lazy tracking teardown |
| `src/server.h` | flags `CLIENT_EXECUTING_COMMAND` (`server.h:451`), `CLIENT_TRACKING*` (`server.h:458-467`), `CLIENT_PUBSUB`; fields `client_tracking_redirection`/`client_tracking_prefixes` (`server.h:1736-1739`), `tracking_clients`/`tracking_pending_keys` (`server.h:2691-2694`) | the state words the model mirrors |

## 2. Structures (model state and its C correspondents)

### 2.1 Server-global

| model field | source | cited |
|---|---|---|
| `chan_subs[ch] : set(client)` | `server.pubsub_channels` kvstore: channel → dict of clients | `server.c:3209-3211`; add `pubsub.c:480-495`; GC `pubsub.c:538-543` |
| `pat_subs[pat] : set(client)` | `server.pubsub_patterns` dict: pattern → dict of clients | `server.c:3212`; add `pubsub.c:603-614`; GC `pubsub.c:639-644` |
| `shard_subs[ch] : set(client)` | `server.pubsubshard_channels` kvstore | `server.c:3213-3215`; same helpers via `pubSubShardType` (`pubsub.c:244-253`) |
| `track_table[key] : set(clientId)` | `TrackingTable` rax: key → rax of client IDs | `tracking.c:22`; insert `tracking.c:279-294`; remove `tracking.c:469-471` |
| `bcast[prefix] : (keys: map(key→writer), clients: set(client))` | `PrefixTable` rax → `bcastState{keys,clients}` | `tracking.c:28-37`; create `tracking.c:178-204`; accumulate `tracking.c:381-403` |
| `pending_self : seq(key∪{FLUSH})` | `server.tracking_pending_keys` list | `server.c:3132`; append `tracking.c:460`, `tracking.c:528`; drain `tracking.c:474-498` |

### 2.2 Per-client

| model field | source | cited |
|---|---|---|
| `sub_ch : set(chan)`, `sub_pat : set(pat)`, `sub_shard : set(chan)` | `c->pubsub_channels`, `c->pubsub_patterns`, `c->pubsubshard_channels` | `pubsub.c:472` (add), `pubsub.c:522` (unlink) |
| `is_pubsub : bool` | `CLIENT_PUBSUB` flag + `server.pubsub_clients` | `pubsub.c:407-428` |
| `track_mode : {OFF, ON, ON_NOLOOP, BCAST(prefixes), BCAST_NOLOOP(prefixes)}` (+ optin/out) | `CLIENT_TRACKING*` flags | `server.h:458-467`; set `tracking.c:207-241`; clear `tracking.c:69-83` |
| `caching : bool` | `CLIENT_TRACKING_CACHING` (optin/optout gate) | `server.h:464-466`; read `tracking.c:258-262` |
| `redirect : clientId ∪ {0}` | `c->client_tracking_redirection` | `server.h:1736`; used `tracking.c:307-330` |
| `broken_redir : bool` | `CLIENT_TRACKING_BROKEN_REDIR` | `server.h:460`; set `tracking.c:309` |
| `my_prefixes : set(prefix)` | `c->client_tracking_prefixes` rax | `server.h:1737-1739`; insert `tracking.c:196-200`; freed `tracking.c:70-71` |
| `reply : seq(msg)` | `c->reply` list (append-only within a step) | `pubsub.c:271-285`, `tracking.c:300-378`, `server.c:4626` |
| `alive : bool` | client freed ⇒ `lookupClientByID` returns NULL | `networking.c:2596-2602`; stale-ID skip `tracking.c:440-441` |

## 3. Execution model: where interleavings exist

Collapsed event loop — one atomic step per item; the scheduler may interleave any enabled step:

1. **Client command step** — full execution of one command for one client: `processCommand` → `call()` (`server.c:4303-4335` sets/clears `CLIENT_EXECUTING_COMMAND`) → command proc → read-path `trackingRememberKeys` (`server.c:4493-4501`) → `afterCommandEx` (`server.c:4614-4619`: post-execution ops, then `trackingHandlePendingKeyInvalidations`). Within the step, the command's writes call `keyModified` → `trackingInvalidateKey` (`db.c:1253-1258`) which may append to *other* clients' reply FIFOs synchronously (`tracking.c:462`) and to `pending_self` for the executor (`tracking.c:456-460`). Steps: SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE, PUBLISH, GET (remember), SET/DEL (invalidate), CLIENT TRACKING on/off/caching, CLIENT CACHING.
2. **beforeSleep BCAST flush step** — `trackingBroadcastInvalidationMessages(NULL)` (`server.c:2093`, body `tracking.c:770-788`): per prefix, per client, filter by NOLOOP-last-writer and send accumulated keys, then reset `bs->keys` (`tracking.c:727-728`). Interleaves between any two command steps.
3. **Disconnect step** — `freeClient`-adjacent: `clearClientPubSubState` (`networking.c:2144-2159`: silent unsubscribe-all) + `disableTracking` (`networking.c:2079,2179,2217`; BCAST prefix removal eager, TrackingTable IDs left stale, `tracking.c:47-84`). Kills pending delivery to that client (`lookupClientByID` NULL skip, `tracking.c:440-441`) and makes redirect targets dangling (`tracking.c:307-320`).
4. **(bounded out / named)** `trackingLimitUsedSlots` random-slot eviction invalidation (`tracking.c:558-600`, called `server.c:1865,4982`) and expire-driven `keyModified(c=NULL)` — extra over-invalidations; claims are stated per write event so these only strengthen delivery (§8).

No step preempts another: subscribe-vs-publish "races" resolve to *order* of two steps, never torn state. That is precisely the brief's "either gets the message or already-unsubbed flag" semantics.

## 4. Pub/Sub paths

### 4.1 Subscribe (`pubsub.c:463-511`, callers `pubsub.c:791-808`, `pubsub.c:978-990`)

- Client side first: `dictAddRaw(c->pubsub_channels, channel)` — if already present, whole op is a no-op except the reply (`pubsub.c:472-475`).
- Server side: find-or-create channel entry in kvstore (`pubsub.c:480-490`), `dictAdd(clients, c)` asserted to succeed (`pubsub.c:492`), client entry re-keyed to the canonical shared channel object (`pubsub.c:498-503`).
- Reply with current total subscription count (`pubsub.c:505-506` → `pubsub.c:305-320`).
- `markClientAsPubSub` at command end (`pubsub.c:806`), not per-channel — flag only.

Mirror invariant **M1**: `ch ∈ c.sub_ch ⟺ c ∈ chan_subs[ch]`, maintained by construction in one step; broken only if either half fails — both are asserted (`pubsub.c:492`, `pubsub.c:535-537`).

### 4.2 Unsubscribe (`pubsub.c:513-555`, mass `pubsub.c:656-677`, callers `pubsub.c:810-823`)

- Unlink client-side entry first (`pubsub.c:522-528`), then find channel in kvstore (asserted present, `pubsub.c:535`), delete client from channel dict (asserted, `pubsub.c:536-537`).
- **GC**: empty clients dict ⇒ channel entry deleted (`pubsub.c:538-543`) — anti-leak for million-channel abuse; a publish immediately after sees *no channel* and delivers to 0.
- Disconnect path uses the same function with `notify=0` via `pubsubUnsubscribeAllChannels(c,0)` (`networking.c:2153-2155`).
- Patterns are symmetric (`pubsub.c:594-653`); shard channels share the channel code with `pubSubShardType` and additionally can be mass-dropped by slot migration (`pubsubShardUnsubscribeAllChannelsInSlot`, `pubsub.c:557-591`, called from `cluster.c:934` — cluster, §8).

### 4.3 Publish (`pubsub.c:718-779`, wrapper `pubsub.c:782-785`, command `pubsub.c:869-880`)

- Channel lookup once (`pubsub.c:728`); if present, iterate clients dict, `addReplyPubsubMessage` per client (`pubsub.c:734-744`), `receivers++` (`pubsub.c:741`). Reply append is immediate and FIFO within the step (`pubsub.c:271-285`).
- Shard publish returns here — **patterns never match shard channels** (`pubsub.c:747-750`).
- Global publish continues: for each pattern in `server.pubsub_patterns`, `stringmatchlen` gate (`pubsub.c:765-770`), then per-client `addReplyPubsubPatMessage` (`pubsub.c:766-774`).
- A client subscribed to both the channel and a matching pattern receives **two** messages (one `message`, one `pmessage`) — at-most-once is per *subscription kind*, not per client.
- `receivers` counts deliveries; PUBLISH replies with it (`pubsub.c:879`). Claim: receivers == number of reply-appends performed.
- `notify.c` keyspace events (`notifyKeyspaceEventImpl`, `notify.c:140-272`) are extra publishes on synthesized `__keyspace@__/ __keyevent@__` channels gated by `notify_keyspace_events` flags (`notify.c:159-164`) — same delivery path, no new shared state; modeled as an optional extra publish action per write (§8 names the channel-synthesis detail).

### 4.4 Order guarantees

- Two publishes from the same client context = two sequential steps; per-client FIFO ⇒ per-subscriber arrival in publish order.
- Within one publish, channel-subscribers are appended before pattern deliveries (`pubsub.c:728-745` before `pubsub.c:763-777`) — observable when a client holds both.
- Subscribe step *S* vs publish step *P*: if S before P, the client is in the iterated dict and gets the message; if after, it does not. No third outcome — this is the "atomicity" claim C3 (§7).

## 5. Tracking paths

### 5.1 Enable/disable (`tracking.c:207-241`, `tracking.c:47-84`; parsing `networking.c:4875-4996`)

- `enableTracking` sets `CLIENT_TRACKING`, clears sub-mode flags then applies options, sets `client_tracking_redirection` (`tracking.c:209-213`), lazily allocates the tables (`tracking.c:216-220`), and for BCAST registers each prefix via `enableBcastTrackingForPrefix` (`tracking.c:222-230` → `tracking.c:178-204`: find-or-create `bcastState`, insert client pointer into `bs->clients`, record prefix in `c->client_tracking_prefixes`). No prefix given ⇒ the **empty prefix** (matches every key) is registered (`tracking.c:224`).
- Prefix collision rejection (`checkPrefixCollisionsOrReply`, `tracking.c:137-176`) is a parse-time check — no interleaved state; §8.
- `disableTracking` (on `CLIENT TRACKING off` `networking.c:4996`, client close `networking.c:2179`, connection reset `networking.c:2217`): BCAST prefixes are **eagerly** unsubscribed (`tracking.c:50-72`, last client removes the prefix from `PrefixTable`, `tracking.c:60-66`); `TrackingTable` ID references are **left stale** (`tracking.c:41-46` comment) and skipped lazily at invalidation (`tracking.c:440-443`).

### 5.2 Remember on read (`tracking.c:244-297`, called `server.c:4493-4501`)

- Gate: only for read-only commands of a non-BCAST tracking client (`server.c:4493-4501`), OPTIN/OPTOUT + CACHING filtering (`tracking.c:254-262`), pubsub commands excluded (`tracking.c:248-250`).
- For each command key: find-or-create `TrackingTable[key]` rax, insert client ID, `TrackingTableTotalItems++` (`tracking.c:275-290`).
- Model reads this as: `track_table[k] += {c.id}` per key of a GET step (cache-fill).

### 5.3 Invalidate on write (`tracking.c:415-472`, called `db.c:1257`; BCAST arm `tracking.c:381-403`)

Per write to key `k` by client `w` (or `w=NULL` for expire/eviction, `tracking.c:419-423`):

1. If BCAST enabled anywhere: for every prefix matching `k`, `bcast[prefix].keys[k] := w` — **value is the last writer in the cycle** (`tracking.c:388-394`, comment `tracking.c:389-393`).
2. Look up `TrackingTable[k]`; absent ⇒ done (`tracking.c:425`).
3. For each remembered ID (`tracking.c:428-437`):
   - **skip** if client freed / `!CLIENT_TRACKING` / BCAST-mode (`tracking.c:440-443`) — stale and mode-switch residue;
   - **skip** if `NOLOOP` and target == `server.current_client` (`tracking.c:449-452`);
   - **defer** if target == `server.current_client` && `CLIENT_EXECUTING_COMMAND`: refcount + `listAddNodeTail(server.tracking_pending_keys, key)` (`tracking.c:456-460`);
   - else `sendTrackingMessage(target, k)` synchronously (`tracking.c:462`) — appends to the *target's* reply FIFO **inside the writer's step**, i.e. before the writer's command reply completes.
4. **Consume**: `TrackingTableTotalItems -= raxSize(ids); raxFree(ids); raxRemove(TrackingTable, k)` (`tracking.c:469-471`). The key is forgotten until some client reads it again — so "exactly once per write" holds by construction: one pass over a set of unique IDs, then deletion.

### 5.4 Deferred flush (`tracking.c:474-498`, called `server.c:4619`, pre-command eviction path `server.c:4955-4961`)

- No-op while `server.execution_nesting` (`tracking.c:479-481`) — nested script/module calls don't interleave invalidations with a transaction reply.
- Drain FIFO: for each queued key, if `server.current_client` still alive, `sendTrackingMessage` (`tracking.c:483-497`); `NULL` entry ⇒ flush-all marker (`tracking.c:489-493`, enqueued by `trackingInvalidateKeysOnFlush`, `tracking.c:524-528`).
- Ordering contract (comment `server.c:4614-4616`): command reply is issued **before** the self-invalidation push. `beforeSleep` asserts the list is empty (`server.c:2085-2089`) — every command's deferrals drain at its own afterCommand.

### 5.5 Delivery routing (`sendTrackingMessage`, `tracking.c:300-378`)

- Redirect: `client_tracking_redirection != 0` ⇒ `lookupClientByID`; dead target ⇒ set `CLIENT_TRACKING_BROKEN_REDIR`, send `tracking-redir-broken` push to the original (RESP3 only), return (`tracking.c:307-320`). Live target ⇒ message is routed to the target's FIFO (`tracking.c:322-330`). IO-thread pause around touching another client (`tracking.c:331-335`, `tracking.c:366-372`) — §8, collapsed loop.
- RESP3: `>invalidate [key]` push (`tracking.c:337-339`). RESP2: only if redirected **and** target is a Pub/Sub client ⇒ pubsub message on `__redis__:invalidate` (`tracking.c:340-345`, channel object `tracking.c:219`). Otherwise: **silently undeliverable** (`tracking.c:347-353`) — RESP2 non-redirect tracking clients get no invalidations by design; claims must be conditioned on "a route exists".
- `proto` variant sends a pre-built RESP array (BCAST batches and the flush NULL, `tracking.c:355-360`).

### 5.6 BCAST flush cycle (`tracking.c:667-788`, driven `server.c:2093`)

- `trackingBroadcastInvalidationMessages(NULL)` → per prefix with non-empty keys: `trackingBcastInvalidationsForPrefix` (`tracking.c:667-729`).
- Per subscribed client: NOLOOP clients get a **personally filtered** proto — keys whose last-writer is the client itself dropped (`tracking.c:683-688` → `tracking.c:619-620`); non-NOLOOP clients share a per-ACL-user cached proto (`tracking.c:690-706`). ACL filter (`tracking.c:628-631`) — §8 (single-user model).
- Empty post-filter proto ⇒ nothing sent (`tracking.c:635-638`) — a NOLOOP client whose keys were all self-written gets **no** message that cycle.
- After all clients: `raxFree(bs->keys); bs->keys = raxNew()` (`tracking.c:727-728`) — cycle boundary. Keys written during the flush? Impossible (single thread); in the model the flush is one step.
- Re-auth pre-flush (`trackingBroadcastFlushClientPrefixes`, `tracking.c:744-767`, `acl.c:548`): delivers accumulated keys under the *old* identity before user switch. Rides on ACL — §8, but the ordering idea (flush point between steps) is representable if a later variant wants it.
- `trackingInvalidateKeysOnFlush` (`tracking.c:518-555`): NULL-marker to every tracking client (deferred if it's the current client, `tracking.c:524-528`), table reclaimed (`tracking.c:534-545`).

## 6. Interleaving points (model-relevant)

| # | Point | Steps involved | What can go wrong / be claimed |
|---|---|---|---|
| I1 | SUBSCRIBE vs PUBLISH to same channel | 4.1 vs 4.3 | Order decides delivery; no torn mirror (M1) |
| I2 | UNSUBSCRIBE vs PUBLISH | 4.2 vs 4.3 | Unsub-first ⇒ no delivery; channel GC makes late publish see 0 (`pubsub.c:538-543`) |
| I3 | Disconnect (silent unsub-all) vs PUBLISH | §3 step 3 vs 4.3 | Freed client must not receive; subscribers dict no longer contains it |
| I4 | GET (remember) vs SET (invalidate), two clients | 5.2 vs 5.3 | Read-after-write ⇒ remembered after table consumed ⇒ no invalidation for the *old* value — correct; write-after-read ⇒ invalidation delivered |
| I5 | Self-write while executing (NOLOOP off) | 5.3 defer + 5.4 | Invalidation must follow the command reply, FIFO, never interleave with it (`server.c:4614-4619`) |
| I6 | Self-write, NOLOOP on | 5.3 skip | Zero self-invalidations (`tracking.c:449-452`) |
| I7 | A writes k, B re-reads k, A writes k again | 5.2/5.3 ×3 | Table consumed at first write; B's re-read re-arms; second write invalidates B once |
| I8 | Tracking OFF between remember and write | 5.1 vs 5.3 | Stale ID skipped (`tracking.c:440-443`) — "un-cached in between" nondeterminism |
| I9 | Redirect target freed before write | §3 step 3 vs 5.5 | BROKEN_REDIR set, original notified once (`tracking.c:307-320`), invalidation not delivered but not silently lost |
| I10 | Write vs beforeSleep BCAST flush | 5.3 arm vs 5.6 | Keys accumulate per cycle; a write lands in exactly one flush (pre- or post-flush ordering only) |
| I11 | Two writers same key same cycle, NOLOOP | 5.3 arm ×2, 5.6 | **Last** writer suppressed from itself; earlier NOLOOP writer *does* get the invalidation (last-writer-wins filter, `tracking.c:394`, `tracking.c:619-620`) — must be encoded exactly |
| I12 | RESP2 vs RESP3 client, redirect on/off | 5.5 | Routing decision per target; drop only when no route exists (`tracking.c:347-353`) |
| I13 | Channel GC edge: unsub-last then re-sub then publish | 4.2/4.1/4.3 | Fresh channel entry; new subscriber receives; old clients gone |
| I14 | Flush-all (FLUSHDB) vs tracked keys | 5.6 flush fn | One NULL invalidation per tracking client; table emptied (`tracking.c:518-555`) |

## 7. Candidate claims (each exhaust-sized in §9)

Safety (invariants over every reachable state / every step pair):

- **C1 SubMirror (M1):** `ch ∈ c.sub_ch ⟺ c ∈ chan_subs[ch]`, and `chan_subs[ch] = ∅ ⇒ ch` has no server entry. Cites: `pubsub.c:472-507`, `pubsub.c:522-547`. (Lowest lemma — structural.)
- **C2 PublishAtMostOnce:** per PUBLISH step, a subscriber receives ≤1 `message` (plus ≤1 `pmessage` per matching pattern it holds); `receivers` == appends performed. Cites: `pubsub.c:728-745`, `pubsub.c:763-774`, `pubsub.c:741,771`, `pubsub.c:879`.
- **C3 SubPublishAtomicity:** a client whose UNSUBSCRIBE step precedes the PUBLISH step receives nothing from it; one whose SUBSCRIBE precedes it receives exactly once. No intermediate outcome. Cites: `pubsub.c:728` (snapshot-at-step), §3.
- **C4 PublishFIFO:** per subscriber, messages from the same publisher arrive in publish-step order. Cites: FIFO append `pubsub.c:271-285`; step atomicity §3.
- **C5 TrackAtMostOncePerWrite:** per write step to key k, a client receives ≤1 invalidation for k (direct or deferred, never both). Cites: single pass `tracking.c:428-467`; defer/send are mutually exclusive `tracking.c:456-462`.
- **C6 TrackNoMissWhileCached (conditional):** if `c.id ∈ track_table[k]` at write time and c is alive, tracking, non-BCAST, not NOLOOP-self, and has a delivery route (RESP3 or redirect-to-pubsub), then exactly one invalidation for k is enqueued to c (directly or via pending_self) and the entry is consumed. Cites: `tracking.c:425-471`, route condition `tracking.c:337-353`.
- **C7 NoLoopSelf:** with NOLOOP on, a client never receives an invalidation whose writer is itself (exact-key mode); BCAST mode: never receives an invalidation for a key whose *last writer in the flushed cycle* is itself — and *does* receive keys it wrote earlier in the cycle if overwritten by another writer (I11). Cites: `tracking.c:449-452`, `tracking.c:394`, `tracking.c:619-620`, `tracking.c:635-638`.
- **C8 PendingAfterReply:** deferred self-invalidations are enqueued in write order and flushed after the command reply, FIFO, before the next command step of that client. Cites: `tracking.c:456-460`, `tracking.c:474-498`, `server.c:4614-4619`, `server.c:2085-2089`.
- **C9 RespRoute:** an invalidation is never *silently* dropped when a route exists; a drop happens only for RESP2 non-redirect targets (`tracking.c:347-353`), and a dead redirect flips BROKEN_REDIR + notifies the original instead of dropping (`tracking.c:307-320`). Cites: `tracking.c:300-378`.
- **C10 BcastPrefixIsolation:** a BCAST client receives only keys matching at least one of its registered prefixes; disjoint-prefix clients never cross-receive. Cites: prefix gate `tracking.c:384-387`; per-prefix client set `tracking.c:178-204`, `tracking.c:673-680`.

Liveness (optional, leads_to tier): **L1 TrackEventuallyConsumed** — after a write to k, `track_table[k]` is empty (consumed) at step end (trivially by `tracking.c:469-471`; candidate audit probe rather than a real leads_to). **L2 BcastEventuallyFlushed** — armed BCAST keys are delivered-or-cleared at the next beforeSleep step (`tracking.c:727-728`).

## 8. What is modeled away (each omission named)

1. **ACL provenance & re-auth** — `pubsubStampCurrentUser` (`pubsub.c:426-460`), `CLIENT_PUBSUB_REAUTHED` (`server.h:492-494`), ACL LOAD reconcile (`pubsub.c:130-233`), ACL DELUSER scan (`pubsub.c:88-104`), per-user BCAST proto cache + ACL key filter (`tracking.c:603-665`, `tracking.c:690-706`), flush-before-reauth (`tracking.c:744-767`, `acl.c:548`). Single-user model: all keys/channels permitted. This removes the re-auth flush ordering point; a follow-up variant could reintroduce it.
2. **Cluster mode** — shard-channel slot migration mass-unsubscribe (`pubsub.c:557-591`, `cluster.c:934`), `clusterPropagatePublish` (`pubsub.c:861-867`), slot stats. Single node; shard channels modeled as a second channel namespace only if params allow.
3. **IO threads** — `pauseIOThread`/`resumeIOThread` around redirect sends (`tracking.c:331-335`, `tracking.c:366-372`), `isClientMustHandledByMainThread` residency comments (`pubsub.c:414-428`, `networking.c:2144-2159`). Collapsed single loop: no thread interleavings.
4. **RESP wire encoding** — `addReplyPubsubMessage`/`addReplyPubsubPatMessage` framing (`pubsub.c:271-302`), `CLIENT_PUSHING` flag dance. Messages are abstract typed values; only the resp2/resp3 *route* distinction is kept (`tracking.c:337-353`).
5. **Pattern matching internals** — `stringmatchlen` (`pubsub.c:765-770`) replaced by a static match relation fixed at init; `getDecodedObject` (`pubsub.c:758`) elided.
6. **Keyspace-notification channel synthesis** — `notify.c:140-272` channel-name construction and the four subkey formats; retained only as "a write may emit extra publishes" (same dispatch path). Flag parsing (`notify.c:19-109`) out.
7. **Random-slot eviction invalidation** — `trackingLimitUsedSlots` (`tracking.c:558-600`) and expiry writes with `c=NULL` (`tracking.c:419-423`): sources of *over*-invalidation. Claims are per write event, so omitting them cannot falsify C5/C6; including them later only adds deliveries.
8. **Replication/AOF propagation** — `forceCommandPropagation` (`pubsub.c:874-878`), `also_propagate`, WATCH (`db.c:1256`). Single node, no replicas.
9. **Scripts/MULTI nesting** — `execution_nesting` deferral guard (`tracking.c:479-481`), blocked-client reprocessing (`server.c:4335`). Every command is top-level; the deferral mechanism itself (I5) *is* modeled.
10. **Memory accounting** — `pubsub_names_mem`, `stat_clients_watch_pubsub_shared_overcount` (`pubsub.c:484-486,540-542`), `updateClientMemUsageAndBucket`, `TrackingTableTotalItems` (`tracking.c:24-26`). Pure bookkeeping, no interleaving semantics.
11. **CLIENT_DENY_BLOCKING / MULTI subscribe gating** (`pubsub.c:793-804`) — command-admission checks, no state.
12. **PUBSUB introspection commands** (`pubsub.c:882-969`) — read-only observers; claims cover the state they read.
13. **Sentinel mode publish** (`pubsub.c:871-873`) — out.
14. **Module keyspace-notification callbacks** (`moduleNotifyKeyspaceEvent`, `notify.c:157`) — module fences are a separate wave.

## 9. Sizing estimate (state-space product per param set; exhaust vs prove)

Params (brief): 3 clients (1 publisher/writer W, 2 subscriber/trackers S1,S2), 2 channels, 2 keys, ≤1 pattern, 2 BCAST prefixes max, message IDs ≤2 per publisher, reply FIFO cap 4, pending_self cap 2, BCAST cycle keys cap 2.

Domain product (upper bound, before reachability pruning):

| component | domain | count |
|---|---|---|
| chan_subs (2 ch × subset of {S1,S2}) | 4² | 16 |
| client sub mirrors | implied by chan_subs (M1) | 1 |
| pat_subs (1 pat) | 4 | 4 |
| track_table (2 keys × subset of {S1,S2}) | 4² | 16 |
| track modes (S1,S2: off/on/on-noloop/bcast/bcast-noloop) | 5² | 25 |
| redirect map (S1,S2 → 0/self/other) | 3² | 9 |
| bcast keys (≤2 prefixes × subset of 2 keys × last-writer ∈ {W,S1,S2}) | (4×3)² | 144 |
| pending_self (len ≤2 over {k1,k2,NULL}) | ≤ 3²+3+1 | 13 |
| reply FIFOs (3 clients × len ≤4 over ~8-symbol alphabet) | (8⁴)³ ≈ 6.9e10 | dominates |
| step counter / publisher msg counter | 2×2 | 4 |

Raw product ≈ 16·4·16·25·9·144·13·6.9e10·4 ≈ **1e17** — but the reply-FIFO term collapses under reachability (each step appends ≤ a handful of messages; with MSG_CAP=2 per publisher and 2 keys the total append budget per run is ~10 messages across 3 FIFOs ⇒ realistic distinct FIFO states ≈ 1e3–1e4 total, not per client). Effective reachable estimate: 16·4·16·25·9·144·13 × (1e3..1e4) × interleavings(~12 steps over 3 procs) ≈ **3e4–3e5 states**.

- **Smoke tier (the default model block):** the brief's configuration — expected **~6e4 states** → **exhaust** with `-- --max-states 300000`, `DANGER_STATE_MEMORY_MB=2048`. All C1–C10 are invariants checkable per state/step-pair at this size.
- **Growth tier:** 4 clients or 3 keys pushes the track_table/bcast/FIFO product past ~2²¹ → per cookbook §2 that is **prove tier** (`DANGER_PROVE_WORK=1000000000 danger prove`), with the smoke exhaust retained as the seed generator.
- **Per-claim sizing note:** C1–C3 depend only on the pubsub half (≈16·4·FIFO ≈ 1e4 states — cheap); C5–C8 on the tracking half (≈16·25·9·13·FIFO ≈ 5e4); C4, C7-BCAST, C10 need the full product. If exhaust pressure appears, split claims into two `model` blocks over disjoint param subsets rather than shrinking params globally.

## 10. Spot citations verified against the pinned tree

| cite | verify | status |
|---|---|---|
| `pubsub.c:463-511` pubsubSubscribeChannel | read in full | ✅ |
| `pubsub.c:513-555` pubsubUnsubscribeChannel (+GC 538-543) | read in full | ✅ |
| `pubsub.c:594-653` pattern sub/unsub | read in full | ✅ |
| `pubsub.c:718-779` pubsubPublishMessageInternal | read in full | ✅ |
| `pubsub.c:271-285` addReplyPubsubMessage | read in full | ✅ |
| `tracking.c:47-84` disableTracking (lazy IDs) | read in full | ✅ |
| `tracking.c:178-204` enableBcastTrackingForPrefix | read in full | ✅ |
| `tracking.c:207-241` enableTracking | read in full | ✅ |
| `tracking.c:244-297` trackingRememberKeys | read in full | ✅ |
| `tracking.c:300-378` sendTrackingMessage (routing 307-353) | read in full | ✅ |
| `tracking.c:381-403` trackingRememberKeyToBroadcast (last-writer 394) | read in full | ✅ |
| `tracking.c:415-472` trackingInvalidateKey | read in full | ✅ |
| `tracking.c:474-498` trackingHandlePendingKeyInvalidations | read in full | ✅ |
| `tracking.c:518-555` trackingInvalidateKeysOnFlush | read in full | ✅ |
| `tracking.c:603-665` trackingBuildBroadcastReply (noloop 619-620) | read in full | ✅ |
| `tracking.c:667-729` trackingBcastInvalidationsForPrefix | read in full | ✅ |
| `db.c:1253-1258` keyModified → trackingInvalidateKey | sed-verified | ✅ |
| `server.c:4303-4335` EXECUTING_COMMAND set/clear | sed-verified | ✅ |
| `server.c:4493-4501` read-path remember | sed-verified | ✅ |
| `server.c:4614-4619` afterCommand pending flush | sed-verified | ✅ |
| `server.c:2085-2093` beforeSleep assert + BCAST flush | sed-verified | ✅ |
| `networking.c:2144-2159` clearClientPubSubState | sed-verified | ✅ |
| `networking.c:2596-2602` lookupClientByID | sed-verified | ✅ |
| `server.h:451,458-467` EXECUTING_COMMAND / TRACKING flags | sed-verified | ✅ |
| `server.h:1736-1739, 2691-2694` client/server fields | sed-verified | ✅ |

## 11. Hand-off notes for the design chain

- The two mirrors (M1) and the destructive-consume of `TrackingTable[k]` are the load-bearing structures; model them exactly.
- Encode I11's last-writer BCAST NOLOOP filter *exactly* (value overwrite in `raxInsert`, `tracking.c:394`) — it is the easiest place to accidentally strengthen NOLOOP beyond the C.
- Claims C6/C9 must carry the "route exists" precondition (`tracking.c:337-353`); an unconditioned "never dropped" claim is false in the source (RESP2 non-redirect is a designed drop).
- Do not model `trackingLimitUsedSlots` in v1 (§8 item 7); if audit flags missing over-invalidation, add as a bounded env step later.

RECON-COMPLETE
