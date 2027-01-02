# Gossip Bootstrap + Convergence Recon

Sources at `/home/jdanger/termag/projects/cockroachdb/crdb` @ `11147ab57483aac4cbd8bf18193ff0492f409db6` (branch `danger`; `git diff <pin> HEAD -- pkg/gossip/` is empty, so working-tree line numbers match the pin).

## Sources

| Path | LOC | Description |
|------|-----|-------------|
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/gossip.go` | 1726 | `Gossip` struct: bootstrap loop, `manage` loop (stall/cull/tighten), stall↔connected declaration cycle, bootstrap address stitching + persistence |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/infostore.go` | 660 | `infoStore`: Infos map, high-water stamps, addInfo freshness rule, delta/combine, callback registration + async FIFO workers |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/server.go` | 448 | `server`: gossip RPC handler, receiver loop, duplicate/loopback admission, alternate-addr forwarding, `ready` broadcast |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/client.go` | 452 | `client`: dial/request/send loop, placeholder resolution, loopback + already-incoming dedup, forwarding handling |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/info.go` | 19 | `Info.expired`, `Info.isFresh` |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/node_set.go` | 126 | `nodeSet`: connection accounting with placeholders, fatal on negative placeholders |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/keys.go` | 166 | Key constants (`KeySentinel`, `KeyClusterID`, `KeyNodeDescPrefix`, ...) |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/gossip/util.go` | 111 | `batchAndConsume` (gossip-send batching), SystemConfigDeltaFilter |
| `/home/jdanger/termag/projects/cockroachdb/crdb/pkg/kv/kvserver/stores.go` | ~80 relevant | `Stores.ReadBootstrapInfo`/`WriteBootstrapInfo` (gossip `Storage` impl, gossip.go:227-241 interface) |

Total: ~3700 lines of relevant Go code.

## Data Structures

### Core types (gossip.go + infostore.go + server.go + node_set.go)

```go
type Gossip struct {
    started bool
    *server                                  // embedded RPC server (mu protects infostore + incoming)
    Connected     chan struct{}             // closed once on first cluster-id info
    hasConnected  bool
    outgoing      nodeSet                    // outgoing client node IDs (+ placeholders)
    storage       Storage                    // persistent bootstrap info
    bootstrapInfo BootstrapInfo              // addresses persisted across restarts
    bootstrapping map[string]struct{}        // addresses with an in-flight bootstrap client
    hasCleanedBS  bool                       // one-shot cleanup gate
    clientsMu struct {
        syncutil.Mutex
        clients []*client
    }
    disconnected chan *client
    stalled      bool                       // declared-stalled state of the declaration cycle
    stalledCh    chan struct{}              // wakes bootstrap loop (cap 1, non-blocking send)
    stallInterval, bootstrapInterval, cullInterval time.Duration
    addressIdx     int
    addresses      []util.UnresolvedAddr    // dial candidates
    addressesTried map[int]struct{}
    nodeDescs      syncutil.Map[roachpb.NodeID, roachpb.NodeDescriptor]
    storeDescs     syncutil.Map[roachpb.StoreID, roachpb.StoreDescriptor]
    addressExists  map[util.UnresolvedAddr]bool
    bootstrapAddrs map[util.UnresolvedAddr]roachpb.NodeID // address -> node ID stitching
}

type server struct {
    mu struct {
        syncutil.RWMutex
        is       *infoStore                  // backing store, NOT thread-safe
        incoming nodeSet                     // incoming peer node IDs
        nodeMap  map[util.UnresolvedAddr]serverInfo // incoming addr -> {peerID, createdAt}
        lastTighten time.Time
    }
    ready   atomic.Value                     // chan struct{}; closed+swapped to broadcast wakeups
    tighten chan struct{}                    // cap 1, non-blocking send
}

type infoStore struct {
    Infos           infoMap                  // key -> *Info
    NodeAddr        util.UnresolvedAddr
    highWaterStamps map[roachpb.NodeID]int64 // max OrigStamp accepted per origin node
    callbacks       []*callback              // one callbackWorker goroutine each
}

type Info struct {                             // (gossip.proto)
    Value     roachpb.Value                   // Timestamp.WallTime = last-change stamp
    NodeID    roachpb.NodeID                  // originating node
    PeerID    roachpb.NodeID                  // node we last received it from
    Hops      uint32
    OrigStamp int64                           // monotonicUnixNano at origin
    TTLStamp  int64                           // MaxInt64 if ttl==0
}

type nodeSet struct {
    nodes        map[roachpb.NodeID]struct{}
    placeholders int                          // conns whose peer ID is not yet known
    maxSize      int
}

var monoTime struct { syncutil.Mutex; last int64 }  // process-global monotonic stamp source
```

### Key invariants enforced in Go

1. **Freshness replacement** (infostore.go:340-353): `addInfo` replaces the stored info only if the new `Value.Timestamp.WallTime` is strictly greater, or equal with strictly smaller `Hops`; otherwise `errNotFresh`.
2. **High-water stamp ratchet** (infostore.go:177-182, 369-370): `highWaterStamps[nodeID]` is monotone non-decreasing and is bumped to every accepted `OrigStamp` from that node.
3. **Origin-stamp crash guard** (infostore.go:356-363): a locally created info (`OrigStamp == 0` on entry) is stamped with `monotonicUnixNano()`; `log.Dev.Fatalf` if `highWaterStamps[localNodeID] >= new OrigStamp`.
4. **Backward-clock relaunch ratchet** (infostore.go:540-543): `combine` calls `ratchetMonotonic(i.OrigStamp)` for any info whose `NodeID == localNodeID`, so a node's future stamps never fall below stamps of its own infos seen before a crash/backward jump.
5. **Placeholder accounting** (node_set.go:121-125): `updateGauge` `log.Dev.Fatalf` if `placeholders < 0`.
6. **Hops increment per hop** (infostore.go:544-546): `combine` copies each info and does `Hops++`; only node-desc keys are consulted for distance (infostore.go:613-621, see #9819 note).
7. **Sentinel declaration** (gossip.go:1485-1488): `stalled := (orphaned && multiNode) || getInfo(KeySentinel) == nil`.
8. **Connected-once** (gossip.go:1531-1540): `Connected` is closed exactly once, gated on `KeyClusterID` info present.

### Info/key constants (keys.go)

- `KeySentinel = "sentinel"` (keys.go:49-54): gossiped by the first-range leaseholder; its absence/expiry declares the node partitioned.
- `KeyClusterID = "cluster-id"` (keys.go:25-31, value at keys.go:31): presence closes `Gossip.Connected`.
- `KeyNodeDescPrefix = "node"` (keys.go:37-40, value at keys.go:40): node descriptors; re-gossiped hourly (`NodeDescriptorInterval`, gossip.go:106) with TTL `NodeDescriptorTTL` (gossip.go:109); used by `mostDistant`/`maxPeers`/`updateNodeAddress` stitching.
- `maxHops = 5`, `minPeers = 3` (gossip.go:80-85); `maxPeers(n) = max(minPeers, ceil(n^(1/(maxHops-2))))` (gossip.go:731-758).

## Synchronization Surface

### Mutex-protected fields (`server.mu`, RWMutex — gossip.go:265-267 notes client internals are also serialized by it)

| Field | Protected by |
|-------|--------------|
| `mu.is` (whole infoStore) | All reads/writes; infoStore is "not thread safe" (infostore.go:124) |
| `mu.incoming` nodeSet | Admission in `gossipReceiver` (server.go:261-276), removal in deferred cleanup (server.go:278-283) |
| `mu.nodeMap` | Same as above; duplicate-addr check at server.go:252-260 |
| `mu.lastTighten` | `maybeTightenLocked` (server.go:369-380), `tightenNetwork` (gossip.go:1433-1440) |
| `Gossip.outgoing`, `bootstrapInfo`, `bootstrapping`, `stalled`, `addresses*`, `hasCleanedBS`, `bootstrapAddrs` | All under `g.mu` (same mutex as `server.mu` via embedding) |

### Separate locks / channels

| Mechanism | Sites | Reason |
|-----------|-------|--------|
| `clientsMu.Mutex` | `startClientLocked` (gossip.go:1543-1554), `removeClientLocked` (gossip.go:1557-1572), `findClient`, `clientStatus` | Guards `clients []*client`; lock order is always `g.mu` → `clientsMu` |
| `ready` atomic.Value (chan swap) | `server.start` broadcast (server.go:392-394), `server.gossip` select (server.go:179-183, 200-212) | Condvars aren't composable (server.go:52-59); closing the channel wakes every gossip sender loop |
| `monoTime` global mutex | `monotonicUnixNano` (infostore.go:151-166), `ratchetMonotonic` (infostore.go:168-174) | Process-global strictly increasing stamp source, shared across infoStores |
| Per-callback `cw.mu` + `callbackCh` (cap 1) | `runCallbacks` (infostore.go:468-507), `launchCallbackWorker` (infostore.go:254-303) | Callbacks run in per-registration goroutines, FIFO per registration (comment infostore.go:499-503) |
| `disconnected chan *client` (cap 10) | client exit path (client.go:94-99), `manage` loop (gossip.go:1372-1373) | Client goroutine → manage-loop handoff |
| `stalledCh` (cap 1, non-blocking send) | `signalStalledLocked` (gossip.go:1515-1521), bootstrap loop (gossip.go:1337-1343) | Coalescing wakeup of the bootstrap loop |
| `tighten chan struct{}` (cap 1, non-blocking send) | `maybeTightenLocked` (server.go:369-380), manage loop (gossip.go:1374-1375) | Coalescing wakeup for `tightenNetwork` |
| `nodeDescs`/`storeDescs` syncutil.Map | `updateNodeAddress` (gossip.go:761-838), `updateStoreMap` (gossip.go:842-849), `recomputeMaxPeersLocked` (gossip.go:852-864) | Lock-free-ish read path for descriptor lookups; written from callbacks (which run outside `g.mu` in worker goroutines) |

### Lock-ordering hazards observed

- `updateNodeAddress` runs in a callback worker goroutine and **re-acquires `g.mu`** (gossip.go:773-774) — the whole point of the async callback queue is to avoid mutex reentry (infostore.go:499-502).
- `gossipReceiver` holds `s.mu` across its entire loop except around `senderFn`/`receiverFn` calls (server.go:329-335, 348-354).
- `doDisconnected` is called with `g.mu` held from the cull path via a **deferred** `g.doDisconnected(<-g.disconnected, ...)` that blocks until the client actually disconnects (gossip.go:1392-1398) — a client that never exits deadlocks the manage loop.

## Interleaving Points

### 1. `addInfo` freshness vs concurrent `combine` (single-writer serialization)

All infostore mutation is serialized by `server.mu`, but the *decision* to replace is read-modify-write inside the critical section (infostore.go:345-353):

```go
existingInfo, ok := is.Infos[key]
if ok {
    iNanos := i.Value.Timestamp.WallTime
    existingNanos := existingInfo.Value.Timestamp.WallTime
    if iNanos < existingNanos || (iNanos == existingNanos && i.Hops >= existingInfo.Hops) {
        return errNotFresh
    }
}
```

**Race window (across nodes, not threads)**: two peers ship deltas for the same key with the same WallTime but different Hops; order of `combine` application decides the winner (smaller Hops wins, but only if it arrives after the larger-Hops copy or strictly smaller at equal time).

**Claimable invariant**: For each key, the stored `(WallTime, -Hops)` pair is monotone non-decreasing in lexicographic order, across all `addInfo`/`combine` calls. Consequently the stored info converges to the freshest stamp regardless of delta arrival order (last-writer-wins by stamp).

### 2. High-water stamp vs origin stamp after crash/backward clock

```go
// combine, for infos that came back to their origin (infostore.go:540-543):
if i.NodeID == localNodeID {
    ratchetMonotonic(i.OrigStamp)
}
// addInfo, for locally created infos (infostore.go:356-363):
if highWaterStamp, ok := is.highWaterStamps[i.NodeID]; ok && highWaterStamp >= i.OrigStamp {
    log.Dev.Fatalf(...)
}
```

**Race window**: a node crashes, its wall clock jumps backward, and on relaunch its own old infos (with future OrigStamps) flow back via gossip. Without `ratchetMonotonic`, new locally created infos would trip the `Fatalf` or be rejected as not fresh.

**Claimable invariant**: After `combine` processes any info with `NodeID == local`, every subsequently created local info has `OrigStamp >` all previously seen local OrigStamps. (The `Fatalf` at infostore.go:360-362 never fires.)

### 3. Placeholder lifecycle in the outgoing nodeSet

`startClientLocked` adds a placeholder before the peer ID is known (client.go:81-84); the first response resolves it (`resolvedPlaceholder`, client.go:267-271); `removeClientLocked` removes by peer ID and deletes the bootstrap marker (gossip.go:1557-1572). Duplicates fold into the placeholder count (node_set.go:81-91, comment "don't guarantee that they never occur").

**Race window**: `removeClientLocked` can run (via `disconnected`) before the first `handleResponse` resolved the placeholder → `removeNode(peerID=0)` hits the "already removed" branch and decrements `placeholders` (node_set.go:93-103). The fatal at node_set.go:121 guards the accounting.

**Claimable invariant**: `placeholders ≥ 0` always, and `outgoing.len() == len(clientsMu.clients)` at every quiescent point (placeholder + resolved entries exactly track live client objects).

### 4. Stall↔connected declaration cycle

```go
// gossip.go:1485-1488
orphaned := g.outgoing.len()+g.mu.incoming.len() == 0
multiNode := len(g.bootstrapInfo.Addresses) > 0
stalled := (orphaned && multiNode) || g.mu.is.getInfo(KeySentinel) == nil
```

Callers: cull path (gossip.go:1408), stall timer (gossip.go:1403-1408), `doDisconnected` (gossip.go:1475), `setAddresses` (gossip.go:527), `SetStorage` via `signalStalledLocked` (gossip.go:499). `getInfo` filters expired infos (infostore.go:327-337), so sentinel **expiry** (TTL) also flips the declaration.

**Race window**: sentinel TTL expires in the same instant a fresh sentinel arrives via `combine`; order of `addInfo` vs `maybeSignalStatusChangeLocked` decides whether the bootstrap loop is signaled spuriously (harmless) — but a node that *never* re-signals after expiry would partition silently.

**Claimable invariant**: `stalled` is declared true iff (no connections ∧ multi-node) ∨ no live sentinel, and every transition into `stalled` eventually signals `stalledCh` (coalesced), waking the bootstrap loop; every transition out signals `Connected`-side bookkeeping and triggers the one-shot bootstrap cleanup (gossip.go:1505-1510).

### 5. Convergence via combined callback broadcast

Every accepted info runs `processCallbacks` (infostore.go:374-375). Two combined `.*` **Redundant** callbacks drive propagation:

- Server side: `server.start` registers a Redundant `.*` callback that closes+swaps `ready` (server.go:399-403), waking every `server.gossip` sender loop, which recomputes `delta(args.HighWaterStamps)` (server.go:179-186).
- Client side: after the first response, `client.gossip` registers a Redundant `.*` callback that pokes `sendGossipChan` (client.go:324-329, 365-369), then `batchAndConsume` coalesces for `infosBatchDelay` and `sendGossip` ships the delta, ratcheting `c.remoteHighWaterStamps` per info sent (client.go:190-195).

**Race window**: a send computes `delta` under the lock, releases, then sends; meanwhile new infos arrive — they are covered by the *next* broadcast, since Redundant callbacks fire even when the value is unchanged (infostore.go:453-466).

**Claimable invariant**: `remoteHighWaterStamps[n] ≤ highWaterStamps[n]` always; after sending a delta containing info `i` from origin `n`, `remoteHighWaterStamps[n] ≥ i.OrigStamp` (client.go:190-193); therefore each info is sent to a given peer at most... — no: with per-info ratchet and Redundant re-sends on TTL-extension updates, an info is re-sent only when its stamp advances. Safety claim: no info is sent to a peer whose advertised HWS for the origin already covers it (`delta` filter, infostore.go:565-580 + info.go:13-15).

### 6. Admission: loopback / duplicate / full / forward

Server side (gossipReceiver, one-time per connection at server.go:242-310): loopback by NodeID (log only — client closes), duplicate by **address** in `nodeMap` → error, `incoming.hasSpace()` → admit + deferred removal, else pick random peer from `nodeMap` and reply with `AlternateAddr` (server.go:284-310). Client side (handleResponse): loopback → error (client.go:290-292); if already have incoming from this peer and `our ID > peer ID` → error (client.go:293-297) — the ID comparison breaks the mutual-shutdown symmetry; forwarding target with existing conn → error (client.go:279-285); else set `forwardAddr` and error out so `doDisconnected` reconnects to it (gossip.go:1464-1471).

**Claimable invariant**: For any pair of nodes, at steady state there is at most one gossip connection between them (the larger-ID node yields its outgoing when an incoming exists), and `incoming.len() ≤ maxPeers(nodeCount)` ∧ `outgoing.len() ≤ maxPeers(nodeCount)` at all times (hasSpace gates at server.go:261 and gossip.go:1380, 1442).

### 7. Bootstrap stitching with relaunch state

`SetStorage` merges stored `BootstrapInfo.Addresses` (dedup by network+string, skipping own addr) into `bootstrapAddrs`/`addresses` and re-persists if grown (gossip.go:438-501). `updateNodeAddress` stitches each new node descriptor: dedups into `nodeDescs`, `recomputeMaxPeersLocked`, `maybeAddAddressLocked`, `maybeAddBootstrapAddressLocked` + persist (gossip.go:761-838). On first connect, `maybeCleanupBootstrapAddressesLocked` (one-shot `hasCleanedBS`, gossip.go:688-728) rebuilds the entire address set from live node descriptors and persists.

**Race window**: relaunch reads stale on-disk bootstrap info while `updateNodeAddress` callbacks concurrently stitch fresher addresses; `Stores.ReadBootstrapInfo` picks the max-`Timestamp` copy across stores (stores.go:231-261) and `updateBootstrapInfoLocked` ignores writes older than the cached `biLatestTS` (stores.go:278-282).

**Claimable invariant**: After the one-shot cleanup, `bootstrapInfo.Addresses` ⊆ {addresses of non-empty, non-self node descriptors seen} ∪ ∅, and `bootstrapAddrs`/`addressExists`/`addresses` are mutually consistent (no duplicates; `len(addresses) == len(addressExists)`).

## Candidate Claims

### Claim GOSSIP-1 (per-key freshness monotonicity)

**Path:line**: `infostore.go:340-385` (`addInfo` replacement rule + HWS ratchet), `info.go:8-15` (`expired`/`isFresh`)

**Statement**: For each key, the sequence of stored infos has lexicographically non-decreasing `(WallTime, −Hops)`. Equivalently, `combine` of an arbitrary delta never moves a key backward, and after applying deltas D1 then D2 vs D2 then D1 the stored info for each key is the same (order-independent max).

**Sizing estimate**: 1 node × K=4 keys × wall stamps ∈ 0..3 × hops ∈ 0..3 × 2 delta messages of ≤2 infos. Infos per key: ≤4×4=16 states; 4 keys → 16⁴ = 65,536 × message buffers (bounded outbox, ~2³) → ~10⁶ states — **exhaust tier** (with `DANGER_STATE_MEMORY_MB=8192`).

**Abstraction notes**: Model delta application as an atomic step under the global mutex (faithful: server.go serializes). Ignore TTL expiry in this claim (separate claim). Model `PeerID` update as don't-care.

---

### Claim GOSSIP-2 (origin-stamp ratchet survives relaunch)

**Path:line**: `infostore.go:356-363` (Fatalf guard), `infostore.go:540-543` (`ratchetMonotonic` on own infos), `infostore.go:151-174` (`monotonicUnixNano`/`ratchetMonotonic`)

**Statement**: Let S be the max `OrigStamp` of any info with `NodeID == n` that node `n` ever combines (including after a crash that resets its wall clock). Then every info subsequently created at `n` has `OrigStamp > S`. (Model-level: the Fatalf path is unreachable.)

**Sizing estimate**: 1 origin node + 1 peer echoing its infos back, stamps ∈ 0..6, crash/relaunch modeled as a transition resetting the wall clock to 0 while keeping the infostore. State ≈ (stamps 7 × infos 2 × phase {pre,post-crash})² ≈ 10³ — **exhaust tier**.

**Abstraction notes**: Crash = wall-clock reset with persistent infostore (matches process restart with on-disk store; gossip bootstrap info is persisted but the infostore itself is in-memory — the *peer's* copies are what echo back). `monoTime` is process-global in Go (survives across infoStores but not restarts); model it per-node with a reset transition.

---

### Claim GOSSIP-3 (outgoing-set accounting)

**Path:line**: `node_set.go:81-125` (`addNode`/`removeNode`/`addPlaceholder`/`resolvePlaceholder`/fatal guard), `client.go:81-84` (placeholder on start), `client.go:267-271` (resolve on first response), `gossip.go:1557-1572` (`removeClientLocked`)

**Statement**: `placeholders ≥ 0` at all times, and at every quiescent point (no in-flight `disconnected` message), `outgoing.len() == number of live clients` and `outgoing.nodes` equals the set of resolved peer IDs. Removal of an unresolved client (disconnect before first response) decrements placeholders exactly once.

**Sizing estimate**: 1 node × 3 clients × per-client state {starting, connected(peerID), disconnected} × placeholder/resolved counts ≤3. ~4³ × 8 ≈ 10³ states — **exhaust tier**.

**Abstraction notes**: Collapse `clientsMu` and `g.mu` into a single scheduler (lock order is consistent: `g.mu` → `clientsMu`, never reverse). Model `disconnected` channel as a one-slot buffer per client.

---

### Claim GOSSIP-4 (stall declaration cycle is exact and live)

**Path:line**: `gossip.go:1478-1513` (`maybeSignalStatusChangeLocked`), `gossip.go:1283-1356` (bootstrap loop), `gossip.go:1515-1521` (`signalStalledLocked`), `infostore.go:327-337` (TTL-filtered `getInfo`)

**Statement**: (Safety) `stalled == ((outgoing+incoming == 0) ∧ multiNode) ∨ sentinelAbsent` holds after every invocation. (Liveness) If the sentinel is absent for a full `bootstrapInterval` and addresses remain, the bootstrap loop starts a client on some untried address; `stalledCh` sends never block (cap-1 coalescing is lossless because the loop re-checks state under lock each iteration, gossip.go:1294-1298).

**Sizing estimate**: connections ∈ 0..2, sentinel ∈ {absent, live, expired}, bootstrapping set ≤2, timer phase ∈ {idle, fired}. ~10²-10³ states — **exhaust tier**.

**Abstraction notes**: TTL expiry modeled as a nondeterministic `expire(sentinel)` transition when TTL > 0. `bootstrapInterval`/`stallInterval` timers become "may fire" transitions (real time abstracted). The single-node carve-out (`multiNode` false → not stalled when orphaned) must be modeled.

---

### Claim GOSSIP-5 (delta exchange converges; no stale resends)

**Path:line**: `server.go:179-212` (server delta loop woken by `ready`), `server.go:399-403` (Redundant broadcast callback), `client.go:182-232` (`sendGossip` ratchets `remoteHighWaterStamps`), `client.go:324-329, 365-369` (Redundant update callback → sendGossipChan), `infostore.go:565-580` (`delta` filter), `util.go:100-111` (`batchAndConsume`)

**Statement**: (Safety) An info `i` from origin `n` is sent to peer `p` only if `i.OrigStamp > p`'s last-acknowledged `highWaterStamps[n]` as tracked locally (`c.remoteHighWaterStamps`/`args.HighWaterStamps`); after the send, the tracked HWS ≥ `i.OrigStamp`. (Liveness, quiescent) If no new infos are created and connections stay up, every node's `highWaterStamps` converges to the global per-origin max, and every node holds every non-expired info (full mesh of stamps).

**Sizing estimate**: 3 nodes, 2 origins, stamps ∈ 0..3, 2 keys, one bidirectional connection pair + relay. Per-node infostore ≈ (4×2 keys)², HWS maps 4² — product ~10⁵ with message buffers bounded to 1 outstanding delta per direction — **exhaust tier** at 2 nodes, borderline at 3 (cap with `--max-states`; otherwise prove).

**Abstraction notes**: The `ready` channel swap and `batchAndConsume(infosBatchDelay)` are modeled as "eventually the sender recomputes delta" — the coalescing is lossless because senders recompute `delta` from scratch under the lock (server.go:184-186, client.go:183-184). Streams are modeled as reliable FIFO (gRPC ordering) with possible disconnects deferred to GOSSIP-4.

---

### Claim GOSSIP-6 (connection bounds + dedup under churn)

**Path:line**: `server.go:242-310` (admission: duplicate/space/forward), `client.go:288-297` (loopback + ID-ordered incoming dedup), `gossip.go:731-758` (`maxPeers`), `gossip.go:852-864` (`recomputeMaxPeersLocked`), `gossip.go:1377-1401` (cull least-useful), `gossip.go:1428-1456` (`tightenNetwork`), `infostore.go:633-660` (`leastUseful`)

**Statement**: At all times, `incoming.len() ≤ maxPeers(|nodeDescs|)` and `outgoing.len() ≤ maxPeers(|nodeDescs|)`. Between any node pair there is at most one connection at quiescence (larger-ID node shuts its outgoing when an incoming from the same peer exists). Refused connections carry a valid `AlternateAddr` of an already-connected peer.

**Sizing estimate**: N=4 nodes, maxHops abstracted so maxPeers ∈ {2,3}, connect/disconnect/forward transitions. Connection matrix 2^(4·3) × nodeDesc counts 4 × per-node phase — ~10⁴-10⁵ states — **exhaust tier**.

**Abstraction notes**: `rand.Intn` forward choice → nondeterministic choice over `nodeMap`. Cull's blocking `defer g.doDisconnected(<-g.disconnected)` (gossip.go:1392-1398) is modeled as: cull transitions only when the target client's disconnect is enabled (else the manage loop is stuck — itself a claimable liveness hazard worth an audit note).

---

### Claim GOSSIP-7 (bootstrap stitching + one-shot cleanup consistency)

**Path:line**: `gossip.go:438-501` (`SetStorage` relaunch merge), `gossip.go:669-686` (`maybeAddBootstrapAddressLocked`), `gossip.go:688-728` (`maybeCleanupBootstrapAddressesLocked`, `hasCleanedBS`), `gossip.go:761-838` (`updateNodeAddress`), `gossip.go:651-666` (`maybeAddAddressLocked`), `pkg/kv/kvserver/stores.go:231-300` (Read/WriteBootstrapInfo, `biLatestTS` guard)

**Statement**: (Dedup) `addressExists[a]` iff `a ∈ addresses`; `bootstrapAddrs[a]` defined iff `a ∈ bootstrapInfo.Addresses`. (Cleanup) The cleanup runs at most once (`hasCleanedBS`) and afterwards every bootstrap address is the address of some non-self node descriptor in the infostore. (Persistence) `WriteBootstrapInfo` with an older HLC timestamp than a previous write is a no-op (`biLatestTS`, stores.go:278-282), so a relaunch merge cannot clobber newer addresses with stale ones.

**Sizing estimate**: 1 node, address domain ≤4, descriptor events ≤4, storage clock stamps ∈ 0..3, relaunch = 1 reset transition. ~4⁴ × 4 × 2 ≈ 10³ states — **exhaust tier**.

**Abstraction notes**: Empty descriptor (NodeID==0 / empty address) = node-removed tombstone (gossip.go:780-792) — model removal events too, since cleanup must not resurrect removed addresses. HLC timestamps on BootstrapInfo abstracted to a small monotone counter (reuses HLC model assumptions).

---

### Claim GOSSIP-8 (hop accounting feeds tightening)

**Path:line**: `infostore.go:544-546` (`Hops++` in `combine`), `infostore.go:604-630` (`mostDistant`, node-desc keys only, `hasOutgoingConn` exclusion), `gossip.go:1428-1456` (`tightenNetwork` connects when `distantHops > maxHops`), `gossip.go:1198-1204` (`MaxHops`)

**Statement**: Every non-local info has `Hops ≥ 1`; `Hops` equals (number of `combine` applications along its path) and is therefore an upper-bound proxy for path length. `mostDistant` returns a node with max hops among node-desc infos *without* an outgoing conn; if it returns hops > `maxHops` and `outgoing.hasSpace()`, `tightenNetwork` starts a client to that node (progress toward ≤ maxHops).

**Sizing estimate**: line/ring topologies of N=5 nodes, one node-desc info per node, hops ≤7. Hops vector 7⁵ ≈ 1.7×10⁴ × connection set 2¹⁰ — ~10⁷, trim hops to ≤5 → **exhaust tier** (bounded) / **prove tier** for the unbounded liveness direction.

**Abstraction notes**: Node-desc re-gossip cadence (`NodeDescriptorInterval`) abstracted as nondeterministic refresh that resets Hops to 0 at the origin. The `gossipTightenInterval` rate limiter (gossip.go:1433-1440) is a fairness device; model as "tighten may fire at most once per round."

## Abstraction Notes

### What is modeled away (and why)

1. **Real time and timers**: `stallInterval`, `bootstrapInterval`, `cullInterval`, `gossipTightenInterval`, `infosBatchDelay`, jitter (gossip.go:1420-1426) all become nondeterministic "may fire" transitions. TTL expiry becomes a nondeterministic `expire` transition on infos with finite TTLStamp.
2. **gRPC/DRPC streams**: modeled as reliable FIFO channels between client and server loops with an explicit disconnect transition. The `syncChan` send-serialization (server.go:122-138) is a Go-level mutual exclusion detail with no model-able state.
3. **Metrics**: all counters/gauges dropped, except where a metric update is the only witness of an invariant (placeholders fatal, node_set.go:121).
4. **Node descriptor contents**: reduced to (NodeID, Address); locality-aware address selection (`AddressForLocality`, gossip.go:912-918) dropped.
5. **The `ready` channel mechanics**: close-and-swap broadcast (server.go:392-394) modeled as "all pending senders are woken" — faithful because senders recompute deltas under the lock.
6. **Callback worker FIFO ordering** (infostore.go:499-503): preserved for claims touching `updateNodeAddress` ordering (GOSSIP-7), modeled as a per-registration FIFO queue; the worker goroutine collapses into a scheduler step.
7. **Storage engines**: `Stores` bootstrap persistence reduced to a single timestamped value with the `biLatestTS` no-op rule (stores.go:278-282); per-store fan-out is a reliability detail, not a concurrency one.
8. **Cluster ID check** (server.go:117-119): a mismatched cluster refuses the connection at the top of the handler — model as a fixed predicate or drop (orthogonal to convergence).
9. **Sentinel/cluster-id producers**: the first-range leaseholder gossiping `KeySentinel` is modeled as an oracle that (re)creates the sentinel info at some node, with TTL.

### Modeling approach for exhaust vs prove

- **Exhaust tier** (GOSSIP-1,2,3,4,6,7,8-bounded): small stamp domains (0..3..6), N ≤ 5 nodes, bounded hops, bounded outstanding messages (≤1 per channel), nondeterministic timers. Largest estimate ~10⁷ states (GOSSIP-8), comfortable under `DANGER_STATE_MEMORY_MB=8192`.
- **Prove tier** (GOSSIP-5 liveness, GOSSIP-8 convergence, unbounded stamps): induction over high-water stamp vectors and per-key freshness ordering; lemma ladder: per-key monotone (GOSSIP-1) ⇒ HWS monotone ⇒ remoteHWS ≤ localHWS ⇒ convergence at quiescence.

### First port model recommendation

Start with **GOSSIP-1 + GOSSIP-5 safety half** as one model (infostore + delta exchange): it is the convergence core, exhaust-feasible at 2-3 nodes, and exercises the two combined Redundant callbacks (broadcast + sendGossip) that the whole subsystem hinges on. Then GOSSIP-3/GOSSIP-6 (connection accounting + bounds) as a second model, GOSSIP-4 (stall cycle) as a third, and GOSSIP-2/GOSSIP-7 (relaunch stamping + bootstrap stitching) as a fourth with an explicit crash transition.

Set up (model 1):

- **Params**: `N` nodes ∈ {2,3}, `maxStamp` = 3, `keys` = {sentinel, node:1, node:2}, `TTL` ∈ {∞, 2}
- **State**: per node `infos: key → (wall, hops, origStamp, origin, peer, ttl)`, `hws: origin → 0..maxStamp`, per connection `remoteHWS`, `outbox` (≤1 pending delta)
- **Procs**: `CreateInfo(n, key)`, `Combine(n, delta)`, `Expire(n, key)`, `SendDelta(n→m)` (on callback wake), `RecvDelta`
- **Transitions**: create = `addInfo(newInfo)`; combine = per-info `Hops++`, freshness check, ratchet HWS, `ratchetMonotonic` if own; send = compute delta vs remoteHWS, ratchet remoteHWS; expire removes info when TTL elapsed
- **Invariants**: per-key `(wall, −hops)` monotone; `hws[o] ≥ origStamp` of every stored info from `o`; sent infos always `isFresh` w.r.t. receiver's last advertised HWS

RECON-COMPLETE
