# Design — Redis pubsub + client tracking invalidation (`danger/redis_pubsubtrack.dg`)

**status:** design-complete · **target:** `danger/redis_pubsubtrack.dg` · **recon:** `docs/recon/pubsubtrack.md` (RECON-COMPLETE)
**sources:** `redis/src/{pubsub,tracking,notify}.c` + glue in `{server,db,networking}.c` @ pinned `2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0`

## 0. Scope and named abstractions (read before the model)

Modeled: channel/pattern subscribe & unsubscribe with the client↔server mirror,
publish dispatch with per-client FIFO replies, disconnect teardown, tracking
enable/disable (incl. BCAST prefixes), remember-on-read, invalidate-on-write
with the defer-to-pending path for self-writes, NOLOOP (exact-key and BCAST
last-writer semantics), RESP2/RESP3 delivery routing incl. redirect and
broken-redirect, and the beforeSleep BCAST flush cycle.

Named abstractions (each a deviation from source, with the reason):

1. **Collapsed event loop.** Redis runs commands atomically on one thread
   (recon §3). One Danger step = one client command, one beforeSleep flush, or
   one disconnect; the scheduler interleaves only at those boundaries. IO-thread
   pausing in `sendTrackingMessage` (`tracking.c:331-335,366-372`) vanishes.
2. **Abstract messages.** Replies are typed values `(kind, chan/key, seq)`
   appended to per-client FIFOs; RESP framing, `CLIENT_PUSHING`, and
   `addReply*` mechanics (`pubsub.c:271-320`) are elided. Only the
   resp2/resp3 *route* distinction survives (`tracking.c:337-353`).
3. **Static pattern match.** `stringmatchlen` (`pubsub.c:765-770`) becomes a
   fixed boolean relation `pat_matches(pat, chan)` set at init; one pattern,
   matches chan0 only.
4. **Single user / no ACL.** Provenance stamping, ACL LOAD reconcile, per-user
   BCAST proto cache, ACL key filter, flush-before-reauth all drop out (recon
   §8.1). `trackingBuildBroadcastReply` reduces to the NOLOOP filter
   (`tracking.c:619-620`).
5. **No cluster, no replication, no expire/eviction writers.** Shard channels
   become a second plain channel namespace sharing the same code path
   (`pubSubShardType`, `pubsub.c:244-253`); slot migration and
   `clusterPropagatePublish` out (recon §8.2, §8.8). `trackingLimitUsedSlots`
   over-invalidation is omitted in v1 — claims are per write event, so extra
   invalidations cannot falsify them (recon §8.7).
6. **Keyspace notifications as extra publishes.** `notify.c` channel synthesis
   is folded: a write step may also publish a `keyevent` message on a
   synthesized channel via the same `pubsubPublishMessage` dispatch
   (`notify.c:167-198`). No new state, keeps the "notify rides pubsub"
   coupling visible to claims C2–C4.
7. **Bounded FIFOs and caps.** Reply FIFO cap `REPLY_CAP`, pending-self cap
   2, BCAST armed-keys cap `KEYS`, publish count cap `MSG_CAP` per publisher.
   Over-full append = deadlock-guard skip (sizing artifact, flagged in the
   model header per cookbook §4).
8. **Disconnect is a step.** `freeClient`'s pubsub+tracking teardown
   (`networking.c:2144-2159,2179`) becomes one nondeterministic step per
   non-writer client; stale tracking IDs are left behind exactly as
   `disableTracking` does (`tracking.c:41-46`).

## 1. Params

    param NCLIENTS: usize = 3;   // 0 = W (publisher/writer), 1..2 = S1,S2 (subscriber/tracker)
    param NCHAN:    usize = 2;   // global channels (+1 synthesized keyevent channel, see §0.6)
    param NKEY:     usize = 2;   // tracked keys k0,k1
    param NPAT:     usize = 1;   // patterns; pat0 matches chan0 only (§0.3)
    param NPFX:     usize = 2;   // BCAST prefixes: pfx0 = "" (all keys), pfx1 = "k0-prefix" (matches k0)
    param MSG_CAP:  u64 = 2;     // publishes per publisher context
    param REPLY_CAP: u64 = 4;    // per-client FIFO bound

Model blocks:

    model        { NCLIENTS=3; NCHAN=2; NKEY=2; NPAT=1; NPFX=2; MSG_CAP=2; REPLY_CAP=4;
        constraint NCLIENTS == 3; constraint NCHAN <= 3; constraint NKEY <= 3; constraint MSG_CAP <= 4; }
    model pubonly { /* NKEY=0-tracked variant: tracking half disabled, pubsub claims C1-C4 only */ }
    model trkonly { /* tracking half only: C5-C9; publish actions disabled */ }
    model audit   { NCLIENTS=3; NCHAN=2; NKEY=2; NPAT=1; NPFX=2; MSG_CAP=1; REPLY_CAP=3; ... }

`NCLIENTS` pinned to 3 in every block: roles are positional (W fixed at 0),
per the brief's sizing. The pubonly/trkonly splits are the pressure valve of
recon §9 (claims partition cleanly across the two halves).

## 2. State

### 2.1 Server-global shared state

| model var | source | citation |
|---|---|---|
| `chan_subs: [bits(NCLIENTS); NCHAN]` — channel → subscriber set; empty set = no entry | `server.pubsub_channels` kvstore | `server.c:3209-3211`; GC `pubsub.c:538-543` |
| `pat_subs: [bits(NCLIENTS); NPAT]` | `server.pubsub_patterns` | `server.c:3212`; GC `pubsub.c:639-644` |
| `track_table: [bits(NCLIENTS); NKEY]` — key → remembering client-ids | `TrackingTable` rax | `tracking.c:22`; insert `tracking.c:279-290`; consume `tracking.c:469-471` |
| `bcast_armed: [[bits(NKEY); NPFX]]` + `bcast_writer: [[u8; NKEY]; NPFX]` (last writer id per armed key) | `PrefixTable` → `bcastState.keys` (value = last writer) | `tracking.c:28-37`; accumulate `tracking.c:388-394`; reset `tracking.c:727-728` |
| `bcast_members: [bits(NCLIENTS); NPFX]` | `bcastState.clients` | `tracking.c:178-204`; removal `tracking.c:54-66` |
| `pending_self: seq<(key|FLUSH)>` cap 2 | `server.tracking_pending_keys` | `server.c:3132`; append `tracking.c:460,528`; drain `tracking.c:474-498` |
| `pub_count: u64` (≤ MSG_CAP) | model bound on publish actions | — |

### 2.2 Per-client (i in 0..NCLIENTS-1)

| model var | source | citation |
|---|---|---|
| `sub_ch: bits(NCHAN)`, `sub_pat: bits(NPAT)` | `c->pubsub_channels`, `c->pubsub_patterns` | `pubsub.c:472`, `pubsub.c:522` |
| `alive: bool` | freed client ⇒ `lookupClientByID` NULL | `networking.c:2596-2602`; skip `tracking.c:440-441` |
| `track: enum{OFF, ON, NOLOOP, BCAST, BCAST_NOLOOP}` | `CLIENT_TRACKING*` flags | `server.h:458-467`; set `tracking.c:207-241` |
| `my_pfx: bits(NPFX)` (BCAST modes) | `c->client_tracking_prefixes` | `server.h:1737-1739`; `tracking.c:196-200` |
| `redirect: u8` in {0=none, 1=S1, 2=S2} | `c->client_tracking_redirection` | `server.h:1736`; `tracking.c:307-330` |
| `resp3: bool` (fixed per client at init) | `c->resp` | route gate `tracking.c:337-345` |
| `broken_redir: bool` | `CLIENT_TRACKING_BROKEN_REDIR` | `server.h:460`; set `tracking.c:309` |
| `reply: seq<Msg>` cap REPLY_CAP | `c->reply` FIFO | appends `pubsub.c:271-285`, `tracking.c:462`, `tracking.c:487-497` |

`Msg` values: `MSG(chan,pub_seq)`, `PMSG(pat,chan,pub_seq)`, `INV(key,write_seq)`,
`INV_NULL`, `REDIR_BROKEN`. Sequence numbers are ghost counters stamped at
production (publish index, write index) so order claims are state predicates,
not trace queries.

### 2.3 Ghost/aux (model-only)

| var | purpose |
|---|---|
| `write_seq: u64` | monotone counter per write step, stamped into `INV` |
| `pub_seq: u64` | monotone counter per publish step, stamped into `MSG/PMSG` |
| `last_inv_seq_seen: [u64; NCLIENTS]` | last INV seq appended per client (for FIFO claims) |
| `inv_appends_this_step: multiset` | per-step bookkeeping proving C5 (cleared at step end) |

## 3. Procs

Three client procs with fixed roles — the scheduler interleaves their atomic
steps (recon §3); plus two environment procs:

    proc W      // client 0: publisher + writer (never subscribes/tracks)
    proc S[2]   // clients 1,2: subscriber + tracker; resp3 fixed S1=true, S2=false at init
    proc beforeSleep   // BCAST flush step (§4.9)
    proc reaper        // disconnect step for one S client (§4.10), bounded once per client

All shared state lives at top level (§2.1); per-client state in arrays (§2.2).

## 4. Transitions (each cites the redis path:line)

### 4.1 `subscribe(i, ch)` — S clients
`pubsub.c:463-511` (command wrapper `pubsub.c:791-808`)
- if `ch ∈ sub_ch[i]` ⇒ reply-count bump only (`pubsub.c:472-475` no-op path)
- else `sub_ch[i] += ch` (`pubsub.c:472`); `chan_subs[ch] += i` (`pubsub.c:480-495`, find-or-create)

### 4.2 `unsubscribe(i, ch)` — S clients
`pubsub.c:513-555`
- if `ch ∉ sub_ch[i]` ⇒ no-op (`pubsub.c:524-528`)
- else `sub_ch[i] -= ch` (`pubsub.c:522-528`); `chan_subs[ch] -= i` (`pubsub.c:535-537`); if `chan_subs[ch] == ∅` the entry ceases to exist (implicit in the bits encoding, `pubsub.c:538-543`)

### 4.3 `psubscribe(i, pat)` / 4.4 `punsubscribe(i, pat)`
`pubsub.c:594-621` / `pubsub.c:623-653` — same mirror discipline on `pat_subs`.

### 4.5 `publish(ch, m)` — W only, `pub_count < MSG_CAP`
`pubsub.c:718-779` (command `pubsub.c:869-880`; notify variant §0.6 `notify.c:168-198`)
- `pub_seq++`; for each `j ∈ chan_subs[ch]`: append `MSG(ch,pub_seq)` to `reply[j]` (`pubsub.c:728-744`)
- for each pattern `p` with `pat_matches(p,ch)`: for each `j ∈ pat_subs[p]`: append `PMSG(p,ch,pub_seq)` (`pubsub.c:763-774`)
- ghost: `receivers` == number of appends (`pubsub.c:741,771`, reply `pubsub.c:879`)

### 4.6 `track_on(i, mode, redirect)` / `track_off(i)`
`enableTracking` `tracking.c:207-241` (parse gate `networking.c:4875-4996`) /
`disableTracking` `tracking.c:47-84` (callers `networking.c:2079,2179,2217,4996`)
- on: `track[i] := mode`, `redirect[i] := r`; BCAST modes also set `my_pfx[i]`, `bcast_members[p] += i` per chosen prefix, creating the prefix state if absent (`tracking.c:178-204,222-230`)
- off: BCAST ⇒ `bcast_members[p] -= i` per `my_pfx[i]`, drop prefix when empty (`tracking.c:54-66`); `track[i] := OFF`. **`track_table` entries are NOT removed** (stale-ID laziness, `tracking.c:41-46`)

### 4.7 `read(i, k)` — S clients, track[i] ∈ {ON, NOLOOP}
`trackingRememberKeys` `tracking.c:244-297` (call gate `server.c:4493-4501`)
- BCAST clients skip (gate at `server.c:4498-4500`); `track_table[k] += i` (`tracking.c:279-290`)

### 4.8 `write(k)` — W (and S clients for self-write coverage of I5/I6)
`keyModified` `db.c:1253-1258` → `trackingInvalidateKey(c,k,1)` `tracking.c:415-472`
- `write_seq++`
- BCAST arm: for each prefix `p` matching `k`: `bcast_armed[p][k] := 1; bcast_writer[p][k] := writer_id` (`tracking.c:381-403`, last-writer overwrite at `tracking.c:394`)
- exact-key arm: for each `j ∈ track_table[k]` (`tracking.c:428-437`):
  - skip if `!alive[j]` or `track[j]==OFF` or BCAST-mode (`tracking.c:440-443`)
  - skip if `track[j]==NOLOOP` and `j == writer` (`tracking.c:449-452`)
  - if `j == writer` (self-write, EXECUTING_COMMAND): push `INV(k,write_seq)` to `pending_self` (`tracking.c:456-460`; flag set at `server.c:4303-4307`)
  - else route-send `INV(k,write_seq)` to `j` per §4.11 (`tracking.c:462`)
- consume: `track_table[k] := ∅` (`tracking.c:469-471`)
- **step epilogue** (afterCommand): flush `pending_self` FIFO to the writer per §4.11, in order (`tracking.c:474-498`, `server.c:4614-4619`) — model folds this into the write step's tail, after the command reply marker is appended (§2.3 `reply` ordering), preserving C8's "reply before invalidation"

### 4.9 `bcast_flush()` — beforeSleep proc
`trackingBroadcastInvalidationMessages(NULL)` `tracking.c:770-788` (driver `server.c:2093`) → `trackingBcastInvalidationsForPrefix` `tracking.c:667-729`
- for each prefix `p` with any armed key, for each `j ∈ bcast_members[p]`:
  - NOLOOP: deliverable keys = armed keys with `bcast_writer[p][k] != j` (`tracking.c:683-688` → `tracking.c:619-620`); empty ⇒ nothing sent (`tracking.c:635-638`)
  - else: deliverable = all armed keys (`tracking.c:690-706`, ACL cache collapsed §0.4)
  - append one `INV_BATCH(p, keys)` per deliverable client via §4.11 routing (`tracking.c:686-687,704-706`)
- reset: `bcast_armed[p] := ∅` (`tracking.c:727-728`)

### 4.10 `disconnect(i)` — reaper, once per S client
`clearClientPubSubState` `networking.c:2144-2159` + `disableTracking` `networking.c:2179`
- `sub_ch[i] := ∅`, remove `i` from all `chan_subs/pat_subs` (`pubsub.c:656-677` via `notify=0`)
- BCAST membership removed (`tracking.c:50-72`); `track[i] := OFF`; `alive[i] := false`
- `track_table` IDs left stale (skipped at §4.8 by the `!alive` guard)

### 4.11 route-send `INV` to target j (inline helper, not a step)
`sendTrackingMessage` `tracking.c:300-378`
- if `redirect[j] != 0`: `t := redirect[j]`; if `!alive[t]` ⇒ `broken_redir[j] := true`, append `REDIR_BROKEN` to `reply[j]` if `resp3[j]`, drop INV (`tracking.c:307-320`)
- else `t := j`; deliver iff `resp3[t]` (push, `tracking.c:337-339`) or (`redirect[j]!=0` and `t` is_pubsub — RESP2 pubsub route, `tracking.c:340-345`); else silent drop (`tracking.c:347-353`)

## 5. Invariant ladder (lowest lemma first; declaration order = consumption order)

All are safety invariants over reachable states; C5/C6 quantify over the
current step's ghost bookkeeping.

1. **L1 SubMirror** — `ch ∈ sub_ch[i] ⟺ i ∈ chan_subs[ch]` (likewise patterns). Structural mirror, `pubsub.c:472-507` vs `pubsub.c:522-547`. Cheapest; catches any asymmetric update immediately.
2. **L2 PendingAfterReply** — in `reply[i]`, every `INV(k,seq)` produced by a *self*-write appears after the command-reply marker of that write step, and self-INVs appear in increasing `seq`. `tracking.c:456-460`, `tracking.c:474-498`, `server.c:4614-4619`.
3. **L3 TrackAtMostOncePerWrite** — per write step, per client: ≤1 INV append for key k across the direct, deferred, and (next-flush) BCAST routes combined. `tracking.c:428-467` (single pass, mutually exclusive arms), `tracking.c:469-471` (consume).
4. **L4 NoLoopSelf** — no `INV(k,*)` in `reply[j]` whose write was by `j` while `track[j]` was NOLOOP at write time (exact-key); no `INV_BATCH` containing a key with `bcast_writer == j` for BCAST_NOLOOP `j`. Encodes last-writer-wins exactly: an earlier self-write *overwritten* by another writer in the same cycle **may** be delivered (recon I11) — the claim is on the recorded writer, not any-writer. `tracking.c:449-452`, `tracking.c:394`, `tracking.c:619-620`.
5. **L5 RespRoute** — an INV is dropped only if, at send time, the (redirect-resolved) target had no route (RESP2, non-redirect or non-pubsub target); a dead redirect yields `broken_redir` + `REDIR_BROKEN` instead of silence. `tracking.c:307-353`.
6. **L6 PublishFIFO** — per subscriber: `MSG`/`PMSG` seqs from the same publisher are strictly increasing in FIFO order; per client per write: `INV` seqs increasing. `pubsub.c:271-285` + step atomicity.
7. **L7 PublishAtMostOnce + receivers honesty** — per publish step: ≤1 `MSG` per client (plus ≤1 `PMSG` per matching held pattern); ghost `receivers` == actual appends. `pubsub.c:728-774`.
8. **L8 SubPublishAtomicity** — a client whose last sub-state change for `ch` precedes the publish step is delivered per that state exactly: unsubscribed ⇒ 0 appends; subscribed ⇒ 1. No torn intermediate. `pubsub.c:728`, recon I1–I2.
9. **L9 TrackNoMissWhileCached** (top, conditional) — at write-step end: for every `j ∈ track_table[k]` at step start with `alive[j]`, non-BCAST tracking on, not NOLOOP-self, and an existing route: exactly one INV(k) was appended to `j` (direct or via pending_self) **and** `track_table[k]` is now empty. `tracking.c:425-471`, route precondition per L5.
10. **L10 BcastPrefixIsolation** — `INV_BATCH(p,keys)` reaches only `j ∈ bcast_members[p]`; keys ⊆ armed keys of `p`; disjoint-prefix clients never cross-receive. `tracking.c:384-387`, `tracking.c:673-680`.

Liveness (optional, audit-tier): **BcastEventuallyFlushed** — armed BCAST keys
are empty after the next beforeSleep step (`tracking.c:727-728`).

Proof plan: L1 by joint update discipline; L2 by fold of the afterCommand
epilogue into the write step; L3/L4/L5 by arm-disjointness in §4.8+§4.11;
L6 by append-only FIFO + single producer per seq; L7/L8 by single-pass
iteration over a set; L9 from L3+L5 plus the consume line; L10 from
per-prefix iteration. L1–L3 should prove inductively alone; L4–L5 need
step-ghost facts; L9 consumes L3,L5.

## 6. Variants (mutants with expected verdicts — audit calibration)

| variant | mutation | expected verdict |
|---|---|---|
| V1 | drop the NOLOOP skip (`tracking.c:449-452`) | **L4 fails**: writer receives own INV |
| V2 | send self-INV directly instead of deferring (skip `tracking.c:456-460`) | **L2 fails**: INV interleaves before command-reply marker |
| V3 | unsubscribe removes client side only (skip `pubsub.c:535-537`) | **L1 fails** (mirror asymmetry), then **L8 fails**: publish delivers to unsubscribed client |
| V4 | don't consume `track_table[k]` (`tracking.c:469-471`) | **L3/L9-shape fails**: second write re-invalidates a client that never re-read (stale-cache ghost) |
| V5 | BCAST NOLOOP filters *any* writer-in-cycle == j instead of last-writer | **divergence probe**, expected counterexample vs source semantics: replay recon I11 (A writes, B overwrites, A gets nothing in the mutant but something in the source) — documents that the model's L4 is the C semantics, not the stronger one |
| V6 | route RESP2 non-redirect INV to the client anyway | **L5 fails** (designed drop at `tracking.c:347-353` violated) — guards against "never dropped" overclaiming |
| V7 | flush `pending_self` at the *next* command's afterCommand instead of the writer's own | **L2 fails** or starves; matches the `beforeSleep` emptiness assert (`server.c:2085-2089`) |

## 7. Sizing estimate + engine commands

### 7.1 Estimate (from recon §9)

Raw domain product ≈ 1e17 dominated by FIFO contents; under MSG_CAP=2,
NKEY=2, REPLY_CAP=4 the total append budget per run is ~10 messages across 3
FIFOs, collapsing distinct FIFO states to ~1e3–1e4. Effective reachable:

- pubsub half: `chan_subs`(16) × `pat_subs`(4) × FIFOs × interleavings ≈ **1e4**
- tracking half: `track_table`(16) × modes(25) × redirect(9) × bcast(144) × pending(13) × FIFOs ≈ **5e4**
- full product: ≈ **6e4 states** (brief's target), exhaust-feasible.

**Recommendation: exhaust tier** for the default block
(`-- --max-states 300000`, `DANGER_STATE_MEMORY_MB=2048`,
`DANGER_CHECK_THREADS=4`). Growth past 4 clients / 3 keys / MSG_CAP=4 crosses
~2^21 → **prove tier** per cookbook §2 (`DANGER_PROVE_WORK=1000000000`),
ladder declared in §5 order.

### 7.2 Commands

    bash port/run-model.sh pubsubtrack -- --max-states 300000
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 ./target/release/danger prove danger/redis_pubsubtrack.dg
    # per-claim iteration:
    nice -n 10 ./target/release/danger prove --only L4 danger/redis_pubsubtrack.dg

`--max-states` post-`--`; seed proofs go in `redis_pubsubtrack.proof`
(cookbook §3 — a `.dg` seed is silently ignored).

## 8. References

- Recon of record: `docs/recon/pubsubtrack.md` (structures, I1–I14 interleavings, modeled-away list)
- Cookbook: `docs/PORT-COOKBOOK.md` §1–§4 (skeleton, sizing rule, fidelity cites)
- Brief: `port/briefs/pubsubtrack.txt`
- Worked ladder example: `docs/design/raft.md` §5–§7
- Engine idioms: `~/danger/examples/paxos.dg` (per-proc machines), postgres models for lemma ladders

DESIGN-COMPLETE
