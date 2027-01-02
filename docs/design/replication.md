# Design: Redis replication → `danger/redis_replication.dg`

Target: pin 2c5cf6da318c4f6ba4d9ad4528ce8f401c336ec0 (`redis/`, clean).
Recon: `docs/recon/replication.md` (read first; claim ids C1–C9, gaps G1–G4 and
the modeled-away list are referenced below). Idioms: postgres worked models in
`~/danger/examples/`, `docs/PORT-COOKBOOK.md` (sizing-first, lemma ladder,
fidelity rules). Model target: `danger/redis_replication.dg` +
`danger/redis_replication.proof` (seed facts — cookbook §3: a `.dg` seed is
silently ignored).

## 1. What the model is about

One primary authors a byte stream into a shared block buffer; a PSYNC backlog
is one consumer of that buffer; replicas are other consumers holding refcount
pins. Offsets are positions in the stream, namespaced by replid *epochs*
(promotion / full-resync / `+CONTINUE` new-id rotate the epoch). The safety
story is entirely in (a) the joint update of `master_repl_offset` and
`histlen` (`replication.c:617-618`), (b) refcount-gated trim
(`replication.c:445-447`), (c) the PSYNC accept gates
(`replication.c:1044-1081`), (d) monotone ACK latches
(`replication.c:1567-1573`), and (e) epoch-transition bookkeeping
(`replication.c:2144-2178`, `2776-2793`, `3077-3110`). The replica handshake
is a per-replica state machine whose only coupling to the lattice is the
offset it applies and acks. TCP is assumed FIFO; the bio fsync thread is a
nondeterministic monotone latch; all of recon §5 applies.

## 2. Params

    param REPLICAS: usize = 1..2;   // attached replicas (smoke 1; recon §6)
    param MAXOFF:   u64   = 4..8;   // replication offsets (stream positions)
    param MAXHIST:  u64   = 2..4;   // backlog histlen bound (backlog window)
    param EPOCHS:   u64   = 2..3;   // replid epochs (promotion/full-resync rotations)
    param MSGS:     u64   = 2..3;   // stream append events per epoch (bounded writes)
    param SUBREPL:  u64   = 1;      // chained sub-replica for pin/trim race (C3)

Offsets, histlen and epoch counters saturate at their param bound instead of
overflowing (abstraction; said so in the model header, fidelity rule §4).

## 3. Shared state

    // ---- primary-side lattice (server.h:2582-2590) ----
    shared mro:            u64        // master_repl_offset (server.h:2584)
    shared epoch:          u64        // replid as epoch index (server.h:2582)
    shared epoch2:         u64        // replid2 as epoch index; NONE if cleared
                                      // (server.h:2583, replication.c:2152-2160)
    shared second_off:     i64        // second_replid_offset; -1 if cleared
                                      // (server.h:2585, replication.c:2155-2157)
    shared backlog_on:     bool       // repl_backlog != NULL (server.h:2593)
    shared backlog_off:    u64        // repl_backlog->offset (server.h:1524-1525)
    shared histlen:        u64        // repl_backlog->histlen (server.h:1523)
    shared buffer:         seq<(off: u64, len: u64, pin: u64)>
                                      // repl_buffer_blocks abstracted to segments
                                      // (server.h:1262-1271); pin = refcount
    shared fsync_pending:  u64        // fsynced_reploff_pending (server.h:2586)
    shared fsynced:        u64        // fsynced_reploff (server.h:2590)
    shared paused:         bool       // failover write pause
                                      // (replication.c:5554-5557)

    // ---- per-replica (client fields, master side + replica side) ----
    shared rstate:  [u64; REPLICAS]   // master-side replstate:
                                      // WAIT_BGSAVE(0) SEND_BULK(1) ONLINE(2) OFF(3)
                                      // (server.h:628-637 collapsed)
    shared ack:     [u64; REPLICAS]   // repl_ack_off (server.h:1678)
    shared aof_ack: [u64; REPLICAS]   // repl_aof_off (server.h:1679)
    shared pin_seg: [i64; REPLICAS]   // ref_repl_buf_node segment idx, -1 none
                                      // (replication.c:630-635)
    shared applied: [u64; REPLICAS]   // replica-side master->reploff
                                      // (server.h:1675, networking.c:3682-3683)
    shared rdoff:   [u64; REPLICAS]   // read_reploff; invariant rdoff >= applied
                                      // (server.h:1671, networking.c:3949-3951)
    shared hstate:  [u64; REPLICAS]   // replica-side repl_state collapsed:
                                      // NONE(0) CONNECT(1) HANDSHAKE(2)
                                      // TRANSFER(3) CONNECTED(4)
                                      // (server.h:572-592 collapsed per recon §5.8)
    shared h_epoch: [u64; REPLICAS]   // epoch the replica's history belongs to
    shared cached:  [bool; REPLICAS]  // cached_master exists
                                      // (replication.c:4719-4776)

    // ---- WAIT clients ----
    shared waiters: seq<(woff: u64, need: u64, aof: bool)>
                                      // clients_waiting_acks
                                      // (server.h:2661, replication.c:5051-5130)

    aux ghost_ackserved: [u64; REPLICAS]  // max offset ever fed to replica r
                                          // (witness for C4: served ⊆ stream)

## 4. Procs and transitions (each cites the C path)

    proc writer                      // primary command path
      1. PROPAGATE: if backlog_on, append segment at mro+1..mro+len,
         mro += len; histlen += len  — joint update
         (replicationFeedSlaves → replBufWriterEnd, replication.c:673-771,
          :617-618; block stamped at :539).
         Gate: !paused (failover pause freezes the offset, recon §3.3,
         replication.c:5196-5206).
      2. GHOST: if !backlog_on, mro += 1 (no bytes)
         (replication.c:694-703) — recon gap G3, must be a distinct transition.
      3. WOFPUSH: a writer client may register a waiter {woff = mro, need, aof}
         (server.c:4544-4546, waitCommand replication.c:4964-4994,
          waitaofCommand :4998-5028).

    proc backlogmgr                  // create / trim / free
      1. CREATE on first replica or after full sync: backlog_on = true,
         backlog_off = mro+1, histlen = 0; rotate epoch, clear epoch2
         (createReplicationBacklogIfNeeded, replication.c:388-401;
          createReplicationBacklog :286-298).
      2. TRIM: if histlen > MAXHIST and head segment pin == 1 and
         len(segments) > 1: drop head, histlen -= head.len,
         backlog_off = mro - histlen + 1
         (incrementalTrimReplicationBacklog, replication.c:426-479; refcount
          gate :445-447; one-block floor :439-440; coverage bound :449-452;
          offset recompute :477-478).
      3. FREE (idle, master role): backlog_on = false, rotate epoch,
         clear epoch2 (cron idle free, replication.c:5276-5303).

    proc psyncer[r in 0..REPLICAS]   // master-side PSYNC decision
      1. TRY: replica r requests (req_epoch, req_off = applied[r]+1)
         (slaveTryPartialResynchronization write half, replication.c:2986-2996).
      2. ACCEPT iff (req_epoch == epoch) OR (req_epoch == epoch2 AND
         req_off <= second_off) (replication.c:1044-1067)
         AND backlog_on AND backlog_off <= req_off <= backlog_off + histlen
         (replication.c:1070-1081; boundary == included per recon G1).
         Then: rstate[r] = ONLINE (replication.c:1083-1089), pin the segment
         containing req_off (addReplyReplicationBacklog, replication.c:928-940),
         ghost_ackserved[r] = mro.
      3. REJECT → full sync: rstate[r] = WAIT_BGSAVE → SEND_BULK → ONLINE
         with replica adopting (epoch, snapshot_off = mro)
         (replicationSetupSlaveForFullResync, replication.c:968-986;
          updateSlavesWaitingBgsave :2034-2142; replica install
          readSyncBulkPayload :2767-2793: h_epoch[r] = epoch,
          applied[r] = snapshot_off, hstate[r] = CONNECTED).

    proc streamer[r in 0..REPLICAS]  // delivery + apply + ack (replica side)
      1. DELIVER: if rstate[r] == ONLINE, move stream position toward mro
         (bytes served are [pin position, mro], replication.c:875-945).
      2. APPLY: applied[r] advances up to delivered; proxy to sub-replica
         preserves bytes (commandProcessed, networking.c:3666-3702 —
         applied = reploff - prev, fed verbatim at :3695).
      3. ACK: ack' = applied[r]; master latches ack[r] = max(ack[r], ack'),
         aof_ack[r] = max(aof_ack[r], fsynced_replica_side)
         (replicationSendAck, replication.c:4678-4695; master latch
          replication.c:1567-1573). Read/apply lag allowed: rdoff[r] >=
         applied[r] (networking.c:3949-3951, :3682-3683).
      4. DISCONNECT at any yield: rstate[r] = OFF, unpin
         (freeReplicaReferencedReplBuffer, replication.c:482-495);
         cached[r] = true (replicationCacheMaster, replication.c:4719-4776).
      5. HANDSHAKE: hstate[r] CONNECT → HANDSHAKE → (TRANSFER → CONNECTED |
         CONNECTED) ; any handshake state may abort to CONNECT
         (syncWithMaster replication.c:3165-3567, error funnel :3546-3560,
          cancelReplicationHandshake :3623-3650).
      6. NEWID-CONTINUE: on accept where master epoch advanced since cached:
         epoch2' = cached epoch, second_off' = mro+1, epoch' = master epoch,
         sub-replicas disconnected (replication.c:3077-3101).

    proc failovermgr                 // promotion path (epoch rotation)
      1. PAUSE: paused = true (failoverCommand, replication.c:5554-5557).
      2. DETECT: when ack[r] == mro (exact equality, replication.c:5640,
         :5658): promote — epoch2' = epoch, second_off' = mro+1, epoch' = new
         (shiftReplicationId, replication.c:2163-2178 via replicationUnsetMaster
          :3735-3740); disconnect all replicas (they re-PSYNC under the chain,
          :3741-3745); paused = false.
      3. GETACK: may feed a GETACK append (advances mro AND gives replicas the
         chance to ack up to it) only when !paused
         (sendGetackToReplicas, server.c:1971-1977, gated :2075-2078).

    proc fsyncer daemon              // AOF bio thread, cross-thread datum
      1. fsync_pending' = mro (aof.c:1659, :1474) — any interleaving.
      2. LATCH: fsynced' = fsync_pending (server.c:2115-2118, aof.c:4136-4138).

    proc waitmgr                     // WAIT/WAITAOF unblock
      1. For each waiter w: count = #{r: rstate[r]==ONLINE && ack[r] >= w.woff}
         (replicationCountAcksByOffset, replication.c:4930-4944); aof waiters
         also require fsynced >= w.woff (replication.c:5103-5105,
         replicationCountAOFAcksByOffset :4947-4961).
      2. If count >= w.need: unblock with reply count
         (processClientsWaitingReplicas, replication.c:5051-5130; memoization
          guard :5072-5081 folded in — the reuse condition checks both offset
          and count, so it is sound and adds no states).
      3. TIMEOUT: unblock with current count (handleBlockedClientsTimeout,
         blocked.c:828) — nondeterministic, recon §5.6.

## 5. Invariant ladder (declaration order = lemma consumption order, cookbook §3)

    transition mro_monotone:               // C1
      mro >= old.mro  &&  (mro == old.mro || epoch == old.epoch || full_sync_install)
      (replication.c:617, :699, :823; epoch boundaries :2780, :2163-2178)
    lemma backlog_window:                  // C2 — the load-bearing arithmetic lemma
      backlog_on ⟹ backlog_off + histlen == mro + 1
      (replication.c:296-297, :617-618, :477-478)
    lemma pin_protects:                    // C3a
      forall r: pin_seg[r] >= 0 ⟹ segment pin_seg[r] exists in buffer
      (refcount gate replication.c:445-447, pin install :630-635, :937-940)
    lemma ack_bounded:                     // C5 — replica honesty lemma
      forall r: ack[r] <= mro  &&  aof_ack[r] <= ack[r]  &&  ack[r] <= rdoff[r]
      (latch replication.c:1567-1573; send side :4683-4693;
       rdoff >= applied networking.c:3949-3951)
      — stated about honest replicas only; recon G2 (no master-side bound
      check) named in the model header as a byzantine exclusion.
    lemma ack_monotone:                    // C5b (transition form)
      forall r: ack[r] >= old.ack[r] && aof_ack[r] >= old.aof_ack[r]
      (replication.c:1567-1568, :1572-1573)
    invariant psync_sound:                 // C4
      forall r: rstate[r]==ONLINE-after-accept ⟹
        (h_epoch[r] == epoch || (h_epoch[r] == epoch2 && applied[r]+1 <= second_off))
        && backlog_off <= applied[r]+1 <= backlog_off + histlen
      (gates replication.c:1044-1081; boundary per recon G1)
      [AMENDED by model header D7 (review M4, docs/review/replication.md):
       the epoch2 conjunct applied+1 <= second_off is falsifiable by LEGAL
       post-promotion applies (the bound gates the offer, replication.c:1040-1042,
       not later applies) and the upper window bound is redundant given
       backlog_window (C2) + applied_le_mro — the checked claim drops both]
    invariant served_is_prefix:            // C4b — ghost witness
      forall r: ghost_ackserved[r] <= mro && bytes served to r are the
      contiguous range [applied[r]+1, ghost_ackserved[r]] of epoch h_epoch[r]
      (addReplyReplicationBacklog replication.c:875-945)
    invariant wait_sound:                  // C6
      a WAIT waiter unblocked with reply k ⟹ k <= #{r ONLINE: ack[r] >= woff};
      a WAITAOF waiter locally satisfied ⟹ fsynced >= woff
      (replication.c:5051-5130, :5103-5105, server.c:2115-2118);
      woff <= mro always (server.c:4544-4546)
    invariant epoch_chain:                 // C8
      epoch2 != NONE ⟹ second_off <= mro + 1 &&
      any PSYNC accepted under epoch2 serves only offsets <= second_off
      (shiftReplicationId replication.c:2172, gate :1044-1050,
       replica-side setter :3108-3110 — both setters, recon G4)
    invariant connected_consistent:        // C9
      forall r: hstate[r]==CONNECTED ⟹
        h_epoch[r] == epoch || h_epoch[r] == epoch2
      (install replication.c:2776-2793; force-disconnect before install
       :2314-2327; no old-epoch service after rotation)
    property handshake_progress:           // C7 (liveness, smoke params only)
      forall r: hstate[r]==HANDSHAKE || hstate[r]==TRANSFER
        leads_to (hstate[r]==CONNECTED || hstate[r]==CONNECT)
      (syncWithMaster replication.c:3165-3567, error funnel :3546-3560,
       cron timeouts :5154-5170; weak fairness on streamer; writer crash
       outside fairness)

## 6. Variants and expected verdicts (model-side mutations to validate claims)

    variant trim_ignores_pin;      // drop refcount gate (replication.c:445-447)
    variant ack_overwrite;         // latch ack unconditionally, not max
                                   // (replication.c:1567-1568 mutated)
    variant psync_no_epoch2_bound; // accept replid2 without offset bound
                                   // (replication.c:1044-1050 mutated)
    variant no_window_gate;        // accept PSYNC outside backlog window
                                   // (replication.c:1070-1081 mutated)
    variant no_disconnect_on_install;  // skip sub-slave disconnect
                                   // (replication.c:2314-2327 mutated)
    expect []                        => pass;
    expect [trim_ignores_pin]          => violates pin_protects;
    expect [ack_overwrite]             => violates ack_monotone; // and may
                                          // violate wait_sound via replayed ack
    expect [psync_no_epoch2_bound]     => violates epoch_chain;
    expect [no_window_gate]            => violates psync_sound;  // stale bytes served
    expect [no_disconnect_on_install]  => violates connected_consistent;

## 7. Sizing projection (recon §6 carried into params)

- Raw product: master lattice ≈ (MAXOFF+1)·(MAXHIST+1)·EPOCHS·(MAXOFF+2)
  [mro × histlen × epoch × second_off∪{-1}] ×2 [backlog_on] ×2 [paused]
  ≈ 5·3·2·6·2·2 = 720 (smoke) / 9·5·3·10·2·2 = 5,400 (full).
- Per replica ≈ 4 [rstate] · 5 [hstate] · (MAXOFF+1)^3 [ack,aof_ack,applied]
  · EPOCHS [h_epoch] ≈ 4·5·125·2 = 5,000 (smoke) / 4·5·729·3 = 43,740 (full).
- Buffer segments ≤ MAXHIST+2, each (off,len,pin) ≈ (MAXOFF+1)·(MAXHIST+1)·3
  ≈ 45 (smoke) — dominates: 45^4 ≈ 4.1·10^6 (smoke, 4 segments).
- **Smoke** (REPLICAS=1, MAXOFF=4, MAXHIST=2, EPOCHS=2, MSGS=2, SUBREPL=1):
  raw ≈ 720 · 5,000 · 4.1·10^6 · 15 [sub-replica pin] ≈ 2·10^14, but
  reachability pruning is brutal (backlog_window, ack_bounded and
  pin≤segments cut >99.99%): expected **~2·10^4 reachable states** —
  exhaust-feasible against the 250k gate (`port/run-model.sh replication --
  --max-states 250000`).
- **Full** (REPLICAS=2, MAXOFF=8, MAXHIST=4, EPOCHS=3, MSGS=3): raw
  ≈ 5,400 · (4.4·10^4)^2 · (90)^6 ≈ 10^21; even pruned, the ack×applied×window
  cross-product stays **>2^21 ⇒ prove tier. NO-GO for full exhaust**
  (brief concurs). Liveness `handshake_progress` is checked only at smoke
  params (leads_to at full params is not scheduled).
- **Tier split**: C1/C2/C3/C5 lemmas likely exhaust at full params with the
  handshake proc disabled (`--only` per claim); C4/C6/C8/C9 go straight to
  `DANGER_PROVE_WORK=1000000000 danger prove`.

## 8. Engine commands

    # syntax turns
    danger fast danger/redis_replication.dg

    # smoke exhaust gate
    bash port/run-model.sh replication -- --max-states 250000

    # per-claim iteration
    danger check danger/redis_replication.dg --only backlog_window -- --max-states 250000

    # full, induction
    cd ~/danger && nice -n 10 DANGER_PROVE_WORK=1000000000 \
      ./target/release/danger prove ~/termag/projects/redis/danger/redis_replication.dg

    # variants (each expected to violate its claim, §6)
    danger check danger/redis_replication.dg --variant trim_ignores_pin -- --max-states 250000

## 9. Modeled-away header (must appear in the .dg header comment)

Recon §5 items 1–15, plus: offsets/histlen/epoch saturate at param bounds;
replicas are honest (recon G2 byzantine exclusion); buffer modeled as segment
list with abstract pins (recon §5.2); handshake states collapsed to 5
(recon §5.8).

DESIGN-COMPLETE
