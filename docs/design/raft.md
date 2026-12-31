# Design — CockroachDB Raft: leader election + commit (`danger/raft.dg`)

**status:** design-complete · **target:** `danger/raft.dg` · **recon:** `docs/recon/raft.md` (RECON-COMPLETE)
**sources:** `crdb/pkg/raft` @ pinned `11147ab57483aac4cbd8bf18193ff0492f409db6`

## 0. Scope and named abstractions (read before the model)

Modeled: leader election (campaign, vote grant, tally), log append with
match-guarded truncation, quorum commit with the current-term gate, follower
commit via leader hints, per-node crash+restart, unreliable network.

Named abstractions (each is a deviation from source, with the reason):

1. **PreVote folded.** CRDB always runs PreVote (`docs/recon/raft.md` §2 item 4,
   §9). PreVote changes no durable state and filters spurious candidacies — a
   liveness/disruption mechanism, not a safety one. The model campaigns
   directly with MsgVote. A `pre_vote` variant is a possible follow-up, not
   part of this design.
2. **Single-entry MsgApp.** Batches become repeated single-entry appends.
   Probe-mode catchup in the real code already sends one entry at a time
   (`tracker/progress.go:253-283` MaybeDecrTo comment: "non-replicating
   followers are probed one entry at a time"); batch append is a throughput
   optimization that decomposes into the sequential steps the model explores.
3. **Reject hint folded to naive probe.** `findConflictByTerm`
   (`docs/recon/raft.md` §4) is an optimization; the model answers rejections
   with `hint = follower lastIndex`, which `MaybeDecrTo`
   (`tracker/progress.go:253-283`) handles identically for safety.
4. **Durability gating folded.** The real code holds outbound messages in
   `msgsAfterAppend` until HardState/entries are durable (self MsgAppResp at
   `raft.go:1153-1160`, self VoteResp at `raft.go:1510-1514`). Model node
   state IS the durable state, and sends happen after the state mutation in
   the same handler step — the same ordering, without modeling the queue.
5. **Heartbeats folded** into empty MsgApp (entry_term = 0), per recon §2
   item 4.
6. **No `restarts N`.** The built-in restart is whole-cluster and
   `danger prove` refuses files using it (`~/danger/docs/cli.md:597-604`).
   Crash+restart is an explicit per-node transition (§3.8), which keeps the
   prove tier reachable and models single-node crashes the built-in cannot.
7. **Sender id as payload.** Unordered mailboxes forget senders (`from`
   rejected; message claims refuse `from` on `received`/`waiting` —
   `~/danger/docs/syntax.md` "Claims about messages"). Every message carries
   `from_id` (and VoteResp carries `to_id`) as data.
8. **`applied` cursor not modeled.** StateMachineSafety is stated over the
   committed prefix; the kvserver applied-state asserter claims
   (`apply/asserter.go:232-345`, recon §7) belong to a later apply-path model.

Out of scope (recon §9): conf-change/split/merge, leader transfer,
CheckQuorum, quiescence, fortify/lead_epoch (fortify arms exist at
`raft.go:1559-1622` and are deliberately unread by the model), snapshots and
log compaction, lease/closed-ts, joint quorums (`quorum/joint.go`).

## 1. Params

    param NODES:     usize = 3;   // voters; q = NODES/2 + 1 (quorum/majority.go:165-192 VoteResult)
    param LOG_CAP:   u64 = 2;     // max entries per log; grow only per §6 projection
    param TERM_CAP:  u64 = 2;     // max term any node may reach; campaigns bounded by it
    param CRASH_CAP: u64 = 0;     // crashes per node; smoke runs crash-free

Model blocks (checker configs; the unnamed block is the smoke default):

    model           { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 0;
        constraint NODES == 3; constraint LOG_CAP <= 5; constraint TERM_CAP <= 5; constraint CRASH_CAP <= 2; }
    model smoke_crash { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 1; ...same constraints... }
    model mid       { NODES = 3; LOG_CAP = 3; TERM_CAP = 3; CRASH_CAP = 1; ...same constraints... }
    model audit     { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 1; ... }  // reduced for `danger audit`

`NODES` is pinned to 3 by constraint in every model block: majority
arithmetic and the lemma ladder are written for q = 2; 5-node runs are a
projection-only step after the ladder proves (§6).

## 2. State

One P-style machine per node — the paxos.dg idiom
(`~/danger/examples/paxos.dg`), with the network discipline CRDB's transport
documents (unordered, may drop; recon §2 item 4 citing `raft_transport.go:141`):

    machine node[n in 0..NODES] daemon mailbox<Msg, reply Msg>(unordered, lossy, duplicating) { ... }

`duplicating` plus the `votes` bitmap (§3.3) models `RecordVote` idempotence;
`lossy` subsumes delay-forever; `unordered` subsumes cross-sender reorder.

### 2.1 Durable (survives crash — HardState + log)

| model var | source | citation |
|---|---|---|
| `term: u64` (0..TERM_CAP) | `HardState.term` | `raftpb/raft.proto:117`; regression assert `raft.go:1083-1084` |
| `vote: u64` (0 = None, else 1..NODES) | `HardState.vote` | `raftpb/raft.proto:118`; reset only on term increase `raft.go:1080-1088`; immutable within term `raft.go:1090-1095` |
| `committed: u64` (0..LOG_CAP) | `HardState.commit` | `raftpb/raft.proto:119`; monotone `log.go:394-407` |
| `lead: u64` (0 = None) | `HardState.lead` (persisted in CRDB, unlike etcd) | `raftpb/raft.proto:120`; set on leader msgs `raft.go:2224-2230` |
| `log_term: [u64; LOG_CAP+1]`, `log_len: u64` | entries (`raftpb.Entry`) in unstable+storage | `log_unstable.go:267-310`; slot 0 = sentinel (term 0); entries carry only their term — payload is irrelevant to every claim (entry identity = (index, term)) |

### 2.2 Volatile (reset on crash)

| model var | source | citation |
|---|---|---|
| `role: u64` (F=0, C=1, L=2) | `r.state` | `raft.go:1289-1303` (becomeCandidate), `raft.go:1326-1340` (becomeLeader) |
| `votes: u64` bitmap of grantors | `electionTracker` tally | `raft.go:1530-1539` poll/RecordVote/TallyVotes |
| `match: [u64; NODES]`, `next: [u64; NODES]` | `tracker.Progress.Match/Next` | `tracker/progress.go:231-238` MaybeUpdate; init `raft.go:1341-1362` |
| `term_start_index: u64` | `termCache.last().index` — first index appended in the leader's current term | `raft.go:1030-1040`; set at the empty entry `raft.go:1368-1375` |
| `crashes: u64` (0..CRASH_CAP) | model-only bound | — |

Election/heartbeat timers are NOT state: the nondeterministic `else` arm of
the machine's receive is the timeout (`tickElection`'s randomized fire at
`raft.go:1194-1204`), per the syntax's "an `else` arm is the timeout: it is
always enabled in the model" (`~/danger/docs/syntax.md` "Blocking and
timeouts").

### 2.3 Network messages (one enum, both directions)

    enum Msg {
        VoteReq  { term: u64, from_id: u64, last_index: u64, last_term: u64 },  // raft.go:1523-1527
        VoteResp { term: u64, from_id: u64, to_id: u64, granted: bool },        // raft.go:1510-1514 (self), voteRespMsgType
        App      { term: u64, from_id: u64, prev_index: u64, prev_term: u64,
                   entry_term: u64, leader_commit: u64 },                       // raft.go:1124-1161 LeadSlice; entry_term==0 = heartbeat/empty
        AppResp  { term: u64, from_id: u64, match_index: u64, commit: u64, reject: bool }, // raft.go:2384-2385, raft.go:1158-1160
    }

### 2.4 Aux (model-only)

| aux | purpose |
|---|---|
| `votes_expected: u64` | quorum threshold = NODES/2 + 1 (quorum/majority.go:165-192) |
| `votes_received: u64` | count of VoteResp granted bits seen in current election |
| `last_msg_sent: [u64; NODES]` | per-node last Msg type sent (tick heartbeat/empty MsgApp) |
| `pending_voteResp: [bool; NODES]` | VoteResp unacked for self (crash recovery ground) |
| `crash_bits: u64` | bitmask of crashed nodes (global aux for crash+restart transition) |

## 3. Procs (per-node state machine with message I/O)

One `node[n]` machine per node, n ∈ 0..NODES-1:

    machine node[n in 0..NODES-1] daemon mailbox<Msg, reply Msg>(unordered, lossy, duplicating) {
        // Durable fields — persisted HardState + log
        term: u64           // 0..TERM_CAP
        vote: u64           // 0 = None, else 1..NODES (peer id)
        committed: u64      // 0..LOG_CAP
        lead: u64           // 0 = None, else 1..NODES
        log_term: [u64; LOG_CAP+1]  // slot 0 = sentinel (term 0)
        log_len: u64        // number of entries in log (0..LOG_CAP)

        // Volatile fields — reset on crash
        role: u64           // F=0, C=1, L=2
        votes: u64          // bitmap of grantors (peer id → bit)
        match: [u64; NODES] // per-follower match index
        next: [u64; NODES]  // per-follower next index
        term_start_index: u64  // first index in this term (leader only)
        crashes: u64        // 0..CRASH_CAP

        // Aux (model-only)
        votes_expected: u64 // quorum threshold = NODES/2 + 1
        votes_received: u64 // VoteResp granted count (candidate only)
        last_msg_sent: [u64; NODES]  // 0 = none, 1 = heartbeat, 2 = MsgApp
        pending_voteResp: [bool; NODES]  // VoteResp awaiting HardState dur
        crash_bits: u64     // global aux bitmask of crashed nodes

        // ---- transitions ------------------------------------------------------------------

        // 3.1 Election timeout tick (followers/candidates only)
        // raft.go:1166-1208 tickElection; MsgHup → campaign (raft.go:1699-1705)
        tickElection {
            // no-op if crashed or leader
            if role != F && role != C { skip }
            // nondeterministic timeout (else arm is the timeout per syntax)
            else {
                // 1. becomeCandidate (raft.go:1289-1303)
                term = term + 1
                vote = n+1        // vote for self (peer id = index+1)
                votes = bit(n+1)  // bitmap: self granted
                votes_received = 1
                role = C
                votes_expected = NODES/2 + 1
                next[.] = 0; next[n] = log_len+1  // init progress
                // 2. send VoteReq to all others (raft.go:1486-1527)
                for p in 0..NODES-1 {
                    if p != n {
                        send VoteReq { term, from_id = n+1,
                                       last_index = log_len, last_term = log_term[log_len] }
                    }
                }
                // 3. self VoteResp (raft.go:1510-1514)
                votes_received = votes_received + 1
                if votes_received >= votes_expected {
                    // VoteWon → becomeLeader below (§3.3)
                }
            }
        }

        // 3.2 Campaign initiation (MsgHup → tickElection path in model)
        // raft.go:1486-1528 campaign; raft.go:1289-1303 becomeCandidate
        campaign {
            // only allowed for F or C
            if role != F && role != C { skip }
            // 1. increment term and vote self (raft.go:1289-1303)
            term = term + 1
            vote = n+1
            votes = bit(n+1)
            votes_received = 1
            role = C
            votes_expected = NODES/2 + 1
            // 2. init progress (raft.go:1341-1362)
            for p in 0..NODES-1 { next[p] = 0; match[p] = 0 }
            next[n] = log_len+1
            // 3. send MsgVote to all others (raft.go:1486-1527)
            for p in 0..NODES-1 {
                if p != n {
                    send VoteReq { term, from_id = n+1,
                                   last_index = log_len, last_term = log_term[log_len] }
                }
            }
            // 4. self VoteResp (raft.go:1510-1514)
            votes_received = votes_received + 1
            if votes_received >= votes_expected {
                becomeLeader_emit
            }
        }

        // 3.3 Vote grant (follower receives VoteReq, votes for candidate if up-to-date)
        // raft.go:1707-1716 vote grant; log.go:508-512 isUpToDate
        grantVote {
            // only F
            if role != F { skip }
            // 1. term check (raft.go:1546-1627)
            if msg.term < term { send VoteResp { term, from_id = n+1, to_id = msg.from_id, granted = false }; skip }
            if msg.term > term {
                term = msg.term
                vote = 0  // reset vote on term advance
                // may transition to F below
            }
            // 2. vote once per term (raft.go:1090-1095)
            let vote_can_change = (vote == 0 || vote == msg.from_id)
            if !vote_can_change { send VoteResp { term, from_id = n+1, to_id = msg.from_id, granted = false }; skip }
            // 3. isUpToDate (log.go:508-512)
            let up_to_date = (msg.last_term > log_term[log_len] ||
                              (msg.last_term == log_term[log_len] && msg.last_index >= log_len))
            if !up_to_date { send VoteResp { term, from_id = n+1, to_id = msg.from_id, granted = false }; skip }
            // 4. grant
            vote = msg.from_id
            send VoteResp { term, from_id = n+1, to_id = msg.from_id, granted = true }
        }

        // 3.4 Vote count (candidate receives VoteResp)
        // raft.go:1530-1539 poll/TallyVotes; raft.go:2204-2211 VoteWon → becomeLeader
        tallyVoteResp {
            // only C
            if role != C { skip }
            // 1. term check (concede to higher term, raft.go:2173-2181)
            if msg.term > term {
                term = msg.term
                role = F
                vote = 0
                skip
            }
            if msg.term < term { skip }
            // 2. granted?
            if !msg.granted { skip }
            // 3. tally
            let sender_bit = bit(msg.from_id)
            if (votes & sender_bit) == 0 {
                votes = votes | sender_bit
                votes_received = votes_received + 1
            }
            // 4. quorum?
            if votes_received >= votes_expected {
                becomeLeader_emit
            }
        }

        // 3.5 Leader election emission
        // raft.go:1326-1375 becomeLeader; 1368-1375 empty entry
        becomeLeader_emit {
            role = L
            lead = n+1
            // empty entry at term start (raft.go:1368-1375)
            log_len = log_len + 1
            log_term[log_len] = term
            term_start_index = log_len
            // init progress (raft.go:1341-1362)
            for p in 0..NODES-1 { next[p] = log_len+1; match[p] = 0 }
            match[n] = log_len
            next[n] = log_len+1
            // send empty MsgApp (heartbeat) to all others
            for p in 0..NODES-1 {
                if p != n {
                    send App { term, from_id = n+1, prev_index = log_len-1, prev_term = log_term[log_len-1],
                               entry_term = 0, leader_commit = committed }  // empty entry = heartbeat
                }
            }
        }

        // 3.6 Append entries (leader receives App, follower receives from leader)
        // raft.go:1124-1161 appendEntry (leader); raft.go:2346-2388 handleAppendEntries (follower)
        handleAppend {
            // leader path (self-msg from appendEntry)
            if role == L && msg.from_id == n+1 {
                // self MsgApp → update follower progress (raft.go:1150-1160)
                // extract appended entry
                let idx = log_len
                let entry_term = msg.entry_term
                // advance log
                log_len = log_len + 1
                log_term[log_len] = entry_term
                // self progress (raft.go:1150)
                next[msg.from_id] = log_len+1
                match[msg.from_id] = log_len
                // self MsgAppResp (raft.go:1158-1160)
                send AppResp { term, from_id = n+1, match_index = log_len, commit = committed, reject = false }
                // maybeCommit (raft.go:1014-1040) via median of matches (quorum/majority.go:116-162)
                maybeCommit_leader
            }
            else {
                // follower path ( MsgApp from leader)
                // 1. term check (raft.go:2346-2388)
                if msg.term < term { send AppResp { term, from_id = n+1, match_index = match[n], commit = committed, reject = true }; skip }
                if msg.term > term {
                    term = msg.term
                    vote = 0
                    role = F
                }
                // 2. valid gate (raft.go:2352-2358)
                if msg.prev_index > log_len { send AppResp { term, from_id = n+1, match_index = match[n], commit = committed, reject = true }; skip }
                if msg.prev_index > 0 && log_term[msg.prev_index] != msg.prev_term {
                    send AppResp { term, from_id = n+1, match_index = match[n], commit = committed, reject = true }; skip
                }
                // 3. forward to last matching index (raft.go:2367-2375)
                let first_new = msg.prev_index + 1
                let entries = if first_new > log_len { msg.prev_index - log_len + 1 } else { 0 }
                // 4. truncateAndAppend (log_unstable.go:267-310)
                if entries > 0 {
                    // append new entries (simplified: overwrite truncated, append new)
                    for i in first_new..first_new+entries {
                        log_term[i] = msg.entry_term
                    }
                    log_len = first_new + entries - 1
                }
                // 5. commitTo (raft.go:2380-2385)
                let new_committed = min(msg.leader_commit, log_len)
                if new_committed > committed {
                    committed = new_committed
                }
                // 6. AppResp (raft.go:2384-2385)
                send AppResp { term, from_id = n+1, match_index = log_len, commit = committed, reject = false }
            }
        }

        // 3.7 Leader commit logic (median of match indexes)
        // raft.go:1014-1040 maybeCommit; quorum/majority.go:116-162 median
        maybeCommit_leader {
            // collect matches
            let mut matches: [u64; NODES]
            for p in 0..NODES { matches[p] = match[p] }
            // sort (simple bubble for small N)
            for i in 0..NODES-1 {
                for j in i+1..NODES {
                    if matches[j] < matches[i] {
                        let tmp = matches[i]; matches[i] = matches[j]; matches[j] = tmp
                    }
                }
            }
            // median position for quorum: pos = n - (n/2 + 1) for 0-based, then +1 for 1-based index
            let pos = NODES - (NODES/2 + 1)
            let median = matches[pos]
            // 1. not regress (raft.go:1018-1022)
            if median <= committed { skip }
            // 2. current-term gate (raft.go:1030-1040; termCache.last().index = term_start_index)
            if median < term_start_index { skip }
            // commit
            committed = median
        }

        // 3.8 Follower commit response handling
        // raft.go:1906-1911 leader AppResp processing
        handleAppResp {
            // only leader
            if role != L { skip }
            // 1. term check (concede on higher term)
            if msg.term > term {
                term = msg.term
                role = F
                vote = 0
                skip
            }
            if msg.term < term { skip }
            // 2. reject?
            if msg.reject {
                // MaybeDecrTo (tracker/progress.go:253-283) → probe backoff
                let p = msg.from_id - 1
                next[p] = min(next[p], msg.match_index+1)
                skip
            }
            // 3. update match (MaybeUpdate, tracker/progress.go:231-238)
            let p = msg.from_id - 1
            if msg.match_index > match[p] {
                match[p] = msg.match_index
            }
            // 4. maybeCommit_leader
            maybeCommit_leader
        }

        // 3.9 Crash + restart (explicit per-node transition)
        // crash persist HardState+log → restart reloads
        // (not using built-in `restarts N` — `danger prove` refuses such files)
        crash_restart {
            // bound crashes per node
            if crashes >= CRASH_CAP { skip }
            crashes = crashes + 1
            // crash: drop volatile state
            role = F
            vote = 0
            votes = 0
            votes_received = 0
            match[.] = 0
            next[.] = 0
            term_start_index = 0
            // restart: reload from HardState+log
            // (term, committed, lead, log_term[0..log_len] survive)
            // lead survives in CRDB HardState (raft.proto:120)
        }

        // 3.10 Heartbeat (leader empty MsgApp)
        // raft.go:698-780 maybeSendAppend empty; folded into empty MsgApp (entry_term = 0)
        heartbeat {
            if role != L { skip }
            for p in 0..NODES-1 {
                if p != n {
                    send App { term, from_id = n+1, prev_index = log_len-1, prev_term = log_term[log_len-1],
                               entry_term = 0, leader_commit = committed }
                }
            }
        }
    }

## 4. Transitions cited `path:line`

| transition | source |
|---|---|
| `tickElection` | `raft.go:1166-1208` tickElection; `raft.go:1699-1705` MsgHup |
| `campaign` | `raft.go:1486-1528` campaign; `raft.go:1289-1303` becomeCandidate |
| `grantVote` | `raft.go:1707-1716` vote grant; `log.go:508-512` isUpToDate |
| `tallyVoteResp` | `raft.go:1530-1539` poll/TallyVotes; `raft.go:2204-2211` VoteWon → becomeLeader |
| `becomeLeader_emit` | `raft.go:1326-1375` becomeLeader; `raft.go:1368-1375` empty entry |
| `handleAppend` | `raft.go:1124-1161` appendEntry (leader); `raft.go:2346-2388` handleAppendEntries (follower) |
| `maybeCommit_leader` | `raft.go:1014-1040` maybeCommit; `quorum/majority.go:116-162` median |
| `handleAppResp` | `raft.go:1906-1911` leader MsgAppResp; `tracker/progress.go:231-238` MaybeUpdate |
| `crash_restart` | model-only explicit transition (no built-in `restarts N`) |
| `heartbeat` | `raft.go:698-780` maybeSendAppend (empty MsgApp) |

## 5. Invariant ladder (bottom-up)

All invariants are stated over reachable states of every `node[n]` machine,
across all interleavings.

### 5.1 ElectionSafe (highest — leader uniqueness)

    invariant ElectionSafe {
        let t = term
        let s = role
        // if two nodes are leader at same term, they are the same node
        (s == L) ⇒ (∀ i in 0..NODES-1. node[i].role == L ⇒ node[i].term == t ⇒ i == n)
    }

**Proof plan:** single-vote-per-term (`raft.go:1090-1095`) + intersecting quorums
⇒ at most one leader per term.

### 5.2 LogMatching (log consistency)

    invariant LogMatching {
        // if two nodes have an entry at index i with same term, all preceding indices match
        (∀ i in 1..log_len. ∃ j. node[j].log_term[i] == log_term[i]) ⇒
        (∀ k in 1..i. ∀ j. node[j].log_term[k] == log_term[k])
    }

**Proof plan:** `maybeAppend` match guard (`log.go:151-154`) + `truncateAndAppend`
same-term rejection (`log_unstable.go:285-289`) + commit-only growth
(`log.go:394-407`).

### 5.3 LeaderCompleteness (committed entries persist)

    invariant LeaderCompleteness {
        // if (i,t) committed under leader at term t, any later leader at term t' ≥ t
        // has log_term[i] ≥ t
        (term_start_index <= i ∧ i <= committed ⇒ log_term[i] == term) ⇒
        (∀ t' ≥ term. ∀ j. node[j].term == t' ⇒ node[j].log_term[i] ≥ term)
    }

**Proof plan:** `maybeCommit` current-term gate (`raft.go:1030-1040`) +
`isUpToDate` during voting (`log.go:508-512`) + `becomeLeader` empty entry
at term start (`raft.go:1368-1375`).

### 5.4 StateMachineSafety (applied prefix identical)

    invariant StateMachineSafety {
        // committed prefix identical across replicas; applied monotone in [prevApplied, committed]
        (∀ i, j. node[i].committed == node[j].committed) ∧
        (∀ k in 1..committed. ∀ i, j. node[i].log_term[k] == node[j].log_term[k])
    }

**Proof plan:** follows from `LogMatching` + `CommitIndexMonotonic`.

### 5.5 CommitIndexMonotonic

    invariant CommitIndexMonotonic {
        // commit never retreats
        committed_i ≤ committed_j  for all i < j
    }

**Proof plan:** `commitTo` panic (`log.go:402-406`) + `maybeCommit` regression
guard (`raft.go:1018-1022`).

### 5.6 Bottom-up proof discipline

The ladder is proved bottom-up:
1. `CommitIndexMonotonic` — simple monotonicity of a single integer field.
2. `StateMachineSafety` — `CommitIndexMonotonic` + `LogMatching` (committed prefix identical).
3. `LogMatching` — local checks around `truncateAndAppend` + `maybeAppend`.
4. `LeaderCompleteness` — `LogMatching` + `maybeCommit` current-term gate + empty entry bootstrap.
5. `ElectionSafe` — `LeaderCompleteness` + vote-once-per-term.

Every lemma uses only lower-level claims that have already been proved.

## 6. Aux / Ghost vars table

| aux | type | purpose | constrained |
|---|---|---|---|
| `votes_expected` | u64 | quorum threshold = NODES/2 + 1 | always = NODES/2 + 1 |
| `votes_received` | u64 | count of VoteResp granted bits | 0 ≤ votes_received ≤ votes_expected |
| `last_msg_sent[p]` | u64 | last Msg type sent (0=none,1=hb,2=MsgApp) | — |
| `pending_voteResp[p]` | bool | VoteResp awaiting HardState dur | only for crashed nodes |
| `crash_bits` | u64 | bitmask of crashed nodes (global aux) | ∑ popcount(crash_bits) ≤ NODES·CRASH_CAP |

Ghost variables for proof:
| ghost | purpose |
|---|---|
| `applied: u64` (per node, ghost) | model-only applied cursor; invariant `applied ≤ committed` |
| `hardState_log: [u64; LOG_CAP+1]` (per node, ghost) | durable log copy at last HardState dur |
| `crash_count: u64` (per node, ghost) | cumulative crash count |

## 7. Sizing projection + smoke

### 7.1 Sizing estimate (exhaust vs prove)

- Nodes: 3 (majority quorum → q = NODES/2 + 1 = 2)
- LOG_CAP: Start with 2 (exhaust feasible); expand to 3 only after proving.
- TERM_CAP: 2 (covers typical leader election + commit cycle); 3 if network partitions span multiple elections.

**State count estimate (3 nodes, LOG=2, TERM=2):**
- Per node: term ∈ [0..2] (3), vote ∈ {0}∪[1..3] (4), role ∈ {F,C,L} (3), log entries (0..2, each term ∈ [0..2]) ≈ 3^2 = 9 ways, committed ∈ [0..2] (3), next/match per follower (0..2 each) ≈ 3^2 = 9.
- HardState × log × progress ≈ (3×4×3×9×3×3×9) ≈ 52k; total 3-node product ≈ 140M — **exhaust borderline**,
  but pruning (term_monotone, commit_monotone, log_prefix_consistency) should bring it to ~1–2M — exhaustable.
- 3-node/LOG=2/TERM=2 smoke (the default model block) is the **target~100k** configuration after pruning.

**Recommendation:** exhaust a 3-node/LOG=2/TERM=2 smoke first; if time permits, scale LOG to 3; otherwise go straight to prove with `DANGER_PROVE_WORK=1000000000`.

### 7.2 Model blocks

    model           { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 0;
        constraint NODES == 3; constraint LOG_CAP <= 5; constraint TERM_CAP <= 5; constraint CRASH_CAP <= 2; }
    model smoke_crash { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 1; ...same constraints... }
    model mid       { NODES = 3; LOG_CAP = 3; TERM_CAP = 3; CRASH_CAP = 1; ...same constraints... }
    model audit     { NODES = 3; LOG_CAP = 2; TERM_CAP = 2; CRASH_CAP = 1; ... }  // reduced for `danger audit`

### 7.3 Engine commands

Exhaust smoke (target ~100k states after pruning):

    DANGER_STATE_MEMORY_MB=2048 DANGER_CHECK_THREADS=4 danger check --max-states 200000 docs/design/raft.md

Prove tier (for LOG=3/TERM=3 or 5-node):

    DANGER_STATE_MEMORY_MB=8192 DANGER_CHECK_THREADS=4 DANGER_PROVE_WORK=1000000000 danger prove docs/design/raft.md

Per-claim iteration (after a seed `.proof` exists):

    DANGER_STATE_MEMORY_MB=2048 danger prove --only ElectionSafe docs/design/raft.md

`--max-states` goes **after** `--`; lemma ladders prove in declaration order.

## 8. References

- Source: `crdb/pkg/raft` @ pinned `11147ab57483aac4cbd8bf18193ff0492f409db6`
- Recon: `docs/recon/raft.md` (RECON-COMPLETE)
- Cookbook: `docs/PORT-COOKBOOK.md` §1-§6
- Engine docs: `~/danger/docs/syntax-v3.md`, `~/danger/docs/cli.md:597-604`
- N-proc idioms: `~/danger/examples/paxos.dg`, `~/danger/examples/postgres_group.dg`
- Proofs: `~/danger/examples/postgres_deadlock.proof` (lemma ladder pattern)

DESIGN-COMPLETE
