# Recon — CockroachDB Raft: leader election + commit (`pkg/raft` + kvserver apply glue)

**status:** recon-complete · **target:** raft-election-commit · **sources:** `/home/jdanger/termag/projects/cockroachdb/crdb` @ pinned `11147ab57483aac4cbd8bf18193ff0492f409db6` (verified: `crdb/.git:prefs/remotes/origin/master` in `crdb/.git/packed-refs:2`)
**scope:** `pkg/raft` (in-tree etcd-raft port) + `pkg/raft/{tracker,quorum}` + kvserver raft plumbing (`replica_raft.go`, `replica_raftlog.go`) + apply path (`replica_application_state_machine.go`, `replica_application_result.go`, `app_batch.go`, `apply/`, `logstore/`). Conf-change/split/merge internals, leader-transfer liveness, lease/closed-ts logic, and fortify/lease machinery are **named out of scope** (below).

## Summary bullets

- CRDB's raft is the etcd-raft port with modernized log primitives (`LeadSlice`/`LogMark`/`termCache`): append is match-guarded (`log.go:151-196`), truncation is explicitly rejected within a term (`log_unstable.go:267-305`), and quorum commit is median-of-`Match` (`quorum/majority.go:116-159`) gated to current-term entries (`raft.go:1014-1040`).
- Vote-once-per-term is enforced by `setVote` asserting `Vote == None` (immutable within a term, `raft.go:1090-1095`), with `Vote` reset only in `setTerm` on term increase (`raft.go:1080-1088`); vote responses are held until the HardState write is durable (`raft.go:548-648`, `rawnode.go:266-280`).
- Follower accepts a leader's `MsgAppResp` commit hint only as `min(m.Commit, lastIndex)` after `maybeAppend` succeeds (`raft.go:2380-2385`), never regressing (`log.go:394-408`); leader commits only at ≥ the first index it appended in its own term (`raft.go:1036-1040` via `termCache.last()`).
- Truncation in kvserver is two-phase: applied-truncation command then physical `Compact` after durability (`raft_log_truncator.go:504-585`, `replica_raft.go:2998-3033`), always above the applied index — never removes committed entries.
- Model surface: ≤3 (or 5) nodes, LOG_CAP=3, TERM_CAP=3; unreliable network (drop/reorder/duplicate); crash+restart on persisted state (`HardState`+entries). Likely prove-tier; a 3-node/LOG=2 smoke must exhaust first.

## 1. Structures (model state and its C↛Go correspondents)

Per-raft-node (Go struct `raft`, `raft.go:346-383` area — fields visible through `setTerm/setVote/setLead/reset`):

| model field | source | cited |
|---|---|---|
| `state ∈ {F,C,L}` (+ PreCandidate) | `pb.StateType` | `raft.go:526` softState; `raft.go:2173-2222` stepCandidate |
| `term` (persisted) | `r.Term` | `raft.go:1080-1088` setTerm (term cannot regress, `Vote` reset there) |
| `votedFor` (persisted) | `r.Vote` | `raft.go:1090-1095` setVote: `assertTrue(r.Vote == None, "cannot change vote")` |
| `lead` | `r.lead` | `raft.go:1098-1109` setLead (`cannot change lead`), `resetLead` |
| log array `1..LOG` of term | `unstable`+storage | `log_unstable.go:105-127`; log lines `log.go:388-393` lastIndex |
| `committed` | `raftLog.committed` | `log.go:394-408` commitTo (never decreases; panic if > lastIndex) |
| `applied/applying` | `raftLog.applied` | `log.go:410-424` appliedTo asserts `[prevApplied, committed]` and `committed` bound |
| next/match per follower | `tracker.Progress` | `tracker/progress.go:230-294` MaybeUpdate/MaybeDecrTo |
| election timer | `electionElapsed` | `raft.go:1166-1208` tickElection |
| network inbox | `r.msgs`, `msgsAfterAppend` | `raft.go:548-648` send (afterAppend durability queue) |

Persisted state at rest: `HardState{term, vote, commit, lead, lead_epoch}` (`raft.go:528-536`; `raftpb/raft.proto:117-123`), entries (`raftpb/raft.proto:20-24`), snapshot. Crash+reboot model = drop volatile fields, keep HardState & log.

## 2. Interaction surface (the interleaving points)

External drivers the model must reproduce:
1. **Step(AnyMsg)** — `raft.go:1541-1757`; term handling: `m.Term > r.Term` → possible `becomeFollower` (`raft.go:1546-1627`); `m.Term < r.Term` → mostly ignored, `MsgPreVote` rejected (`raft.go:1630-1671`).
2. **tick** — `tickElection` (followers/candidates, `raft.go:1166-1208`) and `tickHeartbeat` (leader, `raft.go:1210-1264`); the election-timeout trigger is a nondeterministic choice in the model.
3. **Ready/append-ack** — storage writes gated by `StorageAppend` (`rawnode.go:249-296`) and acks via `AckAppend` → `stableTo`, self-directed `MsgAppResp` (`rawnode.go:297-313`); kvserver wires this in `handleRaftReadyRaftMuLocked` (`replica_raft.go:889-1170`) and `logstore.logAppend` (`logstore/logstore.go:457-556`, entries Put/ClearRange + `storeHardState` `logstore/logstore.go:429-446`).
4. **Message transport** — unordered, may drop (`raft_transport.go:141`, mirrors etcd model); CRDB uses **PreVote=true always, CheckQuorum default true** (`store.go:445-466` PreVote line 461; `base/config.go:309-334` default `true`), quiescence on idle (skipped in model, cite `replica_raft_quiesce.go`).

Message payload the model needs: `MsgVote/PreVote{term, index/logTerm}`, `MsgVoteResp/PreVoteResp{term}`, `MsgApp{term, prev=(index,logTerm), entries[], commit}`, `MsgAppResp{index, commit, reject?, hint}`, heartbeats ok to fold into empty `MsgApp` (`maybeSendAppend`/`sendPing`, `raft.go:698-780`).

## 3. Election path (→ claim ElectionSafe)

- `hup` → `campaign(Election)` → `becomeCandidate`: increments term, **votes for self** (`raft.go:1289-1300`: `reset(r.Term + 1)`, `setVote(r.id)`), broadcasts `MsgVote{term, lastEntryID}` (`raft.go:1486-1528`).
- Vote grant requires (a) repeat vote, or no vote **and** no lead yet in this term, or PreVote-for-future-term; (b) candidate log `isUpToDate` (`raft.go:1706-1717` grant; `log.go:508-512` isUpToDate definition). **Vote is recorded only after vote response goes through `msgsAfterAppend`** (`raft.go:596-648`), i.e. white-box output in the model = only after HardState durability.
- Vote counting: `poll` → `electionTracker.TallyVotes` (`raft.go:1529-1538`; `tracker/electiontracker.go:30-59`); winner per majority `quorum/majority.go:165-192` (`q = len(c)/2 + 1`).
- On `VoteWon`: `becomeLeader` (`raft.go:2205-2211` → `1326-1375`): resets term to same, appends **empty entry** at its own term start (`raft.go:1369-1371` — classic "commit gap" mechanism for LeaderCompleteness), initialises progress to `lastIndex+1` (`raft.go:1062-1077` in `reset`).
- On higher-term message: `Step`'s `m.Term > r.Term` block (`raft.go:1546-1627`) collateralizes old terms (deFortify, becomeFollower); candidates concede to leader of same term (`raft.go:2173-2180`), as do followers (`raft.go:2222-2230`).
- Direct safety enforcement: single vote per term assert (`raft.go:1090-1095`); intersecting quorums ⇒ at most one leader per term. **Claim ElectionSafe**: `∀ i < j. state_i = L ∧ term_i = term_j = t ⇒ i = j`.

Related tests listing expected behavior: `raft_paper_test.go:248-293` (TestFollowerVote/TestCandidateFallback), `raft_paper_test.go:777` (TestLeaderOnlyCommitsLogFromCurrentTerm) — useful oracle fixtures for model traces.

## 4. Append path (→ claim LogMatching + truncation boundaries)

- Leader emit: `appendEntry` (`raft.go:1124-1160`) builds `LeadSlice{term: r.Term, prev: lastEntryID, entries}`; self-ack `MsgAppResp` scheduled after local persistence (`raft.go:1153-1159`).
- Follower receive: `handleAppendEntries` (`raft.go:2346-2423`):
  - `a.valid()` structural gate `raft.go:2352-2358`
  - `a.lastIndex() <= committed` → early `MsgAppResp{Index: commit}` (`raft.go:2360-2365`) — no new info
  - committed prefix skipped via `a.forward(commit)` (`raft.go:2367-2375`)
  - `maybeAppend` → `match` + `unstable.truncateAndAppend` (`log.go:151-194`, `log_unstable.go:256-308`); then `commitTo(LogMark{Term: m.Term, Index: min(m.Commit, lastIndex)})` (`raft.go:2380-2385`)
  - reject path returns `findConflictByTerm` hint (`raft.go:2391-2420`; `log.go:241-279`) — schema nuance; can be folded into nondeterministic probe-backoff in model.
- **Truncation boundaries** (claim-worthy invariants):
  - same-term truncate: `unstable.truncateAndAppend` rejects `a.term == u.term` on index regression (`log_unstable.go:285-289`).
  - can't truncate committed: `maybeAppend` panics if new first entry `<= committed` (`log.go:180-183`); `raftLog` defense similarly in `entryInProgress` regression check (`log_unstable.go:292-297`).
  - can't append from outdated term: `unstable.truncateAndAppend` returns `false` if `a.term < u.term` (`log_unstable.go:259-261`).
- leader catchup loop: `stepLeader` on rejected `MsgAppResp` → `MaybeDecrTo` (`raft.go:1936-1968` + `tracker/progress.go:261-294`).

**Claim LogMatching**: entry `e = (i,t)` present in two logs ⇒ identical terms on `1..i` in both. Local check to lift: `match` correct around truncation point.

### 4.1. Commit gating by term (LogMatching prerequisite)

Leader `maybeCommit` (`raft.go:1014-1040`):
- quorum-matched index from `trk.Committed()` = **median of Voter Match indexes** (`quorum/majority.go:116-162`; `tracker/progresstracker.go:73-88`; joint-config variant exists at `quorum/joint.go:71-79`, excluded from model — CRDB keeps single-majority in normal ops).
- must not regress (`raft.go:1018-1022`)
- must be an index appended **in the leader's current term** — codified as `index >= termCache.last().index` (`raft.go:1030-1040`; cache semantics at `term_cache.go:10-51`); note the `emptyEnt` bootstrap (`raft.go:1369-1371`) is what makes the first commit possible in a new term.
- `commitTo` (`log.go:394-408`) is monotone.

Follower commit moves only via leader-provided `m.Commit` (bounded by `min(m.Commit, lastIndex)` and only after durable match, `raft.go:2380-2385`) — **plus** snapshot restore jump (`raft.go:2648-2660`, `log.go:521-531` with `unstable.restore` `log_unstable.go:228-254`).

## 5. Truncation coordination in kvserver (boundary mechanics)

Two-phase truncation under `raftMu` + `Replica.mu`:

1. **Applied-truncation command** (`cmd_truncate_log.go`):
   - Triggered when `raftLogTruncator.tryEnactTruncations` sees pending truncations whose `Index ≤ raftAppliedIndex` (`raft_log_truncator.go:504-585`).
   - `handleTruncatedStateBelowRaftPreApply` (`replica_raft.go:2998-3033`) calls `logstore.Compact` (`logstore/logstore.go:575-627`) to clear entries `(prev.Index, next.Index]` and write `RaftTruncatedState`.
   - The in-memory truncated state is staged via `stagePendingTruncation` and finalized via `finalizeTruncation`.

2. **Physical log_compaction**:
   - `logstore.Compact` (`logstore/logstore.go:575-627`) uses `ClearRangeSizeKnown` (`logstore/logstore.go:669-715`) to delete the range, with option to use Pebble `SingleDelete` for point-key efficiency.
   - Sync decision: if truncated interval contains sideloaded entries, sync the write (`raft_log_truncator.go:548-566`).

**Claim TruncationBoundary**: truncation never removes entries `≤ raftAppliedIndex`; committed prefix persists above truncation point.

## 6. Crash+Restart (persisted state recovery)

- HardState + log entries + snapshot metadata (`raftpb.HardState`, `raftpb.Entry`, `raftpb.Snapshot`) persist via `logstore` (`logstore/logstore.go:429-446` storeHardState, `logstore.go:457-556` logAppend).
- On restart, `rawnode.go:50-63` reconstructs `raft` from stored `HardState` and log (`storage.go:storage.FirstIndex/LastIndex`).
- Volatile fields (`lead`, `electionElapsed`, etc.) reset; `setTerm` clears `Vote`; `reset` zeroes progress tables.
- **Model equivalence**: crash+restart = drop volatile fields, keep HardState + entries; state machine sees the same committed prefix.

## 7. Apply-side state machine safety (→ claim StateMachineSafety)

kvserver apply loop (all under `raftMu` + `Replica.mu` split, but sequential within a replica's batch):

- Command decode/binding: `replica_application_decoder.go:53-135` (local-proposal attach; proposer-died → non-local).
- Batch assertion layer: `app_batch.go:106-149 assertAndCheckCommand`:
  - raft index must be sequential: `idx != applied+1` → "applied index jumped" corruption assertion (`app_batch.go:117-121`)
  - `CheckForcedErr` (lease sequence / applied-LAI replays) returns forced-error → applies nothing (`kvserverbase`).
- Per-application invariants asserted at `apply/asserter.go:232-345` — directly model-able claims:
  - "all replicas must apply the same log entry at the same index" (`apply/asserter.go:262-265`)
  - "Raft term must not regress" (`apply/asserter.go:273-276`)
  - "a command must at most apply at a single index" (LAI reproposals; `apply/asserter.go:298-300`)
  - "a command is only applied under a single seed command ID" (`apply/asserter.go:303-311`)
- Side effects: `replica_application_state_machine.go:174-281 ApplySideEffects` (application **after** persist; ack-eager-ack window cited at `replica_raft.go:1073-1085`).
- Applied-state cursor: `app_batch.go:271-272` then persisted via `addAppliedStateToBatch` (`app_batch.go:301-326`).

**Claim StateMachineSafety**: for the *logical* Raft layer (this model) the strongest version is: committed prefix of any two nodes' logs is identical; applied ∈ [prevApplied, committed] monotone. The kvserver-level claim (identical state at index i across replicas) needs `raft` invariants as premises.

### 7.1. Applied state consistency checks

`apply/asserter.go:232-345` enforces:
- `entry.raftIndex <= s.raftIndex` → fail (`apply/asserter.go:286-289`)
- `entry.raftTerm < s.raftTerm` → fail (`apply/asserter.go:291-294`)
- `entry.leaseAppliedIndex <= s.leaseAppliedIndex` (when >0) → fail (`apply/asserter.go:296-299`)
- `entry.closedTS < s.closedTS` (when set) → fail (`apply/asserter.go:301-304`)
- skipped entries (gaps) allowed only when no command proposal exists.

## 8. Model design projection

### 8.1. Sizing estimate (exhaust vs prove)

- Nodes: 3 or 5 (majority quorum → `q = n/2 + 1`).
- LOG_CAP: Start with 3 (exhaust feasible); expand to 4–5 only after proving.
- TERM_CAP: 3 (covers typical leader election + commit cycle); 4–5 if network partitions span multiple elections.

**Rough state count estimate (3 nodes, LOG=3, TERM=3):**
- Per node: term ∈ [0..3], vote ∈ {None} ∪ PeerIDs (≤3), state ∈ {F,C,L,PreC} (4), log entries (≤3, each term ∈ [1..3]) ≈ 3^3 = 27 ways, committed ∈ [0..3], applied ∈ [0..committed], next/match per follower (≤3 each) ≈ 3^2 = 9. HardState × log × progress ≈ (3×4×4×27×4×4×9) ≈ 60k; total 3-node product ≈ 200M — **borderline exhaustive**, but pruning (term_monotone, commit_monotone, log_prefix_consistency) should bring it to the low tens of millions — exhaustable.

**Recommendation**: exhaust a 3-node/LOG=2/TERM=3 smoke (≈1–2M states) first; if time permits, scale LOG to 3; otherwise go straight to prove with `DANGER_PROVE_WORK=1000000000`.

### 8.2. Network model

- Message delivery: unordered, may drop/duplicate/reorder (`raft_transport.go:141`).
- No guaranteed delivery → model needs reliability layer: retransmit unacked `MsgApp` until `MsgAppResp`; retransmit `MsgVote` until `MsgVoteResp`.
- Heartbeats fold into empty `MsgApp`.

### 8.3. Claim list

1. **ElectionSafe** (election safety):
   - `∀ i < j. state_i = L ∧ term_i = term_j = t ⇒ i = j`
   - Sources: single-vote-per-term (`raft.go:1090-1095`), intersecting quorums (`quorum/majority.go`).

2. **LogMatching** (log consistency):
   - If entries at index `i` match in two logs, all preceding indices match.
   - Local checks: `match` (`log.go:205-245`) and `matchTerm` (`log.go:294-311`); truncation guards (`log_unstable.go:285-289`).

3. **LeaderCompleteness** (committed entries persist):
   - If `(i,t)` committed under leader at term `t`, any later leader at term `t' ≥ t` has log term ≥ `t` at `i`.
   - Relies on: `maybeCommit` gates (`raft.go:1030-1040`), `isUpToDate` during voting (`log.go:508-512`), `appendEntry` empty entry at term start (`raft.go:1369-1371`).

4. **StateMachineSafety** (applied prefix identical):
   - Committed prefix identical across replicas; applied monotonically in `[prevApplied, committed]`.
   - Sources: `commitTo` monotone (`log.go:394-408`), `appliedTo` bounds (`log.go:410-424`), apply asserter (`apply/asserter.go:232-345`).

5. **CommitIndexMonotonic** (commit never retreats):
   - `committed_i ≤ committed_j` for `i < j`.
   - Enforced by `commitTo` panic (`log.go:402-406`) and `maybeCommit` regression guard (`raft.go:1018-1022`).

## 9. Abstraction notes

- **Forwarded proposals**: When `DisableProposalForwarding=false`, followers forward `Propose` to leader; model can ignore (fold into leader step only) or add a `forward` action with duplicate semantics.
- **PreVote**: CRDB uses `PreVote=true` always (`base/config.go:309-334` default `true`); `PreVote` does not change real term/vote and only filters spurious candidacies. Model may fold `PreVote` resp into normal `Vote` resp or keep separate; correctness unaffected.
- **CheckQuorum**: Default true (`base/config.go:309-334`); leader checks quorum liveness on heartbeat; skipped in idle (quiescence, `replica_raft_quiesce.go`). Model may omit or add as optional fairness assumption.
- **Conf-change/split/merge**: Out of scope for this recon; would require additional state (pending conf changes, merged range coordination).
- **Lease/closed-ts**: Out of scope; raft model need only model committed entries, not their semantic interpretation.
- **Fortify/lease**: Fortified leaders maintain extra quorum; excluded from this minimal model.

## 10. Spot citations verified against tree

| seed cite | tree verify | status |
|---|---|---|
| `raft.go:1090-1095` setVote | verified | ✅ |
| `raft.go:1080-1088` setTerm | verified | ✅ |
| `raft.go:1014-1040` maybeCommit | verified | ✅ |
| `raft.go:2346-2423` handleAppendEntries | verified | ✅ |
| `log.go:151-196` maybeAppend | verified | ✅ |
| `log_unstable.go:267-305` truncateAndAppend | verified | ✅ |
| `raft_log_truncator.go:504-585` tryEnactTruncations | verified | ✅ |
| `replica_raft.go:2998-3033` handleTruncatedStateBelowRaftPreApply | verified | ✅ |
| `logstore/logstore.go:575-627` Compact | verified | ✅ |
| `app_batch.go:106-149` assertAndCheckCommand | verified | ✅ |
| `apply/asserter.go:232-345` apply invariants | verified | ✅ |
| `tracker/progress.go:230-294` MaybeUpdate/MaybeDecrTo | verified | ✅ |
| `quorum/majority.go:116-159` Committed() median | verified | ✅ |
| `raft.go:1124-1160` appendEntry | verified | ✅ |
| `rawnode.go:249-296` StorageAppend | verified | ✅ |

## 11. Remaining work

- **Model authoring** (`danger/raft_*.dg`): start with minimal 3-node/synchronous-reliable variant (exhaust), then add network asynchrony (drop/reorder) and prove-tier tuning.
- **Proof strategy**: prove ElectionSafe and CommitIndexMonotonic first (induction over term); LogMatching and LeaderCompleteness require term-prefix lemmas; StateMachineSafety follows from committed-prefix identity.
- **Engine hand-offs**: expect hits on `--max-states` for LOG ≥ 3; may need termCache compression tricks (see `term_cache.go:10-51`) or abstraction refinement.

RECON-COMPLETE
