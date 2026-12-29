# sml-raft

[![CI](https://github.com/sjqtentacles/sml-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/sjqtentacles/sml-raft/actions/workflows/ci.yml)

Raft consensus (Ongaro & Ousterhout, 2014) as a pure functional state
machine for Standard ML: leader election, log replication, and the safety
commit rule, with a logical-clock timer. No I/O, no threads, no wall clock
-- time advances by discrete ticks supplied by the caller, and
`step : state * msg -> state * msg list` is referentially transparent.

Part of the `sjqtentacles` monorepo of SML libraries. It builds on
[`sml-prng`](https://github.com/sjqtentacles/sml-prng) (vendored), whose
SplitMix64 drives per-node election-timeout jitter, so a fixed seed
reproduces an entire election trace byte-for-byte.

## Features

- **RaftLog** -- append-only log with `append`, `slice`, `lastIndex`,
  `lastTerm`, `termAt`, and `overwriteFrom` for conflict resolution.
- **RaftMsg** -- wire types: `AppendEntries`, `AppendEntriesResp`,
  `RequestVote`, `RequestVoteResp`, `ClientRequest`, `ClientResp`.
- **RaftNode** -- pure `step` / `stepSender` transitions with the
  Log Matching Property check and stale-term step-down.
- **RaftTimer** -- `tick cfg state` fires randomized election timeouts
  (followers/candidates) and heartbeats (leaders).
- **Commit rule** -- `applyAppendResp` advances `commitIndex` only once a
  majority of peers match an entry from the leader's current term.

## Status

Consensus core is complete and tested. Out of scope: membership changes,
log snapshot/compaction, persistent state on disk. `state` is an ephemeral
value the caller threads through `step`.

## Dependencies

- `sml-prng` (vendored at `lib/github.com/sjqtentacles/sml-prng/`)
- Standard ML Basis only -- no FFI, no threads.

## Portability

Pure Standard ML. Verified on **MLton** and **Poly/ML**, with identical,
deterministic output across both.

## Usage

```sml
(* 5-node cluster, election timeout in [2, 4] ticks, heartbeat every tick. *)
val cfg =
  { clusterSize = 5, electionMin = 2, electionMax = 4, heartbeatTicks = 1 }

val s0 = Raft.init cfg 0 [1, 2, 3, 4] 0w42        (* follower, seeded *)

(* Tick until the election timer fires -> Candidate, emits RequestVotes. *)
val (s1, rvps) = Raft.tick cfg s0

(* Peers grant votes; once a majority is reached, becomeLeader fires and
   emits initial heartbeats. *)
val (s2, _) = Raft.stepSender
  (s1, 1, Raft.RequestVoteResp {term = 1, granted = true})

(* A client command is appended at the leader's term. *)
val (s3, [Raft.ClientResp {index, ok}]) =
  Raft.step (s2, Raft.ClientRequest {data = "cmd"})

(* Followers ack; once a majority matchIndex >= 1, commitIndex advances. *)
val s4 = Raft.applyAppendResp (s3, 1, 1)
val s5 = Raft.applyAppendResp (s4, 2, 1)   (* commitIndex now 1 *)
```

## Example

`make example` builds and runs [`examples/demo.sml`](examples/demo.sml), which
drives a 3-node cluster through log operations, a leader election (via a
fixed number of logical ticks), log replication, the majority-commit rule,
and a stale-term step-down, all with explicit, hand-built messages and no
wall clock (output is byte-identical under MLton and Poly/ML):

```
RaftLog:
  lastIndex=3 lastTerm=2 termAt(2)=1
  slice(1,3) = [(1,1,set x=1),(2,1,set y=2),(3,2,set x=3)]
  overwriteFrom(3) -> [(1,1,a),(2,1,b),(3,2,fresh)]

majority(3) = 2
Node 0 init: role=Follower term=0
After 4 logical ticks: role=Candidate term=1 votedFor=0 RequestVotes-emitted=2
After 1 vote from peer 1 (majority reached): role=Leader heartbeats-emitted=2
Client request 'cmd1' -> index=1 ok=true
commitIndex after 1 ack  = 1
commitIndex after 2 acks = 1 (majority reached)
peersState = [(1:next=2,match=1),(2:next=2,match=1)]

Higher-term RequestVote from peer 1 -> role=Follower term=2
```

## Building and testing

```sh
make test        # build + run the suite under MLton (default)
make test-poly   # run the suite under Poly/ML
make all-tests   # run under both
make clean
```

## Test coverage

- Log: append, slice, `termAt`, `overwriteFrom` conflict resolution.
- Follower -> Candidate on election timeout; `RequestVote` sent to all peers.
- Candidate wins majority -> Leader; initial heartbeats emitted.
- Leader replicates a client command; `commitIndex` advances only at
  majority quorum and only for the leader's own term.
- Stale-term `RequestVote` reverts a Leader to Follower.
- Log conflict: a follower overwrites a conflicting tail while preserving
  the matching prefix.
- Split vote: denials leave the node a Candidate; no leader emerges.
- Duplicated, reordered and foreign messages: AppendEntries, votes and acks.
- Catch-up of a lagging or divergent follower after a leader change.
- Single-node cluster: elects itself and commits alone.

## Installing with smlpkg

```sh
smlpkg add github.com/sjqtentacles/sml-raft
smlpkg sync
```

Then reference the library basis from your own `.mlb`:

```
lib/github.com/sjqtentacles/sml-raft/sml-raft.mlb
```

For Poly/ML, `use` the sources listed in `sources.mlb` in order (the
vendored `sml-prng` first, then `raft.sig` and `raft.sml`).

## License

MIT. See [LICENSE](LICENSE).
