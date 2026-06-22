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
