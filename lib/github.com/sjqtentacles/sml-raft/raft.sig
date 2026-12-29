(* raft.sig

   Raft consensus (Ongaro & Ousterhout, 2014) as a pure functional state
   machine. No I/O, no threads, no wall-clock: time advances by discrete
   logical ticks supplied by the caller, and `step` is a pure
   `state * msg -> state * msg list` transition.

   The model implements the core of the Raft algorithm:

     - leader election via randomized election timeouts (split votes and
       stale-term reverts are handled);
     - log replication with the Log Matching Property (prevLogIndex /
       prevLogTerm consistency check, conflict overwrite);
     - safety commit rule: a leader advances `commitIndex` only once a
       majority of followers acknowledge an entry from the leader's own
       term;
     - a logical-clock timer that fires election timeouts for followers /
       candidates and heartbeat timeouts for leaders.

   The module is deterministic given a seed and a tick schedule: the
   vendored `sml-prng` (SplitMix64) drives per-node election-timeout
   jitter, so a fixed seed reproduces an entire election trace
   byte-for-byte across MLton and Poly/ML.

   Scope and limits
   ----------------
   This is the consensus core, not a full deployment. Membership changes,
   log snapshot/compaction, and persistent-state-on-disk are out of scope;
   `state` is an ephemeral value the caller threads through `step`. *)

signature RAFT =
sig
  (* ---- Log ---- *)

  (* A single replicated command. `index` is 1-based and dense; `term` is
     the leader's term when the entry was appended; `data` is opaque. *)
  type entry = {index : int, term : int, data : string}

  (* The append-only replicated log. The empty log has `lastIndex = 0` and
     `lastTerm = 0`, so a first append at term T produces index 1. *)
  type log

  exception Raft of string

  (* ---- RaftLog operations ---- *)

  val emptyLog    : log
  val append      : log -> int * string -> log     (* term, data *)
  val slice       : log -> int * int -> entry list (* start, end; 1-based, inclusive *)
  val lastIndex   : log -> int
  val lastTerm    : log -> int
  val termAt      : log -> int -> int              (* 0 if index <= 0 or > lastIndex *)
  val fromList    : entry list -> log
  val toList      : log -> entry list

  (* Overwrite from `index` onward with the supplied entries, truncating any
     conflicting tail. Used by the AppendEntries log-consistency rule. *)
  val overwriteFrom : log -> int -> entry list -> log

  (* ---- Messages (wire types) ---- *)

  datatype msg =
      (* Leader -> follower: replicate log entries (or heartbeat). *)
      AppendEntries of
        { term         : int
        , leaderId     : int
        , prevLogIndex : int
        , prevLogTerm  : int
        , entries      : entry list
        , leaderCommit : int }
    | (* Follower -> leader: success/failure of an AppendEntries. *)
      AppendEntriesResp of
        { term     : int
        , success  : bool
        , matchIdx : int }            (* last index known to match the leader;
                                         on failure, the last that still could *)
    | (* Candidate -> peer: solicit a vote. *)
      RequestVote of
        { term         : int
        , candidateId  : int
        , lastLogIndex : int
        , lastLogTerm  : int }
    | (* Peer -> candidate: granted/denied. *)
      RequestVoteResp of
        { term    : int
        , granted : bool }
    | (* Client -> leader: append a command. No-op on followers/candidates. *)
      ClientRequest of
        { data : string }
    | (* Leader -> client: ack with the assigned index, or reject. *)
      ClientResp of
        { index : int
        , ok    : bool }

  (* ---- Node state ---- *)

  datatype role = Follower | Candidate | Leader

  (* Per-peer replication bookkeeping a leader maintains. `nextIndex` is the
     next log index to send; `matchIndex` is the highest index known to be
     replicated on that peer. *)
  type peerState = {nextIndex : int, matchIndex : int}

  type state

  (* ---- Config ---- *)

  type config =
    { clusterSize  : int                  (* including self; used for majority *)
    , electionMin  : int                  (* min ticks before a timeout fires *)
    , electionMax  : int                  (* max ticks (>= min) *)
    , heartbeatTicks : int                (* leader heartbeat interval *)
    }

  (* ---- Node ---- *)

  (* Initialize a follower with the given id, peer list, and PRNG seed. *)
  val init : config -> int -> int list -> Word64.word -> state

  (* One pure step. Given the current state and an inbound message, returns
     the new state and the list of outbound messages to send. The caller
     is responsible for delivering them (or dropping, for tests). *)
  val step : state * msg -> state * msg list

  (* Variant of `step` that also takes the sender id of the inbound message.
     This is required for `AppendEntriesResp`, which needs to update the
     per-peer bookkeeping of the responding follower: a success raises its
     matchIndex, a failure lowers its nextIndex so that the next heartbeat
     retries from an earlier entry. It is also needed for `RequestVoteResp` to
     count each peer's vote once; `step` has no sender, so it counts every
     granted vote it is given. In both cases a sender outside the peer list is
     ignored. For all other message kinds `senderId` is ignored. *)
  val stepSender : state * int * msg -> state * msg list

  (* Explicitly record a follower's `matchIndex` and advance `commitIndex` to
     the highest index stored on a majority, if that entry is from the leader's
     current term. A `matchIndex` never decreases; an unknown peer or an index
     outside the leader's log is ignored. Returns the updated state (no
     outbound messages). *)
  val applyAppendResp : state * int * int -> state

  (* ---- Timer ---- *)

  (* Advance the logical clock by one tick using the supplied config. A
     follower/candidate whose election timer reaches its randomized deadline
     transitions to Candidate and emits RequestVote RPCs to all peers. A
     leader whose heartbeat timer reaches `heartbeatTicks` emits empty
     AppendEntries (or new entries, if any) to all peers and resets it. *)
  val tick : config -> state -> state * msg list

  (* ---- Inspection ---- *)

  val roleOf        : state -> role
  val currentTermOf : state -> int
  val commitIndexOf : state -> int
  val logOf         : state -> log
  val peersStateOf  : state -> (int * peerState) list
  val votedForOf    : state -> int option

  (* Majority threshold for a cluster of n nodes: (n div 2) + 1. *)
  val majority : int -> int
end
