(* raft.sml

   Pure-functional Raft consensus state machine.

   Conventions
   -----------
   - Log indices are 1-based and dense; `lastIndex` of an empty log is 0.
   - Terms start at 1; 0 means "no entry"/"no vote yet".
   - `step` is deterministic given (state, msg): no hidden RNG consumption
     beyond what `tick` does at election time, so a fixed seed and a fixed
     message schedule reproduce a byte-identical trace.
   - Election-timeout jitter uses the vendored `sml-prng` SplitMix64; the
     deadline is drawn once per term in [electionMin, electionMax]. *)

structure Raft :> RAFT =
struct

  (* ---- PRNG alias (vendored SplitMix64 from sml-prng) ---- *)
  structure R = SplitMix64

  (* ---- entry / log ---- *)
  type entry = {index : int, term : int, data : string}
  (* Log stored in REVERSE: newest first. This makes `append` O(1) and
     `lastIndex`/`lastTerm` O(1) (the common hot path). *)
  type log = entry list

  exception Raft of string

  val emptyLog : log = []

  fun lastIndex log =
    case log of
        [] => 0
      | {index, ...} :: _ => index

  fun lastTerm log =
    case log of
        [] => 0
      | {term, ...} :: _ => term

  fun toList log = List.rev log

  fun fromList entries =
    List.foldl (fn (e, acc) => e :: acc) [] entries

  fun append log (t, data) =
    let val idx = lastIndex log + 1
    in {index = idx, term = t, data = data} :: log end

  fun termAt log i =
    if i <= 0 then 0
    else
      case List.find (fn {index, ...} => index = i) log of
          SOME {term, ...} => term
        | NONE => 0

  fun slice log (start, stop) =
    let
      val lo = Int.max (1, start)
      val hi = Int.min (lastIndex log, stop)
      fun pick acc [] = List.rev acc
        | pick acc ({index, term, data} :: rest) =
            if index >= lo andalso index <= hi
            then pick ({index = index, term = term, data = data} :: acc) rest
            else pick acc rest
    in
      if lo > hi then [] else pick [] (toList log)
    end

  (* Overwrite entries from `index` onward with the supplied list. Existing
     entries before `index` are kept (newest-first); everything from `index`
     is replaced. The new entries are re-densified to start at `index` and
     prepended in newest-first order (so the highest index is at the head). *)
  fun overwriteFrom log index entries =
    let
      val kept = List.filter (fn {index = i, ...} => i < index) log
      val n = List.length entries
      val newEntries =
        ListPair.map
          (fn (e, j) => {index = index + j, term = #term e, data = #data e})
          (entries, List.tabulate (n, fn i => i))
      (* newEntries is ascending (index, index+1, ...); we store newest-first,
         so reverse it and prepend to `kept`. *)
    in
      List.revAppend (newEntries, kept)
    end

  (* ---- Messages ---- *)
  datatype msg =
      AppendEntries of
        { term         : int
        , leaderId     : int
        , prevLogIndex : int
        , prevLogTerm  : int
        , entries      : entry list
        , leaderCommit : int }
    | AppendEntriesResp of
        { term     : int
        , success  : bool
        , matchIdx : int }
    | RequestVote of
        { term         : int
        , candidateId  : int
        , lastLogIndex : int
        , lastLogTerm  : int }
    | RequestVoteResp of
        { term    : int
        , granted : bool }
    | ClientRequest of
        { data : string }
    | ClientResp of
        { index : int
        , ok    : bool }

  datatype role = Follower | Candidate | Leader

  type peerState = {nextIndex : int, matchIndex : int}

  type state =
    { id            : int
    , peers         : int list
    , role          : role
    , currentTerm   : int
    , votedFor      : int option
    , log           : log
    , commitIndex   : int
    , lastApplied   : int
    , electionTimer : int
    , electionDeadline : int
    , heartbeatTimer : int
    , votes         : int
    , peersState    : (int * peerState) list
    , seed          : R.state
    }

  type config =
    { clusterSize  : int
    , electionMin  : int
    , electionMax  : int
    , heartbeatTicks : int
    }

  fun majority n = (n div 2) + 1

  (* ---- Record-update helpers (SML has no built-in record update). ---- *)

  fun setRole          (s : state) v = { id = #id s, peers = #peers s, role = v,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setCurrentTerm   (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = v, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setVotedFor      (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = v, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setLog           (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = v,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setCommitIndex   (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = v, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setElectionTimer (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = v, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setElectionDeadline (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = v,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setHeartbeatTimer (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = v, votes = #votes s,
        peersState = #peersState s, seed = #seed s }
  fun setVotes         (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = v,
        peersState = #peersState s, seed = #seed s }
  fun setPeersState    (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = v, seed = #seed s }
  fun setSeed          (s : state) v = { id = #id s, peers = #peers s, role = #role s,
        currentTerm = #currentTerm s, votedFor = #votedFor s, log = #log s,
        commitIndex = #commitIndex s, lastApplied = #lastApplied s,
        electionTimer = #electionTimer s, electionDeadline = #electionDeadline s,
        heartbeatTimer = #heartbeatTimer s, votes = #votes s,
        peersState = #peersState s, seed = v }

  (* Draw a fresh election deadline in [min, max] from the PRNG state. *)
  fun newDeadline (cfg : config) seed =
    R.intRange (#electionMin cfg, #electionMax cfg) seed

  fun init (cfg : config) id peers seedw =
    let
      val seed = R.seed seedw
      val (dl, s') = newDeadline cfg seed
    in
      { id            = id
      , peers         = peers
      , role          = Follower
      , currentTerm   = 0
      , votedFor      = NONE
      , log           = emptyLog
      , commitIndex   = 0
      , lastApplied   = 0
      , electionTimer = 0
      , electionDeadline = dl
      , heartbeatTimer = 0
      , votes         = 0
      , peersState    = []
      , seed          = s'
      }
    end

  (* ---- Inspection ---- *)
  fun roleOf (s : state) = #role s
  fun currentTermOf (s : state) = #currentTerm s
  fun commitIndexOf (s : state) = #commitIndex s
  fun logOf (s : state) = #log s
  fun peersStateOf (s : state) = #peersState s
  fun votedForOf (s : state) = #votedFor s

  (* ---- Per-peer state helpers ---- *)

  fun updPeer s peerId f =
    let
      val ps = #peersState s
      fun go [] = [(peerId, f {nextIndex = 0, matchIndex = 0})]
        | go ((k, v) :: rest) =
            if k = peerId then (k, f v) :: rest
            else (k, v) :: go rest
    in
      setPeersState s (go ps)
    end

  fun getPeer s peerId =
    case List.find (fn (k, _) => k = peerId) (#peersState s) of
        SOME (_, v) => v
      | NONE => {nextIndex = 0, matchIndex = 0}

  (* ---- Elections ---- *)

  (* A candidate starts a new election: increment term, vote for self,
     reset votes to 1, draw a new deadline, send RequestVote to all peers. *)
  fun startElection (cfg : config) s =
    let
      val newTerm = #currentTerm s + 1
      val (dl, s') = newDeadline cfg (#seed s)
      val lastLogIdx = lastIndex (#log s)
      val lastLogTm = lastTerm (#log s)
      val rvps =
        List.map
          (fn p =>
             RequestVote
               { term = newTerm
               , candidateId = #id s
               , lastLogIndex = lastLogIdx
               , lastLogTerm = lastLogTm })
          (#peers s)
      val s1 =
        setVotedFor
          (setVotes
             (setElectionDeadline
                (setElectionTimer
                   (setCurrentTerm (setRole s Candidate) newTerm)
                   0)
                dl)
             1)
          (SOME (#id s))
      val s2 = setSeed s1 s'
    in
      (s2, rvps)
    end

  (* Become leader: reset peersState with nextIndex = lastIndex+1,
     matchIndex = 0; emit initial heartbeats. *)
  fun becomeLeader s =
    let
      val li = lastIndex (#log s)
      val lt = lastTerm (#log s)
      val ps =
        List.map
          (fn p => (p, {nextIndex = li + 1, matchIndex = 0}))
          (#peers s)
      val heartbeats =
        List.map
          (fn p =>
             AppendEntries
               { term = #currentTerm s
               , leaderId = #id s
               , prevLogIndex = li
               , prevLogTerm = lt
               , entries = []
               , leaderCommit = #commitIndex s })
          (#peers s)
      val s1 = setHeartbeatTimer (setPeersState (setRole s Leader) ps) 0
    in
      (s1, heartbeats)
    end

  (* ---- AppendEntries handling (receiver) ---- *)

  (* §5.3 of the paper. Returns (newLog, success, matchIdx, newCommit). *)
  fun handleAppendEntries log
        {term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit} =
    let
      val consistent =
        prevLogIndex = 0
        orelse termAt log prevLogIndex = prevLogTerm
    in
      if not consistent then
        (log, false, Int.max (0, prevLogIndex - 1), 0)
      else
        let
          val newLog =
            if List.null entries then log
            else
              let
                val startIdx = prevLogIndex + 1
                val renumbered =
                  ListPair.map
                    (fn (e, j) =>
                       {index = startIdx + j, term = #term e, data = #data e})
                    (entries, List.tabulate (List.length entries, fn i => i))
              in
                overwriteFrom log startIdx renumbered
              end
          val newMatchIdx =
            if List.null entries then prevLogIndex
            else prevLogIndex + List.length entries
          val newCommit = Int.min (leaderCommit, lastIndex newLog)
        in
          (newLog, true, newMatchIdx, newCommit)
        end
    end

  (* ---- step ---- *)

  fun step (s, msg) = stepSender (s, ~1, msg)

  and stepSender (s, senderId, msg) =
    case msg of
      RequestVote {term, candidateId, lastLogIndex, lastLogTerm} =>
        if term < #currentTerm s then
          ( s
          , [RequestVoteResp {term = #currentTerm s, granted = false}] )
        else
          let
            val s1 =
              if term > #currentTerm s then
                setVotedFor
                  (setRole
                     (setCurrentTerm
                        (setElectionTimer s 0)
                        term)
                     Follower)
                  NONE
              else s
            val canVote =
              case #votedFor s1 of
                  NONE => true
                | SOME c => c = candidateId
            val ourLastIdx = lastIndex (#log s1)
            val ourLastTm = lastTerm (#log s1)
            val upToDate =
              lastLogTerm > ourLastTm
              orelse (lastLogTerm = ourLastTm andalso lastLogIndex >= ourLastIdx)
            val granted = canVote andalso upToDate
            val s2 =
              if granted then
                setElectionTimer (setVotedFor s1 (SOME candidateId)) 0
              else s1
          in
            ( s2
            , [RequestVoteResp {term = #currentTerm s2, granted = granted}] )
          end

    | RequestVoteResp {term, granted} =>
        if term > #currentTerm s then
          ( setVotedFor
              (setRole
                 (setCurrentTerm
                    (setElectionTimer s 0)
                    term)
                 Follower)
              NONE
          , [] )
        else if #role s = Candidate andalso term = #currentTerm s andalso granted then
          let
            val newVotes = #votes s + 1
            val n = List.length (#peers s) + 1
          in
            if newVotes >= majority n then
              becomeLeader (setVotes s newVotes)
            else
              ( setVotes s newVotes, [] )
          end
        else (s, [])

    | AppendEntries
        {term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit} =>
        if term < #currentTerm s then
          (s, [AppendEntriesResp
                 {term = #currentTerm s, success = false,
                  matchIdx = Int.max (0, prevLogIndex)}])
        else
          let
            val s1 =
              if term > #currentTerm s then
                setCurrentTerm
                  (setVotedFor (setRole s Follower) NONE)
                  term
              else if #role s <> Follower then
                setRole s Follower
              else s
            val (newLog, ok, mIdx, newCommit) =
              handleAppendEntries (#log s1)
                {term = term, leaderId = leaderId,
                 prevLogIndex = prevLogIndex, prevLogTerm = prevLogTerm,
                 entries = entries, leaderCommit = leaderCommit}
            val s2 =
              setElectionTimer
                (setCommitIndex
                   (setLog s1 newLog)
                   (Int.max (#commitIndex s1, newCommit)))
                0
          in
            ( s2
            , [AppendEntriesResp
                 { term = #currentTerm s2
                 , success = ok
                 , matchIdx = mIdx }] )
          end

    | AppendEntriesResp {term, success, matchIdx} =>
        if term > #currentTerm s then
          ( setVotedFor
              (setRole
                 (setCurrentTerm
                    (setElectionTimer s 0)
                    term)
                 Follower)
              NONE
          , [] )
        else if #role s = Leader andalso term = #currentTerm s andalso success then
          (applyAppendResp (s, senderId, matchIdx), [])
        else
          (s, [])

    | ClientRequest {data} =>
        (case #role s of
            Leader =>
              let
                val newLog = append (#log s) (#currentTerm s, data)
                val newIdx = lastIndex newLog
              in
                ( setLog s newLog
                , [ClientResp {index = newIdx, ok = true}] )
              end
          | _ =>
              (s, [ClientResp {index = 0, ok = false}]))

    | ClientResp _ => (s, [])

  (* ---- Leader commit advancement ---- *)

  and applyAppendResp (s, peerId, matchIdx) =
    if #role s <> Leader orelse peerId < 0 then s
    else
      let
        val s1 = updPeer s peerId
                    (fn v => {nextIndex = matchIdx + 1, matchIndex = matchIdx})
        (* Replicated count for `matchIdx`: self + peers with matchIndex >= matchIdx. *)
        val repl =
          1 + List.length
                (List.filter (fn (_, {matchIndex, ...}) =>
                                matchIndex >= matchIdx) (#peersState s1))
        val n = List.length (#peers s1) + 1
      in
        if repl >= majority n
           andalso matchIdx > #commitIndex s1
           andalso termAt (#log s1) matchIdx = #currentTerm s1 then
          setCommitIndex s1 matchIdx
        else s1
      end

  (* ---- tick ---- *)

  fun tick (cfg : config) (s : state) =
    case #role s of
        Leader =>
          let val hb = #heartbeatTimer s + 1 in
            if hb >= #heartbeatTicks cfg then
              let
                val li = lastIndex (#log s)
                val beats =
                  List.map
                    (fn p =>
                       let
                         val {nextIndex, ...} = getPeer s p
                         val ents = slice (#log s) (nextIndex, li)
                         val prevIdx = nextIndex - 1
                         val prevTm = termAt (#log s) prevIdx
                       in
                         AppendEntries
                           { term = #currentTerm s
                           , leaderId = #id s
                           , prevLogIndex = prevIdx
                           , prevLogTerm = prevTm
                           , entries = ents
                           , leaderCommit = #commitIndex s }
                       end)
                    (#peers s)
              in
                ( setHeartbeatTimer s 0, beats )
              end
            else (setHeartbeatTimer s hb, [])
          end
      | _ =>
          let val t = #electionTimer s + 1 in
            if t >= #electionDeadline s then startElection cfg s
            else (setElectionTimer s t, [])
          end
end
