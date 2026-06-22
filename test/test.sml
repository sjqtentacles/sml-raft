(* Tests for sml-raft.

   All traces are deterministic given a fixed seed and a fixed tick /
   message schedule; the same suite passes byte-identically on MLton and
   Poly/ML. *)

structure RaftTests =
struct
  open Harness

  (* 5-node cluster: majority = 3. A candidate starts with 1 vote (self),
     so it needs 2 grants to win -- giving us a meaningful "still
     candidate after 1 vote" assertion. *)
  val cfg =
    { clusterSize = 5
    , electionMin = 2
    , electionMax = 4
    , heartbeatTicks = 1 }

  fun countRequestVotes xs =
    List.length (List.filter (fn Raft.RequestVote _ => true | _ => false) xs)
  fun countAppendEntries xs =
    List.length (List.filter (fn Raft.AppendEntries _ => true | _ => false) xs)

  fun isFollower s = Raft.roleOf s = Raft.Follower
  fun isCandidate s = Raft.roleOf s = Raft.Candidate
  fun isLeader s    = Raft.roleOf s = Raft.Leader

  fun idxs es = List.map (fn ({index, term, data}) => index) es

  fun run () =
    let
      val () = section "log"

      val l0 = Raft.emptyLog
      val () = checkInt "emptyLog lastIndex" (0, Raft.lastIndex l0)
      val () = checkInt "emptyLog lastTerm" (0, Raft.lastTerm l0)

      val l1 = Raft.append l0 (1, "a")
      val () = checkInt "append1 lastIndex" (1, Raft.lastIndex l1)
      val () = checkInt "append1 lastTerm" (1, Raft.lastTerm l1)
      val () = checkInt "append1 termAt 1" (1, Raft.termAt l1 1)
      val () = checkInt "append1 termAt 0" (0, Raft.termAt l1 0)
      val () = checkInt "append1 termAt 2" (0, Raft.termAt l1 2)

      val l2 = Raft.append l1 (1, "b")
      val () = checkInt "append2 lastIndex" (2, Raft.lastIndex l2)

      val () = checkIntList "slice [1,2] indices" ([1, 2], idxs (Raft.slice l2 (1, 2)))
      val () = checkIntList "slice [1,1] indices" ([1], idxs (Raft.slice l2 (1, 1)))

      (* overwrite from index 2 onward replaces conflicting tail. *)
      val l3 = Raft.overwriteFrom l2 2
                  [{index = 99, term = 2, data = "B"}]   (* re-densified *)
      val () = checkInt "overwrite lastIndex" (2, Raft.lastIndex l3)
      val () = checkInt "overwrite termAt 2" (2, Raft.termAt l3 2)
      val () = checkString "overwrite data at 2"
        ("B", #data (List.hd (Raft.slice l3 (2, 2))))

      val () = section "init"

      val s0 = Raft.init cfg 0 [1, 2, 3, 4] 0w42
      val () = checkBool "init role Follower" (true, isFollower s0)
      val () = checkInt "init term 0" (0, Raft.currentTermOf s0)
      val () = checkBool "init votedFor NONE" (true, Raft.votedForOf s0 = NONE)

      val () = section "follower -> candidate on timeout"

      fun tickUntilCandidate (s, maxTicks) =
        let
          fun loop (s, 0) = (s, [])
            | loop (s, n) =
                if isCandidate s then (s, [])
                else
                  let val (s', msgs) = Raft.tick cfg s
                  in
                    if isCandidate s' then (s', msgs)
                    else loop (s', n - 1)
                  end
        in
          loop (s, maxTicks)
        end

      val (s1, msgs1) = tickUntilCandidate (s0, 10)
      val () = checkBool "became Candidate" (true, isCandidate s1)
      val () = checkInt "candidate term = 1" (1, Raft.currentTermOf s1)
      val () = checkBool "voted for self" (true, Raft.votedForOf s1 = SOME 0)
      val () = checkInt "RequestVote sent to all 4 peers" (4, countRequestVotes msgs1)

      val () = section "candidate wins -> leader"

      (* 5 nodes: need 3 votes (self + 2 grants). One grant: still candidate. *)
      val (s2, _) = Raft.stepSender
        (s1, 1, Raft.RequestVoteResp {term = 1, granted = true})
      val () = checkBool "still candidate after 1 vote" (true, isCandidate s2)
      (* Second grant: majority (3) -> leader, emits heartbeats to all peers. *)
      val (s3, msgs3) = Raft.stepSender
        (s2, 2, Raft.RequestVoteResp {term = 1, granted = true})
      val () = checkBool "became Leader" (true, isLeader s3)
      val () = checkInt "initial heartbeats sent to 4 peers"
        (4, countAppendEntries msgs3)

      val () = section "leader replicates -> commit advances"

      (* Client submits a command at term 1. *)
      val (s4, cmsgs) = Raft.step (s3, Raft.ClientRequest {data = "x"})
      val () = checkBool "client ack ok" (true,
        case cmsgs of
            [Raft.ClientResp {ok, index}] => ok andalso index = 1
          | _ => false)
      val () = checkInt "commitIndex still 0 (no quorum yet)"
        (0, Raft.commitIndexOf s4)

      (* Three followers ack matching index 1 (self + 2 peers = 3 = majority). *)
      val (s5, _) = Raft.stepSender
        (s4, 1, Raft.AppendEntriesResp {term = 1, success = true, matchIdx = 1})
      val () = checkInt "commitIndex still 0 after 1 ack"
        (0, Raft.commitIndexOf s5)
      val (s6, _) = Raft.stepSender
        (s5, 2, Raft.AppendEntriesResp {term = 1, success = true, matchIdx = 1})
      val () = checkInt "commitIndex advanced to 1 after 2 acks"
        (1, Raft.commitIndexOf s6)
      (* A third ack doesn't regress it. *)
      val (s6b, _) = Raft.stepSender
        (s6, 3, Raft.AppendEntriesResp {term = 1, success = true, matchIdx = 1})
      val () = checkInt "commitIndex stays 1 after 3 acks"
        (1, Raft.commitIndexOf s6b)

      val () = section "stale-term reverts to follower"

      (* A RequestVote from a higher term makes the leader step down. *)
      val (s7, _) = Raft.step
        (s6b, Raft.RequestVote
               {term = 5, candidateId = 1, lastLogIndex = 0, lastLogTerm = 0})
      val () = checkBool "Leader stepped down to Follower" (true, isFollower s7)
      val () = checkInt "term bumped to 5" (5, Raft.currentTermOf s7)

      val () = section "log conflict overwrite"

      (* Build a follower with [{1,"a"},{1,"b"}] by stepping an AppendEntries. *)
      val fresh = Raft.init cfg 1 [0, 2, 3, 4] 0w7
      val (f1, _) = Raft.step (fresh,
        Raft.AppendEntries
          { term = 1, leaderId = 0, prevLogIndex = 0, prevLogTerm = 0
          , entries = [{index = 1, term = 1, data = "a"},
                       {index = 2, term = 1, data = "b"}]
          , leaderCommit = 0 })
      val () = checkInt "follower has 2 entries" (2, Raft.lastIndex (Raft.logOf f1))
      val () = checkString "follower entry 2 data" ("b",
        #data (List.hd (Raft.slice (Raft.logOf f1) (2, 2))))

      (* Leader now sends a conflicting entry at index 2, term 2. *)
      val (f2, _) = Raft.step (f1,
        Raft.AppendEntries
          { term = 2, leaderId = 0, prevLogIndex = 1, prevLogTerm = 1
          , entries = [{index = 2, term = 2, data = "B"}]
          , leaderCommit = 0 })
      val () = checkInt "follower still has 2 entries" (2, Raft.lastIndex (Raft.logOf f2))
      val () = checkString "follower entry 2 overwritten" ("B",
        #data (List.hd (Raft.slice (Raft.logOf f2) (2, 2))))
      val () = checkInt "follower entry 1 term preserved" (1,
        Raft.termAt (Raft.logOf f2) 1)

      val () = section "split vote"

      (* A candidate that gets only denials stays candidate. *)
      val c0 = #1 (tickUntilCandidate (Raft.init cfg 0 [1, 2, 3, 4] 0w99, 10))
      val () = checkBool "is candidate" (true, isCandidate c0)
      val (c1, _) = Raft.stepSender
        (c0, 1, Raft.RequestVoteResp {term = Raft.currentTermOf c0, granted = false})
      val () = checkBool "still candidate after 1 denial" (true, isCandidate c1)
      val (c2, _) = Raft.stepSender
        (c1, 2, Raft.RequestVoteResp {term = Raft.currentTermOf c1, granted = false})
      val () = checkBool "still candidate after 2 denials" (true, isCandidate c2)
      (* No leader emerged: still candidate, never became Leader. *)
      val () = checkBool "no leader after split vote" (true, not (isLeader c2))
    in
      ()
    end
end
