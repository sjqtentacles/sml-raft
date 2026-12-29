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

      fun ent (i, t, d) = {index = i, term = t, data = d}
      fun ae (t, prevIdx, prevTm, es, commit) =
        Raft.AppendEntries
          { term = t, leaderId = 0, prevLogIndex = prevIdx, prevLogTerm = prevTm
          , entries = es, leaderCommit = commit }
      fun lastOf s = Raft.lastIndex (Raft.logOf s)
      fun terms s =
        List.map (fn {term, ...} => term) (Raft.toList (Raft.logOf s))
      fun isResp (ok, m) [Raft.AppendEntriesResp {success, matchIdx, ...}] =
            success = ok andalso matchIdx = m
        | isResp _ _ = false

      val () = section "duplicate and delayed AppendEntries"
      val abc = [ent (1, 1, "a"), ent (2, 1, "b"), ent (3, 1, "c")]
      val (d1, _) = Raft.step (fresh, ae (1, 0, 0, abc, 3))
      val () = checkInt "follower commits 3" (3, Raft.commitIndexOf d1)
      val (d2, r2) = Raft.step (d1, ae (1, 0, 0, [ent (1, 1, "a")], 0))
      val () = checkInt "older message keeps the log" (3, lastOf d2)
      val () = checkInt "older message keeps the commit" (3, Raft.commitIndexOf d2)
      val () = checkBool "acks only what it carried" (true, isResp (true, 1) r2)
      val (d3, _) = Raft.step (d1, ae (1, 0, 0, abc, 3))
      val () = checkInt "exact duplicate keeps the log" (3, lastOf d3)
      val (d4, _) = Raft.step (d1, ae (1, 1, 1,
                      [ent (2, 1, "b"), ent (3, 1, "c"), ent (4, 1, "d")], 3))
      val () = checkIntList "overlap appends only the new entry" ([1, 1, 1, 1], terms d4)
      val (d5, _) = Raft.step (fresh, ae (1, 0, 0, abc, 0))
      val (d6, _) = Raft.step (d5, ae (2, 0, 0, [ent (1, 1, "a"), ent (2, 2, "B")], 0))
      val () = checkIntList "truncates at the first conflict" ([1, 2], terms d6)

      val () = section "follower commit stops at the last new entry"
      val (e1, _) = Raft.step (fresh, ae (1, 0, 0, [ent (1, 1, "a"), ent (2, 1, "x")], 0))
      val (e2, _) = Raft.step (e1, ae (2, 1, 1, [], 2))
      val () = checkInt "unverified tail is not committed" (1, Raft.commitIndexOf e2)
      val (e3, _) = Raft.step (e1, ae (2, 1, 1, [ent (2, 2, "y")], 2))
      val () = checkInt "last new entry is committed" (2, Raft.commitIndexOf e3)

      val () = section "previous entry must exist"
      val minInt = ~1073741824 - 1073741824
      fun refuses name (s, prevIdx, m) =
        let
          val (s', r) = Raft.step (s, ae (1, prevIdx, 0, [ent (prevIdx, 1, "x")], 9))
        in
          checkBool (name ^ ": rejected") (true, isResp (false, m) r);
          checkInt (name ^ ": log unchanged") (lastOf s, lastOf s');
          checkInt (name ^ ": nothing committed")
            (Raft.commitIndexOf s, Raft.commitIndexOf s')
        end
        handle Overflow => checkBool (name ^ ": no Overflow") (true, false)
      val () = refuses "gap after an empty log" (fresh, 5, 0)
      val () = refuses "one past an empty log" (fresh, 1, 0)
      val () = refuses "gap after three entries" (d5, 5, 3)
      val () = refuses "one past three entries" (d5, 4, 3)
      val () = refuses "negative" (fresh, ~1, 0)
      val () = refuses "most negative" (fresh, minInt, 0)
      val (p1, _) = Raft.step (d5, ae (1, 3, 1, [ent (4, 1, "d")], 0))
      val () = checkInt "the last entry itself is accepted" (4, lastOf p1)

      val () = section "votes are counted per peer"
      val grant = Raft.RequestVoteResp {term = 1, granted = true}
      val (v1, _) = Raft.stepSender (s1, 1, grant)
      val (v2, vm2) = Raft.stepSender (v1, 1, grant)
      val () = checkBool "duplicate vote: still candidate" (true, isCandidate v2)
      val () = checkInt "duplicate vote: nothing sent" (0, List.length vm2)
      val () = checkBool "vote from a stranger ignored" (true,
        isCandidate (#1 (Raft.stepSender (v1, 99, grant))))
      val () = checkBool "own vote not counted twice" (true,
        isCandidate (#1 (Raft.stepSender (v1, 0, grant))))
      val () = checkBool "second peer completes the majority" (true,
        isLeader (#1 (Raft.stepSender (v2, 2, grant))))
      val () = checkBool "votes through step still count" (true,
        isLeader (#1 (Raft.step (#1 (Raft.step (s1, grant)), grant))))

      val () = section "acks: quorum, order and bounds"
      fun request (s, d) = #1 (Raft.step (s, Raft.ClientRequest {data = d}))
      val lead3 = List.foldl (fn (d, s) => request (s, d)) s3 ["a", "b", "c"]
      fun ack (p, m, s) =
        #1 (Raft.stepSender
              (s, p, Raft.AppendEntriesResp {term = 1, success = true, matchIdx = m}))
        handle Overflow => s3   (* a crash shows up as a wrong value below *)
      fun peer1 s =
        case List.find (fn (p, _) => p = 1) (Raft.peersStateOf s) of
            SOME (_, {nextIndex, matchIndex}) => [nextIndex, matchIndex]
          | NONE => []
      val a1 = ack (1, 1, lead3)
      val () = checkInt "ack from a stranger does not count" (0,
        Raft.commitIndexOf (ack (99, 1, a1)))
      val () = checkInt "ack from itself does not count" (0,
        Raft.commitIndexOf (ack (0, 1, a1)))
      val () = checkInt "stranger not added to peersState" (4,
        List.length (Raft.peersStateOf (ack (99, 1, a1))))
      val () = checkInt "applyAppendResp ignores a stranger" (0,
        Raft.commitIndexOf (Raft.applyAppendResp (a1, 99, 1)))
      val () = checkInt "acks 1 and 3 commit index 1" (1,
        Raft.commitIndexOf (ack (2, 3, a1)))
      val () = checkInt "acks 3 and 1 commit index 1" (1,
        Raft.commitIndexOf (ack (2, 1, ack (1, 3, lead3))))
      val () = checkInt "acks 3 and 3 commit index 3" (3,
        Raft.commitIndexOf (ack (2, 3, ack (1, 3, lead3))))
      val () = checkIntList "reordered older ack ignored" ([4, 3],
        peer1 (ack (1, 1, ack (1, 3, lead3))))
      val () = checkIntList "ack past the leader's log ignored" ([1, 0],
        peer1 (ack (1, 4, lead3)))
      val () = checkIntList "negative ack ignored" ([1, 0], peer1 (ack (1, ~5, lead3)))
      val () = checkIntList "ack at maxInt ignored" ([1, 0],
        peer1 (ack (1, 1073741823 + 1073741824, lead3)))

      val () = section "earlier-term entry is not committed by count"
      (* Node 0 holds three term-1 entries, then is elected at a later term. *)
      val (o0, _) = Raft.step (Raft.init cfg 0 [1, 2] 0w42, ae (1, 0, 0, abc, 0))
      val (o1, _) = tickUntilCandidate (o0, 10)
      val t2 = Raft.currentTermOf o1
      val (o2, beats) = Raft.stepSender
        (o1, 1, Raft.RequestVoteResp {term = t2, granted = true})
      val () = checkBool "elected with an earlier-term log" (true, isLeader o2)
      val o3 = Raft.applyAppendResp (o2, 1, 3)
      val () = checkInt "majority on a term-1 entry: no commit" (0, Raft.commitIndexOf o3)
      val o4 = Raft.applyAppendResp (request (o3, "d"), 1, 4)
      val () = checkInt "term-2 entry commits the prefix too" (4, Raft.commitIndexOf o4)

      val () = section "lagging follower catches up"
      fun rounds (0, l, f, _) = (l, f)
        | rounds (n, l, f, m) =
            let
              val (f', reply) = Raft.step (f, m)
              val (l', _) = Raft.stepSender (l, 1, List.hd reply)
              val (l'', ms) = Raft.tick cfg l'
            in rounds (n - 1, l'', f', List.hd ms) end
      val empty = Raft.init cfg 1 [0, 2] 0w9
      val (_, r0) = Raft.step (empty, List.hd beats)
      val () = checkBool "empty follower rejects, reports 0" (true, isResp (false, 0) r0)
      val (g1, h1) = rounds (3, o2, empty, List.hd beats)
      val () = checkIntList "empty follower has the whole log" ([1, 1, 1], terms h1)
      val () = checkIntList "leader records it" ([4, 3], peer1 g1)
      val (dv, _) = Raft.step (empty, ae (1, 0, 0,
                      [ent (1, 1, "a"), ent (2, 0, "q"), ent (3, 0, "r"), ent (4, 0, "s")], 0))
      val (_, h2) = rounds (5, o2, dv, List.hd beats)
      val () = checkIntList "divergent follower converges" ([1, 1, 1], terms h2)
      fun reject (m, s) =
        #1 (Raft.stepSender
              (s, 1, Raft.AppendEntriesResp {term = t2, success = false, matchIdx = m}))
      val () = checkIntList "rejection steps back at least one" ([3, 0], peer1 (reject (99, o2)))
      val () = checkIntList "nextIndex stays positive" ([1, 0],
        peer1 (reject (~7, reject (0, o2))))

      val () = section "single-node cluster"
      fun ticks (0, s) = s
        | ticks (n, s) = ticks (n - 1, #1 (Raft.tick cfg s))
      val n1 = ticks (20, Raft.init cfg 0 [] 0w42)
      val () = checkBool "elects itself" (true, isLeader n1)
      val () = checkInt "in the first term" (1, Raft.currentTermOf n1)
      val n2 = request (n1, "x")
      val () = checkInt "commits alone" (1, Raft.commitIndexOf n2)

      val () = section "a refused vote does not restart the election timer"
      val cfg5 = {clusterSize = 3, electionMin = 5, electionMax = 5, heartbeatTicks = 1}
      fun ticks5 (0, s) = s
        | ticks5 (n, s) = ticks5 (n - 1, #1 (Raft.tick cfg5 s))
      (* one entry of term 1 in the log, and four of the five ticks gone *)
      val r0 = ticks5 (4, #1 (Raft.step (Raft.init cfg5 0 [1, 2] 0w42,
                                         ae (1, 0, 0, [ent (1, 1, "a")], 0))))
      fun askVote (lastIdx, lastTm) =
        #1 (Raft.stepSender (r0, 1, Raft.RequestVote
              {term = 2, candidateId = 1, lastLogIndex = lastIdx, lastLogTerm = lastTm}))
      val refused = askVote (0, 0)
      val () = checkBool "older log: refused" (true, Raft.votedForOf refused = NONE)
      val () = checkInt "the higher term is adopted" (2, Raft.currentTermOf refused)
      val () = checkBool "the fifth tick starts an election" (true,
        isCandidate (ticks5 (1, refused)))
      val given = askVote (1, 1)
      val () = checkBool "same log: granted" (true, Raft.votedForOf given = SOME 1)
      val () = checkBool "a granted vote restarts the timer" (false,
        isCandidate (ticks5 (4, given)))
      val () = checkBool "for five ticks" (true, isCandidate (ticks5 (5, given)))
    in
      ()
    end
end
