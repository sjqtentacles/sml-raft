(* demo.sml - drives the pure Raft state machine through log operations,
   leader election, log replication, and the majority-commit rule using
   explicit, hand-built messages and a fixed number of logical ticks. No
   wall clock, no threads, no networked cluster: every value below is
   literal data constructed in this file, so output is deterministic and
   identical on every run and both compilers. *)

fun roleToString Raft.Follower = "Follower"
  | roleToString Raft.Candidate = "Candidate"
  | roleToString Raft.Leader = "Leader"

fun entryToString {index, term, data} =
  "(" ^ Int.toString index ^ "," ^ Int.toString term ^ "," ^ data ^ ")"

(* ---- RaftLog ---- *)
val () = print "RaftLog:\n"
val log0 = Raft.emptyLog
val log1 = Raft.append log0 (1, "set x=1")
val log2 = Raft.append log1 (1, "set y=2")
val log3 = Raft.append log2 (2, "set x=3")
val () = print ("  lastIndex=" ^ Int.toString (Raft.lastIndex log3)
                ^ " lastTerm=" ^ Int.toString (Raft.lastTerm log3)
                ^ " termAt(2)=" ^ Int.toString (Raft.termAt log3 2) ^ "\n")
val () = print ("  slice(1,3) = ["
                ^ String.concatWith "," (List.map entryToString (Raft.slice log3 (1, 3)))
                ^ "]\n")

val followerLog =
  Raft.fromList [{index = 1, term = 1, data = "a"},
                 {index = 2, term = 1, data = "b"},
                 {index = 3, term = 1, data = "stale"}]
val resolved = Raft.overwriteFrom followerLog 3 [{index = 3, term = 2, data = "fresh"}]
val () = print ("  overwriteFrom(3) -> ["
                ^ String.concatWith "," (List.map entryToString (Raft.toList resolved))
                ^ "]\n")

(* ---- Cluster: 3 nodes {0,1,2}; node 0 is the subject we drive. ---- *)
val cfg : Raft.config =
  {clusterSize = 3, electionMin = 2, electionMax = 4, heartbeatTicks = 2}
val () = print ("\nmajority(3) = " ^ Int.toString (Raft.majority 3) ^ "\n")

val s0 = Raft.init cfg 0 [1, 2] 0w42
val () = print ("Node 0 init: role=" ^ roleToString (Raft.roleOf s0)
                ^ " term=" ^ Int.toString (Raft.currentTermOf s0) ^ "\n")

(* Advance the logical clock a fixed 4 ticks (>= electionMax), collecting
   every message emitted along the way. *)
fun driveTicks s 0 = (s, [])
  | driveTicks s n =
      let
        val (s1, msgs) = Raft.tick cfg s
        val (s2, rest) = driveTicks s1 (n - 1)
      in (s2, msgs @ rest) end

val (s1, rvMsgs) = driveTicks s0 4
val () = print ("After 4 logical ticks: role=" ^ roleToString (Raft.roleOf s1)
                ^ " term=" ^ Int.toString (Raft.currentTermOf s1)
                ^ " votedFor=" ^ (case Raft.votedForOf s1 of SOME v => Int.toString v | NONE => "-")
                ^ " RequestVotes-emitted=" ^ Int.toString (List.length rvMsgs) ^ "\n")

(* ---- One peer's vote already reaches majority(3)=2 (self + 1 peer):
   Leader with initial heartbeats to every peer. ---- *)
val (s2, hbMsgs) = Raft.stepSender
  (s1, 1, Raft.RequestVoteResp {term = Raft.currentTermOf s1, granted = true})
val () = print ("After 1 vote from peer 1 (majority reached): role="
                ^ roleToString (Raft.roleOf s2)
                ^ " heartbeats-emitted=" ^ Int.toString (List.length hbMsgs) ^ "\n")
val (s3, _) = Raft.stepSender
  (s2, 2, Raft.RequestVoteResp {term = Raft.currentTermOf s2, granted = true})

(* ---- Client command appended at the leader's term. ---- *)
val (s4, clientMsgs) = Raft.step (s3, Raft.ClientRequest {data = "cmd1"})
val () =
  case clientMsgs of
      [Raft.ClientResp {index, ok}] =>
        print ("Client request 'cmd1' -> index=" ^ Int.toString index
              ^ " ok=" ^ Bool.toString ok ^ "\n")
    | _ => print "Client request 'cmd1' -> unexpected response\n"

(* ---- Majority commit rule: commitIndex advances only once a majority of
   peers ack an entry from the leader's own term. ---- *)
val s5 = Raft.applyAppendResp (s4, 1, 1)
val () = print ("commitIndex after 1 ack  = " ^ Int.toString (Raft.commitIndexOf s5) ^ "\n")
val s6 = Raft.applyAppendResp (s5, 2, 1)
val () = print ("commitIndex after 2 acks = " ^ Int.toString (Raft.commitIndexOf s6)
                ^ " (majority reached)\n")
val () = print ("peersState = ["
                ^ String.concatWith ","
                    (List.map (fn (p, {nextIndex, matchIndex}) =>
                                 "(" ^ Int.toString p ^ ":next=" ^ Int.toString nextIndex
                                 ^ ",match=" ^ Int.toString matchIndex ^ ")")
                               (Raft.peersStateOf s6))
                ^ "]\n")

(* ---- A higher-term RequestVote reverts a Leader to Follower. ---- *)
val (s7, _) = Raft.step (s6, Raft.RequestVote
  {term = Raft.currentTermOf s6 + 1, candidateId = 1,
   lastLogIndex = 1, lastLogTerm = Raft.currentTermOf s6})
val () = print ("\nHigher-term RequestVote from peer 1 -> role="
                ^ roleToString (Raft.roleOf s7)
                ^ " term=" ^ Int.toString (Raft.currentTermOf s7) ^ "\n")
