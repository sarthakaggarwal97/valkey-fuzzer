-------------------- MODULE ack_on_handoff --------------------
(* Mutation of model.tla: the replies leave when aof_buf is handed to the   *)
(* bio thread (tryOffloadAofFlushToBio), not when the thread's write and    *)
(* fsync land and the main thread reaps them (processAofBioFlushResult,     *)
(* notifyReplyBlockingProgress), so a kill while the write is in flight     *)
(* loses writes the clients saw.                                            *)
EXTENDS model

MutantOffloadFlush ==
    /\ done = "none"
    /\ buf # <<>>
    /\ inflight = <<>>
    /\ cur # 0
    /\ inflight' = buf
    /\ inflightFile' = cur
    /\ ackedOn' = IF state = "on" THEN ackedOn \cup Range(buf) ELSE ackedOn
    /\ buf' = <<>>
    /\ UNCHANGED <<data, state, present, content, man, cur, child, snap, done, newBase, rdb, next,
                   writes, crashes, switches, rewrites>>

\* The landing and the reap, with nothing left to release.
MutantOffloadDone ==
    /\ inflight # <<>>
    /\ content' = [content EXCEPT ![inflightFile] = @ \o inflight]
    /\ inflight' = <<>>
    /\ inflightFile' = 0
    /\ UNCHANGED <<data, buf, state, present, man, cur, child, snap, done, newBase, rdb, next,
                   ackedOn, writes, crashes, switches, rewrites>>

MutantNext ==
    \/ Write \/ Flush \/ MutantOffloadFlush \/ MutantOffloadDone
    \/ StartRewrite \/ RenameBase \/ PersistManifest \/ DeleteHistory \/ RewriteFails
    \/ StopAof \/ StartAof \/ StartSave \/ SaveDone \/ Crash
    \/ Idle

MutantSpec == Init /\ [][MutantNext]_vars
=============================================================================
