-------------------- MODULE flush_skips_inflight --------------------
(* Mutation of model.tla: the forced flush at a rewrite's start writes      *)
(* aof_buf without first draining the offloaded write still on the bio      *)
(* thread (bioDrainWorker in flushAppendOnlyFile(1)), so a later write      *)
(* reaches the incremental file while an earlier one is still in flight,    *)
(* and the file's writes are out of order.                                  *)
EXTENDS model

MutantStartRewrite ==
    /\ state # "off"
    /\ child = "none"
    /\ rewrites < MaxRewrites
    /\ next < MaxFiles
    /\ Flushed
    /\ present' = present \cup {next + 1}
    /\ man' = IF state = "on" THEN [man EXCEPT !.incrs = Append(@, next + 1)] ELSE man
    /\ cur' = next + 1
    /\ next' = next + 1
    /\ child' = "aof"
    /\ snap' = data
    /\ rewrites' = rewrites + 1
    /\ UNCHANGED <<data, state, done, newBase, rdb, inflight, inflightFile, writes, crashes, switches>>

MutantNext ==
    \/ Write \/ Flush \/ OffloadFlush \/ OffloadDone
    \/ MutantStartRewrite \/ RenameBase \/ PersistManifest \/ DeleteHistory \/ RewriteFails
    \/ StopAof \/ StartAof \/ StartSave \/ SaveDone \/ Crash
    \/ Idle

MutantSpec == Init /\ [][MutantNext]_vars
=============================================================================
