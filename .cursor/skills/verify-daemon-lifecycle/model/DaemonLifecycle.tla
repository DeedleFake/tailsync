-------------------------- MODULE DaemonLifecycle --------------------------
(* daemon/run.go Run: the main select loop, the fs watch goroutine, the pull
   goroutine, peer stream handlers (onPeerStream), notify goroutines, the
   needReconcile and needPull signals, and the deferred shutdown sequence. *)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxFires,                     \* watch debounce firings
    MaxHandlers,                  \* onPeerStream calls
    MaxNotifies,                  \* scheduleNotify fan-outs
    G_SignalBuffered,             \* newSignal: make(chan struct{}, 1)
    G_SignalNonBlocking,          \* signal.request: select { case s <- ...: default: }
    G_CloseMeshBeforeStreamWait,  \* defer: d.closeMesh(); d.streamWG.Wait()
    G_PullWaitBeforeNotifyWait,   \* defer: d.pullWG.Wait(); d.notifyWG.Wait()
    G_RootCloseLast               \* defer: d.notifyWG.Wait(); d.closeNetworkBackend(); root.Close()

Cap == IF G_SignalBuffered THEN 1 ELSE 0

S1 == IF G_CloseMeshBeforeStreamWait THEN <<"closeMesh", "streamWait">> ELSE <<"streamWait", "closeMesh">>
S2 == IF G_PullWaitBeforeNotifyWait THEN <<"pullWait", "notifyWait">> ELSE <<"notifyWait", "pullWait">>
Defers ==
    IF G_RootCloseLast
    THEN <<"stopWatch">> \o S1 \o S2 \o <<"closeNet", "rootClose">>
    ELSE <<"stopWatch", "rootClose">> \o S1 \o S2 \o <<"closeNet">>

VARIABLES
    cancelled,
    main,       \* loop, reconciling, schedNotify, spawnNotify, defer, done
    dstep,      \* index into Defers while main = "defer"
    recTok,     \* tokens buffered in needReconcile
    pullTok,    \* tokens buffered in needPull
    wst,        \* watch goroutine: run, sending (blocked in request), exited
    fires,
    pst,        \* pull goroutine: wait, check, use, pulling, schedNotify, spawnNotify, exited
    hst,        \* stream handler: none, active, sending (blocked in requestPull), done
    hspawned,
    mesh,       \* d.mesh: open, closing (Manager.Close running), nil
    nActive,    \* running notify goroutines
    nSpawned,
    waitBegan,  \* WaitGroups whose Wait has started: subset of {stream, pull, notify}
    rootClosed,
    lostRec, lostPull, addAfterWait, meshRace, nilDeref

vars == <<cancelled, main, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned,
          mesh, nActive, nSpawned, waitBegan, rootClosed,
          lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

Init ==
    /\ cancelled = FALSE
    /\ main = "loop" /\ dstep = 0
    /\ recTok = 0 /\ pullTok = Cap   \* Run calls d.requestPull() before the loop
    /\ wst = "run" /\ fires = 0
    /\ pst = "wait"
    /\ hst = "none" /\ hspawned = 0
    /\ mesh = "open"
    /\ nActive = 0 /\ nSpawned = 0
    /\ waitBegan = {}
    /\ rootClosed = FALSE
    /\ lostRec = FALSE /\ lostPull = FALSE /\ addAfterWait = FALSE
    /\ meshRace = FALSE /\ nilDeref = FALSE

Cancel ==
    /\ ~cancelled /\ cancelled' = TRUE
    /\ UNCHANGED <<main, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

-----------------------------------------------------------------------------
\* signal.request() on needReconcile from the watch goroutine.
\* A request is lost when nothing buffers it and the main loop is not
\* waiting in its select.
WatchFire ==
    /\ wst = "run" /\ fires < MaxFires
    /\ fires' = fires + 1
    /\ IF recTok < Cap
       THEN /\ recTok' = recTok + 1 /\ UNCHANGED <<wst, lostRec, main>>
       ELSE IF recTok = 0 /\ main = "loop"
       THEN /\ main' = "reconciling" /\ UNCHANGED <<recTok, wst, lostRec>>
       ELSE IF G_SignalNonBlocking
       THEN /\ lostRec' = (lostRec \/ (recTok = 0 /\ ~cancelled))
            /\ UNCHANGED <<recTok, wst, main>>
       ELSE /\ wst' = "sending" /\ UNCHANGED <<recTok, lostRec, main>>
    /\ UNCHANGED <<cancelled, dstep, pullTok, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostPull, addAfterWait, meshRace, nilDeref>>

\* Blocking send completes when the main loop receives.
WatchSendDone ==
    /\ wst = "sending" /\ main = "loop" /\ recTok = 0
    /\ wst' = "run" /\ main' = "reconciling"
    /\ UNCHANGED <<cancelled, dstep, recTok, pullTok, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

-----------------------------------------------------------------------------
\* Main loop select.
MainReconcile ==   \* case <-needReconcile, or case <-scanTick.C
    /\ main = "loop"
    /\ \/ recTok > 0 /\ recTok' = recTok - 1
       \/ UNCHANGED recTok
    /\ main' = "reconciling"
    /\ UNCHANGED <<cancelled, dstep, pullTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

MainReconcileDone == \* reconcile ran under the root; changed or not
    /\ main = "reconciling"
    /\ main' \in {"loop", "schedNotify"}
    /\ UNCHANGED <<cancelled, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

\* scheduleNotify: ctx check, then d.notifyWG.Go per session.
MainSchedNotify ==
    /\ main = "schedNotify"
    /\ main' = IF cancelled \/ nSpawned >= MaxNotifies THEN "loop" ELSE "spawnNotify"
    /\ UNCHANGED <<cancelled, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

MainSpawnNotify ==
    /\ main = "spawnNotify"
    /\ nActive' = nActive + 1 /\ nSpawned' = nSpawned + 1
    /\ addAfterWait' = (addAfterWait \/ "notify" \in waitBegan)
    /\ main' = "loop"
    /\ UNCHANGED <<cancelled, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, waitBegan, rootClosed, lostRec, lostPull, meshRace, nilDeref>>

MainSyncTick ==    \* case <-syncTick.C: d.requestPull()
    /\ main = "loop" /\ pullTok < Cap
    /\ pullTok' = pullTok + 1
    /\ UNCHANGED <<cancelled, main, dstep, recTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

MainExit ==        \* case <-ctx.Done(): shutdown save, return; defers run
    /\ main = "loop" /\ cancelled
    /\ main' = "defer" /\ dstep' = 1
    /\ UNCHANGED <<cancelled, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

\* One deferred step. Waits block until their goroutines are gone.
Step == Defers[dstep]
Next1 == IF dstep = Len(Defers) THEN "done" ELSE "defer"
Advance == main' = Next1 /\ dstep' = IF dstep = Len(Defers) THEN 0 ELSE dstep + 1

MainDefer ==
    /\ main = "defer"
    /\ CASE Step = "stopWatch" ->
              /\ wst = "run" \/ wst = "exited"
              /\ wst' = "exited" /\ Advance
              /\ UNCHANGED <<mesh, waitBegan, rootClosed>>
         [] Step = "closeMesh" /\ mesh = "open" ->
              /\ mesh' = "closing"
              /\ UNCHANGED <<main, dstep, wst, waitBegan, rootClosed>>
         [] Step = "closeMesh" /\ mesh = "closing" ->
              \* Manager.Close returns only after every session closed and its
              \* stream handlers returned (verify-peer-session).
              /\ hst \in {"none", "done"}
              /\ mesh' = "nil" /\ Advance
              /\ UNCHANGED <<wst, waitBegan, rootClosed>>
         [] Step = "streamWait" ->
              /\ waitBegan' = waitBegan \cup {"stream"}
              /\ IF hst \in {"none", "done"} THEN Advance ELSE UNCHANGED <<main, dstep>>
              /\ UNCHANGED <<wst, mesh, rootClosed>>
         [] Step = "pullWait" ->
              /\ waitBegan' = waitBegan \cup {"pull"}
              /\ IF pst = "exited" THEN Advance ELSE UNCHANGED <<main, dstep>>
              /\ UNCHANGED <<wst, mesh, rootClosed>>
         [] Step = "notifyWait" ->
              /\ waitBegan' = waitBegan \cup {"notify"}
              /\ IF nActive = 0 THEN Advance ELSE UNCHANGED <<main, dstep>>
              /\ UNCHANGED <<wst, mesh, rootClosed>>
         [] Step = "closeNet" ->
              /\ mesh' = "nil" /\ Advance
              /\ UNCHANGED <<wst, waitBegan, rootClosed>>
         [] Step = "rootClose" ->
              /\ rootClosed' = TRUE /\ Advance
              /\ UNCHANGED <<wst, mesh, waitBegan>>
    /\ (main' # main \/ dstep' # dstep \/ mesh' # mesh \/ waitBegan' # waitBegan)
    /\ UNCHANGED <<cancelled, recTok, pullTok, fires, pst, hst, hspawned, nActive, nSpawned, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

-----------------------------------------------------------------------------
\* Pull goroutine: select { case <-ctx.Done(): return; case <-d.needPull: }
\* then pullPeers: if d.mesh == nil { return }; d.mesh.Sessions(); pull; scheduleNotify.
PullExit ==
    /\ pst = "wait" /\ cancelled
    /\ pst' = "exited"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

PullWake ==
    /\ pst = "wait" /\ pullTok > 0
    /\ pullTok' = pullTok - 1 /\ pst' = "check"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

PullCheckMesh ==   \* if d.mesh == nil
    /\ pst = "check"
    /\ meshRace' = (meshRace \/ mesh # "open")
    /\ pst' = IF mesh = "nil" THEN "wait" ELSE "use"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, nilDeref>>

PullUseMesh ==     \* d.mesh.Sessions()
    /\ pst = "use"
    /\ meshRace' = (meshRace \/ mesh # "open")
    /\ nilDeref' = (nilDeref \/ mesh = "nil")
    /\ pst' \in {"wait", "pulling"}
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait>>

PullDone ==        \* pullFromSession used d.root; then scheduleNotify(acquired)
    /\ pst = "pulling"
    /\ pst' \in {"wait", "schedNotify"}
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

PullSchedNotify ==
    /\ pst = "schedNotify"
    /\ pst' = IF cancelled \/ nSpawned >= MaxNotifies THEN "wait" ELSE "spawnNotify"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

PullSpawnNotify ==
    /\ pst = "spawnNotify"
    /\ nActive' = nActive + 1 /\ nSpawned' = nSpawned + 1
    /\ addAfterWait' = (addAfterWait \/ "notify" \in waitBegan)
    /\ pst' = "wait"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hst, hspawned, mesh, waitBegan, rootClosed, lostRec, lostPull, meshRace, nilDeref>>

NotifyEnd ==
    /\ nActive > 0 /\ nActive' = nActive - 1
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, pst, hst, hspawned, mesh, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

-----------------------------------------------------------------------------
\* onPeerStream: d.streamWG.Add(1) inside the handler, serve or onNotify.
HandlerStart ==
    /\ hst \in {"none", "done"} /\ hspawned < MaxHandlers /\ mesh = "open"
    /\ hst' = "active" /\ hspawned' = hspawned + 1
    /\ addAfterWait' = (addAfterWait \/ "stream" \in waitBegan)
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, pst, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, meshRace, nilDeref>>

\* onNotify -> requestPull, as WatchFire.
HandlerRequestPull ==
    /\ hst = "active"
    /\ IF pullTok < Cap
       THEN /\ pullTok' = pullTok + 1 /\ hst' = "done" /\ UNCHANGED <<lostPull, pst>>
       ELSE IF pullTok = 0 /\ pst = "wait"
       THEN /\ pst' = "check" /\ hst' = "done" /\ UNCHANGED <<pullTok, lostPull>>
       ELSE IF G_SignalNonBlocking
       THEN /\ lostPull' = (lostPull \/ (pullTok = 0 /\ ~cancelled))
            /\ hst' = "done" /\ UNCHANGED <<pullTok, pst>>
       ELSE /\ hst' = "sending" /\ UNCHANGED <<pullTok, lostPull, pst>>
    /\ UNCHANGED <<cancelled, main, dstep, recTok, wst, fires, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, addAfterWait, meshRace, nilDeref>>

HandlerSendDone ==
    /\ hst = "sending" /\ pst = "wait" /\ pullTok = 0
    /\ hst' = "done" /\ pst' = "check"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

HandlerServe ==    \* serveMsg reads d.root, then returns
    /\ hst = "active"
    /\ hst' = "done"
    /\ UNCHANGED <<cancelled, main, dstep, recTok, pullTok, wst, fires, pst, hspawned, mesh, nActive, nSpawned, waitBegan, rootClosed, lostRec, lostPull, addAfterWait, meshRace, nilDeref>>

-----------------------------------------------------------------------------
Finished ==
    /\ main = "done" /\ pst = "exited" /\ wst = "exited"
    /\ hst \in {"none", "done"} /\ nActive = 0

Done == Finished /\ UNCHANGED vars

Next ==
    \/ Cancel
    \/ WatchFire \/ WatchSendDone
    \/ MainReconcile \/ MainReconcileDone \/ MainSchedNotify \/ MainSpawnNotify
    \/ MainSyncTick \/ MainExit \/ MainDefer
    \/ PullExit \/ PullWake \/ PullCheckMesh \/ PullUseMesh \/ PullDone
    \/ PullSchedNotify \/ PullSpawnNotify \/ NotifyEnd
    \/ HandlerStart \/ HandlerRequestPull \/ HandlerSendDone \/ HandlerServe
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ recTok \in 0..1 /\ pullTok \in 0..1
    /\ nActive \in 0..(MaxNotifies + 1)   \* two callers may pass the bound check at once

\* A change the watcher reports while the main loop is busy still causes a
\* later reconcile.
NoLostWatchEvent == ~lostRec

\* A pull request (inbound notify, sync tick) while a pull runs still causes
\* a later pull.
NoLostPullRequest == ~lostPull

\* No WaitGroup gets Add after its Wait in Run's defer started.
NoAddAfterWait == ~addAfterWait

\* d.root is not used after root.Close.
NoRootUseAfterClose ==
    rootClosed =>
        /\ main \notin {"reconciling"}
        /\ pst # "pulling"
        /\ hst \notin {"active", "sending"}

\* The pull goroutine does not read d.mesh while or after closeMesh sets it to nil.
NoMeshUseAfterClose == ~meshRace

\* The pull goroutine never calls Sessions() on a nil d.mesh.
NoNilMeshDeref == ~nilDeref
=============================================================================
