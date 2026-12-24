--------------------------- MODULE NotifyFanout ---------------------------
(* daemon/notify.go: scheduleNotify fan-outs for one content key, run at the
   same time from the Run main loop and from pullFromSession goroutines;
   notifyTracker claim / confirm / release; onNotify's mark; seen TTL expiry. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Fanouts,                \* concurrent scheduleNotify calls for the same key
    Sessions,               \* d.mesh.Sessions()
    MaxParallel,            \* maxParallelNotifies
    G_ClaimChecksInflight,  \* claim: if seen || inflight { continue }
    G_BatchAddBeforeGo,     \* batchWG.Add(1) before d.notifyWG.Go
    G_SemAcquire,           \* select { case sem <- struct{}{}: defer <-sem }
    G_SuccessOnlyOnNil,     \* if err := d.notifySession(...); err != nil { return }
    G_ReleaseOnFailure      \* if !anyOK.Load() { claim.release() }

VARIABLES
    seen,       \* key in t.seen
    inflight,   \* key in t.inflight
    fan,        \* per fan-out: idle, spawned, skipped, done
    claimed,    \* per fan-out: claim.hints holds the key
    snd,        \* per fan-out and session: none, spawned, sem, sending, done
    batch,      \* per fan-out: batchWG counter
    anyOK,      \* per fan-out
    delivered,  \* per fan-out: some notifySession returned nil
    sem,        \* per fan-out: tokens in sem
    cancelled,
    remoteMarks,\* onNotify marks done (bounded)
    badSeen     \* confirm marked the key seen although no peer got it

vars == <<seen, inflight, fan, claimed, snd, batch, anyOK, delivered, sem, cancelled, remoteMarks, badSeen>>

Init ==
    /\ seen = FALSE /\ inflight = FALSE
    /\ fan = [f \in Fanouts |-> "idle"]
    /\ claimed = [f \in Fanouts |-> FALSE]
    /\ snd = [f \in Fanouts |-> [s \in Sessions |-> "none"]]
    /\ batch = [f \in Fanouts |-> 0]
    /\ anyOK = [f \in Fanouts |-> FALSE]
    /\ delivered = [f \in Fanouts |-> FALSE]
    /\ sem = [f \in Fanouts |-> 0]
    /\ cancelled = FALSE
    /\ remoteMarks = 0
    /\ badSeen = FALSE

SendersDone(f) == \A s \in Sessions : snd[f][s] \in {"none", "done"}
Active(f) == claimed[f] /\ (fan[f] = "spawned" \/ ~SendersDone(f))

\* scheduleNotify up to the spawn loop: ctx check, claim under t.mu, then
\* one notifyWG goroutine per session and the release watcher.
Schedule(f) ==
    /\ fan[f] = "idle"
    /\ IF cancelled \/ seen \/ (G_ClaimChecksInflight /\ inflight)
       THEN /\ fan' = [fan EXCEPT ![f] = "skipped"]
            /\ UNCHANGED <<inflight, claimed, snd, batch>>
       ELSE /\ inflight' = TRUE
            /\ claimed' = [claimed EXCEPT ![f] = TRUE]
            /\ snd' = [snd EXCEPT ![f] = [s \in Sessions |-> "spawned"]]
            /\ batch' = [batch EXCEPT ![f] = IF G_BatchAddBeforeGo THEN Cardinality(Sessions) ELSE 0]
            /\ fan' = [fan EXCEPT ![f] = "spawned"]
    /\ UNCHANGED <<seen, anyOK, delivered, sem, cancelled, remoteMarks, badSeen>>

\* Sender goroutine starts: (batchWG.Add if it moved inside), ctx check.
SenderStart(f, s) ==
    /\ snd[f][s] = "spawned"
    /\ batch' = [batch EXCEPT ![f] = IF G_BatchAddBeforeGo THEN @ ELSE @ + 1]
    /\ snd' = [snd EXCEPT ![f][s] = "sem"]
    /\ UNCHANGED <<seen, inflight, fan, claimed, anyOK, delivered, sem, cancelled, remoteMarks, badSeen>>

SenderAcquire(f, s) ==
    /\ snd[f][s] = "sem"
    /\ IF cancelled
       THEN /\ snd' = [snd EXCEPT ![f][s] = "done"]
            /\ batch' = [batch EXCEPT ![f] = @ - 1]
            /\ UNCHANGED sem
       ELSE /\ (G_SemAcquire => sem[f] < MaxParallel)
            /\ sem' = [sem EXCEPT ![f] = IF G_SemAcquire THEN @ + 1 ELSE @]
            /\ snd' = [snd EXCEPT ![f][s] = "sending"]
            /\ UNCHANGED batch
    /\ UNCHANGED <<seen, inflight, fan, claimed, anyOK, delivered, cancelled, remoteMarks, badSeen>>

\* notifySession returns; on success anyOK.Store(true) and claim.confirm().
SenderFinish(f, s) ==
    /\ snd[f][s] = "sending"
    /\ \E ok \in BOOLEAN :
         LET treatOK == ok \/ ~G_SuccessOnlyOnNil
             deliv == delivered[f] \/ ok
         IN /\ delivered' = [delivered EXCEPT ![f] = deliv]
            /\ IF treatOK
               THEN /\ anyOK' = [anyOK EXCEPT ![f] = TRUE]
                    /\ seen' = TRUE
                    /\ inflight' = FALSE
                    /\ badSeen' = (badSeen \/ ~deliv)
               ELSE UNCHANGED <<anyOK, seen, inflight, badSeen>>
    /\ sem' = [sem EXCEPT ![f] = IF G_SemAcquire THEN @ - 1 ELSE @]
    /\ batch' = [batch EXCEPT ![f] = @ - 1]
    /\ snd' = [snd EXCEPT ![f][s] = "done"]
    /\ UNCHANGED <<fan, claimed, cancelled, remoteMarks>>

\* Watcher: batchWG.Wait(); if !anyOK.Load() { claim.release() }.
Watcher(f) ==
    /\ fan[f] = "spawned" /\ batch[f] = 0
    /\ inflight' = IF G_ReleaseOnFailure /\ ~anyOK[f] THEN FALSE ELSE inflight
    /\ fan' = [fan EXCEPT ![f] = "done"]
    /\ UNCHANGED <<seen, claimed, snd, batch, anyOK, delivered, sem, cancelled, remoteMarks, badSeen>>

\* onNotify when the local node already has the content: notifySeen.mark.
RemoteMark ==
    /\ remoteMarks < 1
    /\ remoteMarks' = remoteMarks + 1
    /\ seen' = TRUE /\ inflight' = FALSE
    /\ UNCHANGED <<fan, claimed, snd, batch, anyOK, delivered, sem, cancelled, badSeen>>

\* t.lock() drops seen entries older than notifySeenTTL (10 min). notifySession
\* times out after 15 s, so no fan-out for the key is still running then.
SeenExpire ==
    /\ seen /\ \A f \in Fanouts : ~Active(f)
    /\ seen' = FALSE
    /\ UNCHANGED <<inflight, fan, claimed, snd, batch, anyOK, delivered, sem, cancelled, remoteMarks, badSeen>>

Cancel ==
    /\ ~cancelled /\ cancelled' = TRUE
    /\ UNCHANGED <<seen, inflight, fan, claimed, snd, batch, anyOK, delivered, sem, remoteMarks, badSeen>>

Quiet == \A f \in Fanouts : fan[f] \in {"skipped", "done"} /\ SendersDone(f)

Done == Quiet /\ UNCHANGED vars

Next ==
    \/ \E f \in Fanouts :
         \/ Schedule(f) \/ Watcher(f)
         \/ \E s \in Sessions : SenderStart(f, s) \/ SenderAcquire(f, s) \/ SenderFinish(f, s)
    \/ RemoteMark \/ SeenExpire \/ Cancel
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == \A f \in Fanouts : batch[f] \in 0..Cardinality(Sessions) /\ sem[f] \in 0..MaxParallel

\* At most MaxParallel notifySession calls run at once for one fan-out.
SemBound == \A f \in Fanouts :
    Cardinality({s \in Sessions : snd[f][s] = "sending"}) <= MaxParallel

\* Two fan-outs never send the same key at the same time.
NoConcurrentDuplicate == \A f, g \in Fanouts : (f # g /\ Active(f)) => ~Active(g)

\* When every goroutine has finished, the key is not left in t.inflight.
NoStuckInflight == Quiet => ~inflight

\* The local fan-out marks the key seen only after some peer got it.
SeenOnlyIfDelivered == ~badSeen
=============================================================================
