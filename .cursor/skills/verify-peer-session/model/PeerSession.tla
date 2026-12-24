---------------------------- MODULE PeerSession ----------------------------
(* Session close, the stream-handler gate, Roster ownership, and Manager
   install/activate/discard/Close in internal/peer, for one remote node id.
   Every action names the Go function whose step it is. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Sess,                 \* sessions that handshakes may create for one remote node id
    MaxStreams,           \* inbound streams each session may accept
    NULL,
    G_SpawnChecksClosed,  \* session.go spawnStreamHandler: closed check under s.mu
    G_RemoveIfCurrent,    \* roster.go RemoveIfCurrent: identity check before delete
    G_ActivateChecksCtx   \* manager.go activateIfCurrent: runCtx.Err() check

VARIABLES
    roster,     \* Roster.sessions[nodeID]
    inst,       \* install goroutine pc per session (handleInbound or dialAndInstall)
    victim,     \* the session that Install replaced, per installer
    doomed,     \* a goroutine has committed to close the session
    closing,    \* Close has been called on the session
    unhealthy,  \* Invalidate marked the session unhealthy
    cpc,        \* Close pc: open, cancelled, waiting, callback, done
    onClose,    \* s.onClose is m.onSessionClose (TRUE) or nil (FALSE)
    armed,      \* Close captured a non-nil onClose
    serving,    \* startServe ran
    pending,    \* streams the accept loop holds, not yet in spawnStreamHandler
    handlers,   \* running stream handlers (s.streamWG count)
    accepted,   \* streams accepted so far
    mgr,        \* Manager: running, cancelled, closingAll, waitingWG, closed
    closeAllQ   \* sessions that Roster.CloseAll took

vars == <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed,
          serving, pending, handlers, accepted, mgr, closeAllQ>>

Closed(s)  == cpc[s] # "open"
Healthy(s) == ~unhealthy[s] /\ ~Closed(s)
\* Roster.Get filters closed sessions.
Get == IF roster # NULL /\ ~Closed(roster) THEN roster ELSE NULL
RemoveIfCurrent(s) == IF ~G_RemoveIfCurrent \/ roster = s THEN NULL ELSE roster
Created(s) == inst[s] \notin {"idle", "hs", "hsFailed"}

Init ==
    /\ roster = NULL
    /\ inst = [s \in Sess |-> "idle"]
    /\ victim = [s \in Sess |-> NULL]
    /\ doomed = [s \in Sess |-> FALSE]
    /\ closing = [s \in Sess |-> FALSE]
    /\ unhealthy = [s \in Sess |-> FALSE]
    /\ cpc = [s \in Sess |-> "open"]
    /\ onClose = [s \in Sess |-> TRUE]
    /\ armed = [s \in Sess |-> FALSE]
    /\ serving = [s \in Sess |-> FALSE]
    /\ pending = [s \in Sess |-> 0]
    /\ handlers = [s \in Sess |-> 0]
    /\ accepted = [s \in Sess |-> 0]
    /\ mgr = "running"
    /\ closeAllQ = {}

SetInst(s, pc) == inst' = [inst EXCEPT ![s] = pc]

\* acceptLoop / discovery tick start a handshake goroutine (tracked by m.wg).
StartHandshake(s) ==
    /\ mgr = "running" /\ inst[s] = "idle"
    /\ SetInst(s, "hs")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

HandshakeFails(s) ==
    /\ inst[s] = "hs"
    /\ SetInst(s, "hsFailed")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* Roster.Install, under r.mu. A healthy current session may be kept
\* (preferNewSession false) or replaced (preferNewSession true).
InstallKeepsCurrent(s) ==
    /\ inst[s] = "hs" /\ roster # NULL /\ Healthy(roster)
    /\ SetInst(s, "rejClear")
    /\ doomed' = [doomed EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<roster, victim, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

InstallReplaces(s) ==
    /\ inst[s] = "hs"
    /\ roster' = s
    /\ victim' = [victim EXCEPT ![s] = roster]
    /\ doomed' = IF roster # NULL THEN [doomed EXCEPT ![roster] = TRUE] ELSE doomed
    /\ SetInst(s, IF roster = NULL THEN "act1" ELSE "replClear")
    /\ UNCHANGED <<closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* Roster.Install after unlock: cur.setOnClose(nil); cur.Close().
ReplacedClearOnClose(s) ==
    /\ inst[s] = "replClear"
    /\ onClose' = [onClose EXCEPT ![victim[s]] = FALSE]
    /\ SetInst(s, "replClose")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

ReplacedClose(s) ==
    /\ inst[s] = "replClose"
    /\ closing' = [closing EXCEPT ![victim[s]] = TRUE]
    /\ SetInst(s, "replWait")
    /\ UNCHANGED <<roster, victim, doomed, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

ReplacedClosed(s) ==
    /\ inst[s] = "replWait" /\ cpc[victim[s]] = "done"
    /\ SetInst(s, "act1")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* installAndActivate when Install returns false: sess.setOnClose(nil); sess.Close().
RejectedClearOnClose(s) ==
    /\ inst[s] = "rejClear"
    /\ onClose' = [onClose EXCEPT ![s] = FALSE]
    /\ SetInst(s, "rejClose")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

RejectedClose(s) ==
    /\ inst[s] = "rejClose"
    /\ closing' = [closing EXCEPT ![s] = TRUE]
    /\ SetInst(s, "rejWait")
    /\ UNCHANGED <<roster, victim, doomed, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

RejectedClosed(s) ==
    /\ inst[s] = "rejWait" /\ cpc[s] = "done"
    /\ SetInst(s, "failed")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* activateIfCurrent: first stillCurrent check.
ActivateCheckCurrent(s) ==
    /\ inst[s] = "act1"
    /\ SetInst(s, IF Get = s THEN "act2" ELSE "disc1")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* activateIfCurrent: runCtx.Err() / sess.Closed() check, then startServe and startHeartbeat.
ActivateStartServe(s) ==
    /\ inst[s] = "act2"
    /\ IF (G_ActivateChecksCtx /\ mgr # "running") \/ Closed(s)
         THEN /\ SetInst(s, "disc1")
              /\ UNCHANGED serving
         ELSE /\ SetInst(s, "act3")
              /\ serving' = [serving EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, pending, handlers, accepted, mgr, closeAllQ>>

\* activateIfCurrent: final stillCurrent / Closed check.
ActivateRecheck(s) ==
    /\ inst[s] = "act3"
    /\ SetInst(s, IF Get = s /\ ~Closed(s) THEN "ok" ELSE "disc1")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* discardSession: setOnClose(nil); RemoveIfCurrent; Close.
DiscardClearOnClose(s) ==
    /\ inst[s] = "disc1"
    /\ onClose' = [onClose EXCEPT ![s] = FALSE]
    /\ doomed' = [doomed EXCEPT ![s] = TRUE]
    /\ SetInst(s, "disc2")
    /\ UNCHANGED <<roster, victim, closing, unhealthy, cpc, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

DiscardRemove(s) ==
    /\ inst[s] = "disc2"
    /\ roster' = RemoveIfCurrent(s)
    /\ SetInst(s, "disc3")
    /\ UNCHANGED <<victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

DiscardClose(s) ==
    /\ inst[s] = "disc3"
    /\ closing' = [closing EXCEPT ![s] = TRUE]
    /\ SetInst(s, "disc4")
    /\ UNCHANGED <<roster, victim, doomed, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

DiscardClosed(s) ==
    /\ inst[s] = "disc4" /\ cpc[s] = "done"
    /\ SetInst(s, "failed")
    /\ UNCHANGED <<roster, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* Heartbeat failure (Invalidate) or remote close (accept loop exits, defer s.Close()).
ConnFails(s) ==
    /\ serving[s] /\ ~closing[s]
    /\ unhealthy' = [unhealthy EXCEPT ![s] = TRUE]
    /\ closing' = [closing EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<roster, inst, victim, doomed, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* startServe's context.AfterFunc(ctx, serveCancel) fires after Manager cancel;
\* the accept loop exits and calls s.Close().
ServeCtxDone(s) ==
    /\ serving[s] /\ ~closing[s] /\ mgr # "running"
    /\ closing' = [closing EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<roster, inst, victim, doomed, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* Session.Close inside closeOnce.
CloseMarkClosed(s) ==   \* under s.mu: closed, healthy=false, take onClose
    /\ closing[s] /\ cpc[s] = "open"
    /\ cpc' = [cpc EXCEPT ![s] = "cancelled"]
    /\ armed' = [armed EXCEPT ![s] = onClose[s]]
    /\ onClose' = [onClose EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, serving, pending, handlers, accepted, mgr, closeAllQ>>

CloseCancelServe(s) ==  \* serveCancel(); qconn.CloseWithError
    /\ cpc[s] = "cancelled"
    /\ cpc' = [cpc EXCEPT ![s] = "waiting"]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

CloseWaitHandlers(s) == \* s.streamWG.Wait()
    /\ cpc[s] = "waiting" /\ handlers[s] = 0
    /\ cpc' = [cpc EXCEPT ![s] = "callback"]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

CloseCallback(s) ==     \* onClose(s) = m.onSessionClose -> roster.RemoveIfCurrent
    /\ cpc[s] = "callback"
    /\ cpc' = [cpc EXCEPT ![s] = "done"]
    /\ roster' = IF armed[s] THEN RemoveIfCurrent(s) ELSE roster
    /\ UNCHANGED <<inst, victim, doomed, closing, unhealthy, onClose, armed, serving, pending, handlers, accepted, mgr, closeAllQ>>

\* startServe accept loop: AcceptStream(s.serveCtx) can return a stream until serveCancel.
AcceptStream(s) ==
    /\ serving[s] /\ cpc[s] \in {"open", "cancelled"} /\ accepted[s] < MaxStreams
    /\ accepted' = [accepted EXCEPT ![s] = @ + 1]
    /\ pending' = [pending EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, handlers, mgr, closeAllQ>>

\* spawnStreamHandler, under s.mu.
SpawnHandler(s) ==
    /\ pending[s] > 0
    /\ pending' = [pending EXCEPT ![s] = @ - 1]
    /\ handlers' = IF G_SpawnChecksClosed /\ Closed(s) THEN handlers
                   ELSE [handlers EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, accepted, mgr, closeAllQ>>

HandlerDone(s) ==
    /\ handlers[s] > 0
    /\ handlers' = [handlers EXCEPT ![s] = @ - 1]
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, accepted, mgr, closeAllQ>>

\* Manager.Close: cancel; roster.CloseAll; endpoint.Close; m.wg.Wait.
ManagerCancel ==
    /\ mgr = "running"
    /\ mgr' = "cancelled"
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, closeAllQ>>

ManagerCloseAll ==
    /\ mgr = "cancelled"
    /\ closeAllQ' = IF roster = NULL THEN {} ELSE {roster}
    /\ doomed' = IF roster = NULL THEN doomed ELSE [doomed EXCEPT ![roster] = TRUE]
    /\ closing' = IF roster = NULL THEN closing ELSE [closing EXCEPT ![roster] = TRUE]
    /\ roster' = NULL
    /\ mgr' = "closingAll"
    /\ UNCHANGED <<inst, victim, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted>>

ManagerClosedAll ==
    /\ mgr = "closingAll" /\ \A s \in closeAllQ : cpc[s] = "done"
    /\ mgr' = "waitingWG"
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, closeAllQ>>

ManagerWaitWG ==
    /\ mgr = "waitingWG" /\ \A s \in Sess : inst[s] \in {"idle", "hsFailed", "ok", "failed"}
    /\ mgr' = "closed"
    /\ UNCHANGED <<roster, inst, victim, doomed, closing, unhealthy, cpc, onClose, armed, serving, pending, handlers, accepted, closeAllQ>>

Done == mgr = "closed" /\ UNCHANGED vars

Next ==
    \/ \E s \in Sess :
        \/ StartHandshake(s) \/ HandshakeFails(s)
        \/ InstallKeepsCurrent(s) \/ InstallReplaces(s)
        \/ ReplacedClearOnClose(s) \/ ReplacedClose(s) \/ ReplacedClosed(s)
        \/ RejectedClearOnClose(s) \/ RejectedClose(s) \/ RejectedClosed(s)
        \/ ActivateCheckCurrent(s) \/ ActivateStartServe(s) \/ ActivateRecheck(s)
        \/ DiscardClearOnClose(s) \/ DiscardRemove(s) \/ DiscardClose(s) \/ DiscardClosed(s)
        \/ ConnFails(s) \/ ServeCtxDone(s)
        \/ CloseMarkClosed(s) \/ CloseCancelServe(s) \/ CloseWaitHandlers(s) \/ CloseCallback(s)
        \/ AcceptStream(s) \/ SpawnHandler(s) \/ HandlerDone(s)
    \/ ManagerCancel \/ ManagerCloseAll \/ ManagerClosedAll \/ ManagerWaitWG
    \/ Done

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Sess)

-----------------------------------------------------------------------------
TypeOK ==
    /\ roster \in Sess \cup {NULL}
    /\ \A s \in Sess : handlers[s] \in 0..MaxStreams /\ pending[s] \in 0..MaxStreams

\* No stream handler runs once Session.Close has finished waiting for handlers.
NoHandlerAfterClose ==
    \A s \in Sess : cpc[s] \in {"callback", "done"} => handlers[s] = 0

\* A session that finished activation, and that nobody is closing, is the
\* roster's current session for its node.
NoOrphanSession ==
    \A s \in Sess :
        (inst[s] = "ok" /\ ~doomed[s] /\ ~closing[s] /\ cpc[s] = "open") => roster = s

\* When Manager.Close returns, the roster is empty and every session it
\* created is closed.
ShutdownClosesAll ==
    mgr = "closed" =>
        /\ roster = NULL
        /\ \A s \in Sess : Created(s) => cpc[s] = "done"
=============================================================================
