-------------------------- MODULE PeerEndpoint --------------------------
(* internal/peer/endpoint.go: AddPacketConn, the per-bind acceptLoop that
   hands connections over the unbuffered acceptCh, Endpoint.Accept as called
   by Manager.acceptLoop, and Endpoint.Close. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Binds,                   \* packet conns that AddPacketConn may add
    MaxConns,                \* QUIC connections the listeners may accept in total
    G_AddChecksClosed,       \* AddPacketConn: if e.closed { pc.Close(); return net.ErrClosed }
    G_SenderClosesOnCancel,  \* acceptLoop: case <-e.ctx.Done(): conn.CloseWithError
    G_AcceptRechecksCtx      \* Accept: if e.ctx.Err() != nil { r.conn.CloseWithError; return ErrClosed }

Conns == 1..MaxConns

VARIABLES
    bind,       \* per bind: none, open, closed (listener, transport, pc)
    loop,       \* per bind acceptLoop: none, accepting, sending, exited
    holding,    \* per bind: conn the acceptLoop holds, 0 = none
    conn,       \* per conn: none, held, handed (returned by Accept), closed
    nextC,
    ep,         \* Close: open, marked (closed=true, binds taken), cancelled, released, closed
    snap,       \* binds that Close took under e.mu
    mloop,      \* Manager.acceptLoop: accepting, exited
    mHold,      \* conn Accept received from acceptCh, 0 = none
    mCancelled, \* Manager ctx cancelled
    lateHand    \* Accept returned a conn after e.ctx was cancelled

vars == <<bind, loop, holding, conn, nextC, ep, snap, mloop, mHold, mCancelled, lateHand>>

ECancelled == ep \in {"cancelled", "released", "closed"}
EClosedFlag == ep # "open"

Init ==
    /\ \E b0 \in Binds :   \* startMesh adds one bind before Start
         /\ bind = [b \in Binds |-> IF b = b0 THEN "open" ELSE "none"]
         /\ loop = [b \in Binds |-> IF b = b0 THEN "accepting" ELSE "none"]
    /\ holding = [b \in Binds |-> 0]
    /\ conn = [c \in Conns |-> "none"]
    /\ nextC = 1
    /\ ep = "open" /\ snap = {}
    /\ mloop = "accepting" /\ mHold = 0 /\ mCancelled = FALSE
    /\ lateHand = FALSE

\* AddPacketConn, under e.mu.
Add(b) ==
    /\ bind[b] = "none"
    /\ IF G_AddChecksClosed /\ EClosedFlag
       THEN /\ bind' = [bind EXCEPT ![b] = "closed"]
            /\ UNCHANGED loop
       ELSE /\ bind' = [bind EXCEPT ![b] = "open"]
            /\ loop' = [loop EXCEPT ![b] = "accepting"]
    /\ UNCHANGED <<holding, conn, nextC, ep, snap, mloop, mHold, mCancelled, lateHand>>

\* acceptLoop: b.listener.Accept(e.ctx) returns a connection.
ListenerAccept(b) ==
    /\ loop[b] = "accepting" /\ bind[b] = "open" /\ nextC <= MaxConns
    /\ conn' = [conn EXCEPT ![nextC] = "held"]
    /\ holding' = [holding EXCEPT ![b] = nextC]
    /\ nextC' = nextC + 1
    /\ loop' = [loop EXCEPT ![b] = "sending"]
    /\ UNCHANGED <<bind, ep, snap, mloop, mHold, mCancelled, lateHand>>

\* acceptLoop: Accept returns an error because e.ctx is done or the listener closed.
ListenerExit(b) ==
    /\ loop[b] = "accepting" /\ (ECancelled \/ bind[b] = "closed")
    /\ loop' = [loop EXCEPT ![b] = "exited"]
    /\ UNCHANGED <<bind, holding, conn, nextC, ep, snap, mloop, mHold, mCancelled, lateHand>>

\* acceptLoop: e.acceptCh <- acceptResult{conn} meets Endpoint.Accept's receive.
Handoff(b) ==
    /\ loop[b] = "sending" /\ mloop = "accepting" /\ mHold = 0
    /\ mHold' = holding[b]
    /\ holding' = [holding EXCEPT ![b] = 0]
    /\ loop' = [loop EXCEPT ![b] = "accepting"]
    /\ UNCHANGED <<bind, conn, nextC, ep, snap, mloop, mCancelled, lateHand>>

\* acceptLoop: case <-e.ctx.Done().
SenderCancelled(b) ==
    /\ loop[b] = "sending" /\ ECancelled
    /\ conn' = IF G_SenderClosesOnCancel THEN [conn EXCEPT ![holding[b]] = "closed"] ELSE conn
    /\ holding' = [holding EXCEPT ![b] = 0]
    /\ loop' = [loop EXCEPT ![b] = "exited"]
    /\ UNCHANGED <<bind, nextC, ep, snap, mloop, mHold, mCancelled, lateHand>>

\* Endpoint.Accept after receiving r: recheck e.ctx, then return to Manager.acceptLoop,
\* which starts handleInbound.
AcceptReturns ==
    /\ mHold # 0
    /\ IF G_AcceptRechecksCtx /\ ECancelled
       THEN /\ conn' = [conn EXCEPT ![mHold] = "closed"]
            /\ mloop' = "exited"
            /\ UNCHANGED lateHand
       ELSE /\ conn' = [conn EXCEPT ![mHold] = "handed"]
            /\ lateHand' = (lateHand \/ ECancelled)
            /\ UNCHANGED mloop
    /\ mHold' = 0
    /\ UNCHANGED <<bind, loop, holding, nextC, ep, snap, mCancelled>>

\* Endpoint.Accept: case <-ctx.Done() or case <-e.ctx.Done().
ManagerLoopExits ==
    /\ mloop = "accepting" /\ mHold = 0 /\ (mCancelled \/ ECancelled)
    /\ mloop' = "exited"
    /\ UNCHANGED <<bind, loop, holding, conn, nextC, ep, snap, mHold, mCancelled, lateHand>>

ManagerCancel ==
    /\ ~mCancelled
    /\ mCancelled' = TRUE
    /\ UNCHANGED <<bind, loop, holding, conn, nextC, ep, snap, mloop, mHold, lateHand>>

\* Endpoint.Close.
CloseMark ==      \* under e.mu: closed = true; binds taken; e.binds = nil
    /\ ep = "open"
    /\ ep' = "marked"
    /\ snap' = {b \in Binds : bind[b] = "open"}
    /\ UNCHANGED <<bind, loop, holding, conn, nextC, mloop, mHold, mCancelled, lateHand>>

CloseCancel ==    \* e.cancel()
    /\ ep = "marked"
    /\ ep' = "cancelled"
    /\ UNCHANGED <<bind, loop, holding, conn, nextC, snap, mloop, mHold, mCancelled, lateHand>>

CloseRelease ==   \* listener.Close, transport.Close, pc.Close for each taken bind
    /\ ep = "cancelled"
    /\ ep' = "released"
    /\ bind' = [b \in Binds |-> IF b \in snap THEN "closed" ELSE bind[b]]
    /\ UNCHANGED <<loop, holding, conn, nextC, snap, mloop, mHold, mCancelled, lateHand>>

CloseWait ==      \* e.acceptWG.Wait()
    /\ ep = "released" /\ \A b \in Binds : loop[b] \in {"none", "exited"}
    /\ ep' = "closed"
    /\ UNCHANGED <<bind, loop, holding, conn, nextC, snap, mloop, mHold, mCancelled, lateHand>>

Quiet == ep = "closed" /\ mloop = "exited" /\ \A b \in Binds : loop[b] \in {"none", "exited"}

Done == Quiet /\ UNCHANGED vars

Next ==
    \/ \E b \in Binds : Add(b) \/ ListenerAccept(b) \/ ListenerExit(b) \/ Handoff(b) \/ SenderCancelled(b)
    \/ AcceptReturns \/ ManagerLoopExits \/ ManagerCancel
    \/ CloseMark \/ CloseCancel \/ CloseRelease \/ CloseWait
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == nextC \in 1..(MaxConns + 1) /\ mHold \in {0} \cup Conns

\* After Close returns, no listener, transport, or packet conn is still open.
CloseReleasesBinds == ep = "closed" => \A b \in Binds : bind[b] # "open"

\* Once every accept goroutine has stopped, every accepted connection is
\* either closed or owned by handleInbound.
NoConnLeak == Quiet => \A c \in Conns : conn[c] # "held"

\* Accept never hands a connection to the Manager after Close cancelled e.ctx.
NoHandoffAfterClose == ~lateHand
=============================================================================
