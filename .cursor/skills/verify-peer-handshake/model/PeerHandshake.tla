--------------------------- MODULE PeerHandshake ---------------------------
(* Two tailsync nodes, A < B, that dial each other at the same time.
   Hello / HelloOK / AlreadyConnected (internal/peer/handshake.go), the inbound
   decide in Manager.handleInbound, Roster.Install with preferNewSession, and
   close propagation over each QUIC connection.
   Connection ids are slots that are reused once both ends are gone, so
   discovery can redial without bound. *)
EXTENDS Naturals

CONSTANTS
    Slots,             \* QUIC connections that can exist at once
    MaxDrops,          \* live connections the network may kill (one-sided loss)
    G_InstallPrefers   \* roster.go Install: a healthy current session is kept only when !preferNewSession

Nodes == {"A", "B"}
Other(n) == IF n = "A" THEN "B" ELSE "A"
\* PreferredDialer(localID, remoteID) = min(localID, remoteID) = "A".
Preferred == "A"

VARIABLES
    dialer,    \* node that dialed each connection ("" = free slot)
    hs,        \* handshake: hello (Hello sent), ok (HelloOK sent), already (AlreadyConnected sent), done
    inPend,    \* inbound side accepted and still has to run installAndActivate
    endSt,     \* [node][conn] session end: none, open, closed
    dead,      \* the QUIC connection is closed (CloseWithError by one end, or lost)
    roster,    \* Roster.sessions[peer] per node: conn id, 0 = none
    drops      \* network losses used

vars == <<dialer, hs, inPend, endSt, dead, roster, drops>>

Healthy(n, c) == c # 0 /\ endSt[n][c] = "open"
HasAddr(n) == Healthy(n, roster[n])
OutboundInFlight(n) == \E c \in Slots : dialer[c] = n /\ hs[c] \in {"hello", "ok", "already"}
Free(c) == dialer[c] = ""

Init ==
    /\ dialer = [c \in Slots |-> ""]
    /\ hs = [c \in Slots |-> "done"]
    /\ inPend = [c \in Slots |-> FALSE]
    /\ endSt = [n \in Nodes |-> [c \in Slots |-> "none"]]
    /\ dead = [c \in Slots |-> FALSE]
    /\ roster = [n \in Nodes |-> 0]
    /\ drops = 0

(* Roster.Install at node n for a new session on conn c, then closing the
   replaced or rejected session. activateIfCurrent succeeds here; its races
   are in verify-peer-session. *)
PreferNew(c, cur) == dialer[c] = Preferred /\ dialer[cur] # Preferred
Keep(n, c) ==
    LET cur == roster[n] IN
    /\ Healthy(n, cur)
    /\ (G_InstallPrefers => ~PreferNew(c, cur))
Install(n, c) ==
    LET cur == roster[n] IN
    IF Keep(n, c)
    THEN /\ endSt' = [endSt EXCEPT ![n][c] = "closed"]
         /\ dead' = [dead EXCEPT ![c] = TRUE]
         /\ UNCHANGED roster
    ELSE /\ roster' = [roster EXCEPT ![n] = c]
         /\ IF Healthy(n, cur)
              THEN /\ endSt' = [endSt EXCEPT ![n][c] = "open", ![n][cur] = "closed"]
                   /\ dead' = [dead EXCEPT ![cur] = TRUE]
              ELSE /\ endSt' = [endSt EXCEPT ![n][c] = "open"]
                   /\ UNCHANGED dead

\* Discovery.tick -> Manager.dialAndInstall: HasAddr false, dial, send Hello.
\* Discovery.tryBeginDial allows one dial per address at a time.
Dial(n, c) ==
    /\ Free(c) /\ ~HasAddr(n) /\ ~OutboundInFlight(n)
    /\ dialer' = [dialer EXCEPT ![c] = n]
    /\ hs' = [hs EXCEPT ![c] = "hello"]
    /\ dead' = [dead EXCEPT ![c] = FALSE]
    /\ endSt' = [m \in Nodes |-> [endSt[m] EXCEPT ![c] = "none"]]
    /\ UNCHANGED <<inPend, roster, drops>>

\* inboundHandshake at the other node: decide(remoteID), verify, reply.
InboundDecide(c) ==
    /\ hs[c] = "hello"
    /\ LET m == Other(dialer[c]) IN
       IF ~Healthy(m, roster[m]) \/ Preferred = dialer[c]
       THEN /\ hs' = [hs EXCEPT ![c] = "ok"]
            /\ inPend' = [inPend EXCEPT ![c] = TRUE]
            /\ UNCHANGED dead
       ELSE /\ hs' = [hs EXCEPT ![c] = "already"]
            /\ dead' = [dead EXCEPT ![c] = TRUE]
            /\ UNCHANGED inPend
    /\ UNCHANGED <<dialer, endSt, roster, drops>>

\* Manager.handleInbound after HelloOK: newSession, installAndActivate.
InboundInstall(c) ==
    /\ inPend[c]
    /\ inPend' = [inPend EXCEPT ![c] = FALSE]
    /\ Install(Other(dialer[c]), c)
    /\ UNCHANGED <<dialer, hs, drops>>

\* outboundHandshake reads HelloOK; dialAndInstall installs.
OutboundInstall(c) ==
    /\ hs[c] = "ok"
    /\ hs' = [hs EXCEPT ![c] = "done"]
    /\ Install(dialer[c], c)
    /\ UNCHANGED <<dialer, inPend, drops>>

\* outboundHandshake fails (AlreadyConnected, or the connection died first);
\* dialAndInstall closes the connection it owns.
OutboundFails(c) ==
    /\ \/ hs[c] = "already"
       \/ hs[c] = "ok" /\ dead[c]
    /\ hs' = [hs EXCEPT ![c] = "done"]
    /\ dead' = [dead EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<dialer, inPend, endSt, roster, drops>>

\* The other end's accept loop sees the closed connection, or the heartbeat
\* fails: Session.Close -> onSessionClose -> Roster.RemoveIfCurrent.
Propagate(n, c) ==
    /\ dead[c] /\ endSt[n][c] = "open"
    /\ endSt' = [endSt EXCEPT ![n][c] = "closed"]
    /\ roster' = [roster EXCEPT ![n] = IF @ = c THEN 0 ELSE @]
    /\ UNCHANGED <<dialer, hs, inPend, dead, drops>>

\* The network loses a live connection without a close frame.
ConnDrops(c) ==
    /\ drops < MaxDrops /\ ~Free(c) /\ ~dead[c]
    /\ dead' = [dead EXCEPT ![c] = TRUE]
    /\ drops' = drops + 1
    /\ UNCHANGED <<dialer, hs, inPend, endSt, roster>>

\* Both ends are gone; the slot can carry a new dial.
Reclaim(c) ==
    /\ ~Free(c) /\ hs[c] = "done" /\ ~inPend[c] /\ dead[c]
    /\ \A n \in Nodes : endSt[n][c] # "open"
    /\ dialer' = [dialer EXCEPT ![c] = ""]
    /\ UNCHANGED <<hs, inPend, endSt, dead, roster, drops>>

Converged ==
    \E c \in Slots :
        /\ roster["A"] = c /\ roster["B"] = c
        /\ endSt["A"][c] = "open" /\ endSt["B"][c] = "open"
        /\ ~dead[c]

Done == Converged /\ UNCHANGED vars

Next ==
    \/ Done
    \/ \E n \in Nodes, c \in Slots : Dial(n, c) \/ Propagate(n, c)
    \/ \E c \in Slots :
        \/ InboundDecide(c) \/ InboundInstall(c) \/ OutboundInstall(c) \/ OutboundFails(c)
        \/ ConnDrops(c) \/ Reclaim(c)

Spec == Init /\ [][Next]_vars

\* Every step the code takes on its own eventually happens; network loss
\* (ConnDrops) is never forced.
Fairness ==
    /\ \A n \in Nodes : SF_vars(\E c \in Slots : Dial(n, c))
    /\ \A n \in Nodes, c \in Slots : WF_vars(Propagate(n, c))
    /\ \A c \in Slots :
        /\ WF_vars(InboundDecide(c)) /\ WF_vars(InboundInstall(c))
        /\ WF_vars(OutboundInstall(c)) /\ WF_vars(OutboundFails(c))
        /\ WF_vars(Reclaim(c))

FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ \A n \in Nodes : roster[n] \in {0} \cup Slots
    /\ drops \in 0..MaxDrops

\* Every open session end on a live connection is its node's roster entry
\* (Install closes what it replaces or rejects).
NoStrayEnd ==
    \A n \in Nodes, c \in Slots : (endSt[n][c] = "open" /\ ~dead[c]) => roster[n] = c

\* Both nodes end up holding the same live connection, and keep it.
EventuallyConverged == <>[]Converged
=============================================================================
