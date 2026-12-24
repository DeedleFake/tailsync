----------------------------- MODULE MeshGate -----------------------------
(* daemon/net.go: the d.meshGate cache (atomic.Pointer[meshGate]).
   listPeers -> refreshMeshGateFromSelf writes it on every discovery tick;
   verifyPeerNodeID -> meshGateForHello reads it and fills it when nil.
   The local Tailscale identity can change while the daemon runs. *)
EXTENDS Naturals

CONSTANTS
    Hellos,                   \* concurrent verifyPeerNodeID calls
    MaxChanges,               \* local identity changes
    G_RefreshClearsOnError,   \* refreshMeshGateFromSelf: if err != nil { d.meshGate.Store(nil) }
    G_RefreshStores           \* refreshMeshGateFromSelf: d.meshGate.Store(&g)

\* Identities: two users, and one that newMeshGate rejects (for example the
\* node became tagged without -mesh-tag).
Ids == {"u1", "u2", "bad"}
GateOf(id) == IF id = "bad" THEN "nil" ELSE id

VARIABLES
    mode,     \* "discovery" (listPeers runs each tick) or "static" (-peers: listPeers never runs)
    ident,    \* local node identity
    ver,      \* identity version
    gate,     \* [g: "nil" or a user, ver: identity version it came from]
    rpc,      \* refresher: idle, status, store
    rsnap,    \* refresher's status snapshot [id, ver]
    hpc,      \* per hello: idle, status, store
    hsnap,
    stale     \* a write replaced the gate with one from an older status

vars == <<mode, ident, ver, gate, rpc, rsnap, hpc, hsnap, stale>>

Snap == [id |-> ident, ver |-> ver]

Init ==
    /\ mode \in {"discovery", "static"}
    /\ ident = "u1" /\ ver = 0
    /\ gate = [g |-> "nil", ver |-> 0]
    /\ rpc = "idle" /\ rsnap = Snap
    /\ hpc = [h \in Hellos |-> "idle"] /\ hsnap = [h \in Hellos |-> Snap]
    /\ stale = FALSE

Write(g, v) ==
    /\ gate' = [g |-> g, ver |-> v]
    /\ stale' = (stale \/ v < gate.ver)

ChangeIdentity ==
    /\ ver < MaxChanges
    /\ \E id \in Ids \ {ident} : ident' = id
    /\ ver' = ver + 1
    /\ UNCHANGED <<mode, gate, rpc, rsnap, hpc, hsnap, stale>>

\* discoveryCandidates -> listPeers: lc.Status, then refreshMeshGateFromSelf.
RefreshStatus ==
    /\ mode = "discovery" /\ rpc = "idle"
    /\ rsnap' = Snap /\ rpc' = "store"
    /\ UNCHANGED <<mode, ident, ver, gate, hpc, hsnap, stale>>

RefreshStore ==
    /\ rpc = "store"
    /\ IF rsnap.id = "bad"
       THEN IF G_RefreshClearsOnError THEN Write("nil", rsnap.ver) ELSE UNCHANGED <<gate, stale>>
       ELSE IF G_RefreshStores THEN Write(rsnap.id, rsnap.ver) ELSE UNCHANGED <<gate, stale>>
    /\ rpc' = "idle"
    /\ UNCHANGED <<mode, ident, ver, rsnap, hpc, hsnap>>

\* meshGateForHello: Load; when nil, StatusWithoutPeers, newMeshGate, Store.
HelloLoad(h) ==
    /\ hpc[h] = "idle" /\ gate.g = "nil"
    /\ hpc' = [hpc EXCEPT ![h] = "status"]
    /\ UNCHANGED <<mode, ident, ver, gate, rpc, rsnap, hsnap, stale>>

\* Load returns a cached gate: the Hello is checked against it, nothing changes.
HelloCached(h) ==
    /\ hpc[h] = "idle" /\ gate.g # "nil"
    /\ UNCHANGED vars

HelloStatus(h) ==
    /\ hpc[h] = "status"
    /\ hsnap' = [hsnap EXCEPT ![h] = Snap]
    /\ hpc' = [hpc EXCEPT ![h] = "store"]
    /\ UNCHANGED <<mode, ident, ver, gate, rpc, rsnap, stale>>

HelloStore(h) ==
    /\ hpc[h] = "store"
    /\ IF hsnap[h].id = "bad"
       THEN UNCHANGED <<gate, stale>>      \* newMeshGate error: reject, no Store
       ELSE Write(hsnap[h].id, hsnap[h].ver)
    /\ hpc' = [hpc EXCEPT ![h] = "idle"]
    /\ UNCHANGED <<mode, ident, ver, rpc, rsnap, hsnap>>

Next ==
    \/ ChangeIdentity
    \/ RefreshStatus \/ RefreshStore
    \/ \E h \in Hellos : HelloLoad(h) \/ HelloCached(h) \/ HelloStatus(h) \/ HelloStore(h)

\* Discovery ticks every DiscoveryInterval; an RPC in progress finishes.
Fairness ==
    /\ WF_vars(RefreshStatus) /\ WF_vars(RefreshStore)
    /\ \A h \in Hellos : WF_vars(HelloStatus(h)) /\ WF_vars(HelloStore(h))

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ ident \in Ids /\ ver \in 0..MaxChanges
    /\ gate.g \in {"nil", "u1", "u2"}

\* The gate is never replaced by one built from an older status.
NoStaleOverwrite == ~stale

\* An empty gate is fresh: the next Hello builds it from the current status.
Fresh == gate.g \in {"nil", GateOf(ident)}

\* With discovery, once the identity stops changing the gate matches it.
EventuallyFreshDiscovery == (mode = "discovery") => <>[]Fresh

\* With -peers, the same.
EventuallyFreshStatic == (mode = "static") => <>[]Fresh
=============================================================================
