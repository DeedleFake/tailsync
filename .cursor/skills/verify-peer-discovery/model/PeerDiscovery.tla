-------------------------- MODULE PeerDiscovery --------------------------
(* internal/peer/discovery.go: Discovery.Run, Kick, tick, tryBeginDial,
   endDial, softFail, clearBackoff, the dial semaphore, plus the session
   close that calls softFail (Manager.onSessionClose). *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    K,                \* DiscoveryConcurrency (d.sem capacity)
    MaxTicks,         \* ticker fires the model allows
    MaxKicks,         \* Kick calls the model allows
    G_InflightCheck,  \* tryBeginDial: an address already in d.inflight is skipped
    G_SemAcquire,     \* tick goroutine: select on d.sem before dialing
    G_DeferEndDial,   \* tick goroutine: defer d.endDial(addr) runs on every return
    G_KickBuffered    \* newDiscovery: kick is make(chan struct{}, 1)

Addrs == {"a1", "a2"}
\* What Candidates(ctx) returns each tick. -peers may list an address twice.
Cands == <<"a1", "a1", "a2">>
Idx == 1..Len(Cands)
Live == {"sem", "dial", "end"}

VARIABLES
    loop,      \* Run: tick (spawning), wg (tick's wg.Wait), wait (select), exit
    ci,        \* next candidate index tick looks at
    g,         \* per candidate goroutine: none, sem, dial, end, done
    ok,        \* per goroutine: dial succeeded
    inflight,  \* d.inflight
    backoff,   \* address is inside its backoff window (d.backoff[addr].until in the future)
    live,      \* roster has a healthy session for the address (Roster.HasAddr)
    sem,       \* tokens held in d.sem
    kickCh,    \* d.kick holds a token
    kickReq,   \* a Kick happened since the current or last tick started
    ticks,
    kicks,
    cancelled

vars == <<loop, ci, g, ok, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

Init ==
    /\ loop = "tick" /\ ci = 1         \* Run calls d.tick(ctx) before its loop
    /\ g = [i \in Idx |-> "none"]
    /\ ok = [i \in Idx |-> FALSE]
    /\ inflight = {}
    /\ backoff = [a \in Addrs |-> FALSE]
    /\ live = [a \in Addrs |-> FALSE]
    /\ sem = 0
    /\ kickCh = FALSE /\ kickReq = FALSE
    /\ ticks = 1 /\ kicks = 0
    /\ cancelled = FALSE

\* tick: for each candidate, skip if HasAddr or !tryBeginDial, else wg.Go.
TickCandidate ==
    /\ loop = "tick" /\ ci \in Idx
    /\ LET a == Cands[ci]
           begin == /\ ~live[a] /\ ~backoff[a]
                    /\ (G_InflightCheck => a \notin inflight)
       IN IF begin
          THEN /\ g' = [g EXCEPT ![ci] = "sem"]
               /\ inflight' = inflight \cup {a}
          ELSE UNCHANGED <<g, inflight>>
    /\ ci' = ci + 1
    /\ UNCHANGED <<loop, ok, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

TickSkipsOnCancel ==   \* tick returns early when ctx.Err() != nil
    /\ loop = "tick" /\ ci = 1 /\ cancelled
    /\ ci' = Len(Cands) + 1
    /\ UNCHANGED <<loop, g, ok, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

TickWait ==            \* wg.Wait()
    /\ loop = "tick" /\ ci = Len(Cands) + 1
    /\ loop' = "wg"
    /\ UNCHANGED <<ci, g, ok, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

TickDone ==
    /\ loop = "wg" /\ \A i \in Idx : g[i] \in {"none", "done"}
    /\ loop' = "wait"
    /\ g' = [i \in Idx |-> "none"]
    /\ ok' = [i \in Idx |-> FALSE]
    /\ UNCHANGED <<ci, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

StartTick ==
    /\ loop' = "tick" /\ ci' = 1 /\ kickReq' = FALSE

\* Run: select on ctx.Done, t.C, d.kick.
RunTimer ==
    /\ loop = "wait" /\ ticks < MaxTicks
    /\ StartTick /\ ticks' = ticks + 1
    /\ UNCHANGED <<g, ok, inflight, backoff, live, sem, kickCh, kicks, cancelled>>

RunKick ==
    /\ loop = "wait" /\ kickCh
    /\ StartTick /\ kickCh' = FALSE
    /\ UNCHANGED <<g, ok, inflight, backoff, live, sem, ticks, kicks, cancelled>>

RunExit ==
    /\ loop = "wait" /\ cancelled
    /\ loop' = "exit"
    /\ UNCHANGED <<ci, g, ok, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

\* Kick: non-blocking send on d.kick.
Kick ==
    /\ kicks < MaxKicks
    /\ kicks' = kicks + 1
    /\ IF G_KickBuffered
       THEN /\ kickCh' = TRUE /\ kickReq' = TRUE
            /\ UNCHANGED <<loop, ci, ticks>>
       ELSE IF loop = "wait"   \* unbuffered: only a waiting receiver takes it
            THEN /\ StartTick /\ UNCHANGED <<kickCh, ticks>>
            ELSE /\ kickReq' = TRUE /\ UNCHANGED <<loop, ci, kickCh, ticks>>
    /\ UNCHANGED <<g, ok, inflight, backoff, live, sem, cancelled>>

\* Dial goroutine: select on d.sem or ctx.Done.
SemAcquire(i) ==
    /\ g[i] = "sem"
    /\ G_SemAcquire => sem < K
    /\ g' = [g EXCEPT ![i] = "dial"]
    /\ sem' = IF G_SemAcquire THEN sem + 1 ELSE sem
    /\ UNCHANGED <<loop, ci, ok, inflight, backoff, live, kickCh, kickReq, ticks, kicks, cancelled>>

SemCancelled(i) ==     \* return; the deferred endDial runs
    /\ g[i] = "sem" /\ cancelled
    /\ g' = [g EXCEPT ![i] = "done"]
    /\ inflight' = IF G_DeferEndDial THEN inflight \ {Cands[i]} ELSE inflight
    /\ UNCHANGED <<loop, ci, ok, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

\* dialPeer (Manager.dialAndInstall) returns; <-d.sem; softFail or clearBackoff.
DialReturns(i) ==
    /\ g[i] = "dial"
    /\ LET a == Cands[i] IN
       \E success \in BOOLEAN :
         /\ ok' = [ok EXCEPT ![i] = success]
         /\ live' = IF success THEN [live EXCEPT ![a] = TRUE] ELSE live
         /\ backoff' = [backoff EXCEPT ![a] = ~success]
    /\ g' = [g EXCEPT ![i] = "end"]
    /\ sem' = IF G_SemAcquire THEN sem - 1 ELSE sem
    /\ UNCHANGED <<loop, ci, inflight, kickCh, kickReq, ticks, kicks, cancelled>>

EndDial(i) ==
    /\ g[i] = "end"
    /\ g' = [g EXCEPT ![i] = "done"]
    /\ inflight' = IF G_DeferEndDial \/ ok[i] THEN inflight \ {Cands[i]} ELSE inflight
    /\ UNCHANGED <<loop, ci, ok, backoff, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

\* Manager.onSessionClose -> disc.softFail(addr).
SessionCloses(a) ==
    /\ live[a]
    /\ live' = [live EXCEPT ![a] = FALSE]
    /\ backoff' = [backoff EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<loop, ci, g, ok, inflight, sem, kickCh, kickReq, ticks, kicks, cancelled>>

BackoffExpires(a) ==
    /\ backoff[a]
    /\ backoff' = [backoff EXCEPT ![a] = FALSE]
    /\ UNCHANGED <<loop, ci, g, ok, inflight, live, sem, kickCh, kickReq, ticks, kicks, cancelled>>

Cancel ==
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<loop, ci, g, ok, inflight, backoff, live, sem, kickCh, kickReq, ticks, kicks>>

Done == loop = "exit" /\ UNCHANGED vars

Next ==
    \/ TickCandidate \/ TickSkipsOnCancel \/ TickWait \/ TickDone
    \/ RunTimer \/ RunKick \/ RunExit \/ Kick \/ Cancel
    \/ \E i \in Idx : SemAcquire(i) \/ SemCancelled(i) \/ DialReturns(i) \/ EndDial(i)
    \/ \E a \in Addrs : SessionCloses(a) \/ BackoffExpires(a)
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == sem \in 0..K /\ inflight \subseteq Addrs

DialingFor(a) == {i \in Idx : Cands[i] = a /\ g[i] \in Live}

\* At most one dial goroutine per address at a time.
OneDialPerAddr == \A a \in Addrs : Cardinality(DialingFor(a)) <= 1

\* At most K dials run at once.
SemBound == Cardinality({i \in Idx : g[i] = "dial"}) <= K

\* An address stays in d.inflight only while a goroutine dials it.
InflightMeansDialing == \A a \in inflight : DialingFor(a) # {}

\* A Kick that arrives while a tick runs leaves a token for the next select.
KickNotLost == (loop = "wait" /\ kickReq) => kickCh
=============================================================================
