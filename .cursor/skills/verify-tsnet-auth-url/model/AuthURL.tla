----------------------------- MODULE AuthURL -----------------------------
(* daemon/auth.go and the stopAuthWatch part of listenTSNet (daemon/net.go):
   the IPN bus goroutine and the status poll loop both call
   authURLTracker.observe, which emits Config.OnAuthURL outside its lock,
   while tsnet.Server.Up waits for the backend to run. *)
EXTENDS Naturals

CONSTANTS
    MaxURLs,          \* login URLs the backend hands out, in order
    G_Dedup,          \* observe: if url == t.lastURL { return }
    G_WaitBus,        \* watchTSNetAuthURL defer: busCancel(); <-busDone
    G_WaitWatch       \* stopAuthWatch: cancel(); <-watchDone

URLs == 1..MaxURLs

VARIABLES
    cur,          \* backend's current AuthURL, 0 = none yet
    running,      \* backend state Running
    up,           \* listenTSNet: waiting (in s.Up), stopping (in stopAuthWatch), returned
    cancelled,    \* watchCtx (and busCtx) cancelled
    bpc, bsnap,   \* bus goroutine: run, observe, emit, exited; URL it holds
    busSeen,      \* last URL the bus delivered
    ppc, psnap,   \* poll loop: idle, observe, emit, waitBus, exited; URL it holds
    lastURL,      \* t.lastURL
    emitted,      \* URLs passed to OnAuthURL so far
    lastEmitted,
    twice,        \* OnAuthURL got a URL it had already got
    inARow,       \* OnAuthURL got the same URL two calls in a row
    afterUp       \* OnAuthURL ran after listenTSNet stopped the watch

vars == <<cur, running, up, cancelled, bpc, bsnap, busSeen, ppc, psnap,
          lastURL, emitted, lastEmitted, twice, inARow, afterUp>>
flags == <<emitted, lastEmitted, twice, inARow, afterUp>>

Init ==
    /\ cur = 0 /\ running = FALSE
    /\ up = "waiting" /\ cancelled = FALSE
    /\ bpc = "run" /\ bsnap = 0 /\ busSeen = 0
    /\ ppc = "idle" /\ psnap = 0
    /\ lastURL = 0
    /\ emitted = {} /\ lastEmitted = 0
    /\ twice = FALSE /\ inARow = FALSE /\ afterUp = FALSE

-----------------------------------------------------------------------------
\* tailscaled backend.
NewURL ==
    /\ ~running /\ cur < MaxURLs
    /\ cur' = cur + 1
    /\ UNCHANGED <<running, up, cancelled, bpc, bsnap, busSeen, ppc, psnap, lastURL, flags>>

BecomeRunning ==
    /\ ~running /\ cur > 0
    /\ running' = TRUE
    /\ UNCHANGED <<cur, up, cancelled, bpc, bsnap, busSeen, ppc, psnap, lastURL, flags>>

\* s.Up returns once the backend runs; stopAuthWatch cancels and waits.
UpReturns ==
    /\ up = "waiting" /\ running
    /\ up' = "stopping" /\ cancelled' = TRUE
    /\ UNCHANGED <<cur, running, bpc, bsnap, busSeen, ppc, psnap, lastURL, flags>>

StopDone ==
    /\ up = "stopping"
    /\ (G_WaitWatch => ppc = "exited")
    /\ up' = "returned"
    /\ UNCHANGED <<cur, running, cancelled, bpc, bsnap, busSeen, ppc, psnap, lastURL, flags>>

-----------------------------------------------------------------------------
\* observe(url): lock; compare and set lastURL; unlock; then emit.
Check(u, pcOK, pcSkip) ==
    IF G_Dedup /\ u = lastURL
    THEN pcSkip /\ UNCHANGED lastURL
    ELSE pcOK /\ lastURL' = u

Emit(u) ==
    /\ twice' = (twice \/ u \in emitted)
    /\ inARow' = (inARow \/ u = lastEmitted)
    /\ afterUp' = (afterUp \/ up = "returned")
    /\ emitted' = emitted \cup {u}
    /\ lastEmitted' = u

\* watchIPNAuthBus: watcher.Next delivers notifies in order.
BusNext ==
    /\ bpc = "run" /\ ~cancelled
    /\ IF busSeen < cur
       THEN /\ busSeen' = busSeen + 1 /\ bsnap' = busSeen + 1 /\ bpc' = "observe"
       ELSE /\ running /\ bpc' = "exited" /\ UNCHANGED <<busSeen, bsnap>>
    /\ UNCHANGED <<cur, running, up, cancelled, ppc, psnap, lastURL, flags>>

BusCancelled ==   \* watcher.Next returns an error after busCtx is cancelled
    /\ bpc = "run" /\ cancelled
    /\ bpc' = "exited"
    /\ UNCHANGED <<cur, running, up, cancelled, bsnap, busSeen, ppc, psnap, lastURL, flags>>

BusObserve ==
    /\ bpc = "observe"
    /\ Check(bsnap, bpc' = "emit", bpc' = "run")
    /\ UNCHANGED <<cur, running, up, cancelled, bsnap, busSeen, ppc, psnap, flags>>

BusEmit ==
    /\ bpc = "emit"
    /\ Emit(bsnap) /\ bpc' = "run"
    /\ UNCHANGED <<cur, running, up, cancelled, bsnap, busSeen, ppc, psnap, lastURL>>

\* watchTSNetAuthURL loop: pollAuthStatus each tick or wake.
PollRead ==
    /\ ppc = "idle"
    /\ cancelled \/ running \/ cur > 0
    /\ ppc' = IF cancelled \/ running
              THEN IF G_WaitBus THEN "waitBus" ELSE "exited"
              ELSE "observe"
    /\ psnap' = cur
    /\ UNCHANGED <<cur, running, up, cancelled, bpc, bsnap, busSeen, lastURL, flags>>

PollObserve ==
    /\ ppc = "observe"
    /\ Check(psnap, ppc' = "emit", ppc' = "idle")
    /\ UNCHANGED <<cur, running, up, cancelled, bpc, bsnap, busSeen, psnap, flags>>

PollEmit ==
    /\ ppc = "emit"
    /\ Emit(psnap) /\ ppc' = "idle"
    /\ UNCHANGED <<cur, running, up, cancelled, bpc, bsnap, busSeen, psnap, lastURL>>

\* defer: busCancel(); <-busDone.
PollWaitBus ==
    /\ ppc = "waitBus" /\ bpc = "exited"
    /\ ppc' = "exited"
    /\ UNCHANGED <<cur, running, up, cancelled, bpc, bsnap, busSeen, psnap, lastURL, flags>>

Finished == up = "returned" /\ bpc = "exited" /\ ppc = "exited"
Done == Finished /\ UNCHANGED vars

Next ==
    \/ NewURL \/ BecomeRunning \/ UpReturns \/ StopDone
    \/ BusNext \/ BusCancelled \/ BusObserve \/ BusEmit
    \/ PollRead \/ PollObserve \/ PollEmit \/ PollWaitBus
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == cur \in 0..MaxURLs /\ lastURL \in 0..MaxURLs /\ emitted \subseteq URLs

\* OnAuthURL never gets the same URL two calls in a row.
NoRepeatInARow == ~inARow

\* While the backend has handed out only one URL, OnAuthURL got it at most once.
OneURLEmittedOnce == cur <= 1 => ~twice

\* OnAuthURL is called at most once per distinct URL (the Config.OnAuthURL doc).
AtMostOncePerURL == ~twice

\* OnAuthURL is never called after listenTSNet stopped the auth watch.
NoEmitAfterUp == ~afterUp
=============================================================================
