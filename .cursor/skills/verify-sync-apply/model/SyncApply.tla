---------------------------- MODULE SyncApply ----------------------------
(* One synced path. The Run main loop (reconcile, shutdown save), one
   pullFromSession goroutine per peer session running applyRemote for that
   path, and a user who edits the file on disk at any time.
   daemon/apply.go, daemon/reconcile.go, daemon/run.go, internal/index. *)
EXTENDS Naturals

CONSTANTS
    Appliers,               \* concurrent pullFromSession goroutines (one per session)
    MaxEdits,               \* user edits on disk
    MaxTs,                  \* largest UpdatedAt the scan may stamp
    G_ApplyChecksCtx,       \* applyRemote: lockSync; if ctx.Err() != nil { unlock; return }
    G_CommitChecksCtx,      \* applyRemote: relock after pull; if ctx.Err() != nil { return }
    G_CommitRechecksWins,   \* commitContent: if ok && !index.Wins(cur, re) { return false }
    G_CommitChecksDisk,     \* commitContent: if unsynced { skip }
    G_DeleteChecksDisk,     \* deleteLive: if unsynced { skip }
    G_HashCheck             \* pullAndVerify: if got == remote.Hash { return data }

\* Remote manifest entries a session can offer for the path.
\* c is the content (its hash); 0 is "no content"; Bad is data that does not
\* match the advertised hash (torn or corrupted transfer).
Offers == { [c |-> 1, ts |-> 2, del |-> FALSE],
            [c |-> 2, ts |-> 3, del |-> FALSE],
            [c |-> 0, ts |-> 3, del |-> TRUE] }
Bad == 99
UserC == 10..(9 + MaxEdits)

VARIABLES
    disk,       \* [p: present, c: content, s: stat stamp (size, mtime)]
    idx,        \* index entry: [c: hash, s: stamp it was scanned at, ts: UpdatedAt, del]
    saved,      \* index entry as last written to index.json
    stampN,     \* last stat stamp handed out
    nextEdit,
    lock,       \* d.sync.mu holder: "none", "main", or an applier
    cancelled,  \* Run ctx
    mainDone,   \* Run main loop returned (after its shutdown save)
    rem,        \* per applier: the remote entry it applies
    pc,         \* per applier
    data,       \* per applier: content pullAndVerify returned
    changed,    \* per applier: pullFromSession's changed flag
    visibleLost,\* tailsync overwrote or removed an edit its own disk check could see
    anyLost,    \* tailsync overwrote or removed an edit the index did not hold
    regressed   \* the index UpdatedAt went backwards

vars == <<disk, idx, saved, stampN, nextEdit, lock, cancelled, mainDone,
          rem, pc, data, changed, visibleLost, anyLost, regressed>>
aVars == <<rem, pc, data, changed>>

Wins(l, r) ==
    \/ r.ts > l.ts
    \/ r.ts = l.ts /\ r.del /\ ~l.del
    \/ r.ts = l.ts /\ r.del = l.del /\ r.c > l.c

\* diskUnsynced(rel, cur, hasLive).
DiskUnsynced == disk.p /\ (idx.del \/ disk.s # idx.s)

\* The disk holds a user edit that the index does not hold.
Unsaved == disk.p /\ disk.c \in UserC /\ (idx.del \/ idx.c # disk.c)

Init ==
    /\ disk = [p |-> TRUE, c |-> 5, s |-> 1]
    /\ idx = [c |-> 5, s |-> 1, ts |-> 1, del |-> FALSE]
    /\ saved = idx
    /\ stampN = 1
    /\ nextEdit = 10
    /\ lock = "none"
    /\ cancelled = FALSE /\ mainDone = FALSE
    /\ rem \in [Appliers -> Offers]
    /\ pc = [a \in Appliers |-> "start"]
    /\ data = [a \in Appliers |-> 0]
    /\ changed = [a \in Appliers |-> FALSE]
    /\ visibleLost = FALSE /\ anyLost = FALSE /\ regressed = FALSE

Goto(a, l) == pc' = [pc EXCEPT ![a] = l]

-----------------------------------------------------------------------------
\* User and Run main loop.

UserEdit ==
    /\ nextEdit <= 9 + MaxEdits
    /\ disk' = [p |-> TRUE, c |-> nextEdit, s |-> stampN + 1]
    /\ stampN' = stampN + 1
    /\ nextEdit' = nextEdit + 1
    /\ UNCHANGED <<idx, saved, lock, cancelled, mainDone, aVars, visibleLost, anyLost, regressed>>

\* doReconcile: Scan and Apply under lockSync. Scan reuses the old hash when
\* size and mtime match the index entry.
Reconcile ==
    /\ lock = "none" /\ ~cancelled /\ ~mainDone
    /\ idx.ts < MaxTs
    /\ \/ disk.p /\ (idx.del \/ disk.s # idx.s)
       \/ ~disk.p /\ ~idx.del
    /\ idx' = IF disk.p
              THEN [c |-> disk.c, s |-> disk.s, ts |-> idx.ts + 1, del |-> FALSE]
              ELSE [c |-> 0, s |-> 0, ts |-> idx.ts + 1, del |-> TRUE]
    /\ saved' = idx'
    /\ UNCHANGED <<disk, stampN, nextEdit, lock, cancelled, mainDone, aVars, visibleLost, anyLost, regressed>>

Cancel ==
    /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, lock, mainDone, aVars, visibleLost, anyLost, regressed>>

\* case <-ctx.Done(): lockSync; save; unlock; return.
MainExit ==
    /\ cancelled /\ ~mainDone /\ lock = "none"
    /\ saved' = idx
    /\ mainDone' = TRUE
    /\ UNCHANGED <<disk, idx, stampN, nextEdit, lock, cancelled, aVars, visibleLost, anyLost, regressed>>

-----------------------------------------------------------------------------
\* applyRemote for one remote entry.

Start(a) ==
    /\ pc[a] = "start" /\ lock = "none"
    /\ LET r == rem[a] IN
       IF G_ApplyChecksCtx /\ cancelled
       THEN /\ Goto(a, "end") /\ UNCHANGED <<idx, lock, changed, regressed>>
       ELSE IF r.del
       THEN IF idx.del
            THEN \* applyTombstone: SetIfWins
                 /\ idx' = IF Wins(idx, r) THEN [c |-> 0, s |-> 0, ts |-> r.ts, del |-> TRUE] ELSE idx
                 /\ changed' = [changed EXCEPT ![a] = changed[a] \/ Wins(idx, r)]
                 /\ Goto(a, "end") /\ UNCHANGED <<lock, regressed>>
            ELSE IF ~Wins(idx, r)
            THEN /\ Goto(a, "end") /\ UNCHANGED <<idx, lock, changed, regressed>>
            ELSE /\ lock' = a /\ Goto(a, "delcheck") /\ UNCHANGED <<idx, changed, regressed>>
       ELSE IF ~Wins(idx, r)
       THEN /\ Goto(a, "end") /\ UNCHANGED <<idx, lock, changed, regressed>>
       ELSE /\ Goto(a, "pull") /\ UNCHANGED <<idx, lock, changed, regressed>>
    /\ UNCHANGED <<disk, saved, stampN, nextEdit, cancelled, mainDone, rem, data, visibleLost, anyLost>>

\* deleteLive, under lockSync: diskUnsynced, then Remove, then SetIfWins.
DelCheck(a) ==
    /\ pc[a] = "delcheck"
    /\ IF G_DeleteChecksDisk /\ DiskUnsynced
       THEN /\ lock' = "none" /\ Goto(a, "end") /\ UNCHANGED visibleLost
       ELSE /\ visibleLost' = (visibleLost \/ (DiskUnsynced /\ Unsaved))
            /\ Goto(a, "remove") /\ UNCHANGED lock
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, cancelled, mainDone, rem, data, changed, anyLost, regressed>>

Remove(a) ==
    /\ pc[a] = "remove"
    /\ anyLost' = (anyLost \/ Unsaved)
    /\ disk' = [p |-> FALSE, c |-> 0, s |-> 0]
    /\ idx' = [c |-> 0, s |-> 0, ts |-> rem[a].ts, del |-> TRUE]
    /\ changed' = [changed EXCEPT ![a] = TRUE]
    /\ lock' = "none"
    /\ Goto(a, "end")
    /\ UNCHANGED <<saved, stampN, nextEdit, cancelled, mainDone, rem, data, visibleLost, regressed>>

\* pullAndVerify, without the lock. The peer may serve bad bytes.
Pull(a) ==
    /\ pc[a] = "pull"
    /\ \E got \in {rem[a].c, Bad} :
         IF G_HashCheck /\ got # rem[a].c
         THEN Goto(a, "end") /\ UNCHANGED data
         ELSE Goto(a, "relock") /\ data' = [data EXCEPT ![a] = got]
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, lock, cancelled, mainDone, rem, changed, visibleLost, anyLost, regressed>>

Relock(a) ==
    /\ pc[a] = "relock" /\ lock = "none"
    /\ IF G_CommitChecksCtx /\ cancelled
       THEN Goto(a, "end") /\ UNCHANGED lock
       ELSE Goto(a, "check") /\ lock' = a
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, cancelled, mainDone, rem, data, changed, visibleLost, anyLost, regressed>>

\* commitContent: Wins recheck and diskUnsynced.
Check(a) ==
    /\ pc[a] = "check"
    /\ IF G_CommitRechecksWins /\ ~Wins(idx, rem[a])
       THEN /\ lock' = "none" /\ Goto(a, "end") /\ UNCHANGED visibleLost
       ELSE IF G_CommitChecksDisk /\ DiskUnsynced
       THEN /\ lock' = "none" /\ Goto(a, "end") /\ UNCHANGED visibleLost
       ELSE /\ visibleLost' = (visibleLost \/ (DiskUnsynced /\ Unsaved))
            /\ Goto(a, "write") /\ UNCHANGED lock
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, cancelled, mainDone, rem, data, changed, anyLost, regressed>>

\* index.WriteFile (temp file, rename) and Chtimes.
Write(a) ==
    /\ pc[a] = "write"
    /\ anyLost' = (anyLost \/ Unsaved)
    /\ disk' = [p |-> TRUE, c |-> data[a], s |-> stampN + 1]
    /\ stampN' = stampN + 1
    /\ Goto(a, "meta")
    /\ UNCHANGED <<idx, saved, nextEdit, lock, cancelled, mainDone, rem, data, changed, visibleLost, regressed>>

\* diskMeta stat, then idx.Set(entry) with the remote hash and the stat result.
Meta(a) ==
    /\ pc[a] = "meta"
    /\ idx' = [c |-> data[a], s |-> disk.s, ts |-> rem[a].ts, del |-> FALSE]
    /\ regressed' = (regressed \/ rem[a].ts < idx.ts)
    /\ changed' = [changed EXCEPT ![a] = TRUE]
    /\ lock' = "none"
    /\ Goto(a, "end")
    /\ UNCHANGED <<disk, saved, stampN, nextEdit, cancelled, mainDone, rem, data, visibleLost, anyLost>>

\* pullFromSession after the entry: either more manifest entries follow and the
\* loop's ctx check returns early, or the loop ends and `if changed` saves.
EndEarly(a) ==
    /\ pc[a] = "end" /\ cancelled
    /\ Goto(a, "done")
    /\ UNCHANGED <<disk, idx, saved, stampN, nextEdit, lock, cancelled, mainDone, rem, data, changed, visibleLost, anyLost, regressed>>

EndSave(a) ==
    /\ pc[a] = "end" /\ (~changed[a] \/ lock = "none")
    /\ saved' = IF changed[a] THEN idx ELSE saved
    /\ Goto(a, "done")
    /\ UNCHANGED <<disk, idx, stampN, nextEdit, lock, cancelled, mainDone, rem, data, changed, visibleLost, anyLost, regressed>>

Quiet == mainDone /\ \A a \in Appliers : pc[a] = "done"

Done == Quiet /\ UNCHANGED vars

Next ==
    \/ UserEdit \/ Reconcile \/ Cancel \/ MainExit
    \/ \E a \in Appliers :
         Start(a) \/ DelCheck(a) \/ Remove(a) \/ Pull(a) \/ Relock(a)
         \/ Check(a) \/ Write(a) \/ Meta(a) \/ EndEarly(a) \/ EndSave(a)
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ lock \in {"none", "main"} \cup Appliers
    /\ stampN <= 1 + MaxEdits + 2 * 2
    /\ idx.ts <= MaxTs + 1

\* tailsync never overwrites or removes a file whose size or mtime differs from
\* the index entry it checked against.
NoOverwriteVisibleEdit == ~visibleLost

\* tailsync never overwrites or removes a user edit that the index does not hold.
NoLostLocalEdit == ~anyLost

\* When the index stamp matches the disk, the index hash is the disk content,
\* so Scan may reuse it.
ScanSeesEveryEdit == (disk.p /\ ~idx.del /\ disk.s = idx.s) => disk.c = idx.c

\* The index UpdatedAt for the path never goes backwards.
UpdatedAtNeverRegresses == ~regressed

\* After Run returns, index.json holds the last index state.
SavedAtExit == Quiet => saved = idx

\* Bytes that do not match the advertised hash never reach the sync folder.
NoCorruptAdopt == disk.c # Bad
=============================================================================
