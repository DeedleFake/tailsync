---
name: verify-peer-session
description: Model-check tailsync's peer session lifecycle (Session.Close, stream-handler gate, Roster ownership, Manager install/activate/discard and Manager.Close) with TLA+/TLC. Use when you change internal/peer/session.go, roster.go, or the install, activate, discard, or Close paths in manager.go.
---

# Verify peer session lifecycle

One TLA+ model of how `internal/peer` creates, installs, serves, replaces, and closes the sessions for one remote node, checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `NoHandlerAfterClose` | After `Session.Close` finishes waiting on `s.streamWG`, no stream handler runs. | A handler runs `daemon.onPeerStream` after shutdown set `d.root = nil`: panic, or `streamWG.Add` after `Wait`. |
| `NoOrphanSession` | A session that finished activation, and that nobody is closing, is the roster's current session for its node. | The daemon serves a live connection that `Manager.Sessions` does not return: no pulls or notifies reach that peer, and discovery dials a duplicate. |
| `ShutdownClosesAll` | When `Manager.Close` returns, the roster is empty and every session it created is closed. | A session keeps serving streams after the daemon tears down its root and index. |
| `TypeOK`, `DEADLOCK` | Variables stay in range; every state has a next step until `Manager.Close` returns. | A `Close` or `wg.Wait` that never returns hangs shutdown. |

## Coverage

Sync commit: `c0793cd`

- `internal/peer/session.go`: `newSession`, `Healthy`, `Closed`, `setOnClose`, `Invalidate`, `Close`, `spawnStreamHandler`, `startServe`, `handleInboundStream`, `startHeartbeat` (failure only)
- `internal/peer/roster.go`: `Get`, `Install`, `RemoveIfCurrent`, `CloseAll` (`preferNewSession` is a free choice here; `verify-peer-handshake` models it)
- `internal/peer/manager.go`: `Close`, `installAndActivate`, `activateIfCurrent`, `stillCurrent`, `discardSession`, `onSessionClose`; the `m.wg` goroutines from `acceptLoop` and the discovery tick

Each TLA+ action names its Go function in a comment. One action is one step that runs under one lock or one atomic operation in the code.

## Bounds and assumptions

- Two sessions for one remote node id (`Sess = {s1, s2}`, symmetric), one inbound stream per session. About 130,000 distinct states, a few seconds.
- A handshake can fail at any time. A serving session can fail at any time (heartbeat `Invalidate`, or the remote closes and the accept loop calls `s.Close`).
- `closeOnce` is modeled as one closer; other `Close` callers wait for `cpc = "done"`.
- Not modeled: QUIC internals, `onSessionClose`'s `disc.softFail` (see `verify-peer-discovery`), the two-node handshake race (see `verify-peer-handshake`), endpoint accept (see `verify-peer-endpoint`).

## Run

```bash
.cursor/tla/run .cursor/skills/verify-peer-session            # all rules
.cursor/tla/run .cursor/skills/verify-peer-session NoOrphanSession
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, and prints:

- `== guards`: each guard in `guards.tsv` is `TRUE` when its pattern is in the Go source. A `FALSE` guard turns that check off in the model, so a code change that drops the check fails the rule it protects.
- `== result`: `PASS`, `VIOLATED` (new), `FINDING` (recorded in `findings.tsv`), `STALE` (a recorded finding no longer reproduces), or `ERROR`.
- Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints: it gives each violation as its shortest path in plain words, and charts the states when the rules hold.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_SpawnChecksClosed` | `spawnStreamHandler`: `if s.closed.Load()` under `s.mu` | `NoHandlerAfterClose` |
| `G_RemoveIfCurrent` | `RemoveIfCurrent`: `r.sessions[sess.nodeID] == sess` | `NoOrphanSession`, `ShutdownClosesAll` |
| `G_ActivateChecksCtx` | `activateIfCurrent`: `runCtx.Err() != nil` | `ShutdownClosesAll` |

At `c0793cd`, each guard was deleted from the Go source in a scratch edit, the runner reported the named rule `VIOLATED`, and the edit was dropped. Example path for `G_RemoveIfCurrent`: session 1 serves, its connection fails, and `Close` takes its `onClose`; session 1 is discarded; session 2 installs and activates; session 1's `onSessionClose` then deletes session 2 from the roster.

## Real bug or modeling error

1. Replay the path in Go terms against the covered files. If each step is possible in the code (same lock, same order), it is a real bug. Write a failing Go test with the same order if you can.
2. If a step is not possible in the code (the model splits one locked step into two, or lets a step run that a lock or check forbids), fix the model to match the code. Never weaken a rule or add a guard that the code does not have to make the check pass.
3. A `FALSE` guard after a refactor that kept the check in a new form: update the pattern in `guards.tsv`, not the model.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Then:

1. Read the diff of the covered functions. Update the actions, guards, and rules that it changes.
2. Run the check. Make sure each guard still matches the code it names.
3. When the model describes the code at the new commit, change `Sync commit:` above to that commit. Do not move it forward on a pass alone.
