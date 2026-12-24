---
name: verify-daemon-lifecycle
description: Model-check the goroutine lifecycle of tailsync's Daemon.Run (main select loop, fs watch goroutine, pull goroutine, onPeerStream handlers, notify goroutines, the needReconcile and needPull signals, and the deferred shutdown order) with TLA+/TLC. Use when you change daemon/run.go, daemon/watch.go, the signal type, the WaitGroups in Daemon, closeMesh, or closeNetworkBackend.
---

# Verify daemon lifecycle

One TLA+ model of every goroutine that `Daemon.Run` starts or waits for, and of the deferred shutdown sequence, checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `NoLostWatchEvent` | A watch event that arrives while the main loop is busy still causes a later reconcile. | A local change waits for the next `ScanInterval` instead of the watch debounce. |
| `NoLostPullRequest` | An inbound notify or sync tick that arrives while a pull runs still causes a later pull. | A peer's change waits for the next `SyncInterval`. |
| `NoAddAfterWait` | No `streamWG`, `pullWG`, or `notifyWG` gets `Add` after its `Wait` in `Run`'s defer started. | `sync.WaitGroup` misuse: `Wait` returns early or panics, and a goroutine outlives `Run`. |
| `NoRootUseAfterClose` | Nothing uses `d.root` after `root.Close()`. | Reconcile, pull, or serve fails with "file already closed" during shutdown. |
| `NoMeshUseAfterClose` | The pull goroutine does not read `d.mesh` while or after `closeMesh` sets it to `nil`. Recorded finding, see below. | Data race on `d.mesh`. |
| `NoNilMeshDeref` | The pull goroutine never calls `Sessions()` on a nil `d.mesh`. Recorded finding, see below. | Nil pointer panic during shutdown. |
| `TypeOK`, `DEADLOCK` | Values stay in range; `Run` always returns after cancel. | Shutdown hangs. |

## Coverage

Sync commit: `c0793cd`

- `daemon/run.go`: `signal`, `newSignal`, `signal.request`, `Run` (main select loop, pull goroutine, deferred shutdown)
- `daemon/watch.go`: `startFSWatch` (the stop function), `watchLoop` (the `requestReconcile` call)
- `daemon/serve.go`: `onPeerStream` (`d.streamWG.Add(1)` inside the handler)
- `daemon/notify.go`: `scheduleNotify` (ctx check, then `d.notifyWG.Go`), `onNotify`, `requestPull`
- `daemon/apply.go`: `pullPeers` (the `d.mesh` reads)
- `daemon/net.go`: `closeMesh`, `closeNetworkBackend`

## Bounds and assumptions

- Two watch events, two stream handlers, two notify fan-outs. About 52,000 states, about 4 seconds.
- `Manager.Close` returns only after every session is closed and its stream handlers returned; `verify-peer-session` checks that.
- Reconcile, pull, and serve each count as one use of `d.root`. Their inner steps are in `verify-sync-apply`.
- `netmon.Monitor.InjectEvent` after `closeNetworkBackend` is a non-blocking send to a channel that is never closed, so it is not modeled.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-daemon-lifecycle
.cursor/tla/run .cursor/skills/verify-daemon-lifecycle NoAddAfterWait
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_SignalBuffered` | `newSignal`: `make(chan struct{}, 1)` | `NoLostWatchEvent`, `NoLostPullRequest` |
| `G_SignalNonBlocking` | `signal.request`: `select { case s <- struct{}{}: default: }` | `DEADLOCK` |
| `G_CloseMeshBeforeStreamWait` | defer: `d.closeMesh()` then `d.streamWG.Wait()` | `NoAddAfterWait` |
| `G_PullWaitBeforeNotifyWait` | defer: `d.pullWG.Wait()` then `d.notifyWG.Wait()` | `NoAddAfterWait` |
| `G_RootCloseLast` | defer: last WaitGroup wait, `d.closeNetworkBackend()`, then `root.Close()` | `NoRootUseAfterClose` |

At `c0793cd`, each check was broken in a scratch edit of `run.go` (unbuffered signal; `default:` deleted; the two pairs of waits swapped; `root.Close()` moved up after `stopWatch()`). Each edit compiled, the runner reported the named rule `VIOLATED`, and it passed again (with only the two recorded findings) after the edit was dropped. Example without `G_SignalNonBlocking`: a second watch event blocks the watch goroutine while the main loop is in its defer, so `stopWatch` waits forever.

## Findings at the sync commit

`findings.tsv` records two rules that the current code breaks:

1. `NoMeshUseAfterClose`: after ctx is cancelled, the pull goroutine's `select` can still pick `<-d.needPull` (a token from a sync tick or an inbound notify). `pullPeers` then reads `d.mesh` with no lock, while `Run`'s defer runs `closeMesh`, which writes `d.mesh = nil`. `pullWG.Wait()` runs only after `closeMesh`. Trace: `Cancel`, `MainExit`, `stopWatch`, `closeMesh` starts, `PullWake`, `PullCheckMesh`.
2. `NoNilMeshDeref`: in the same window, `pullPeers` sees `d.mesh != nil`, `closeMesh` sets it to `nil`, and `d.mesh.Sessions()` runs on a nil `*Manager` and panics. Trace: as above, then `closeMesh` ends, `PullUseMesh`.

The runner prints these as `FINDING` and exits `0`. If a code change closes the window, the runner prints `STALE`: remove the line from `findings.tsv` and this section.

## Real bug or modeling error

1. Replay the path in Go terms (which goroutine, which `select` case, which defer step). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass. A real bug that is not fixed yet goes into `findings.tsv`, with this SKILL.md updated.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
