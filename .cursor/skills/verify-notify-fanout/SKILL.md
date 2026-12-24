---
name: verify-notify-fanout
description: Model-check tailsync's change-notify fan-out (scheduleNotify, notifyTracker claim/confirm/release/mark, the per-session notify goroutines, the release watcher, onNotify) with TLA+/TLC. Use when you change daemon/notify.go or where scheduleNotify and onNotify are called.
---

# Verify notify fan-out

One TLA+ model of two `scheduleNotify` calls for the same content key that run at the same time (the `Run` main loop and `pullFromSession` both call it), checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `NoConcurrentDuplicate` | Two fan-outs never send the same key at the same time. | Each peer gets the notify twice and pulls twice. |
| `NoStuckInflight` | When every notify goroutine has finished, the key is not left in `t.inflight`. | `claim` skips the key forever: later changes with the same content key are never announced. |
| `SeenOnlyIfDelivered` | A fan-out marks the key seen only after some peer got the notify. | The key is suppressed for `notifySeenTTL` (10 min) although no peer knows about the change; peers see it only at the next `SyncInterval` pull. |
| `SemBound` | At most `maxParallelNotifies` `notifySession` calls run at once per fan-out. | A large tailnet opens a stream to every peer at once. |
| `TypeOK`, `DEADLOCK` | Counters stay in range; the watcher and every sender finish, also after cancel. | `notifyWG.Wait()` in `Run` blocks shutdown. |

## Coverage

Sync commit: `c0793cd`

- `daemon/notify.go`: `notifyTracker.lock`, `claim`, `mark`, `notifyClaim.confirm`, `notifyClaim.release`, `scheduleNotify`, `onNotify` (the `mark` path), `notifySession` (as a call that succeeds or fails)

## Bounds and assumptions

- One content key; two fan-outs; two sessions; `maxParallelNotifies = 1`; one inbound `onNotify` mark. About 1,000 states, about 1 second.
- `seen` expires (`notifySeenTTL`) only when no fan-out for the key is running. `notifySession` has a 15 s timeout and the TTL is 10 min.
- The ctx can be cancelled at any time. `requestPull` from `onNotify` is in `verify-daemon-lifecycle`.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-notify-fanout
.cursor/tla/run .cursor/skills/verify-notify-fanout NoStuckInflight
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_ClaimChecksInflight` | `claim`: `if seen \|\| inflight { continue }` | `NoConcurrentDuplicate` |
| `G_BatchAddBeforeGo` | `scheduleNotify`: `batchWG.Add(1)` before `d.notifyWG.Go` | `NoConcurrentDuplicate` |
| `G_SemAcquire` | sender: `case sem <- struct{}{}: defer func() { <-sem }()` | `SemBound` |
| `G_SuccessOnlyOnNil` | sender: `if err := d.notifySession(...); err != nil { return }` before `anyOK.Store(true)` | `SeenOnlyIfDelivered` |
| `G_ReleaseOnFailure` | watcher: `if !anyOK.Load() { claim.release() }` | `NoStuckInflight` |

At `c0793cd`, each check was broken in a scratch edit of `notify.go` (`inflight` ignored in `claim`; `batchWG.Add(1)` moved into the goroutine; the semaphore case replaced by `default`; the error check changed to `false && err != nil`; the release deleted). Each edit compiled, the runner reported the named rule `VIOLATED`, and it passed again after the edit was dropped. Example with `batchWG.Add(1)` in the goroutine: fan-out 1 claims the key, its watcher sees a zero `batchWG` and releases the claim before any sender runs, and fan-out 2 claims the same key.

## Real bug or modeling error

1. Replay the path in Go terms (which caller started each fan-out, which sender finished first). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
