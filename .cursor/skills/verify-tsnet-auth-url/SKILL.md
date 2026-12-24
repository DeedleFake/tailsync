---
name: verify-tsnet-auth-url
description: Model-check tailsync's tsnet login URL reporting (authURLTracker.observe, watchTSNetAuthURL, watchIPNAuthBus, pollAuthStatus, and stopAuthWatch in listenTSNet) against the Config.OnAuthURL contract, with TLA+/TLC. Use when you change daemon/auth.go, Config.OnAuthURL, or the auth watch start and stop in listenTSNet.
---

# Verify tsnet auth URL

One TLA+ model of the two goroutines that report the tsnet login URL (the IPN bus watcher and the status poll loop), the shared `authURLTracker`, and the stop sequence after `tsnet.Server.Up` returns. Checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `OneURLEmittedOnce` | While the backend has handed out only one login URL, `OnAuthURL` gets it at most once. | The host opens the same browser login page twice. |
| `NoEmitAfterUp` | `OnAuthURL` is never called after `listenTSNet` stopped the auth watch. | The host gets a login URL after login finished, against the `OnAuthURL` doc ("while Up is still waiting"). |
| `AtMostOncePerURL` | `OnAuthURL` is called at most once per distinct URL (the `Config.OnAuthURL` doc). Recorded finding, see below. | The host shows an old, possibly expired, login URL again. |
| `NoRepeatInARow` | `OnAuthURL` never gets the same URL two calls in a row. Recorded finding, see below. | As above. |
| `TypeOK`, `DEADLOCK` | Values stay in range; `listenTSNet` always gets past `stopAuthWatch`. | `listenTSNet` hangs after a successful login. |

## Coverage

Sync commit: `c0793cd`

- `daemon/auth.go`: `authURLTracker.observe`, `watchTSNetAuthURL`, `watchIPNAuthBus`, `pollAuthStatus`, `authURLToObserve`, `notifyBackendRunning`
- `daemon/net.go`: `listenTSNet` (the `stopAuthWatch` function around `s.Up`)
- `daemon/daemon.go`: the `Config.OnAuthURL` contract

## Bounds and assumptions

- The backend hands out up to three login URLs, in order, then runs. About 3,800 states, about 2 seconds.
- The bus delivers notifies in order, but it can lag behind the poll loop. A poll reads the current URL at one time and observes it later.
- The `NeedsLogin` path, where the bus goroutine calls `pollAuthStatus` itself, adds a third observer of the same kind and is not modeled separately.
- `OnAuthURL` returns quickly, as its doc requires.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-tsnet-auth-url
.cursor/tla/run .cursor/skills/verify-tsnet-auth-url NoEmitAfterUp
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_Dedup` | `observe`: `if url == t.lastURL { t.mu.Unlock(); return }` | `OneURLEmittedOnce` |
| `G_WaitBus` | `watchTSNetAuthURL` defer: `busCancel(); <-busDone` | `NoEmitAfterUp` |
| `G_WaitWatch` | `listenTSNet`: `stopAuthWatch = func() { cancel(); <-watchDone }` | `NoEmitAfterUp` |

At `c0793cd`, each check was broken in a scratch edit (the dedup compare changed to `false && ...`; each `<-busDone` or `<-watchDone` wait deleted). Each edit compiled, the runner reported the named rule `VIOLATED`, and it passed again (with only the two recorded findings) after the edit was dropped. Example without `G_Dedup`: the bus and the poll both see the first URL, and `OnAuthURL` gets it twice.

## Findings at the sync commit

`findings.tsv` records two rules that the current code breaks. Both have one cause: `t.lastURL` holds the last URL observed, not the newest URL, and the bus goroutine and the poll loop observe URLs in no fixed order. `emit` also runs outside `t.mu`, so two emits can arrive at the host in the other order.

1. `AtMostOncePerURL`: the backend has URL 2; the bus is still at URL 1. The poll observes 2 and emits it; the bus observes 1 (`lastURL = 1`); the next poll observes 2 again and emits it a second time.
2. `NoRepeatInARow`: the same trace, when the poll's second emit of URL 2 runs before the bus's emit of URL 1.

A fix must make `lastURL` move only forward (for example, ignore a URL that was already emitted). The runner prints these as `FINDING` and exits `0`. If a code change fixes them, the runner prints `STALE`: remove the lines from `findings.tsv` and this section.

## Real bug or modeling error

1. Replay the path in Go terms (which goroutine observed which URL, and when each emit ran). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass. A real bug that is not fixed yet goes into `findings.tsv`, with this SKILL.md updated.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
