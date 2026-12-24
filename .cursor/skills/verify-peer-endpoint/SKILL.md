---
name: verify-peer-endpoint
description: Model-check tailsync's QUIC endpoint (Endpoint.AddPacketConn, the per-bind acceptLoop, the unbuffered acceptCh handoff, Endpoint.Accept, Endpoint.Close, Manager.acceptLoop) with TLA+/TLC. Use when you change internal/peer/endpoint.go or how Manager accepts inbound QUIC connections.
---

# Verify peer endpoint

One TLA+ model of the QUIC `Endpoint` and the goroutines that accept connections through it, checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `CloseReleasesBinds` | After `Endpoint.Close` returns, no listener, transport, or packet conn is still open, also when `AddPacketConn` runs at the same time as `Close`. | A UDP socket and its accept goroutine leak; a restart on the same port fails with "address in use". |
| `NoConnLeak` | When every accept goroutine has stopped, each accepted QUIC connection is closed or owned by `handleInbound`. | The remote peer keeps a half-open connection until its idle timeout and does not redial. |
| `NoHandoffAfterClose` | `Endpoint.Accept` never returns a connection after `Close` cancelled the endpoint context. | `Manager` starts `handleInbound` on a node that is shutting down. |
| `TypeOK`, `DEADLOCK` | Counters stay in range; `Close` and every accept goroutine always finish. | `Manager.Close` blocks in `acceptWG.Wait()`. |

## Coverage

Sync commit: `c0793cd`

- `internal/peer/endpoint.go`: `AddPacketConn`, `acceptLoop`, `Accept`, `Close`
- `internal/peer/manager.go`: `acceptLoop` (as the only caller of `Endpoint.Accept`), `AddPacketConn`, the `m.endpoint.Close()` call in `Close`
- `daemon/net.go`: the `m.AddPacketConn(pc)` call (a bind can arrive at any time, also during shutdown)

## Bounds and assumptions

- Two binds (one added before `Start`, one later); three QUIC connections in total. About 2,500 states, about 1 second.
- `listener.Accept` can return a connection at any time while its bind is open, also after the endpoint context is cancelled.
- Accept errors that are not shutdown errors (the `acceptResult{err: err}` path) are not modeled; they end only that bind's loop.
- `Dial` and `LocalAddrs` read `e.binds` under `e.mu` and do not change state; they are not modeled. What `handleInbound` does with a connection is in `verify-peer-handshake` and `verify-peer-session`.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-peer-endpoint
.cursor/tla/run .cursor/skills/verify-peer-endpoint NoConnLeak
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_AddChecksClosed` | `AddPacketConn`: `if e.closed { _ = pc.Close(); return net.ErrClosed }` | `CloseReleasesBinds` |
| `G_SenderClosesOnCancel` | `acceptLoop`: `case <-e.ctx.Done(): _ = conn.CloseWithError(0, "shutdown")` | `NoConnLeak` |
| `G_AcceptRechecksCtx` | `Accept`: `if e.ctx.Err() != nil { _ = r.conn.CloseWithError(...); return nil, net.ErrClosed }` | `NoHandoffAfterClose` |

At `c0793cd`, each check was deleted in a scratch edit of `endpoint.go`. The runner reported the named rule `VIOLATED` each time, and passed again after the edit was dropped. Example trace without `G_SenderClosesOnCancel`: a listener accepts a connection, `Close` sets `closed` and cancels, the accept goroutine takes the `ctx.Done()` case and returns, `Manager.acceptLoop` exits, `Close` returns, and the connection is still open.

## Real bug or modeling error

1. Replay the path in Go terms (which bind, which goroutine held the connection, where `Close` was). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
