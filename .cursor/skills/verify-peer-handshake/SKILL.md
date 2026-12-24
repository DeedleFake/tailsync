---
name: verify-peer-handshake
description: Model-check that two tailsync nodes that dial each other at the same time (glare) converge on one shared QUIC session, with TLA+/TLC. Use when you change internal/peer/handshake.go, the inbound decide in Manager.handleInbound, Manager.dialAndInstall, or Roster.Install / preferNewSession / PreferredDialer.
---

# Verify peer handshake convergence

One TLA+ model of two nodes, `A < B`, that dial each other through discovery, answer Hello with HelloOK or AlreadyConnected, install sessions, and close the losers, checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `EventuallyConverged` | Both nodes end up holding the same live connection, and keep it. | The nodes close each other's sessions and redial forever: no sync between them. |
| `NoStrayEnd` | Every open session end on a live connection is its node's roster entry. | A session that `Roster.Install` replaced or rejected stays open and serves streams the daemon does not track. |
| `TypeOK`, `DEADLOCK` | Variables stay in range; the model never stops before the nodes converge. | A stuck handshake. |

## Coverage

Sync commit: `c0793cd`

- `internal/peer/handshake.go`: `outboundHandshake`, `inboundHandshake` (decide, verify, reply), `errAlreadyConnected`
- `internal/peer/manager.go`: `handleInbound` (the `decide` closure), `dialAndInstall` (`HasAddr` check, owned-connection close on failure), `installAndActivate`, `onSessionClose`
- `internal/peer/roster.go`: `Install`, `PreferredDialer`, `preferNewSession`, `dialerNodeID`, `HasAddr`, `RemoveIfCurrent`
- `internal/peer/discovery.go`: `tryBeginDial` (one dial per address at a time; the rest is in `verify-peer-discovery`)

## Bounds and assumptions

- Two nodes, four connection slots that are reused once both ends are gone, so redials are unbounded. One network loss without a close frame (`MaxDrops = 1`). About 240,000 states, about 20 seconds.
- `EventuallyConverged` assumes fairness: every enabled code step eventually runs, and discovery keeps dialing while a node has no healthy session (strong fairness on `Dial`). Network loss is never forced.
- Identity verification always passes (`verify-mesh-gate` covers trust). `activateIfCurrent` succeeds (`verify-peer-session` covers its races).
- Not modeled: more than two nodes, timing of backoff and heartbeats, protocol version mismatch.

## Observation (not a rule failure)

With a dial budget instead of fairness, TLC showed this path: the network drops connection 1. `B` has not noticed (its heartbeat has not failed), so `B` still holds connection 1 as healthy. `A` redials. `B`'s `decide` accepts (A is the preferred dialer) and sends HelloOK, then `Roster.Install` keeps connection 1, because both sessions were dialed by `A` and `preferNewSession` is false. `B` closes the new connection. This repeats until `B`'s heartbeat fails, which takes up to `HeartbeatInterval + HeartbeatTimeout` (30 s by default). The nodes still converge. Reconnect after a one-sided loss is slow, and `decide` and `Install` disagree on this case.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-peer-handshake
.cursor/tla/run .cursor/skills/verify-peer-handshake EventuallyConverged
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints. A broken `EventuallyConverged` is a loop: the path ends with "back to state N", and the steps after state N repeat forever.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_InstallPrefers` | `Roster.Install`: `cur != nil && cur.Healthy() && !preferNewSession(sess, cur)` | `EventuallyConverged` |

At `c0793cd`, a scratch edit removed `&& !preferNewSession(sess, cur)` (the oldest session always wins). The runner reported `EventuallyConverged` `VIOLATED`: both nodes dial, each installs the other's connection first and rejects its own, both connections close, and the pattern repeats. The edit was dropped and the check passed again.

The `decide` check (`PreferredDialer(...) == remoteID`) only saves a round trip: `Install` makes the final choice. No rule depends on it, so it has no guard.

## Real bug or modeling error

1. Replay the path in Go terms: which node dialed which connection, which `Install` kept or replaced which session. If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code (for example, the model lets a node dial while `HasAddr` is true), fix the model to match the code. Never weaken a rule or the fairness to make it pass.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
