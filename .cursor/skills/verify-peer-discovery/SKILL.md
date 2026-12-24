---
name: verify-peer-discovery
description: Model-check tailsync's peer discovery loop (Discovery.Run, tick, Kick, in-flight set, dial semaphore, backoff, softFail from session close) with TLA+/TLC. Use when you change internal/peer/discovery.go or how Manager starts dials or reports failed sessions to discovery.
---

# Verify peer discovery

One TLA+ model of `Discovery.Run` and its dial goroutines, checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `OneDialPerAddr` | At most one dial goroutine runs for an address at a time. | Two handshakes to the same peer at once: the nodes race against themselves and waste a connection. |
| `SemBound` | At most `DiscoveryConcurrency` dials run at once. | A large tailnet opens hundreds of QUIC dials at once. |
| `InflightMeansDialing` | An address stays in `d.inflight` only while a goroutine dials it. | `tryBeginDial` skips that address forever: a peer that was down once is never dialed again. |
| `KickNotLost` | A `Kick` that arrives while a tick runs leaves a token, so another tick follows. | The first dial after start waits a full `DiscoveryInterval` (10 s). |
| `TypeOK`, `DEADLOCK` | Counters stay in range; `Run` always exits after cancel. | A tick that never returns blocks `Manager.Close`. |

## Coverage

Sync commit: `c0793cd`

- `internal/peer/discovery.go`: `newDiscovery`, `Run`, `Kick`, `tick`, `tryBeginDial`, `endDial`, `softFail`, `clearBackoff`
- `internal/peer/manager.go`: `KickDiscovery`, `onSessionClose` (the `disc.softFail` call), `dialAndInstall` (as the dial that succeeds or fails, including its `HasAddr` early return)

## Bounds and assumptions

- Two addresses; `Candidates` returns `a1, a1, a2` each tick (a repeated `-peers` entry); `DiscoveryConcurrency = 1`; three timer ticks and two kicks. About 63,000 states, about 2 seconds.
- Time is abstract: an address is in backoff or not, and its backoff can expire at any time. Backoff lengths (`discoveryBackoffDuration`) are not checked.
- A dial succeeds or fails freely. What a successful dial does to the roster is in `verify-peer-session` and `verify-peer-handshake`.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-peer-discovery
.cursor/tla/run .cursor/skills/verify-peer-discovery InflightMeansDialing
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_InflightCheck` | `tryBeginDial`: `if _, ok := d.inflight[addr]; ok` | `OneDialPerAddr` |
| `G_SemAcquire` | tick goroutine: `select { case d.sem <- struct{}{}: ... }` | `SemBound` |
| `G_DeferEndDial` | tick goroutine: `defer d.endDial(addr)` first | `InflightMeansDialing` |
| `G_KickBuffered` | `newDiscovery`: `kick: make(chan struct{}, 1)` | `KickNotLost` |

At `c0793cd`, each check was broken in a scratch edit of `discovery.go` (in-flight check deleted; semaphore select and release deleted; `endDial` moved to the success path only; `kick` made unbuffered). The runner reported the named rule `VIOLATED` each time, and passed again after the edit was dropped. A `FALSE` `G_DeferEndDial` means "`endDial` runs only after a successful dial".

## Real bug or modeling error

1. Replay the path in Go terms (which tick, which candidate index, which goroutine held `d.sem`). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
