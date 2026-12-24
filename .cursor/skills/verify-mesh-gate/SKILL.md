---
name: verify-mesh-gate
description: Model-check tailsync's cached mesh trust gate (d.meshGate, refreshMeshGateFromSelf from listPeers, meshGateForHello from verifyPeerNodeID) against local Tailscale identity changes, with TLA+/TLC. Use when you change the meshGate cache, listPeers, verifyPeerNodeID, meshGateForHello, or how discovery candidates are chosen in -peers mode.
---

# Verify mesh gate

One TLA+ model of the `d.meshGate` cache (an `atomic.Pointer[meshGate]`) with one discovery refresher, two concurrent Hello checks, and a local Tailscale identity that changes while the daemon runs. Checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `NoStaleOverwrite` | The gate is never replaced by one built from an older status. Recorded finding, see below. | Hellos are checked against the old identity (old user or old tag) until the next discovery tick. |
| `EventuallyFreshDiscovery` | With discovery (no `-peers`), once the identity stops changing, the gate is empty or matches it. | After a re-login, re-tag, or a change that `newMeshGate` rejects, peers of the old identity stay trusted. |
| `EventuallyFreshStatic` | With `-peers`, the same. Recorded finding, see below. | As above, until restart. |
| `TypeOK`, `DEADLOCK` | Values stay in range; some step is always possible. | Model error. |

`EventuallyFresh*` are liveness properties. They assume weak fairness: the discovery loop keeps ticking, and a started status call finishes.

## Coverage

Sync commit: `c0793cd`

- `daemon/net.go`: `verifyPeerNodeID` (the gate part), `meshGateForHello`, `refreshMeshGateFromSelf`, `listPeers`
- `daemon/peers.go`: `discoveryCandidates` (`-peers` skips `listPeers`)
- `daemon/meshtrust.go`: `newMeshGate` (as "valid identity gives a gate, invalid identity gives an error")

## Bounds and assumptions

- Identities: users `u1`, `u2`, and one identity that `newMeshGate` rejects. Two identity changes, two concurrent Hellos, both modes. About 5,000 states, about 5 seconds.
- `meshGate.allows`, WhoIs, and the claimed node ID check are pure functions of their inputs and are not modeled; only which identity the gate came from is.
- `closeNetworkBackend` stores `nil` after the mesh is closed, when no Hello check can run; it is not modeled.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-mesh-gate
.cursor/tla/run .cursor/skills/verify-mesh-gate EventuallyFreshDiscovery
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_RefreshClearsOnError` | `refreshMeshGateFromSelf`: `if err != nil { d.meshGate.Store(nil) ... }` | `EventuallyFreshDiscovery` |
| `G_RefreshStores` | `refreshMeshGateFromSelf`: `d.meshGate.Store(&g)` | `EventuallyFreshDiscovery` |

At `c0793cd`, each `Store` call was deleted in a scratch edit of `net.go`. Each edit compiled, the runner reported `EventuallyFreshDiscovery` `VIOLATED` (the identity becomes invalid or changes user, and the gate keeps the old user forever), and it passed again (with only the two recorded findings) after the edit was dropped.

## Findings at the sync commit

`findings.tsv` records two rules that the current code breaks:

1. `NoStaleOverwrite`: `refreshMeshGateFromSelf` (after `lc.Status`) and `meshGateForHello` (after `lc.StatusWithoutPeers`) both read a status, then `Store` a gate with no compare. Trace: the refresher reads status for `u1`; the identity changes; a Hello finds the gate empty, reads the new status, and stores the new gate; the refresher then stores the `u1` gate. The next discovery tick (`DiscoveryInterval`) repairs it.
2. `EventuallyFreshStatic`: with `-peers`, `discoveryCandidates` returns `d.cfg.Peers` and never calls `listPeers`. The first Hello fills the gate, and nothing refreshes it until the daemon stops. Trace: Hello caches the `u1` gate; the identity changes to `u2` (or to one `newMeshGate` rejects); the gate stays `u1`.

The runner prints these as `FINDING` and exits `0`. If a code change fixes one, the runner prints `STALE`: remove the line from `findings.tsv` and this section.

## Real bug or modeling error

1. Replay the path in Go terms (which goroutine read which status, and in which order the `Store` calls ran). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass. A real bug that is not fixed yet goes into `findings.tsv`, with this SKILL.md updated.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
