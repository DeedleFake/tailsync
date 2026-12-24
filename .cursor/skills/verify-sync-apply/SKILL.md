---
name: verify-sync-apply
description: Model-check how tailsync applies remote changes to one file (applyRemote, deleteLive, commitContent, pullAndVerify, the syncTxn lock, reconcile, and the shutdown save) against concurrent peer pulls, user edits, and shutdown, with TLA+/TLC. Use when you change daemon/apply.go, daemon/reconcile.go, the save logic in daemon/run.go, or Scan, Wins, and SetIfWins in internal/index.
---

# Verify sync apply

One TLA+ model of a single synced path: the `Run` main loop, one `pullFromSession` goroutine per peer session, and a user who edits the file on disk at any time. Checked with TLC.

## Rules

| Rule | Plain statement | Harm if broken |
|------|-----------------|----------------|
| `NoOverwriteVisibleEdit` | A peer write or delete never replaces a file whose size or mtime differs from its index entry. | A local edit that the next scan would sync is lost. |
| `NoLostLocalEdit` | A peer write or delete never replaces a user edit that the index does not hold. Recorded finding, see below. | A local edit is lost. |
| `ScanSeesEveryEdit` | When the index entry has the same size and mtime as the disk, it has the disk's hash. Recorded finding, see below. | `Scan` reuses the old hash; the local edit never syncs, and a later peer write replaces it. |
| `UpdatedAtNeverRegresses` | The index `UpdatedAt` for a path never goes backwards. | An older peer version replaces a newer one, or brings back a file that a newer delete removed. |
| `SavedAtExit` | After `Run` returns, `index.json` holds the last index state. | After restart, `Scan` sees pulled files as local edits and sends them back with a new `UpdatedAt`. |
| `NoCorruptAdopt` | Bytes that do not match the advertised hash never reach the sync folder. | A torn or corrupt transfer is written to disk and spreads to other peers. |
| `TypeOK`, `DEADLOCK` | Values stay in range; `Run` always returns after cancel. | Shutdown hangs on `d.sync.mu`. |

## Coverage

Sync commit: `c0793cd`

- `daemon/apply.go`: `applyRemote`, `decideApply` (tombstone, delete-live, content), `pullAndVerify`, `deleteLive`, `commitContent`, `diskUnsynced`, `pullFromSession` (the `changed` save and the early `ctx.Err()` return), `lockSync`, `syncTxn.save`
- `daemon/reconcile.go`: `reconcile`
- `daemon/run.go`: the `ctx.Done()` case of the main loop (shutdown save)
- `internal/index/index.go`: `Wins`, `SetIfWins`, `Set`
- `internal/index/scan.go`: `Scan` (hash reuse when size and mtime match), `Apply`, `stampUpdatedAt`

## Bounds and assumptions

- One path; two peer sessions apply to it at the same time. Each session offers one of: content `1` at `UpdatedAt` 2, content `2` at `UpdatedAt` 3, or a delete at `UpdatedAt` 3. The user edits the file twice; `UpdatedAt` stays at or below 4. About 22,000 states, about 3 seconds.
- A "stamp" stands for size plus mtime. Each write by the user or by `WriteFile` gives a new stamp, so mtime granularity is not modeled.
- `applyMetaOnly` (`adoptMeta`), `maybeSave`, delta fallback and retry, the size limit, and the user deleting the file are not modeled. `adoptMeta` has the same stat-then-change window as `commitContent`.
- `Scan` runs as one step under `d.sync.mu`.

## Run

```bash
.cursor/tla/run .cursor/skills/verify-sync-apply
.cursor/tla/run .cursor/skills/verify-sync-apply SavedAtExit
```

Needs `java` (11 or later) and `curl`. The runner downloads TLC 1.7.4 once (SHA-256 pinned) into `~/.cache/tailsync-tla`, works in a temporary folder outside the repo, turns each guard in `guards.tsv` into a model constant (`TRUE` when its pattern is in the Go source), and prints `PASS`, `VIOLATED`, `FINDING`, `STALE`, or `ERROR` per rule. Exit `0` clean, `1` new violation or stale finding, `2` tool or model error.

Read every result with the `/statechart` skill, using the model and config paths the runner prints.

## Guards and mutation proof

| Guard | Code | Rule that fails without it |
|-------|------|----------------------------|
| `G_ApplyChecksCtx` | `applyRemote`: `ctx.Err()` check after the first `lockSync` | `SavedAtExit` |
| `G_CommitChecksCtx` | `applyRemote`: `ctx.Err()` check after the relock, before `commitContent` | `SavedAtExit` |
| `G_CommitRechecksWins` | `commitContent`: `if ok && !index.Wins(cur, re)` | `UpdatedAtNeverRegresses` |
| `G_CommitChecksDisk` | `commitContent`: `if unsynced { ... "skip content commit"` | `NoOverwriteVisibleEdit` |
| `G_DeleteChecksDisk` | `deleteLive`: `if unsynced { ... "skip peer delete"` | `NoOverwriteVisibleEdit` |
| `G_HashCheck` | `pullAndVerify`: `if got == remote.Hash` | `NoCorruptAdopt` |

At `c0793cd`, each check was broken in a scratch edit of `apply.go` (each `ctx.Err()` block deleted; the other conditions changed to `false && ...` or `true || ...`). The runner reported the named rule `VIOLATED` each time, and passed again (with only the two recorded findings) after the edit was dropped. Example without `G_CommitRechecksWins`: session 2 deletes the file at `UpdatedAt` 3 while session 1 pulls content at `UpdatedAt` 2; session 1 then writes its content and sets the index back to 2.

## Findings at the sync commit

`findings.tsv` records two rules that the current code breaks. Both come from a check-then-act window against a user process that tailsync cannot lock:

1. `NoLostLocalEdit`: `deleteLive` and `commitContent` call `diskUnsynced` (a stat), then `Remove` or `WriteFile` (temp file, fsync, rename). A user save between the two is deleted or replaced. Trace: `Start`, `DelCheck`, `UserEdit`, `Remove`.
2. `ScanSeesEveryEdit`: `commitContent` writes the file, then `diskMeta` stats it and stores that size and mtime with the remote hash. A user save between `WriteFile` and the stat is recorded as the remote content. `Scan` then reuses the remote hash, so the edit never syncs until the file changes again. Trace: `Write`, `UserEdit`, `Meta`.

The runner prints these as `FINDING` and exits `0`. If a code change closes a window, the runner prints `STALE`: remove the line from `findings.tsv` and this section.

## Real bug or modeling error

1. Replay the path in Go terms (which session goroutine held `d.sync.mu`, which line the user write fell between). If each step is possible in the code, it is a real bug.
2. If a step is impossible in the code, fix the model to match it. Never weaken a rule to make it pass. A real bug that is not fixed yet goes into `findings.tsv`, with this SKILL.md updated.
3. A `FALSE` guard after a refactor that kept the check: update the pattern in `guards.tsv`.

## When the covered code changes

The runner warns when a covered file differs from the sync commit. Read the diff of the covered functions, update the actions and guards that it changes, run the check, and only then change `Sync commit:` above to the new commit.
