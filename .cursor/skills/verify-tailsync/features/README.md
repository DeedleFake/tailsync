# tailsync verification map

This directory is the maintained source for verifying the user-facing behavior of tailsync. Read the index before driving the daemons, then use the matching feature file as the recipe.

## Baseline preconditions

- From the repository root, set `T=.cursor/skills/verify-tailsync/scripts/tsv` and a fresh run id `R` (`[a-z0-9-]+`).
- Run `$T launch $R`. Require the `tsv: ready.` line.
- Run `$T doctor $R`. Require exit `0` and only `ok` lines.
- Both sync dirs start empty. Each recipe creates its own files, using names unique to that recipe.
- Never drive a tailsync instance that this run did not launch.

## Driving conventions

- Make every user action through `$T do $R <feature-id>/<sub-feature-id> <a|b|none> '<command>'`. The command runs in that node's sync dir.
- Prove every positive result with `$T wait $R <feature-id>/<sub-feature-id> <node> <path> <=TEXT|sha256|absent>`. Do not use a fixed `sleep` for a positive check.
- For a negative result (a path must not sync), sync a marker file after the change, wait for the marker on the peer, then assert the path is absent.
- Write content with `printf '<text>'` (no trailing newline) so `=<text>` in `wait` matches exactly.
- Treat every command as literal. Keep quoted names and flags unchanged.
- Run `$T doctor $R` after every `$T start`.

## Proof and skip reporting

- Capture the user action and the resulting state on the other node, not only the final tree.
- Run `$T snapshot $R <feature-id>` at the end of each feature. Cite `<sub-feature-id>/transcript.txt`, `*.tree.tsv`, `*.sha256`, and the relevant log lines, all under `<evidence>/<feature-id>/`.
- Metadata proof compares `mode=` and `mtime=` for the same path in `a.tree.tsv` and `b.tree.tsv`.
- Deletion proof includes the `"deleted": true` tombstone in `*.index.json`.
- Report an unreachable path with the attempted command and the unmet precondition.
- State that runs use `-plain`. Do not report a tailnet path (host mode, tsnet, mesh trust) as verified through `-plain`.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior. It then uses exactly four H2 sections in this order.

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with tsv` starts with `Preconditions:` and uses labeled bullets that pair each user action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

Keep implementation details out of the map. Name only user paths, stable handles, required state, commands, and observable proof.

## Features

- [File sync](./file-sync.md) covers create, nested paths, edits in both directions, permission and mtime sync, and catch-up after a restart.
- [Deletion](./deletion.md) covers live deletes, deletes made while the daemon was stopped, and tombstones.
- [Conflicts](./conflicts.md) covers last-writer-wins when both nodes change the same file.
- [Sync boundaries](./sync-boundaries.md) covers what never syncs: `.tailsync*` names, symlinks, empty directories, and files over 64 MiB.
- [Startup and modes](./startup-modes.md) covers CLI flag validation and network-mode startup errors.
