---
name: verify-tailsync
description: Launch two real tailsync daemons on localhost (-plain mode), drive directory sync the way a user does (edit files, stop and restart nodes, run the CLI), and capture logs, file trees, hashes, and index.json as proof. Use when you change sync, delete, conflict, watch, network, or CLI behavior in tailsync and need to prove it end to end, not only with go test.
---

# Verify tailsync

tailsync is a CLI daemon. A user runs `tailsync -dir <path>` on each machine and then edits files in that directory. The surface is the sync directory itself (files appear, change, and vanish on the other machine), plus the daemon's stderr log and exit code.

This skill runs two nodes, `a` and `b`, as separate processes on `127.0.0.1` with `-plain` (no Tailscale identity checks). Each node has its own sync dir, state dir, UDP port, and log. All steps go through one helper, `scripts/tsv`. Run it from the repository root:

```bash
T=.cursor/skills/verify-tailsync/scripts/tsv
R=proof-$(date +%s)   # run id: [a-z0-9-]+, unique per run
```

Feature recipes are in [`features/README.md`](features/README.md). Read it before you drive anything.

## Launch

```bash
$T launch $R
```

This builds `./cmd/tailsync` from the current checkout into scratch, picks two free UDP ports, starts both nodes with `TAILSYNC_TESTING=1 tailsync -plain -v -dir <scratch>/<n>/sync -state <scratch>/<n>/state -hostname <n> -port <p> -peers 127.0.0.1:<other-port>`, and waits until both logs contain `msg="tailsync started"` and `msg="peer connected"`. Ready prints:

```
tsv: ready. run=<run> a=127.0.0.1:<port> b=127.0.0.1:<port>
```

Sync dirs start empty. There is no seed data, migration, or auth. Launch refuses to reuse a run id whose scratch dir still exists.

To get the paths for direct shell use: `eval "$($T env $R)"`. This sets `TSV_A`, `TSV_B` (sync dirs), `TSV_A_LOG`, `TSV_B_LOG`, `TSV_A_STATE`, `TSV_B_STATE`, `TSV_BIN`, `TSV_SCRATCH`, and `TSV_EVIDENCE`.

Teardown is `$T cleanup $R` (see Cleanup).

## Doctor

```bash
$T doctor $R
```

Read-only. Exit `0` means every line is `ok`:

- binary exists, is unchanged since launch, and was built from the current `HEAD` (it also reports uncommitted files at launch time)
- each node's pid is alive and its `/proc/<pid>/exe` is this run's binary
- each pid owns its UDP port (checked through `/proc/net/udp`)
- each log has `msg="listening (plain QUIC)"`, and the latest peer event is `peer connected`

Run it after launch, after every `start`, and whenever a wait fails. If `binary built from current HEAD` fails, you changed code after launch. Clean up and launch again.

## Drive

Drive like a user: write, edit, `chmod`, and delete files in a node's sync dir, stop and restart a node, and run the binary with flags. Do not call the `daemon` package or edit `index.json`.

```bash
$T do   $R <label> <a|b|none> '<shell command>'      # cwd = that node's sync dir (none = scratch root)
$T wait $R <label> <a|b> <path> <=TEXT|sha256|absent> [timeout_s, default 30]
$T stop $R <a|b>                                     # SIGTERM; the node saves its index
$T start $R <a|b>                                    # same dirs and port; waits for the peer session
```

`<label>` is `<feature-id>/<sub-feature-id>` from the feature map (for example `file-sync/sync-create`). `do` and `wait` append every command, stdout, stderr, exit code, and wait result to `<evidence>/<label>/transcript.txt`. `do` exits with the command's exit code, and every `TSV_*` variable from `env` is set inside the command. `wait` exits `1` on timeout.

Example:

```bash
$T do   $R file-sync/sync-create a "printf 'hello' > notes.txt"
$T wait $R file-sync/sync-create b notes.txt '=hello' 20
```

Local changes reach the peer in about 1 to 2 seconds (1 s watch debounce plus notify and pull). Use `wait`, not `sleep`, for positive checks. For negative checks (something must NOT sync), first sync a marker file after the change and wait for the marker, then assert the absence.

## Evidence

```bash
$T snapshot $R <feature-id>
```

Evidence root: `${TSV_EVIDENCE_ROOT:-${XDG_STATE_HOME:-$HOME/.local/state}/tailsync-verify}/<run>/`. It is outside the repository and is never deleted by cleanup. Each feature gets `<run>/<feature-id>/`, which holds:

- `<sub-feature-id>/transcript.txt`: each action, its output and exit code, and each wait result
- `a.log`, `b.log`: full daemon logs (`-v`, slog text)
- `a.tree.tsv`, `b.tree.tsv`: path, type, mode, size, and mtime of every entry in the sync dir
- `a.sha256`, `b.sha256`: content hash of every regular file
- `a.index.json`, `b.index.json`: the on-disk index (tombstones show as `"deleted": true`)
- `doctor.txt`, `meta`: health at snapshot time, and the git rev and binary hash

Proof standards:

- Exercise the real user path: file edits in the sync dir, signals, CLI flags. No test hooks.
- Capture the action and the result. `do` + `wait` give you both. Snapshot after the journey.
- Check side effects on the other node (content hash, mode, mtime in `*.tree.tsv`) and the matching log line (`pulled file`, `deleted from peer`), not only that a file exists.
- `-plain` skips Tailscale identity (WhoIs and mesh trust) and discovery. A pass here proves sync behavior, not tailnet membership. Say so in your report.

## Cleanup

```bash
$T cleanup $R
```

This sends SIGTERM to the pids in this run's pidfiles (SIGKILL after 10 s), but only when `/proc/<pid>/exe` is this run's binary. It never kills by name. Then it scans `/proc` for any process still running this run's binary and refuses to delete scratch if one remains. It deletes `${TSV_SCRATCH_ROOT:-${TMPDIR:-/tmp}/tailsync-verify}/<run>/` (binary, sync dirs, state, logs) and prints `tsv: evidence kept: <path>`. Run cleanup after every failed attempt too. It is safe to run twice.

Confirm after cleanup:

```bash
ls "${XDG_STATE_HOME:-$HOME/.local/state}/tailsync-verify/$R"   # evidence still present
ls "${TMPDIR:-/tmp}/tailsync-verify/$R" 2>&1                     # No such file or directory
```

## Isolation

Each run id has its own ports (picked free at launch), dirs, and binary, so runs can go side by side. Never point `tsv` at a tailsync the user started, and never use `-dir` on real data. Default port `5960` is never used, so a real `tailscaled`-mode daemon on this host does not conflict.

## Helpers

- `scripts/tsv`: the only helper. Run it with no arguments for usage. Needs `bash`, `go`, `python3` (UDP port pick and `/proc/net/udp` lookup), and Linux `/proc`.
- Overrides: `TSV_SCRATCH_ROOT` (scratch parent) and `TSV_EVIDENCE_ROOT` (evidence parent).

## Not covered by this harness

- Host mode (`tailscaled`) and `-tsnet` need a real tailnet. Mesh trust (same user, `-mesh-tag`), WhoIs on Hello, and status discovery are not exercised. See [`features/startup-modes.md`](features/startup-modes.md) for what you can check locally.
