# File sync

A user writes, edits, or `chmod`s a regular file in the sync directory on one machine, and the same content, permission bits, and modification time appear on the other machine. Changes made while one daemon is stopped arrive when it comes back.

## Sub-features

- `sync-create` copies a new top-level file to the peer.
- `sync-nested` copies a file in new subdirectories, creating the parent directories on the peer.
- `sync-edit-reverse` copies an edit made on the receiving node back to the origin node.
- `sync-metadata` copies permission bits and modification time.
- `sync-catchup` copies a file created while the peer was stopped, once the peer restarts.

## How to get to it (user POV)

- Create or edit a file inside `-dir` with any program while `tailsync` runs on both machines.
- Change permissions with `chmod` or the modification time with `touch -d`.
- Start `tailsync` again after it was stopped. It pulls what changed on the peer.

## Driving it with tsv

Preconditions:

- `$T launch $R` printed `tsv: ready.` and `$T doctor $R` exits `0`.
- Neither sync dir contains `notes.txt` or `docs/`.

- **Create.** Write a file on a. Run `$T do $R file-sync/sync-create a "printf 'hello' > notes.txt"`, then `$T wait $R file-sync/sync-create b notes.txt '=hello' 20`. The wait prints `WAIT OK`, and `$TSV_B_LOG` has `msg="pulled file" path=notes.txt`.
- **Nested path.** Write a file two directories deep on a. Run `$T do $R file-sync/sync-nested a "mkdir -p docs/deep && printf 'nested' > docs/deep/n.txt"`, then `$T wait $R file-sync/sync-nested b docs/deep/n.txt '=nested' 20`. The directory `docs/deep` exists on b.
- **Reverse edit.** Edit the synced file on b. Run `$T do $R file-sync/sync-edit-reverse b "printf 'hello from b' > notes.txt"`, then `$T wait $R file-sync/sync-edit-reverse a notes.txt '=hello from b' 20`. `$TSV_B_LOG` has `msg="local change" kind=modified path=notes.txt`.
- **Metadata.** Change mode and mtime on a. Run `$T do $R file-sync/sync-metadata a "chmod 600 docs/deep/n.txt && touch -d '2024-01-02 03:04:05 UTC' docs/deep/n.txt"`, wait 3 seconds, then run `$T do $R file-sync/sync-metadata b "stat -c '%a %Y' docs/deep/n.txt"`. Stdout is `600 1704164645`.
- **Catch-up.** Stop b, create a file on a, start b. Run `$T stop $R b`, `$T do $R file-sync/sync-catchup a "printf 'while away' > away.txt"`, `$T start $R b`, then `$T wait $R file-sync/sync-catchup b away.txt '=while away' 20`. `$T doctor $R` exits `0` after the start.
- **Proof.** Run `$T snapshot $R file-sync`. In the snapshot, `a.sha256` and `b.sha256` are identical, and the `docs/deep/n.txt` lines in `a.tree.tsv` and `b.tree.tsv` both show `mode=600` and the same `mtime=1704164645.0000000000`.

## Gotchas

- Right after launch, both nodes dial each other at once. One duplicate session closes, and the log shows `msg="pull peer" ... err="transport error: manifest: Application error 0x0 (local)"`. This is harmless when a `pulled peer` line follows.
- A metadata-only change (`chmod`, `touch`) has no content hash change, so `wait` on the hash returns at once. Wait about 3 seconds, then check with `stat` on the peer.
- Writing the same bytes again does not create a sync event. Use new content for each edit step.
- The fast path reuses the stored hash when size and mtime are unchanged. A rewrite that keeps both may not sync until something else changes.
- `quic-go` prints `failed to sufficiently increase receive buffer size` at startup on hosts with a small UDP buffer. This is harmless.
