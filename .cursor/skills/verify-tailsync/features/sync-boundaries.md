# Sync boundaries

Some content in the sync directory never leaves the machine. Names that start with `.tailsync`, symlinks, and empty directories stay local, and a file over 64 MiB is refused with a clear log message. Ordinary files written at the same time still sync.

## Sub-features

- `boundary-reserved-names` keeps `.tailsync` and `.tailsync-*` files and directories local.
- `boundary-symlink` keeps symlinks local.
- `boundary-empty-dir` keeps empty directories local.
- `boundary-size-limit` refuses a file over 64 MiB and logs the reason on the pulling node.

## How to get to it (user POV)

- Create a file named `.tailsync-<anything>` or put files in `.tailsync/` inside `-dir`.
- Create a symlink or an empty directory inside `-dir`.
- Copy a file larger than 64 MiB (67108864 bytes) into `-dir`.

## Driving it with tsv

Preconditions:

- `$T launch $R` printed `tsv: ready.` and `$T doctor $R` exits `0`.
- Neither sync dir contains any of the paths below.

- **Create excluded content.** On a, create a reserved file, a reserved directory, two symlinks, an empty directory, and a file one byte over the limit. Run `$T do $R sync-boundaries/boundary-reserved-names a "printf x > .tailsync-secret && mkdir .tailsync && printf y > .tailsync/inner && ln -s /etc/hostname abslink && mkdir emptydir && head -c 67108865 /dev/zero > big.bin && mkdir reldir && printf r > reldir/r.txt && ln -s reldir rellink"`.
- **Marker.** Sync a marker after the excluded content. Run `$T do $R sync-boundaries/boundary-reserved-names a "printf marker > marker.txt"`, then `$T wait $R sync-boundaries/boundary-reserved-names b marker.txt '=marker' 20` and `$T wait $R sync-boundaries/boundary-reserved-names b reldir/r.txt '=r' 20`.
- **Absence.** List b. Run `$T do $R sync-boundaries/boundary-symlink b "ls -A"`. Apart from files that earlier recipes in this run created, stdout lists only `marker.txt` and `reldir`. There is no `.tailsync-secret`, `.tailsync`, `abslink`, `rellink`, `emptydir`, or `big.bin`.
- **Size limit.** Read the logs. Run `$T do $R sync-boundaries/boundary-size-limit none 'grep -h "too large" "$TSV_A_LOG" "$TSV_B_LOG"'`. `$TSV_B_LOG` has `msg="apply remote entry" path=big.bin err="peer logical error: file big.bin too large: 67108865 > max 67108864"`.
- **Proof.** Run `$T snapshot $R sync-boundaries`. `b.tree.tsv` has `marker.txt`, `reldir`, and `reldir/r.txt`, and none of the excluded paths. `a.tree.tsv` lists every excluded path, with type `l` for `abslink` and `rellink`.
- **Remove big file.** Run `$T do $R sync-boundaries/boundary-size-limit a "rm big.bin"` so later pulls stop logging the warning.

## Gotchas

- A negative check without a marker passes trivially when sync is slow or broken. Always wait for the marker first.
- `big.bin` is retried on every pull (`-sync-interval`, default 45 s) and logs the same warning each time until it is removed.
- `big.bin` is in a's `index.json` with its hash. Only the transfer is refused.
- The reserved-name rule applies to every path segment, so `sub/.tailsync-x/file` also stays local.
