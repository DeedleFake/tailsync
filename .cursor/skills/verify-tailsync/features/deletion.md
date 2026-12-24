# Deletion

A user deletes a file in the sync directory on one machine, and the file is removed on the other machine. A delete made while the daemon was stopped is detected at the next start and also reaches the peer.

## Sub-features

- `delete-live` removes a file on the peer while both daemons run.
- `delete-offline` detects a file deleted while its own daemon was stopped, and removes it on the peer after restart.
- `delete-tombstone` records the deletion in the index on both nodes.

## How to get to it (user POV)

- Delete a file inside `-dir` with `rm` or a file manager while `tailsync` runs.
- Stop `tailsync`, delete a file, then start `tailsync` again.

## Driving it with tsv

Preconditions:

- `$T launch $R` printed `tsv: ready.` and `$T doctor $R` exits `0`.
- Neither sync dir contains `gone.txt` or `offline.txt`.

- **Seed.** Create two files on a and let them sync. Run `$T do $R deletion/delete-live a "printf 'bye' > gone.txt && printf 'keep' > offline.txt"`, then `$T wait $R deletion/delete-live b gone.txt '=bye' 20` and `$T wait $R deletion/delete-live b offline.txt '=keep' 20`.
- **Live delete.** Delete the file on a. Run `$T do $R deletion/delete-live a "rm gone.txt"`, then `$T wait $R deletion/delete-live b gone.txt absent 20`. `$TSV_B_LOG` has `msg="deleted from peer" path=gone.txt`.
- **Offline delete.** Stop b, delete the file in b's dir, start b. Run `$T stop $R b`, `$T do $R deletion/delete-offline b "rm offline.txt"`, `$T start $R b`, then `$T wait $R deletion/delete-offline a offline.txt absent 20`. `$TSV_B_LOG` has `msg="local change" kind=deleted path=offline.txt` after the restart, and `$TSV_A_LOG` has `msg="deleted from peer" path=offline.txt`.
- **Proof.** Run `$T snapshot $R deletion`. In `a.index.json` and `b.index.json`, `files["gone.txt"]` and `files["offline.txt"]` both have `"deleted": true` and an empty hash.

## Gotchas

- Tombstones expire after 30 days. A peer that stays offline longer can bring a deleted file back. Do not try to prove expiry with wall-clock waits.
- If the receiving node changed the file on disk after its last scan, it keeps the file and logs `skip peer delete; local disk changed since last scan`. Do not edit the file on b while a delete from a is in flight.
- Deleting a directory deletes each file in it. Empty directories are not synced, so an empty parent directory can stay on the peer.
