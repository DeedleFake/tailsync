# Conflicts

When both machines change the same file, tailsync keeps one version on both machines (last writer wins). The winner is the change that its daemon detected last. Both nodes converge on the same content, and no conflict copy is made.

## Sub-features

- `conflict-later-wins` keeps the change that was detected last, on both nodes.
- `conflict-offline-edit` shows that an edit made while a node was stopped is detected at restart, so it beats peer edits made during the downtime.

## How to get to it (user POV)

- Edit the same file on two machines while one daemon is stopped, then start it again.
- Edit the same file on two machines before either change has synced.

## Driving it with tsv

Preconditions:

- `$T launch $R` printed `tsv: ready.` and `$T doctor $R` exits `0`.
- Neither sync dir contains `c.txt`.

- **Seed.** Run `$T do $R conflicts/conflict-later-wins a "printf 'base' > c.txt"`, then `$T wait $R conflicts/conflict-later-wins b c.txt '=base' 20`.
- **Later wins.** Stop b, edit on a, then edit on b, then start b. Run `$T stop $R b`, `$T do $R conflicts/conflict-later-wins a "printf 'from a' > c.txt"`, wait 2 seconds, `$T do $R conflicts/conflict-later-wins b "printf 'from b later' > c.txt"`, `$T start $R b`, then `$T wait $R conflicts/conflict-later-wins a c.txt '=from b later' 20`. Both nodes hold `from b later`.
- **Offline edit wins.** Stop b, edit on b first, then edit on a, then start b. Run `$T stop $R b`, `$T do $R conflicts/conflict-offline-edit b "printf 'b early' > c.txt"`, wait 2 seconds, `$T do $R conflicts/conflict-offline-edit a "printf 'a late' > c.txt"`, wait 2 seconds, `$T start $R b`, then `$T wait $R conflicts/conflict-offline-edit a c.txt '=b early' 20`. Both nodes hold `b early`, because b detects its edit at restart, after a's edit.
- **Proof.** Run `$T snapshot $R conflicts`. `a.sha256` and `b.sha256` have the same hash for `c.txt`, and `files["c.txt"].updated_at` is equal in `a.index.json` and `b.index.json`.

## Gotchas

- The LWW clock is `max(now, file mtime, previous + 1ns)` at the moment the daemon detects the change, not when the user saved. Predict the winner from detection order.
- Two live edits inside the 1 s watch debounce race. Do not build a pass/fail step on that order.
- The losing content is overwritten with no backup. Use throwaway content only.
- Hosts with skewed clocks can pick a different winner. Both nodes in this harness share one clock.
