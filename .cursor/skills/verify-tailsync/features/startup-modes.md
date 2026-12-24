# Startup and modes

A user starts `tailsync` with flags that choose the sync directory and the network mode. Wrong flag combinations stop with a clear message and exit code `2`. Host mode without a running `tailscaled` stops with a message that names the `-tsnet` and `-plain` alternatives.

## Sub-features

- `startup-dir-required` refuses to start without `-dir`.
- `startup-plain-guard` refuses `-plain` unless `TAILSYNC_TESTING=1` is set.
- `startup-mode-exclusive` refuses `-plain` together with `-tsnet`.
- `startup-host-no-tailscaled` fails in the default host mode when `tailscaled` is not reachable.
- `startup-plain-ready` starts in `-plain` mode and reports readiness.

## How to get to it (user POV)

- Run `tailsync` from a terminal with the flags in the README.

## Driving it with tsv

Preconditions:

- `$T launch $R` printed `tsv: ready.` (this builds `$TSV_BIN`).
- For `startup-host-no-tailscaled`, this host has no running `tailscaled` (`/var/run/tailscale/tailscaled.sock` does not exist).

- **No dir.** Run `$T do $R startup-modes/startup-dir-required none '"$TSV_BIN"'`. Exit `2`. Stderr starts with `error: -dir is required` and then prints usage.
- **Plain guard.** Run `$T do $R startup-modes/startup-plain-guard none '"$TSV_BIN" -plain -dir d1'`. Exit `2`. Stderr is `error: -plain requires TAILSYNC_TESTING=1 (testing only)`.
- **Exclusive modes.** Run `$T do $R startup-modes/startup-mode-exclusive none 'TAILSYNC_TESTING=1 "$TSV_BIN" -plain -tsnet -dir d1'`. Exit `2`. Stderr is `error: -plain and -tsnet are mutually exclusive`.
- **Host mode without tailscaled.** Run `$T do $R startup-modes/startup-host-no-tailscaled none 'timeout 20 "$TSV_BIN" -dir d1 -state s1'`. Exit `1`. Stderr has `msg=run err="local tailscaled status:` and ends with `(is tailscaled running? use -tsnet for an embedded node, or -plain for local tests)"`.
- **Plain ready.** Read the launch log. Run `$T do $R startup-modes/startup-plain-ready none 'grep -h -e "listening (plain QUIC)" -e "tailsync started" "$TSV_A_LOG"'`. Stdout has `msg="listening (plain QUIC)" addrs=[127.0.0.1:<a port>] mode=plain` and `msg="tailsync started"` with `net_mode=plain`.
- **Proof.** Run `$T snapshot $R startup-modes`. Each `<evidence>/startup-modes/<sub-feature-id>/transcript.txt` has the command, stderr, and exit code.

## Gotchas

- Run these with node `none`. The cwd is then the scratch root, so `d1` and `s1` land in scratch and cleanup removes them.
- Host mode creates the `-dir` and `-state` directories before it fails.
- On a host where `tailscaled` runs and is logged in, `startup-host-no-tailscaled` does not fail. It starts a real daemon on port `5960` that joins the tailnet mesh. Skip it there, and report the skip.
- `-tsnet` registers a new tailnet machine and needs an auth key. Do not run it from this harness.
