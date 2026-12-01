#!/usr/bin/env bash
# Runs the replay binary under test as `nobody` in fresh network, PID and mount namespaces. Inputs are
# copied into a private run directory and outputs copied back, so the binary never sees the workspace,
# the expected outputs or the network. Every process it started is killed when it exits, and the
# world-writable directories it could use are private tmpfs mounts, so no state survives into the next
# replay. Same CLI as `replay`.
set -euo pipefail
bin=/opt/replay-sandbox/replay
work=$(sudo -n mktemp -d /opt/replay-sandbox/run.XXXXXX)
sudo -n chown "$(id -u)" "$work"
chmod 755 "$work"
trap 'sudo -n rm -rf "$work"' EXIT
args=("$@")
out=""
for i in "${!args[@]}"; do
  case "${args[$i]}" in
    --input)
      n=$((i + 1)); install -m 644 "${args[$n]}" "$work/input.jsonl"; args[$n]="$work/input.jsonl" ;;
    --out)
      n=$((i + 1)); out="${args[$n]}"; install -d -m 777 "$work/out"; args[$n]="$work/out/out.jsonl" ;;
  esac
done
# shellcheck disable=SC2016
sudo -n unshare --net --pid --fork --kill-child --mount -- sh -c '
  for d in /tmp /var/tmp /dev/shm /run/lock; do
    if [ -d "$d" ]; then mount -t tmpfs tmpfs "$d" || { echo "cannot isolate $d" >&2; exit 1; }; fi
  done
  exec setpriv --reuid=nobody --regid=nogroup --clear-groups -- "$@"' sh "$bin" "${args[@]}"
if [ -n "$out" ]; then
  mkdir -p "$(dirname "$out")"
  # No sandboxed process is left to swap the file. Accept only a regular file, never a link it planted.
  if [ -L "$work/out/out.jsonl" ] || [ ! -f "$work/out/out.jsonl" ]; then
    echo "replay output is not a regular file" >&2; exit 1
  fi
  cp --no-dereference "$work/out/out.jsonl" "$out"
fi
