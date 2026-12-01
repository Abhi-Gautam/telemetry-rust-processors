#!/usr/bin/env bash
# Runs the replay binary under test as `nobody` in a fresh network namespace. Inputs are copied into a
# private run directory and outputs copied back, so the binary never sees the workspace, the expected
# outputs or the network. Same CLI as `replay`.
set -euo pipefail
bin=/opt/replay-sandbox/replay
work=$(mktemp -d /tmp/replay-run.XXXXXX)
chmod 755 "$work"
trap 'rm -rf "$work"' EXIT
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
sudo -n unshare --net -- setpriv --reuid=nobody --regid=nogroup --clear-groups -- "$bin" "${args[@]}"
if [ -n "$out" ]; then
  mkdir -p "$(dirname "$out")"
  # The output was written by the sandboxed user: accept only a regular file, never a link it planted.
  if [ -L "$work/out/out.jsonl" ] || [ ! -f "$work/out/out.jsonl" ]; then
    echo "replay output is not a regular file" >&2; exit 1
  fi
  cp --no-dereference "$work/out/out.jsonl" "$out"
fi
