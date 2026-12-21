#!/usr/bin/env bash
# Switches a Go tree between go.mau.fi/whatsmeow and github.com/polymorfa/hypermeow
# import paths. Safe to run again: a tree already on the target path is unchanged.
#
#   third_party/whatsmeow-path.sh <dir> whatsmeow|hypermeow
#
# Generated protobuf descriptors hold the path in a length-prefixed string, so in
# *.pb.go only import lines are rewritten. Changing the string itself corrupts
# the descriptor and the program panics at startup.
set -euo pipefail
dir=${1:?usage: whatsmeow-path.sh <dir> whatsmeow|hypermeow}
up=go.mau.fi/whatsmeow hyper=github.com/polymorfa/hypermeow
case "${2:-}" in
  whatsmeow) from=$hyper to=$up ;;
  hypermeow) from=$up to=$hyper ;;
  *) echo "second argument must be whatsmeow or hypermeow" >&2; exit 2 ;;
esac
export from to
find "$dir" -name .git -prune -o -type f -name '*.pb.go' -print0 |
  xargs -0 perl -pi -e 's{^(\s*(?:import\s+)?(?:[\w.]+\s+)?")\Q$ENV{from}\E(?=[/"])}{$1$ENV{to}}'
find "$dir" -name .git -prune -o -type f \( -name '*.go' -o -name '*.proto' -o -name go.mod \) ! -name '*.pb.go' -print0 |
  xargs -0 perl -pi -e 's{\Q$ENV{from}\E(?![\w.-])}{$ENV{to}}g'
