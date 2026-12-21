#!/usr/bin/env bash
# Updates third_party/hypermeow: our copy of polymorfa/hypermeow with the
# go.mau.fi/whatsmeow module path restored and newer whatsmeow commits merged in.
# See HYPERMEOW.md.
#
#   third_party/sync-hypermeow.sh start <hypermeow-commit> <whatsmeow-commit>
#   third_party/sync-hypermeow.sh finish
#
# `start` merges in a scratch repository and prints any conflicts. Resolve them
# there, commit, then run `finish` to test the result and copy it back. The
# whatsmeow commit must be the one go.mod pins: hypermeow_pin_test.go checks it.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lock=$here/hypermeow.lock tree=$here/hypermeow
work=${HYPERMEOW_WORK:-${TMPDIR:-/tmp}/hypermeow-sync}
export GIT_AUTHOR_NAME=sync GIT_AUTHOR_EMAIL=sync@localhost GIT_COMMITTER_NAME=sync GIT_COMMITTER_EMAIL=sync@localhost
export GIT_AUTHOR_DATE='2000-01-01T00:00:00Z' GIT_COMMITTER_DATE='2000-01-01T00:00:00Z'
g() { git -C "$work" -c commit.gpgsign=false "$@"; }

commit_dir() { # <dir> <message> <parent>... : commits a directory's contents
  local dir=$1 msg=$2 idx=$work/.git/sync-index p=(); shift 2
  for x in "$@"; do p+=(-p "$x"); done
  rm -f "$idx"
  GIT_INDEX_FILE=$idx git --git-dir="$work/.git" --work-tree="$dir" add -Af .
  local t; t=$(GIT_INDEX_FILE=$idx g write-tree)
  g commit-tree "$t" ${p[@]+"${p[@]}"} -m "$msg"
}

port() { # <hypermeow-commit> <extra-parent>... : hypermeow with whatsmeow's module path
  local src=$1 base dir=$work/.git/port f d; shift
  base=$(g merge-base "$src" refs/whatsmeow)
  rm -rf "$dir"; mkdir -p "$dir"
  g archive "$src" | tar -x -C "$dir"
  rm -rf "$dir/benchmark" "$dir/.github"
  "$here/whatsmeow-path.sh" "$dir" whatsmeow
  # Take the generated code of every unchanged .proto from whatsmeow, so that the
  # path inside its descriptor does not conflict on the next protobuf update.
  while read -r f; do
    if [ -f "$dir/$f" ] && g show "$base:$f" | cmp -s - "$dir/$f"; then
      d=${f%.proto}.pb.go; g show "$base:$d" > "$dir/$d"
    fi
  done < <(g ls-tree -r --name-only "$base" proto | grep '\.proto$')
  commit_dir "$dir" "hypermeow $src" "$@" "$base"
}

case "${1:-}" in
start)
  hyper=${2:?hypermeow commit} up=${3:?whatsmeow commit}
  rm -rf "$work"; git init -q "$work"
  g fetch -q "${WHATSMEOW_GIT:-https://github.com/tulir/whatsmeow.git}" main:refs/whatsmeow
  g fetch -q "${HYPERMEOW_GIT:-https://github.com/polymorfa/hypermeow.git}" main:refs/hypermeow
  hyper=$(g rev-parse "$hyper^{commit}") up=$(g rev-parse "$up^{commit}")
  if [ -f "$lock" ]; then
    . "$lock"
    old=$(port "$HYPERMEOW")
    ours=$(commit_dir "$tree" "our copy" "$old" "$WHATSMEOW")
    new=$old; [ "$hyper" = "$HYPERMEOW" ] || new=$(port "$hyper" "$old")
  else
    new=$(port "$hyper"); ours=$new
  fi
  printf 'HYPERMEOW=%s\nWHATSMEOW=%s\n' "$hyper" "$up" > "$work/.git/new-lock"
  g checkout -q -B sync "$ours"
  if ! g merge -q -m "merge hypermeow $hyper" "$new"; then
    echo "Resolve and commit in $work, run 'git merge $up' there, then: $0 finish"; exit 1
  fi
  if ! g merge -q -m "merge whatsmeow $up" "$up"; then
    echo "Resolve and commit in $work, then: $0 finish"; exit 1
  fi
  echo "Merged cleanly in $work. Next: $0 finish" ;;
finish)
  . "$work/.git/new-lock"
  [ -z "$(g status --porcelain)" ] || { echo "uncommitted changes in $work" >&2; exit 1; }
  g merge-base --is-ancestor "$WHATSMEOW" HEAD || { echo "whatsmeow $WHATSMEOW is not merged" >&2; exit 1; }
  (cd "$work" && go build ./... && go vet ./... && go test ./...)
  rm -rf "$tree"; mkdir "$tree"
  g archive HEAD | tar -x -C "$tree"
  cp "$work/.git/new-lock" "$lock"
  echo "Updated $tree. Run 'go mod tidy' and the bridge's tests, then commit." ;;
*) sed -n '2,13p' "$0"; exit 2 ;;
esac
