#!/usr/bin/env bash
# Checks the whatsmeow <-> hypermeow database migration on a throwaway Postgres.
#
#   run.sh <postgres-uri-without-database> <psql command that can run as superuser>
#   run.sh postgres://test:test@127.0.0.1:55432 'docker exec -i pg psql -U test'
#
# The bridge's database alternates between the libraries; the contacts' database
# always runs on whatsmeow. It creates and drops databases named hmc_*.
# Run it with LOCALE=C (production) and LOCALE=en_US.utf8: string order differs.
set -euo pipefail
uri=$1; read -ra psql <<<"$2"
cd "$(dirname "$0")"
locale=${LOCALE:-C}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/hmc.XXXXXX"); trap 'rm -rf "$tmp"' EXIT
go build -tags hypermeow -o "$tmp/hm" .
go build -modfile=whatsmeow.mod -o "$tmp/wm" .

sql() { local db=$1; shift; "${psql[@]}" -qAtX -v VERBOSITY=terse -v ON_ERROR_STOP=1 "$db" -c "SET client_min_messages=warning" "$@"; }
copy() { sql postgres -c "DROP DATABASE IF EXISTS $2" -c "CREATE DATABASE $2 TEMPLATE $1"; }
M=() ; use() { M=(-main "$uri/$1?sslmode=disable" -peers "$uri/$2?sslmode=disable"); }
run() { local bin=$1 cmd=$2; shift 2; "$tmp/$bin" "$cmd" "${M[@]}" "$@" || { echo "FAILED: $bin $cmd"; exit 1; }; }
# One round: contacts write to the user on $1, then the user writes back.
round() {
  run wm send-peers -file "$tmp/in" -n 2; run "$1" recv-main -file "$tmp/in"
  run "$1" send-main -file "$tmp/out" -n 2; run wm recv-peers -file "$tmp/out"
}
# Hash of all rows, limited to the columns whatsmeow v16 has.
digest() {
  while IFS='|' read -r t cols; do
    printf '%s %s\n' "$t" "$(sql "$1" -c "SELECT count(*), md5(string_agg(r, '|' ORDER BY r)) FROM (SELECT ROW($cols)::text r FROM $t) x")"
  done < "$tmp/columns"
}
same() { digest "$1" > "$tmp/d"; diff "$tmp/before" "$tmp/d" && echo "          all v16 data unchanged ($2)"; }

create() { sql postgres -c "DROP DATABASE IF EXISTS $1" -c "CREATE DATABASE $1 TEMPLATE template0 LOCALE '$locale'"; }
# Sessions of phone-number contacts that were not moved to the LID.
old() {
  local n; n=$(sql "$1" -c "SELECT count(*) FROM whatsmeow_sessions WHERE position('_1:' in their_id)=0")
  echo "          $n sessions stored under a phone number"; [ "$n" -eq "$2" ] || { echo "FAILED: expected $2"; exit 1; }
}

echo "== seed whatsmeow v16, locale $locale"
create hmc_seed; create hmc_peers
use hmc_seed hmc_peers; run wm seed
sql hmc_seed -c "SELECT table_name, string_agg(quote_ident(column_name), ',' ORDER BY ordinal_position) FROM information_schema.columns
  WHERE table_schema='public' AND table_name LIKE 'whatsmeow_%' AND table_name<>'whatsmeow_version' GROUP BY 1 ORDER BY 1" > "$tmp/columns"
run wm send-peers -skip-legacy -file "$tmp/held" -n 3 # delivered out of order: 3, 1, then 2 after the upgrade
lines=$(($(wc -l < "$tmp/held") / 3))
tail -n "$lines" "$tmp/held" > "$tmp/h3"; head -n "$lines" "$tmp/held" > "$tmp/h1"; sed -n "$((lines + 1)),$((2 * lines))p" "$tmp/held" > "$tmp/h2"
run wm recv-main -file "$tmp/h3"; run wm recv-main -file "$tmp/h1"
digest hmc_seed > "$tmp/before"; old hmc_seed 24

echo "== A: v16, hypermeow with the migration, then back and forth"
copy hmc_seed hmc_a; copy hmc_peers hmc_pa; use hmc_a hmc_pa
run hm prepare-upgrade; same hmc_a upgrade; run hm prepare-upgrade
run hm recv-main -file "$tmp/h2"; round hm; old hmc_a 0
echo "-- whatsmeow opens v22 without a rollback"; run wm upgrade; round wm
echo "-- hypermeow again"; run hm prepare-upgrade; round hm
echo "-- rollback, whatsmeow"; digest hmc_a > "$tmp/before2"; run hm rollback
digest hmc_a | diff "$tmp/before2" - && echo "          all v16 data unchanged (rollback)"
run wm upgrade; round wm
echo "-- hypermeow after a rollback"; run hm prepare-upgrade; round hm; run hm forget

echo "== B: v16, hypermeow without the migration, then with it"
copy hmc_seed hmc_b; copy hmc_peers hmc_pb; use hmc_b hmc_pb
run hm upgrade; same hmc_b "failed upgrade"
run hm prepare-upgrade; same hmc_b upgrade; run hm recv-main -file "$tmp/h2"; round hm

echo "== C: failed upgrade, straight back to whatsmeow, no rollback"
copy hmc_seed hmc_c; copy hmc_peers hmc_pc; use hmc_c hmc_pc
run hm upgrade; run wm upgrade; run wm recv-main -file "$tmp/h2"; round wm
echo "-- rollback from the failed upgrade"; run hm rollback; run wm upgrade; round wm

echo "-- control: a repeated delivery must be reported as failed"
if "$tmp/wm" recv-main "${M[@]}" -file "$tmp/h2" > "$tmp/control"; then echo "FAILED: the check cannot fail"; exit 1; fi; tail -1 "$tmp/control"

echo "== D: empty database"
create hmc_d; use hmc_d hmc_pc; run hm prepare-upgrade

echo "== schemas"
schema() { # columns, indexes and constraints, without column order
  sql "$1" -c "SELECT table_name,column_name,data_type,is_nullable,column_default FROM information_schema.columns WHERE table_schema='public' ORDER BY 1,2" \
    -c "SELECT indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY 1" \
    -c "SELECT conrelid::regclass, pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace='public'::regnamespace ORDER BY 1,2" -c "SELECT * FROM whatsmeow_version"
}
schema hmc_d > "$tmp/fresh"
for d in hmc_a hmc_b; do schema $d | diff "$tmp/fresh" - && echo "$d is the same as a fresh hypermeow schema"; done
schema hmc_seed > "$tmp/v16"; use hmc_a hmc_pa; run hm rollback; schema hmc_a | diff "$tmp/v16" -; schema hmc_c | diff "$tmp/v16" - && echo "a rolled back schema is the same as whatsmeow v16"
echo "ALL PASSED"
