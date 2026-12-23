#!/bin/sh
set -eu
: "${TEST_DATABASE_URL:?use a disposable database}"
schema=smoke_$$
psql "$TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -c "CREATE SCHEMA $schema"
tmp=$(mktemp -d)
trap 'psql "$TEST_DATABASE_URL" -c "DROP SCHEMA $schema CASCADE"; rm -f "$tmp/q" "$tmp/demo"; rmdir "$tmp"' EXIT
case "$TEST_DATABASE_URL" in
  postgres*://*\?*) sep='&' ;;
  postgres*://*) sep='?' ;;
  *) sep=' ' ;;
esac
export DATABASE_URL="${TEST_DATABASE_URL}${sep}search_path=$schema"
go build -o "$tmp/q" ./cmd/queueguard
go build -o "$tmp/demo" ./examples/demo
q="$tmp/q"
"$q" migrate
DEMO_FAIL=1 "$tmp/demo"
"$q" dead-letter summary | grep '"ExampleID": 1'
"$q" dead-letter list | grep '"State": "dead"'
"$q" jobs inspect 1 | grep failed_dead
"$q" dead-letter replay 1 4
if "$q" dead-letter replay 1 4; then exit 1; fi
DEMO_FAIL=0 "$tmp/demo" 1
"$q" jobs inspect 1 | grep '"state": "done"'
"$q" jobs inspect 1 | grep '"event": "replay"'
DEMO_FAIL=1 "$tmp/demo"
"$q" dead-letter replay 2 4
"$q" jobs cancel 2 5
"$q" jobs list done | grep '"ID": 1'
"$q" stats | grep '"canceled": 1'
"$q" --queue exports stats | grep '{}'
"$q" --limit 1 --before 2 jobs list | grep '"ID": 1'
"$q" --limit 1 --before 5 jobs history 1 | grep '"Event": "failed_dead"'
if "$q" --queue exports jobs inspect 1; then exit 1; fi
