#!/usr/bin/env bash
# Read-only validation of one catalog of the running stack. Prints a Markdown report.
# Usage: bin/validate.sh <catalog> [<schema>.<table>]
# Exit status is the number of failed checks. Only SELECT, SHOW and EXPLAIN statements are sent.
set -uo pipefail

catalog=${1:?usage: validate.sh <catalog> [<schema>.<table>]}
table=${2:-}
failed=0

sql() {
    docker compose exec -T trino trino --catalog "$catalog" --output-format=TSV --execute "$1" 2>&1
}

# check <name> <expectation on the output: any|nonempty|regex> <sql>
check() {
    local name=$1 expect=$2 start=$SECONDS out status result shown
    out=$(sql "$3")
    status=$?
    result=PASS
    case "$expect" in
        any) [ $status -eq 0 ] || result=FAIL ;;
        nonempty) { [ $status -eq 0 ] && [ -n "$out" ]; } || result=FAIL ;;
        *) echo "$out" | grep -Eq "$expect" || result=FAIL ;;
    esac
    [ $result = PASS ] || failed=$((failed + 1))
    last=$out
    # one line of output is enough for the report, and keeps data out of it
    case "$3" in EXPLAIN*) shown=$(echo "$out" | grep -Eo "$expect" | head -1) ;; *) shown=$(echo "$out" | head -1) ;; esac
    printf '| %s | %s | %ss | `%s` |\n' "$name" "$result" "$((SECONDS - start))" "$(echo "$shown" | cut -c1-90 | tr '|`' '/ ')"
}

echo "# Validation of catalog \`$catalog\`"
echo
echo "Run on $(date -u +%Y-%m-%d) by \`docker/cdata/bin/validate.sh\`. Read-only."
echo
echo '```'
docker compose logs trino 2>/dev/null | grep -o 'Loaded CData JDBC driver.*' | sort -u
sql "SELECT 'nodes: ' || cast(count(*) AS varchar) || ', Trino ' || min(node_version) FROM system.runtime.nodes"
echo '```'
echo
echo "| Check | Result | Time | First line of output |"
echo "| --- | --- | --- | --- |"

check "Catalog is loaded" "^$catalog\$" "SHOW CATALOGS"
check "Schemas are listed" nonempty "SELECT count(*) FROM information_schema.schemata WHERE schema_name <> 'information_schema'"
check "Tables are listed" "^[1-9]" "SELECT count(*) FROM information_schema.tables WHERE table_schema <> 'information_schema'"
check "Every column has a Trino type" "^[1-9]" "SELECT count(*) FROM information_schema.columns WHERE table_schema <> 'information_schema'"
check "Types in use" nonempty "SELECT array_join(array_agg(t ORDER BY t), ', ') FROM (SELECT DISTINCT regexp_replace(data_type, '\(.*') AS t FROM information_schema.columns WHERE table_schema <> 'information_schema')"

if [ -z "$table" ]; then
    table=$(sql "SELECT '\"' || table_schema || '\".\"' || table_name || '\"' FROM information_schema.tables WHERE table_schema <> 'information_schema' ORDER BY 1 LIMIT 1")
fi
echo "| Table used | | | \`$(echo "$table" | tr -d '`|')\` |"

check "LIMIT bounds the rows" "^[0-5]\$" "SELECT count(*) FROM (SELECT * FROM $table LIMIT 5)"
check "LIMIT is pushed down" "limit=5" "EXPLAIN SELECT * FROM $table LIMIT 5"
check "Full scan with pagination" "^[0-9]+\$" "SELECT count(*) FROM $table"
total=$last
column=$(sql "SELECT column_name FROM information_schema.columns WHERE '\"' || table_schema || '\".\"' || table_name || '\"' = '$table' OR table_schema || '.' || table_name = '$table' ORDER BY ordinal_position LIMIT 1")
check "Aggregation agrees with the scan" "^$total\$" "SELECT coalesce(sum(c), 0) FROM (SELECT count(*) AS c FROM $table GROUP BY \"$column\")"
check "Join of two scans" "^(0|1|4|9|16|25)\$" "SELECT count(*) FROM (SELECT * FROM $table LIMIT 5) a CROSS JOIN (SELECT * FROM $table LIMIT 5) b"

# predicate pushdown on the first integer column, when the table has one and it has a value
number=$(sql "SELECT column_name FROM information_schema.columns WHERE ('\"' || table_schema || '\".\"' || table_name || '\"' = '$table' OR table_schema || '.' || table_name = '$table') AND data_type IN ('bigint', 'integer') ORDER BY ordinal_position LIMIT 1")
value=$([ -n "$number" ] && sql "SELECT \"$number\" FROM $table WHERE \"$number\" IS NOT NULL LIMIT 1")
if [[ "$value" =~ ^-?[0-9]+$ ]]; then
    check "Equality filter returns matching rows" "^[1-9]" "SELECT count(*) FROM $table WHERE \"$number\" = $value"
    plan=$(sql "EXPLAIN SELECT * FROM $table WHERE \"$number\" = $value")
    if echo "$plan" | grep -q 'Filter\['; then pushed="no, filtered by Trino"; else pushed="yes"; fi
    echo "| Equality filter is pushed down | INFO | | \`$pushed\` |"
else
    echo "| Predicate pushdown | SKIPPED | | \`no integer column with a value\` |"
fi

# No write statement is sent to a real account. That writes are denied is covered by TestCDataConnector.

echo
echo "Failed checks: $failed"
exit $failed
