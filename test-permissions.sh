#!/usr/bin/env bash
set +x
set -eu -o pipefail
export LC_ALL=C

usage() {
    cat <<'USAGE'
Usage: ./test-permissions.sh --test-mode readonly|writeonly|all
       [--database NAME] [--schema NAME] [--table NAME] [--pace-ms MS]

Set SCOPEDB_ENDPOINT and SCOPEDB_API_KEY. Requires Bash, curl, jq, and uuidgen.
Default target: scopedb.public.events (must already exist).
readonly runs queries, reads the catalog, and previews catalog writes without committing.
writeonly and all append probe rows to the target and create/drop scratch objects.
Use a test workspace. A denied request is reported as a failure; all probes continue.
USAGE
}

die() { printf '%s\n' "$*" >&2; exit 2; }

mode= database=scopedb schema=public table=events pace_ms=0
while (( $# )); do
    case $1 in
        -h|--help) usage; exit 0 ;;
        --test-mode|--database|--schema|--table|--pace-ms)
            (( $# >= 2 )) || die "Missing value for $1"
            case $1 in
                --test-mode) mode=$2 ;;
                --database) database=$2 ;;
                --schema) schema=$2 ;;
                --table) table=$2 ;;
                --pace-ms) pace_ms=$2 ;;
            esac
            shift 2 ;;
        *) die 'Unknown argument; see --help.' ;;
    esac
done
case $mode in readonly|writeonly|all) ;; *) usage >&2; exit 2 ;; esac
for name in "$database" "$schema" "$table"; do
    [[ $name =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || die 'Database, schema, and table must be simple identifiers (letters, digits, and underscores).'
done
[[ $pace_ms =~ ^[0-9]{1,6}$ ]] || die '--pace-ms must be an integer from 0 to 999999.'
pace_ms=$((10#$pace_ms))
printf -v pace '%d.%03d' "$((pace_ms / 1000))" "$((pace_ms % 1000))"
[[ -n ${SCOPEDB_API_KEY:-} && $SCOPEDB_API_KEY != *$'\r'* && $SCOPEDB_API_KEY != *$'\n'* ]] || die 'Set a valid SCOPEDB_API_KEY.'
endpoint=${SCOPEDB_ENDPOINT:-}
[[ $endpoint != *[[:space:]]* && $endpoint != *[\?\#@\\]* ]] || die 'SCOPEDB_ENDPOINT must be a base URL without credentials, query, or fragment.'
if ! [[ $endpoint =~ ^https://[^/]+(/.*)?$ || $endpoint =~ ^http://(127\.0\.0\.1|localhost)(:[0-9]+)?(/.*)?$ ]]; then
    die 'Set SCOPEDB_ENDPOINT to an HTTPS base URL (HTTP is only accepted for loopback testing).'
fi
for dependency in curl jq uuidgen; do
    command -v "$dependency" >/dev/null || die "Missing dependency: $dependency"
done

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

response=$work/response
headers=$work/headers
payload=$work/payload
passed=0 failed=0 skipped=0 requests=0 scope= http= reason= statement_id= state=
statements=/v1/statements
legacy_db=/v1/databases/$database
legacy_schema=$legacy_db/schemas/$schema
catalog=/v1/catalog
catalog_db=$catalog/databases/$database
catalog_schema=$catalog_db/schemas/$schema
catalog_table=$catalog_schema/tables/$table
target_ident="\`$database\`.\`$schema\`.\`$table\`"
run_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
scratch=permission_probe_${run_id//-/}
scratch_ident="\`$database\`.\`$schema\`.\`$scratch\`"
ddl_ident="\`$database\`.\`$schema\`.\`${scratch}_ddl\`"
scratch_table=$catalog_schema/tables/$scratch
scratch_view=$catalog_schema/views/${scratch}_view

request() {
    local method=$1 path=$2 file=${3:-} mime=${4:-application/json} etag=${5:-} rc
    local -a args=()
    if [[ -n $file ]]; then args+=(--header "Content-Type: $mime" --data-binary "@$file"); fi
    if [[ -n $etag ]]; then args+=(--header "If-Match: $etag"); fi
    if (( requests > 0 && pace_ms > 0 )); then sleep "$pace"; fi
    requests=$((requests + 1))
    reason=
    : > "$response"
    : > "$headers"
    if http=$(printf 'Authorization: Bearer %s\n' "$SCOPEDB_API_KEY" | curl --disable --silent --globoff \
        --proto '=http,https' --connect-timeout 5 --max-time 10 --noproxy 'localhost,127.0.0.1' \
        --request "$method" --header @- --header 'Accept: application/json' \
        --dump-header "$headers" --output "$response" --write-out '%{http_code}' \
        ${args[@]+"${args[@]}"} --url "${endpoint%/}$path"); then
        [[ $http == 2[0-9][0-9] ]]
    else
        rc=$?
        reason="curl error $rc (request outcome may be unknown)"
        return 1
    fi
}

report() {
    local name=$1 path=$2 message
    if [[ $# == 2 ]]; then
        printf '[PASS] [%s] %s (%s) | HTTP %s\n' "$scope" "$name" "$path" "$http"
        passed=$((passed + 1))
    else
        message=$(jq -r '(.error // .) | objects | [.code, .message] | map(strings) | join(": ")' "$response" 2>/dev/null) || message=
        message=${message//"$SCOPEDB_API_KEY"/[redacted]}
        printf '[FAIL] [%s] %s (%s) | HTTP %s%s%s\n' "$scope" "$name" "$path" "${http:-000}" "${reason:+ | $reason}" "${message:+ | $message}"
        failed=$((failed + 1))
    fi
}

skip() {
    printf '[SKIP] [%s] %s | %s\n' "$scope" "$1" "$2"
    skipped=$((skipped + 1))
}

probe() {
    local name=$1 method=$2 path=$3
    shift 3
    if request "$method" "$path" "$@"; then
        report "$name" "$method $path"
    else
        report "$name" "$method $path" fail
        return 1
    fi
}

statement_request() {
    request "$@" || return 1
    if ! state=$(jq -er '.status | strings' "$response" 2>/dev/null); then
        reason='missing statement status'
        return 1
    fi
    case $state in
        pending|running|finished|cancelled) ;;
        *) reason="statement did not succeed"; return 1 ;;
    esac
    local id
    if ! id=$(jq -er '.statement_id | strings | select(length > 0 and . != "." and . != "..") | @uri' "$response" 2>/dev/null); then
        reason='missing or invalid statement_id'
        return 1
    fi
    if [[ $1 == POST && $2 == "$statements?format=json" ]]; then
        statement_id=$id
    elif [[ $id != "$statement_id" ]]; then
        reason='response returned a different statement_id'
        return 1
    fi
}

poll_statement() {
    local deadline=$((SECONDS + 35))
    while [[ $state == pending || $state == running ]]; do
        if (( SECONDS >= deadline )); then reason='timed out waiting for the statement'; return 1; fi
        sleep 0.2
        statement_request GET "$statements/$statement_id?format=json" || return 1
    done
}

statement_probe() {
    local name=$1 sql=$2 action=${3:-finish} route='POST /v1/statements'
    statement_id= state=
    jq -n --arg sql "$sql" --arg id "${4:-}" \
        '{statement:$sql, format:"json", max_elapsed_seconds:30} + (if $id == "" then {} else {statement_id:$id} end)' > "$payload"
    if ! statement_request POST "$statements?format=json" "$payload"; then
        report "$name" "$route" fail
        return 1
    fi
    case $action in
        lookup)
            route="$route → GET /v1/statements/{id}"
            if ! statement_request GET "$statements/$statement_id?format=json"; then
                report "$name" "$route" fail
                return 1
            fi ;;
        cancel)
            route="$route → POST /v1/statements/{id}/cancel"
            if ! statement_request POST "$statements/$statement_id/cancel?format=json"; then
                report "$name" "$route" fail
                return 1
            fi ;;
    esac
    if ! poll_statement; then
        report "$name" "$route → GET /v1/statements/{id}" fail
        return 1
    fi
    case "$action:$state" in
        cancel:finished) name="$name (finished before cancellation)" ;;
        cancel:cancelled|*:finished) ;;
        *) reason="statement ended as $state"; report "$name" "$route" fail; return 1 ;;
    esac
    report "$name" "$route"
}

response_etag() {
    awk 'tolower($1) == "etag:" { sub(/^[^:]*:[ \t]*/, ""); sub(/\r$/, ""); tag=$0 } END { print tag }' "$headers"
}

readonly_checks() {
    local command view etag=
    scope=readonly
    statement_probe 'table-free SELECT' 'SELECT 1 AS ready' || :
    statement_probe 'query target table' "FROM $target_ident SELECT time, service, name, message, var LIMIT 5" || :
    statement_probe 'aggregate target table' "FROM $target_ident GROUP BY service, name AGGREGATE count() AS events ORDER BY events DESC LIMIT 5" || :
    statement_probe 'join target table' "FROM $target_ident AS e JOIN (VALUES ('checkout', 'payments') SELECT \$0 AS name, \$1 AS team) AS s ON e.service = s.name GROUP BY s.team, e.name AGGREGATE count() AS events LIMIT 5" || :
    statement_probe 'explain query' "EXPLAIN FROM $target_ident SELECT time, service LIMIT 1" || :
    statement_probe 'submit and look up statement' "FROM $target_ident SELECT time, service LIMIT 1" lookup || :
    statement_probe 'submit with caller statement_id' 'SELECT 1 AS ready' finish "$run_id" || :
    for command in 'SHOW DATABASES' 'SHOW SCHEMAS' 'SHOW TABLES' 'SHOW VIEWS' 'SHOW JOBS' \
        "SHOW CREATE TABLE $target_ident" "DESCRIBE TABLE $target_ident"; do
        statement_probe "${command%% \`*}" "$command" || :
    done
    statement_probe 'query system.tables' 'FROM scopedb.system.tables SELECT database_name, schema_name, table_name LIMIT 5' || :

    probe 'catalog root' GET "$catalog" || :
    probe 'catalog database' GET "$catalog_db" || :
    if probe 'catalog schema' GET "$catalog_schema"; then
        if view=$(jq -r '(.views // [])[0].name // empty | @uri' "$response" 2>/dev/null); then
            if [[ -n $view && $view != . && $view != .. ]]; then
                probe 'catalog view' GET "$catalog_schema/views/$view" || :
            else
                skip 'catalog view' 'no usable view in schema'
            fi
        else
            skip 'catalog view' 'could not read schema definition'
        fi
    else
        probe 'catalog view' GET "$scratch_view" || :
    fi
    if probe 'catalog target table' GET "$catalog_table"; then
        cp "$response" "$payload"
        etag=$(response_etag)
    else
        jq -n --arg name "$table" '{name:$name, columns:[{name:"time",data_type:"timestamp"}, {name:"service",data_type:"string"}, {name:"name",data_type:"string"}, {name:"message",data_type:"string"}, {name:"var",data_type:"object"}]}' > "$payload"
    fi
    probe 'catalog apply dry run' PUT "$catalog_table?dry_run=true" "$payload" application/json "$etag" || :
    probe 'catalog delete dry run' DELETE "$catalog_table?dry_run=true&allow_destructive=true" || :
    probe 'legacy list databases' GET /v1/databases || :
    probe 'legacy list schemas' GET "$legacy_db/schemas" || :
    probe 'legacy list tables' GET "$legacy_schema/tables" || :
}

append_checks() {
    local event count label path=$catalog_table/ingest
    event=$(jq -nc --arg time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg run "$run_id" \
        '{time:$time, service:"checkout", name:"permission_probe", message:"curl permission probe", var:{probe:true, run_id:$run}}')
    for count in 1 2; do
        label="append $count row(s)"
        printf '%s\n' "$event" > "$payload"
        if (( count == 2 )); then jq -c '.message += " (second row)"' <<< "$event" >> "$payload"; fi
        if request POST "$path" "$payload" application/x-ndjson; then
            if jq -e --argjson count "$count" '.num_rows_inserted == $count' "$response" >/dev/null 2>&1; then
                report "$label" "POST $path"
            else
                reason="response did not confirm $count inserted row(s)"
                report "$label" "POST $path" fail
            fi
        else
            report "$label" "POST $path" fail
        fi
    done
    printf '%s\n' "$event" > "$payload"
    probe 'legacy append rows' POST "$legacy_schema/tables/$table/rows" "$payload" application/x-ndjson || :

    jq -n --arg rows "$event" --arg sql "SELECT NOW() AS time, \$0['service']::string AS service, \$0['name']::string AS name, \$0['message']::string AS message, \$0::object AS var INSERT INTO $target_ident" \
        '{data:{format:"json",rows:$rows},statement:$sql}' > "$payload"
    probe 'transform ingest' POST /v1/ingest "$payload" || :
}

catalog_roundtrip() {
    local etag phase
    scope=read+write
    if probe 'catalog read scratch definition' GET "$scratch_table"; then
        cp "$response" "$payload"
        for phase in 'dry run' 'commit'; do
            etag=$(response_etag)
            if [[ -z $etag ]]; then
                reason='missing catalog ETag'
                report 'catalog conditional apply' "PUT $scratch_table" fail
                break
            fi
            if [[ $phase == 'dry run' ]]; then
                probe 'catalog conditional dry run' PUT "$scratch_table?dry_run=true" "$payload" application/json "$etag" || break
            else
                probe 'catalog conditional commit' PUT "$scratch_table" "$payload" application/json "$etag" || :
            fi
        done
    else
        skip 'catalog conditional apply' 'catalog read did not succeed'
    fi
    scope=writeonly
}

writeonly_checks() {
    local insert
    scope=writeonly
    append_checks
    insert="SELECT NOW() AS time, 'checkout' AS service, 'permission_probe' AS name, 'curl permission probe $run_id' AS message, PARSE_JSON('{\"probe\":true}')::object AS var INSERT INTO $target_ident"
    statement_probe 'insert into target' "$insert" || :
    statement_probe 'cancel a submitted write statement' "$insert" cancel || :
    if statement_probe 'DDL create scratch table' "CREATE TABLE $ddl_ident (id int, note string)"; then
        statement_probe 'DDL drop scratch table' "DROP TABLE $ddl_ident" || :
    else
        skip 'DDL drop scratch table' 'create did not succeed'
    fi

    jq -n --arg name "$scratch" '{name:$name,columns:[{name:"id",data_type:"int"},{name:"note",data_type:"string"}]}' > "$payload"
    if probe 'catalog create scratch table' PUT "$scratch_table" "$payload"; then
        if [[ $mode == all ]]; then catalog_roundtrip; fi
        jq -n --arg name "${scratch}_view" --arg sql "FROM $scratch_ident SELECT id, note" '{name:$name,statement:$sql}' > "$payload"
        if probe 'catalog create scratch view' PUT "$scratch_view" "$payload"; then
            probe 'catalog delete scratch view' DELETE "$scratch_view?allow_destructive=true" || :
        else
            skip 'catalog delete scratch view' 'create did not succeed'
        fi
        probe 'catalog delete scratch table' DELETE "$scratch_table?allow_destructive=true" || :
    else
        skip 'dependent catalog checks' 'catalog table create did not succeed'
    fi
}

printf 'Running curl permission checks: %s (target: %s.%s.%s)\n' "$mode" "$database" "$schema" "$table"
if [[ $mode != writeonly ]]; then readonly_checks; fi
if [[ $mode != readonly ]]; then
    printf 'This run appends test data. Scratch objects, if left after a failed request: %s_ddl, %s, %s_view\n' "$scratch" "$scratch" "$scratch"
    writeonly_checks
fi
if [[ $mode == all ]]; then
    scope=read+write
    statement_probe 'read and insert a probe row' "FROM $target_ident WHERE var['run_id']::string = '$run_id' SELECT time, service, name, message, var LIMIT 1 INSERT INTO $target_ident" || :
fi
printf '\nPermission checks (%s): %d passed, %d failed, %d skipped\n' "$mode" "$passed" "$failed" "$skipped"
(( failed == 0 ))
