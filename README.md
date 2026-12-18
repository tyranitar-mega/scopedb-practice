# ScopeDB Event Ingestion Practice (Rust)

A Rust application that ingests sample event data into a ScopeDB workspace and queries it back, following the official [Ingest Data Guide](https://www.scopedb.io/docs/guides/ingest-events) and [Rust SDK Guide](https://www.scopedb.io/docs/developer/rust).

## Prerequisites

- **Rust**: `1.91.0` or later (`cargo` and `rustc`)
- **ScopeDB Workspace**: Access to a workspace in the ScopeDB Console

## Obtaining Workspace Credentials

Before running the program, retrieve two values from your ScopeDB Console (see [Connect an Application](https://www.scopedb.io/docs/guides/connect-to-scopedb)):

1. **ScopeDB API Endpoint (`SCOPEDB_ENDPOINT`)**:
   - Open your target workspace in ScopeDB Console and go to **Connect**.
   - Under **ScopeDB API**, copy the HTTPS base URL (e.g., `https://<endpoint>`).
2. **API Key (`SCOPEDB_API_KEY`)**:
   - From **Connect**, choose **Manage keys** (or open **API Keys** for the workspace).
   - Create a new API key and copy the secret immediately.

## Configuration

### 1. Required Environment Variables

Environment variables are used exclusively for required workspace credentials:

| Variable | Required | Description |
| :--- | :--- | :--- |
| `SCOPEDB_ENDPOINT` | **Yes** | HTTPS base URL of the ScopeDB API for your workspace (e.g., `https://<endpoint>`). |
| `SCOPEDB_API_KEY` | **Yes** | Bearer API key secret created for your workspace. |

### 2. Optional Command-Line Arguments

All optional settings are passed via command-line arguments:

| Argument | Default | Description |
| :--- | :--- | :--- |
| `--database <NAME>` | `scopedb` | Target database in your workspace. |
| `--schema <NAME>` | `public` | Target schema in the database. |
| `--table <NAME>` | `events` | Destination table to create, ingest into, and query. |
| `-n`, `--bulk-rows <N>` | `10000` | Number of random event rows (`N`) to generate and import in bulk mode (`cargo run`). |
| `--backup-file <PATH>` | `events.ndjson` | Local file path where the generated `N`-row NDJSON backup is saved before streaming. |
| `--batch-bytes <BYTES>` | `4194304` (4 MiB) | Target NDJSON payload size per batch (`AppendStreamBuilder::target_batch_bytes`). |
| `--max-batch-rows <ROWS>` | `200000` | Maximum rows per HTTP batch (`AppendStreamBuilder::max_batch_rows`). |
| `--flush-interval <DURATION>` | `1s` | Maximum delay before dispatching a buffered batch, e.g. `500ms`, `1s`, `2s` (`AppendStreamBuilder::flush_interval`). |
| `--write-path <PATH>` | `both` | *(For `examples/basic_ingest.rs` only)* Write path to execute: `ingest`, `append`, or `both`. |

## Usage

### 1. Bulk Import Mode (Default Binary)

Generates `N` random events (where `string` columns `service`, `name`, and `message` can randomly be `null`, and `var` is a JSON object whose nested fields randomly contain arrays or JSON objects), saves them to a local NDJSON backup file, streams all rows via the SDK `Table::append_stream`, and prints the total elapsed time:

```bash
export SCOPEDB_ENDPOINT="https://<your-workspace-endpoint>"
export SCOPEDB_API_KEY="<your-api-key>"

# Run with defaults:
cargo run

# Or customize optional parameters via CLI arguments:
cargo run -- \
  --bulk-rows 50000 \
  --backup-file events.ndjson \
  --batch-bytes 1048576 \
  --max-batch-rows 10000 \
  --flush-interval 500ms
```

### 2. Basic Ingestion Example (`examples/basic_ingest.rs`)

Runs the step-by-step official guide workflow (connectivity check, table creation, `POST /v1/ingest` transform ingestion, SDK `append_stream`, and querying recent `checkout` events):

```bash
export SCOPEDB_ENDPOINT="https://<your-workspace-endpoint>"
export SCOPEDB_API_KEY="<your-api-key>"

cargo run --example basic_ingest -- --write-path both
```

### 3. API Key Permission Checks (`permissions`)

Use `permissions` with an explicit `--mode`. The default transport uses the Rust
SDK. To send direct HTTP requests instead, use `--transport curl`: it sends plain,
uncompressed JSON (NDJSON for row batches) and treats server-issued statement IDs
as opaque, passing them back unchanged for lookup and cancellation. The only extra
runtime dependency is the `curl` binary on `PATH`; no Bash script, `jq`, or
`uuidgen` is needed. The curl transport requires HTTPS except for local loopback
tests; the SDK transport also accepts an `http://127.0.0.1:<port>` endpoint.

```bash
export SCOPEDB_ENDPOINT="https://<your-workspace-endpoint>"
export SCOPEDB_API_KEY="<your-api-key>"

cargo run -- permissions --mode readonly
cargo run -- permissions --mode writeonly --transport sdk
cargo run -- permissions --mode all --transport curl --pace-ms 200
```

| Argument | Default | Description |
| :--- | :--- | :--- |
| `--mode <MODE>` | **Required** | `readonly` runs queries, catalog reads, and catalog dry-run checks; `writeonly` runs ingestion, statement, and catalog write checks; `all` adds combined read/write checks to both groups. |
| `--transport <TRANSPORT>` | `sdk` | Use `sdk` or `curl`. |
| `--database <NAME>` | `scopedb` | Target database. |
| `--schema <NAME>` | `public` | Target schema. |
| `--table <NAME>` | `events` | Existing target table with the event columns shown below. |
| `--probe-table <PREFIX>` | `events_perm_probe` | Prefix for the generated scratch table name. |
| `--probe-view <PREFIX>` | `events_perm_probe_view` | Prefix for the generated scratch view name. |
| `--pace-ms <MS>` | `0` | Delay between API probes in milliseconds. |
| `--policy <FILE>` | — | ScopeDB access policy JSON (`{"rules": [...]}`) for the key; when given, each probe is checked against the policy's allowed and denied operations. |

Optional environment variable: `SCOPEDB_OTHER_API_KEY` is a second API key in the
same workspace. When set, two extra probes check statement ownership: the other
key must receive HTTP 404 when it reads or cancels a statement submitted with
`SCOPEDB_API_KEY`, while the submitting key still can. Statement ownership is
built in by the key's principal (`api_key:<id>`), not configured in the policy.

**Use a test workspace.** `writeonly` and `all` write sample rows to the target
table and create and delete scratch objects whose names have a per-run suffix.
Sample rows carry the printed `var.run_id`. If a request times out or a run is
interrupted, check the printed scratch names before retrying; earlier writes may
have taken effect. `readonly` does not commit catalog changes. If the schema has
no views, `readonly` skips reading a view; `all` reads its scratch view before
deleting it.

#### Access policies

Since ScopeDB authorization moved into the engine, an API key's `permissions` is
an optional access policy object (`{"rules": [...]}`). Omitting `permissions`
(or sending `[]`) creates an unrestricted key; `{"rules": []}` denies every
action. Each rule has an `effect` (`allow` or `deny`), non-empty `actions`, and
non-empty `resources`. Deny overrides allow, and anything unmatched is denied.
The actions are `data:read`, `data:write`, `data:delete`, `catalog:read`,
`catalog:write`, and `catalog:delete`; resources are `catalog`, `database`
(`name`), `schema` (`database`, `name`), and `table` (`database`, `schema`,
`name`). Container resources also cover their descendants.

Statement submission and lookup/cancel access are not part of the policy:
any valid key can submit a statement, and a statement can be read or cancelled
only by the key (principal) that submitted it. Query, ingest, and catalog
operations check the policy; `EXPLAIN` checks the permissions of the statement it
explains, `UPDATE` also needs `data:delete`, and defining or changing a view
needs `data:read` on the tables it references. `catalog:write` and
`catalog:delete` require `catalog:read` on the same resource, and a destructive
delete also needs `catalog:delete`.

For local testing, run the command against the devstack Proxy endpoint
(`SCOPEDB_ENDPOINT=http://127.0.0.1:8090`) and pass `--pace-ms 300` or higher:
the default concurrent probes can exceed devstack's query rate limit
(10 requests/second with a burst of 20). The default binary prepares the
`events` table through the catalog API, so one unrestricted bulk-import run is
enough to create the target table before testing restricted keys.

When `--policy <FILE>` is passed, the command compares each probe's outcome with
the policy: an operation the policy allows must succeed, an operation it denies
must fail with `forbidden` (HTTP 403, or a failed statement whose error code is
`forbidden`), and any mismatch is reported as a failure. Without `--policy`, a
denied request is reported as a failure like any other non-success. Probes that
need legacy statements (`SHOW`, `DESCRIBE`, DDL statements) or system views are
reported as skipped when the server has those features disabled, which is the
default for local devstack.

Each probe that submits a SQL statement prints the exact statement on the line
below its result (`       statement: ...`), including probes that pass, fail, or
are skipped.

Example policies for the default target table `scopedb.public.events`:

- Read-only table access:

  ```json
  {"rules":[{"effect":"allow","actions":["data:read"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"events"}]}]}
  ```

- Write-only table access:

  ```json
  {"rules":[{"effect":"allow","actions":["data:write"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"events"}]}]}
  ```

- A key that can pass every probe in a local `all` run (catalog reads, catalog
  writes in the target schema, and data reads/writes on its tables):

  ```json
  {"rules":[
    {"effect":"allow","actions":["catalog:read"],"resources":[{"type":"catalog"}]},
    {"effect":"allow","actions":["catalog:write","catalog:delete"],"resources":[{"type":"schema","database":"scopedb","name":"public"}]},
    {"effect":"allow","actions":["data:read","data:write"],"resources":[{"type":"schema","database":"scopedb","name":"public"}]}
  ]}
  ```

## What the Program Does

1. **Verifies Connectivity**: Connects to `SCOPEDB_ENDPOINT` using `SCOPEDB_API_KEY` and executes `SELECT 1 AS ready`.
2. **Prepares the Destination Table**: Looks up the destination table through the catalog API and creates it if it does not exist:
   ```json
   {
     "name": "events",
     "columns": [
       {"name": "time", "data_type": "timestamp"},
       {"name": "service", "data_type": "string"},
       {"name": "name", "data_type": "string"},
       {"name": "message", "data_type": "string"},
       {"name": "var", "data_type": "object"}
     ]
   }
   ```
3. **Ingests Events**:
   - **Transform Ingest (`POST /v1/ingest`)**: Sends raw JSON events and reshapes each row (`$0`) on the server with ScopeQL before inserting into the destination table:
     ```sql
     SELECT
         NOW() AS time,
         $0['service']::string AS service,
         $0['name']::string AS name,
         $0['message']::string AS message,
         $0::object AS var
     WHERE service IS NOT NULL
       AND name IS NOT NULL
     INSERT INTO `scopedb`.`public`.`events`
     ```
   - **SDK Append Stream (`Table::append_stream`)**: Streams pre-shaped event rows matching the destination table schema via `scopedb-client`.
4. **Queries the New Rows**: Fetches the newly ingested `checkout` events from the last 15 minutes:
   ```sql
   FROM `scopedb`.`public`.`events`
   WHERE time >= NOW() - 'PT15m'::interval
     AND service = 'checkout'
   SELECT time, name, message, var['gateway']::string AS gateway
   ORDER BY time DESC
   LIMIT 10
   ```

## Querying Ingested Data with ScopeDB CLI (`scope`)

You can also inspect and query the ingested rows directly from your terminal using the official [ScopeDB CLI (`scope`)](https://www.scopedb.io/docs/developer/scopedb-cli).

### 1. Install `scope`

**Download a release archive** (for example, macOS Apple Silicon `v0.2.0`):

```bash
curl -LO https://github.com/scopedb/scopedb-cli/releases/download/v0.2.0/scope_0.2.0_darwin_arm64.tar.gz
tar -xzf scope_0.2.0_darwin_arm64.tar.gz scope
mkdir -p "$HOME/.local/bin"
install -m 0755 scope "$HOME/.local/bin/scope"
export PATH="$HOME/.local/bin:$PATH"
scope version
```

*(For other platforms, see the [official release downloads](https://www.scopedb.io/docs/developer/scopedb-cli#download-a-release), or build from source with Go 1.27+: `go install github.com/scopedb/scopedb-cli/cmd/scope@v0.2.0`.)*

### 2. Connect to Your Workspace

`scope` supports two authentication methods (see [Connect the CLI](https://www.scopedb.io/docs/developer/scopedb-cli/connect) and [Automate CLI Commands](https://www.scopedb.io/docs/developer/scopedb-cli/automation)):

- **Option A — Reuse Environment Variables**:
  If `SCOPEDB_ENDPOINT` and `SCOPEDB_API_KEY` are already exported in your shell (for running this Rust project), `scope` uses them automatically without requiring a separate login:
  ```bash
  scope auth status
  scope doctor
  scope query 'SELECT 1 AS ready'
  ```

- **Option B — Interactive Browser / Device Login**:
  If you prefer interactive login (`unset SCOPEDB_ENDPOINT SCOPEDB_API_KEY` first so environment variables do not override the login):
  ```bash
  scope auth login
  # Or in SSH / headless environments:
  # scope auth login --use-device-code --no-browser

  scope workspace list
  scope workspace use '<workspace-id-or-name>'
  scope auth status
  scope doctor
  ```

### 3. Run Queries with `scope query`

Sample ScopeQL queries (see [Query Data](https://www.scopedb.io/docs/guides/query-events) and [Query Data with the CLI](https://www.scopedb.io/docs/developer/scopedb-cli/query)) are saved in local `.scopeql` files:

- **[`query.scopeql`](./query.scopeql)** — Inspect recent `checkout` events:
  ```sql
  FROM scopedb.public.events
  WHERE time >= NOW() - 'PT15m'::interval
    AND service = 'checkout'
  SELECT time, name, message, var['gateway']::string AS gateway
  ORDER BY time DESC
  LIMIT 10
  ```
- **[`aggregate.scopeql`](./aggregate.scopeql)** — Aggregate event counts by `service` and `name`:
  ```sql
  FROM events
  WHERE time >= NOW() - 'PT15m'::interval
  GROUP BY service, name
  AGGREGATE count() AS events
  ORDER BY events DESC
  ```
- **[`join.scopeql`](./join.scopeql)** — Join events with service ownership metadata and aggregate by `team` and `name`:
  ```sql
  FROM events AS e
  JOIN (
      VALUES ('checkout', 'payments')
      SELECT $0 AS name, $1 AS team
  ) AS s ON e.service = s.name
  WHERE e.time >= NOW() - 'PT24h'::interval
  GROUP BY s.team, e.name
  AGGREGATE count() AS events
  ORDER BY events DESC
  ```

*(If you customized `--database`, `--schema`, or `--table`, update the table identifier in the `.scopeql` files accordingly.)*

Once connected, execute any query file with `scope query -f`:

- **Default `table` output format**:
  ```bash
  scope query -f query.scopeql
  scope query -f aggregate.scopeql
  scope query -f join.scopeql
  ```

- **Format output as `json`, `jsonl`, or `csv`**:
  ```bash
  scope query -f query.scopeql --format json
  scope query -f aggregate.scopeql --format jsonl
  scope query -f join.scopeql --format csv > events.csv
  ```

## Running Tests

Run the integration suite against local mock servers with `curl` on `PATH`.
The tests do not contact staging or require workspace credentials:

```bash
cargo test
```
