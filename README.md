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
| `--test-mode <MODE>` | *(unset)* | Run API key permission test mode instead of bulk import: `readonly`, `writeonly`, or `all`. |
| `--probe-table <NAME>` | `events_perm_probe` | Scratch table name used by DDL and catalog mutation probes in `--test-mode`. |
| `--probe-view <NAME>` | `events_perm_probe_view` | Scratch view name used by catalog probes in `--test-mode`. |
| `--pace-ms <MS>` | `0` | Optional delay in milliseconds between API probes in `--test-mode`. |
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

### 3. API Key Permission Test Mode (`--test-mode`)

Exercises queries and SDK-supported APIs (plus the `/v1/ingest`, `/v1/databases/.../rows`, and `/v1/databases` HTTP paths) under `readonly`, `writeonly`, or `all` mode, continues through failures, and prints every failed API with its HTTP status, error code, and message:

```bash
export SCOPEDB_ENDPOINT="https://<your-workspace-endpoint>"
export SCOPEDB_API_KEY="<your-api-key>"

# Read-only queries, metadata statements, and catalog reads (+ dry-run preview checks)
cargo run -- --test-mode readonly

# Write-only table append/stream, /v1/ingest, INSERT, cancel, DDL, and catalog write/delete
cargo run -- --test-mode writeonly

# All readonly + writeonly + combined read+write checks
cargo run -- --test-mode all --pace-ms 200
```

### 4. Direct HTTP Permission Checks (`test-permissions.sh`)

Use this variant to test the server with `curl` rather than the Rust SDK. It sends
uncompressed request bodies and passes the server's statement ID back unchanged
when looking up or cancelling a statement. It requires Bash, `curl`, `jq`, and
`uuidgen`, but no Rust build. Export the same `SCOPEDB_ENDPOINT` and
`SCOPEDB_API_KEY` as above.

```bash
./test-permissions.sh --test-mode readonly --pace-ms 200
./test-permissions.sh --test-mode writeonly --pace-ms 200
./test-permissions.sh --test-mode all --pace-ms 200
```

- The target table must already exist with the event columns below. Use
  `--database`, `--schema`, and `--table` to override `scopedb.public.events`.
- `readonly` runs queries and catalog reads, plus catalog `PUT` and `DELETE`
  **only with `dry_run=true`**, so it does not commit catalog changes.
- `writeonly` and `all` append sample rows to the target. They also create and
  delete uniquely named scratch objects. `all` also tests a combined read and
  insert, and commits a conditional reapply of the scratch table's unchanged
  catalog definition. **Use a test workspace.** If a request times out or the
  run is interrupted, check the printed scratch names before
  retrying; earlier writes may have taken effect. A cancel request can arrive
  after a statement has already finished.
- The modes select probes; they do not set expected permissions for your key.
  The script reports denied requests and other failures, keeps running the
  remaining probes, and exits nonzero if any failed. A restricted key can
  therefore fail some probes as intended. Compare its results with an
  unrestricted key in the same test workspace.

## What the Program Does

1. **Verifies Connectivity**: Connects to `SCOPEDB_ENDPOINT` using `SCOPEDB_API_KEY` and executes `SELECT 1 AS ready`.
2. **Prepares the Destination Table**: Creates the destination table if it does not already exist:
   ```sql
   CREATE TABLE IF NOT EXISTS `scopedb`.`public`.`events` (
       time timestamp,
       service string,
       name string,
       message string,
       var object
   )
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

Run the end-to-end integration test suite (uses a local mock server, no external workspace credentials required):

```bash
cargo test
```

The shell script's HTTP integration tests use Python 3.9+ and a local mock server:

```bash
python3 -B -m unittest discover -s tests -p 'test_curl_permission_modes.py'
```
