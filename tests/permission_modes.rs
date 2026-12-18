// Copyright 2026 tyranitar-mega
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::process::Command;
use std::sync::{Arc, Mutex};

use scopedb_client::StatementEstimatedProgress;
use scopedb_practice::ProbeScope;
use scopedb_practice::access_policy::AccessPolicy;
use scopedb_practice::{Config, TestMode, Transport, run_permission_tests};
use serde_json::Value as JsonValue;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use uuid::Uuid;

const STATEMENTS: &str = "/v1/statements";
const DATABASE: &str = "/v1/catalog/databases/scopedb";
const SCHEMA: &str = "/v1/catalog/databases/scopedb/schemas/public";
const TARGET: &str = "/v1/catalog/databases/scopedb/schemas/public/tables/events";
const CATALOG_APPEND: &str = "/v1/catalog/databases/scopedb/schemas/public/tables/events/ingest";
const LEGACY_APPEND: &str = "/v1/databases/scopedb/schemas/public/tables/events/rows";
const TARGET_ETAG: &str = "\"etag-table\"";
const SCRATCH_GET_ETAG: &str = "\"etag-scratch-current\"";
const SCRATCH_PREVIEW_ETAG: &str = "\"etag-scratch-preview\"";

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    body: Vec<u8>,
    content_encoding: Option<String>,
    content_type: Option<String>,
    if_match: Option<String>,
    authorization: Option<String>,
}

impl RecordedRequest {
    fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map(|(p, _)| p)
            .unwrap_or(&self.target)
    }

    fn has_query(&self, parameter: &str) -> bool {
        self.target
            .split_once('?')
            .is_some_and(|(_, query)| query.split('&').any(|pair| pair == parameter))
    }

    fn is_dry_run(&self) -> bool {
        self.has_query("dry_run=true")
    }

    fn decoded_body(&self) -> Vec<u8> {
        match self.content_encoding.as_deref() {
            Some("zstd") => zstd::stream::decode_all(self.body.as_slice()).unwrap(),
            _ => self.body.clone(),
        }
    }

    fn json_body(&self) -> Option<JsonValue> {
        serde_json::from_slice(&self.decoded_body()).ok()
    }

    fn is_statement_submission(&self) -> bool {
        self.method == "POST" && self.path() == STATEMENTS
    }

    fn statement(&self) -> Option<String> {
        if !self.is_statement_submission() {
            return None;
        }
        Some(
            self.json_body().unwrap()["statement"]
                .as_str()
                .unwrap()
                .to_string(),
        )
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let mut buf = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut temp).await.unwrap();
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&temp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap().to_string();
    let target = parts.next().unwrap().to_string();

    let mut content_length = 0usize;
    let mut content_encoding = None;
    let mut content_type = None;
    let mut if_match = None;
    let mut authorization = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let value = value.trim();
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => content_length = value.parse().unwrap(),
                "content-encoding" => content_encoding = Some(value.to_ascii_lowercase()),
                "content-type" => content_type = Some(value.to_string()),
                "if-match" => if_match = Some(value.to_string()),
                "authorization" => authorization = Some(value.to_string()),
                _ => {}
            }
        }
    }

    while buf.len() < header_end + content_length {
        let n = stream.read(&mut temp).await.unwrap();
        assert!(n > 0, "unexpected EOF while reading HTTP request body");
        buf.extend_from_slice(&temp[..n]);
    }

    Some(RecordedRequest {
        method,
        target,
        body: buf[header_end..header_end + content_length].to_vec(),
        content_encoding,
        content_type,
        if_match,
        authorization,
    })
}

async fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    etag: Option<&str>,
    body: &JsonValue,
) {
    let payload = serde_json::to_vec(body).unwrap();
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Error",
    };
    let etag_header = etag
        .map(|tag| format!("ETag: {tag}\r\n"))
        .unwrap_or_default();
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n{etag_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    stream.flush().await.unwrap();
}

async fn spawn_mock_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(RecordedRequest) -> (u16, Option<String>, JsonValue) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);

    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                if let Some(req) = read_http_request(&mut socket).await {
                    let (status, etag, body) = handler(req);
                    write_json_response(&mut socket, status, etag.as_deref(), &body).await;
                }
            });
        }
    });

    (format!("http://{addr}"), task)
}

fn statement_snapshot(statement_id: &str, status: &str) -> JsonValue {
    json!({
        "statement_id": statement_id,
        "status": status,
        "created_at": "2026-12-06T00:00:00Z",
        "progress": StatementEstimatedProgress::default(),
    })
}

fn finished_statement(statement_id: &str) -> JsonValue {
    let mut snapshot = statement_snapshot(statement_id, "finished");
    snapshot["result_set"] = json!({
        "metadata": {
            "fields": [{ "name": "ready", "data_type": "int" }],
            "num_rows": 1
        },
        "format": "json",
        "rows": [["1"]]
    });
    snapshot
}

fn catalog_table_doc(name: &str) -> JsonValue {
    json!({
        "name": name,
        "columns": [
            { "name": "time", "data_type": "timestamp" },
            { "name": "service", "data_type": "string" }
        ],
        "partition_by": [],
        "cluster_by": [],
        "distinct": { "on": [], "by": [] }
    })
}

fn catalog_view_doc(name: &str) -> JsonValue {
    json!({
        "name": name,
        "statement": "VALUES (1) SELECT $0 AS id"
    })
}

fn scratch_table_doc(name: &str) -> JsonValue {
    let mut definition = catalog_table_doc(name);
    definition["server_extension"] = json!({ "preserve_this": [true, "unknown-to-sdk"] });
    definition
}

fn mock_response(req: &RecordedRequest, existing_views: bool) -> (u16, Option<String>, JsonValue) {
    let path = req.path();
    let id = "00000000-0000-0000-0000-000000000011";
    let views = if existing_views {
        vec![catalog_view_doc("events_view")]
    } else {
        vec![]
    };
    let resource_name = path.rsplit('/').next().unwrap();
    match (req.method.as_str(), path) {
        ("POST", STATEMENTS) => {
            if req
                .statement()
                .is_some_and(|sql| sql.contains("INSERT INTO"))
            {
                (202, None, statement_snapshot(id, "running"))
            } else {
                (200, None, finished_statement(id))
            }
        }
        ("GET", p) if p.starts_with("/v1/statements/") => (200, None, finished_statement(id)),
        ("POST", p) if p.starts_with("/v1/statements/") && p.ends_with("/cancel") => {
            (200, None, statement_snapshot(id, "cancelled"))
        }
        ("GET", "/v1/catalog") => (
            200,
            Some("\"etag-root\"".to_string()),
            json!({
                "databases": [{
                    "name": "scopedb",
                    "schemas": [{
                        "name": "public",
                        "tables": [catalog_table_doc("events")],
                        "views": views
                    }]
                }]
            }),
        ),
        ("GET", DATABASE) => (
            200,
            Some("\"etag-db\"".to_string()),
            json!({
                "name": "scopedb",
                "schemas": [{
                    "name": "public",
                    "tables": [catalog_table_doc("events")],
                    "views": views
                }]
            }),
        ),
        ("GET", SCHEMA) => (
            200,
            Some("\"etag-schema\"".to_string()),
            json!({
                "name": "public",
                "tables": [catalog_table_doc("events")],
                "views": views
            }),
        ),
        ("GET", TARGET) => (
            200,
            Some(TARGET_ETAG.to_string()),
            catalog_table_doc("events"),
        ),
        ("GET", p) if p.starts_with(&format!("{SCHEMA}/tables/events_perm_probe_")) => (
            200,
            Some(SCRATCH_GET_ETAG.to_string()),
            scratch_table_doc(resource_name),
        ),
        ("GET", p) if p.starts_with(&format!("{SCHEMA}/views/")) => (
            200,
            Some("\"etag-view\"".to_string()),
            catalog_view_doc(resource_name),
        ),
        ("PUT", p) | ("DELETE", p) if p.starts_with("/v1/catalog/") => {
            let etag = if req.method == "PUT" && p != TARGET && req.is_dry_run() {
                SCRATCH_PREVIEW_ETAG
            } else {
                "\"etag-mut\""
            };
            (
                200,
                Some(etag.to_string()),
                json!({ "before": null, "after": null, "destructive": false }),
            )
        }
        ("GET", "/v1/databases")
        | ("GET", "/v1/databases/scopedb/schemas")
        | ("GET", "/v1/databases/scopedb/schemas/public/tables") => (200, None, json!([])),
        ("POST", CATALOG_APPEND) => {
            let ndjson = req.decoded_body();
            let rows = String::from_utf8_lossy(&ndjson)
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
            (
                200,
                None,
                json!({ "status": "committed", "num_rows_inserted": rows }),
            )
        }
        ("POST", LEGACY_APPEND) => (200, None, json!({ "status": "committed" })),
        ("POST", "/v1/ingest") => (200, None, json!({ "num_rows_inserted": 1 })),
        (method, path) => (
            404,
            None,
            json!({ "error": { "message": format!("unexpected mock request: {method} {path}") } }),
        ),
    }
}

async fn spawn_catalog_mock(
    existing_views: bool,
) -> (
    String,
    Arc<Mutex<Vec<RecordedRequest>>>,
    tokio::task::JoinHandle<()>,
) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (endpoint, server) = spawn_mock_server({
        let requests = Arc::clone(&requests);
        move |req| {
            let response = mock_response(&req, existing_views);
            requests.lock().unwrap().push(req);
            response
        }
    })
    .await;
    (endpoint, requests, server)
}

#[tokio::test]
async fn readonly_mode_executes_all_read_queries_and_catalog_apis() {
    let (endpoint, requests, server) = spawn_catalog_mock(true).await;
    let config = Config::from_credentials_and_iter(
        endpoint,
        "test-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Readonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::Readonly);
    assert_eq!(report.failed_count(), 0, "{report:#?}");
    assert_eq!(report.skipped_count(), 0, "{report:#?}");
    assert!(report.results.len() >= 20);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.scope == ProbeScope::Readonly)
    );
    let requests = requests.lock().unwrap();
    assert!(
        requests
            .iter()
            .filter_map(RecordedRequest::statement)
            .any(|sql| sql.contains("scopedb.system.tables"))
    );
    assert!(
        requests
            .iter()
            .any(|r| r.method == "GET" && r.path() == format!("{SCHEMA}/views/events_view"))
    );
    assert!(
        report
            .results
            .iter()
            .any(|r| r.name == "catalog view get" && r.passed())
    );
    let ready = report
        .results
        .iter()
        .find(|r| r.name == "table-free query (SELECT 1)")
        .unwrap();
    assert_eq!(ready.statement.as_deref(), Some("SELECT 1 AS ready"));
    let target = report
        .results
        .iter()
        .find(|r| r.name == "query target table (SELECT)")
        .unwrap();
    assert!(
        target
            .statement
            .as_deref()
            .unwrap()
            .starts_with("FROM `scopedb`.`public`.`events` SELECT"),
        "{target:#?}"
    );
    let root = report
        .results
        .iter()
        .find(|r| r.name == "catalog root get")
        .unwrap();
    assert_eq!(root.statement, None);
}

#[tokio::test]
async fn writeonly_mode_collects_and_reports_restricted_failures_without_stopping() {
    let statements = Arc::new(Mutex::new(Vec::new()));
    let (endpoint, server) = spawn_mock_server({
        let statements = Arc::clone(&statements);
        move |req| {
            if req.method == "POST" && req.path() == "/v1/ingest" {
                return (
                    403,
                    None,
                    json!({ "error": { "code": "forbidden", "message": "api key is not permitted to perform this operation" } }),
                );
            }
            if let Some(statement) = req.statement() {
                let is_create = statement.starts_with("CREATE TABLE");
                statements.lock().unwrap().push(statement);
                if is_create {
                    return (
                        403,
                        None,
                        json!({ "error": { "code": "forbidden", "message": "statement does not fit the restricted permission grammar" } }),
                    );
                }
            }
            mock_response(&req, true)
        }
    })
    .await;

    let config = Config::from_credentials_and_iter(
        endpoint,
        "restricted-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Writeonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::Writeonly);
    assert_eq!(report.failed_count(), 2, "{report:#?}");
    assert_eq!(report.skipped_count(), 1, "{report:#?}");
    assert!(report.passed_count() >= 9);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.scope == ProbeScope::Writeonly)
    );

    let statements = statements.lock().unwrap();
    assert!(statements.iter().any(|s| s.starts_with("CREATE TABLE")));
    assert!(!statements.iter().any(|s| s.starts_with("DROP TABLE")));
    for item in report.failed() {
        let failure = item.failure.as_ref().unwrap();
        assert_eq!(failure.http_status, Some(403));
        assert_eq!(failure.error_code.as_deref(), Some("forbidden"));
    }
    let create = report
        .results
        .iter()
        .find(|r| r.name == "DDL CREATE TABLE probe table")
        .unwrap();
    assert!(
        create
            .statement
            .as_deref()
            .unwrap()
            .starts_with("CREATE TABLE "),
        "{create:#?}"
    );
    let transform = report
        .results
        .iter()
        .find(|r| r.name == "transform ingest")
        .unwrap();
    assert!(
        transform
            .statement
            .as_deref()
            .unwrap()
            .starts_with("SELECT NOW() AS time"),
        "{transform:#?}"
    );
}

#[tokio::test]
async fn all_mode_sdk_uses_scratch_resources_when_schema_has_no_views() {
    assert_all_mode_scratch_requests(Transport::Sdk).await;
}

#[tokio::test]
async fn all_mode_curl_uses_scratch_resources_when_schema_has_no_views() {
    assert_all_mode_scratch_requests(Transport::Curl).await;
}

async fn assert_all_mode_scratch_requests(transport: Transport) {
    let (endpoint, requests, server) = spawn_catalog_mock(false).await;
    let config = Config::from_credentials_and_iter(
        endpoint,
        "admin-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::All, transport)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::All);
    assert_eq!(report.failed_count(), 0, "{report:#?}");
    assert_eq!(report.skipped_count(), 0, "{report:#?}");
    for scope in [
        ProbeScope::Readonly,
        ProbeScope::Writeonly,
        ProbeScope::ReadWrite,
    ] {
        assert!(
            report
                .results
                .iter()
                .any(|r| r.scope == scope && r.passed())
        );
    }
    assert!(
        report
            .results
            .iter()
            .any(|r| r.name == "catalog view get" && r.passed())
    );

    let requests = requests.lock().unwrap();
    assert!(requests.iter().any(|r| {
        r.method == "POST" && r.path().starts_with(STATEMENTS) && r.path().ends_with("/cancel")
    }));
    let mutations: Vec<_> = requests
        .iter()
        .filter(|r| {
            r.path().starts_with("/v1/catalog") && r.method != "GET" && r.path() != CATALOG_APPEND
        })
        .collect();
    let mut target_mutations: Vec<_> = mutations
        .iter()
        .copied()
        .filter(|r| r.path() == TARGET)
        .collect();
    target_mutations.sort_unstable_by_key(|r| r.method.as_str());
    assert_eq!(request_methods(&target_mutations), ["DELETE", "PUT"]);
    assert!(
        target_mutations.iter().all(|r| r.is_dry_run()),
        "{target_mutations:#?}"
    );
    assert_eq!(target_mutations[1].if_match.as_deref(), Some(TARGET_ETAG));

    let scratch_prefix = format!("{SCHEMA}/tables/events_perm_probe_");
    let scratch_table = mutations
        .iter()
        .find(|r| r.path().starts_with(&scratch_prefix))
        .unwrap()
        .path();
    let run_id = scratch_table.strip_prefix(&scratch_prefix).unwrap();
    assert_eq!(
        Uuid::parse_str(run_id).unwrap().simple().to_string(),
        run_id
    );
    let scratch_name = format!("events_perm_probe_{run_id}");
    let scratch_view_name = format!("events_perm_probe_view_{run_id}");
    let scratch_view = format!("{SCHEMA}/views/{scratch_view_name}");
    assert!(
        mutations
            .iter()
            .all(|r| [TARGET, scratch_table, scratch_view.as_str()].contains(&r.path())),
        "{mutations:#?}"
    );

    let views_prefix = format!("{SCHEMA}/views/");
    let view_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path().starts_with(&views_prefix))
        .collect();
    assert_eq!(request_methods(&view_requests), ["PUT", "GET", "DELETE"]);
    assert!(
        view_requests
            .iter()
            .all(|r| r.path() == scratch_view && !r.is_dry_run()),
        "{view_requests:#?}"
    );
    assert_eq!(
        view_requests[0].json_body().unwrap()["name"],
        scratch_view_name
    );

    let scratch_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.path() == scratch_table)
        .collect();
    assert_eq!(
        request_methods(&scratch_requests),
        ["PUT", "GET", "PUT", "PUT", "DELETE"]
    );
    let [create, _, preview, commit, delete] = scratch_requests.as_slice() else {
        unreachable!()
    };
    assert_eq!(create.json_body().unwrap()["name"], scratch_name);
    assert!(!create.is_dry_run() && !commit.is_dry_run() && !delete.is_dry_run());
    assert!(preview.is_dry_run());
    assert_eq!(preview.if_match.as_deref(), Some(SCRATCH_GET_ETAG));
    assert_eq!(commit.if_match.as_deref(), Some(SCRATCH_PREVIEW_ETAG));
    let definition = scratch_table_doc(&scratch_name);
    assert_eq!(preview.json_body().unwrap(), definition);
    assert_eq!(commit.json_body().unwrap(), definition);

    let sql: Vec<_> = requests
        .iter()
        .filter_map(RecordedRequest::statement)
        .map(|s| s.replace(['"', '`'], ""))
        .collect();
    let ddl: Vec<_> = sql
        .iter()
        .filter(|s| s.starts_with("CREATE TABLE ") || s.starts_with("DROP TABLE "))
        .collect();
    assert_eq!(ddl.len(), 2, "{sql:#?}");
    assert!(
        ddl[0].starts_with("CREATE TABLE ") && ddl[1].starts_with("DROP TABLE "),
        "{ddl:#?}"
    );
    let ddl_table = format!("scopedb.public.{scratch_name}_ddl");
    assert!(
        ddl.iter().all(|s| s
            .split(|c: char| c.is_ascii_whitespace() || c == '(')
            .any(|token| token == ddl_table)),
        "{ddl:#?}"
    );
    assert_eq!(
        sql.iter()
            .filter(|s| s.starts_with("FROM scopedb.public.events ")
                && s.ends_with(" INSERT INTO scopedb.public.events"))
            .count(),
        1,
        "{sql:#?}"
    );
}

fn request_methods<'a>(requests: &[&'a RecordedRequest]) -> Vec<&'a str> {
    requests.iter().map(|r| r.method.as_str()).collect()
}

#[tokio::test]
async fn curl_cli_polls_and_cancels_opaque_ids_and_continues_after_failures() {
    let requests = Arc::new(Mutex::new(Vec::<RecordedRequest>::new()));
    let (endpoint, server) = spawn_mock_server({
        let requests = Arc::clone(&requests);
        move |req| {
            let mut requests = requests.lock().unwrap();
            let response = if let Some(sql) = req.statement() {
                let submission = 1 + requests.iter().filter(|r| r.is_statement_submission()).count();
                let id = opaque_statement_id(submission);
                if sql.starts_with("DROP TABLE ") {
                    let mut snapshot = statement_snapshot(&id, "failed");
                    snapshot["error"] = json!({"code": "mock_statement_error", "message": "mock statement failure"});
                    (200, None, snapshot)
                } else if submission == 1 || sql.contains("INSERT INTO") {
                    (202, None, statement_snapshot(&id, "running"))
                } else {
                    (200, None, finished_statement(&id))
                }
            } else if let Some(id) = req.path().strip_prefix("/v1/statements/") {
                match (req.method.as_str(), id.strip_suffix("/cancel")) {
                    ("GET", None) => (200, None, finished_statement(id)),
                    ("POST", Some(id)) => (200, None, statement_snapshot(id, "cancelled")),
                    _ => mock_response(&req, false),
                }
            } else if req.method == "GET" && req.path() == DATABASE {
                (403, None, json!({"error": {"code": "forbidden", "message": "mock catalog denial"}}))
            } else {
                mock_response(&req, false)
            };
            requests.push(req);
            response
        }
    })
    .await;

    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_scopedb-practice"))
            .args(["permissions", "--mode", "all", "--transport", "curl"])
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("SCOPEDB_ENDPOINT", endpoint)
            .env("SCOPEDB_API_KEY", "local-mock-key")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    server.abort();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
    let failures: Vec<_> = stdout
        .lines()
        .filter(|line| line.starts_with("[FAIL]"))
        .collect();
    assert_eq!(failures.len(), 2, "{stdout}\n{stderr}");
    assert!(
        failures[0].contains("403") && failures[0].contains("mock catalog denial"),
        "{stdout}"
    );
    assert!(
        failures[1].contains("200") && failures[1].contains("mock statement failure"),
        "{stdout}"
    );
    let statements: Vec<_> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("       statement: "))
        .collect();
    assert!(statements.contains(&"SELECT 1 AS ready"), "{stdout}");
    assert!(
        statements
            .iter()
            .any(|sql| sql.starts_with("CREATE TABLE ")),
        "{stdout}"
    );
    let drop_failure = stdout
        .lines()
        .position(|line| line.starts_with("[FAIL]") && line.contains("DDL DROP TABLE probe table"))
        .unwrap();
    assert!(
        stdout
            .lines()
            .nth(drop_failure + 1)
            .is_some_and(|line| line.starts_with("       statement: DROP TABLE ")),
        "{stdout}"
    );

    let requests = requests.lock().unwrap();
    let submissions: Vec<_> = requests
        .iter()
        .enumerate()
        .filter(|(_, r)| r.is_statement_submission())
        .collect();
    for (_, request) in &submissions {
        assert_eq!(request.content_type.as_deref(), Some("application/json"));
        assert_eq!(request.content_encoding, None);
        assert!(!request.statement().unwrap().is_empty());
    }

    let poll_path = format!("{STATEMENTS}/{}", opaque_statement_id(1));
    let (poll_index, poll) = requests
        .iter()
        .enumerate()
        .find(|(_, r)| r.method == "GET" && r.path() == poll_path)
        .unwrap();
    assert!(submissions[0].0 < poll_index);
    assert!(poll.has_query("format=json"));

    let cancels: Vec<_> = requests
        .iter()
        .enumerate()
        .filter(|(_, r)| r.method == "POST" && r.path().ends_with("/cancel"))
        .collect();
    let [(cancel_index, cancel)] = cancels.as_slice() else {
        panic!("expected one cancel request, got {cancels:#?}")
    };
    let (submit_index, request) = submissions
        .iter()
        .enumerate()
        .find_map(|(i, (index, request))| {
            let expected = format!("{STATEMENTS}/{}/cancel", opaque_statement_id(i + 1));
            (cancel.path() == expected).then_some((*index, *request))
        })
        .unwrap();
    assert!(submit_index < *cancel_index);
    assert!(request.statement().unwrap().contains("INSERT INTO"));

    assert!(
        submissions
            .iter()
            .any(|(_, r)| r.statement().unwrap().starts_with("DROP TABLE "))
    );
    let scratch_prefix = format!("{SCHEMA}/tables/events_perm_probe_");
    assert!(
        requests
            .iter()
            .any(|r| r.method == "PUT" && r.path().starts_with(&scratch_prefix) && !r.is_dry_run())
    );

    assert!(
        requests
            .iter()
            .any(|r| r.method == "GET" && r.path() == DATABASE)
    );
    assert!(
        requests
            .iter()
            .any(|r| r.method == "GET" && r.path() == SCHEMA)
    );
    let mut batches = Vec::new();
    for request in requests.iter() {
        if request.method == "POST" && matches!(request.path(), CATALOG_APPEND | LEGACY_APPEND) {
            assert_eq!(
                request.content_type.as_deref(),
                Some("application/x-ndjson")
            );
            assert_eq!(request.content_encoding, None);
            let rows: Vec<JsonValue> = std::str::from_utf8(&request.body)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            for row in &rows {
                assert!(
                    ["time", "service", "name", "message", "var"]
                        .iter()
                        .all(|field| row.get(field).is_some()),
                    "{row}"
                );
            }
            batches.push((request.path(), rows.len()));
        }
    }
    batches.sort_unstable();
    assert_eq!(
        batches,
        [(CATALOG_APPEND, 1), (CATALOG_APPEND, 2), (LEGACY_APPEND, 1)]
    );
}

fn opaque_statement_id(submission: usize) -> String {
    format!("00000000-0000-0000-0000-000000000011.mock-{submission}")
}

fn forbidden_statement(statement_id: &str) -> JsonValue {
    let mut snapshot = statement_snapshot(statement_id, "failed");
    snapshot["error"] = json!({
        "code": "forbidden",
        "message": "permission denied: missing data:read on table scopedb.system.tables"
    });
    snapshot
}

fn disabled_feature_statement(statement_id: &str, message: &str) -> JsonValue {
    let mut snapshot = statement_snapshot(statement_id, "failed");
    snapshot["error"] = json!({"code": "invalid", "message": message});
    snapshot
}

fn statement_denied_by_readonly_policy(sql: &str) -> bool {
    sql.starts_with("DESCRIBE TABLE ")
        || (sql.starts_with("SHOW ") && !sql.starts_with("SHOW CREATE TABLE "))
        || sql.contains("scopedb.system")
}

#[tokio::test]
async fn readonly_with_policy_verifies_allowed_and_denied_operations() {
    let (endpoint, server) = spawn_mock_server(|req| {
        let id = "00000000-0000-0000-0000-000000000011";
        if let Some(sql) = req.statement() {
            if statement_denied_by_readonly_policy(&sql) {
                return (200, None, forbidden_statement(id));
            }
            return mock_response(&req, true);
        }
        let path = req.path();
        if path.starts_with("/v1/catalog") || path.starts_with("/v1/databases") {
            return (
                403,
                None,
                json!({"error": {"code": "forbidden", "message": "access denied"}}),
            );
        }
        mock_response(&req, true)
    })
    .await;
    let mut config = Config::from_credentials_and_iter(
        endpoint,
        "restricted-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();
    config.policy = Some(
        AccessPolicy::from_json_str(
            r#"{"rules":[{"effect":"allow","actions":["data:read"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"events"}]}]}"#,
        )
        .unwrap(),
    );

    let report = run_permission_tests(&config, TestMode::Readonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.failed_count(), 0, "{report:#?}");
    assert_eq!(report.skipped_count(), 0, "{report:#?}");
    assert_eq!(report.passed_count(), 24, "{report:#?}");
    assert!(report.results.iter().any(|result| {
        result.required_permission == "data:read on table scopedb.public.events"
    }));
    assert!(report.results.iter().any(|result| {
        result
            .required_permission
            .contains("catalog:read on catalog")
    }));
    assert!(report.results.iter().any(|result| {
        result
            .required_permission
            .contains("requires legacy statements")
    }));
}

#[tokio::test]
async fn policy_denial_with_unexpected_success_is_reported_as_failure() {
    let (endpoint, _requests, server) = spawn_catalog_mock(true).await;
    let mut config = Config::from_credentials_and_iter(
        endpoint,
        "restricted-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();
    config.policy = Some(AccessPolicy::from_json_str(r#"{"rules":[]}"#).unwrap());

    let report = run_permission_tests(&config, TestMode::Readonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.skipped_count(), 0, "{report:#?}");
    assert!(report.failed_count() >= 15, "{report:#?}");
    assert!(report.failed().all(|item| {
        item.failure
            .as_ref()
            .unwrap()
            .summary
            .contains("operation succeeded but the provided policy denies")
    }));
    assert!(
        report
            .results
            .iter()
            .any(|item| item.name == "table-free query (SELECT 1)" && item.passed())
    );
}

#[tokio::test]
async fn disabled_legacy_statements_and_system_views_are_skipped() {
    let (endpoint, server) = spawn_mock_server(|req| {
        let id = "00000000-0000-0000-0000-000000000011";
        if let Some(sql) = req.statement() {
            if sql.contains("scopedb.system") {
                return (
                    200,
                    None,
                    disabled_feature_statement(
                        id,
                        "system views are disabled; use the ScopeDB CLI or SDKs",
                    ),
                );
            }
            if sql.starts_with("SHOW ") || sql.starts_with("DESCRIBE TABLE ") {
                return (
                    200,
                    None,
                    disabled_feature_statement(
                        id,
                        "legacy statements are disabled; use the ScopeDB CLI or SDKs for catalog operations",
                    ),
                );
            }
        }
        mock_response(&req, true)
    })
    .await;
    let config = Config::from_credentials_and_iter(
        endpoint,
        "test-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Readonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.failed_count(), 0, "{report:#?}");
    assert_eq!(report.skipped_count(), 8, "{report:#?}");
    assert_eq!(report.passed_count(), 16, "{report:#?}");
}

#[tokio::test]
async fn other_key_cannot_read_or_cancel_own_statement() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (endpoint, server) = spawn_mock_server({
        let requests = Arc::clone(&requests);
        move |req| {
            let response = if req.authorization.as_deref() == Some("Bearer other-key") {
                (
                    404,
                    None,
                    json!({"error": {"code": "not_found", "message": "statement not found"}}),
                )
            } else {
                mock_response(&req, true)
            };
            requests.lock().unwrap().push(req);
            response
        }
    })
    .await;
    let mut config = Config::from_credentials_and_iter(
        endpoint,
        "own-key".to_string(),
        std::iter::empty::<&str>(),
    )
    .unwrap();
    config.other_api_key = Some("other-key".to_string());

    let report = run_permission_tests(&config, TestMode::Readonly, Transport::Sdk)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.failed_count(), 0, "{report:#?}");
    assert_eq!(report.skipped_count(), 0, "{report:#?}");
    for name in [
        "statement lookup from another key is hidden",
        "statement cancel from another key is hidden",
    ] {
        assert!(
            report
                .results
                .iter()
                .any(|item| item.name == name && item.passed()),
            "{report:#?}"
        );
    }
    let requests = requests.lock().unwrap();
    let other_requests: Vec<_> = requests
        .iter()
        .filter(|req| req.authorization.as_deref() == Some("Bearer other-key"))
        .collect();
    assert_eq!(other_requests.len(), 2, "{other_requests:#?}");
    assert!(
        other_requests
            .iter()
            .any(|req| req.method == "GET" && req.path().starts_with("/v1/statements/"))
    );
    assert!(
        other_requests
            .iter()
            .any(|req| req.method == "POST" && req.path().ends_with("/cancel"))
    );
}
