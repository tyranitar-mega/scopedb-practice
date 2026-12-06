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

use std::sync::Arc;

use scopedb_client::StatementEstimatedProgress;
use scopedb_practice::Config;
use scopedb_practice::ProbeScope;
use scopedb_practice::TestMode;
use scopedb_practice::run_permission_tests;
use serde_json::Value as JsonValue;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    body: Vec<u8>,
    content_encoding: Option<String>,
}

impl RecordedRequest {
    fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map(|(p, _)| p)
            .unwrap_or(&self.target)
    }

    fn json_body(&self) -> Option<JsonValue> {
        let bytes = match self.content_encoding.as_deref() {
            Some("zstd") => zstd::stream::decode_all(self.body.as_slice()).ok()?,
            _ => self.body.clone(),
        };
        serde_json::from_slice(&bytes).ok()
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
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name_lower = name.trim().to_ascii_lowercase();
            let value_trimmed = value.trim().to_string();
            if name_lower == "content-length" {
                content_length = value_trimmed.parse().unwrap();
            } else if name_lower == "content-encoding" {
                content_encoding = Some(value_trimmed.to_ascii_lowercase());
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
        400 => "Bad Request",
        403 => "Forbidden",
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

fn finished_statement(statement_id: &str) -> JsonValue {
    json!({
        "statement_id": statement_id,
        "status": "finished",
        "created_at": "2026-12-06T00:00:00Z",
        "progress": StatementEstimatedProgress::default(),
        "result_set": {
            "metadata": {
                "fields": [{ "name": "ready", "data_type": "int" }],
                "num_rows": 1
            },
            "format": "json",
            "rows": [["1"]]
        }
    })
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

fn default_mock_response(req: &RecordedRequest) -> (u16, Option<String>, JsonValue) {
    let path = req.path();
    let id = "00000000-0000-0000-0000-000000000011";
    match (req.method.as_str(), path) {
        ("POST", "/v1/statements") => (200, None, finished_statement(id)),
        ("GET", p) if p.starts_with("/v1/statements/") => (200, None, finished_statement(id)),
        ("POST", p) if p.starts_with("/v1/statements/") && p.ends_with("/cancel") => (
            200,
            None,
            json!({
                "statement_id": id,
                "status": "cancelled",
                "created_at": "2026-12-06T00:00:00Z",
                "progress": StatementEstimatedProgress::default(),
            }),
        ),
        ("GET", "/v1/catalog") => (
            200,
            Some("\"etag-root\"".to_string()),
            json!({
                "databases": [{
                    "name": "scopedb",
                    "schemas": [{
                        "name": "public",
                        "tables": [catalog_table_doc("events")],
                        "views": [catalog_view_doc("events_view")]
                    }]
                }]
            }),
        ),
        ("GET", "/v1/catalog/databases/scopedb") => (
            200,
            Some("\"etag-db\"".to_string()),
            json!({
                "name": "scopedb",
                "schemas": [{
                    "name": "public",
                    "tables": [catalog_table_doc("events")],
                    "views": [catalog_view_doc("events_view")]
                }]
            }),
        ),
        ("GET", "/v1/catalog/databases/scopedb/schemas/public") => (
            200,
            Some("\"etag-schema\"".to_string()),
            json!({
                "name": "public",
                "tables": [catalog_table_doc("events")],
                "views": [catalog_view_doc("events_view")]
            }),
        ),
        ("GET", "/v1/catalog/databases/scopedb/schemas/public/tables/events") => (
            200,
            Some("\"etag-table\"".to_string()),
            catalog_table_doc("events"),
        ),
        ("GET", p) if p.starts_with("/v1/catalog/databases/scopedb/schemas/public/views/") => (
            200,
            Some("\"etag-view\"".to_string()),
            catalog_view_doc("events_view"),
        ),
        ("PUT", p) | ("DELETE", p) if p.starts_with("/v1/catalog/") => (
            200,
            Some("\"etag-mut\"".to_string()),
            json!({
                "before": null,
                "after": null,
                "destructive": false
            }),
        ),
        ("GET", "/v1/databases")
        | ("GET", "/v1/databases/scopedb/schemas")
        | ("GET", "/v1/databases/scopedb/schemas/public/tables") => (200, None, json!([])),
        ("POST", "/v1/catalog/databases/scopedb/schemas/public/tables/events/ingest") => {
            let ndjson = match req.content_encoding.as_deref() {
                Some("zstd") => zstd::stream::decode_all(req.body.as_slice()).unwrap(),
                _ => req.body.clone(),
            };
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
        ("POST", "/v1/databases/scopedb/schemas/public/tables/events/rows") => {
            (200, None, json!({ "status": "committed" }))
        }
        ("POST", "/v1/ingest") => (200, None, json!({ "num_rows_inserted": 1 })),
        (method, path) => panic!("unexpected mock request: {method} {path}"),
    }
}

#[tokio::test]
async fn readonly_mode_executes_all_read_queries_and_catalog_apis() {
    let (endpoint, server) = spawn_mock_server(|req| default_mock_response(&req)).await;
    let config = Config::from_credentials_and_iter(
        endpoint,
        "test-key".to_string(),
        ["--test-mode", "readonly"],
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Readonly)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::Readonly);
    assert_eq!(report.failed_count(), 0);
    assert!(report.results.len() >= 20);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.scope == ProbeScope::Readonly)
    );
    assert!(
        report
            .results
            .iter()
            .any(|r| r.name == "query system.tables" && r.passed())
    );
    assert!(
        report
            .results
            .iter()
            .any(|r| r.name == "catalog view get" && r.passed())
    );
}

#[tokio::test]
async fn writeonly_mode_collects_and_reports_restricted_failures_without_stopping() {
    let (endpoint, server) = spawn_mock_server(|req| {
        let path = req.path().to_string();
        if req.method == "POST" && path == "/v1/ingest" {
            return (
                403,
                None,
                json!({ "error": { "code": "forbidden", "message": "api key is not permitted to perform this operation" } }),
            );
        }
        if req.method == "POST" && path == "/v1/statements" {
            let body = req.json_body().unwrap();
            let stmt = body["statement"].as_str().unwrap_or_default();
            if stmt.starts_with("CREATE TABLE") || stmt.starts_with("DROP TABLE") {
                return (
                    403,
                    None,
                    json!({ "error": { "code": "forbidden", "message": "statement does not fit the restricted permission grammar" } }),
                );
            }
        }
        default_mock_response(&req)
    })
    .await;

    let config = Config::from_credentials_and_iter(
        endpoint,
        "restricted-key".to_string(),
        ["--test-mode", "writeonly"],
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Writeonly)
        .await
        .unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::Writeonly);
    assert_eq!(report.failed_count(), 3);
    assert!(report.passed_count() >= 9);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.scope == ProbeScope::Writeonly)
    );

    let failed_apis: Vec<&str> = report.failed().map(|r| r.api.as_str()).collect();
    assert!(failed_apis.contains(&"POST /v1/ingest"));
    assert!(failed_apis.contains(&"Client::query (CREATE TABLE IF NOT EXISTS)"));
    assert!(failed_apis.contains(&"Table::drop() (DROP TABLE via POST /v1/statements)"));
    for item in report.failed() {
        let failure = item.failure.as_ref().unwrap();
        assert_eq!(failure.http_status, Some(403));
        assert_eq!(failure.error_code.as_deref(), Some("forbidden"));
    }
}

#[tokio::test]
async fn all_mode_runs_readonly_writeonly_and_combined_probes() {
    let (endpoint, server) = spawn_mock_server(|req| default_mock_response(&req)).await;
    let config = Config::from_credentials_and_iter(
        endpoint,
        "admin-key".to_string(),
        ["--test-mode", "all"],
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::All).await.unwrap();
    server.abort();

    assert_eq!(report.mode, TestMode::All);
    assert_eq!(report.failed_count(), 0);
    assert!(
        report
            .results
            .iter()
            .any(|r| r.scope == ProbeScope::Readonly)
    );
    assert!(
        report
            .results
            .iter()
            .any(|r| r.scope == ProbeScope::Writeonly)
    );
    assert!(
        report
            .results
            .iter()
            .any(|r| r.scope == ProbeScope::ReadWrite)
    );
}

#[tokio::test]
async fn signed_statement_id_surfaces_sdk_uuid_decode_failure() {
    let (endpoint, server) = spawn_mock_server(|req| {
        if req.method == "POST" && req.path() == "/v1/statements" {
            let signed = format!("00000000-0000-0000-0000-000000000011.{}", "a".repeat(64));
            return (200, None, finished_statement(&signed));
        }
        default_mock_response(&req)
    })
    .await;

    let config = Config::from_credentials_and_iter(
        endpoint,
        "restricted-key".to_string(),
        ["--test-mode", "readonly"],
    )
    .unwrap();

    let report = run_permission_tests(&config, TestMode::Readonly)
        .await
        .unwrap();
    server.abort();

    let select_one = report
        .results
        .iter()
        .find(|r| r.name == "table-free query (SELECT 1)")
        .unwrap();
    let failure = select_one.failure.as_ref().unwrap();
    assert_eq!(failure.http_status, Some(200));
    assert!(failure.summary.contains("failed to decode response body"));
}
