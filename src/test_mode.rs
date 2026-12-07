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

mod backend;
mod curl;

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use clap::ValueEnum;
use scopedb_client::CatalogOptions;
use scopedb_client::reqwest::Url;
use scopedb_client::reqwest::header::HeaderValue;
use serde_json::{Value as JsonValue, json};
use uuid::Uuid;

use self::backend::{BackendContext, CatalogResource, StatementAction};
use crate::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Transport {
    Sdk,
    Curl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TestMode {
    Readonly,
    Writeonly,
    All,
}

impl TestMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Readonly => "readonly",
            Self::Writeonly => "writeonly",
            Self::All => "all",
        }
    }
}

impl fmt::Display for TestMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeScope {
    Readonly,
    Writeonly,
    ReadWrite,
}

impl fmt::Display for ProbeScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Readonly => f.write_str("readonly"),
            Self::Writeonly => f.write_str("writeonly"),
            Self::ReadWrite => f.write_str("read+write"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeFailure {
    pub summary: String,
    pub http_status: Option<u16>,
    pub error_code: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResult {
    pub scope: ProbeScope,
    pub name: String,
    pub api: String,
    pub required_permission: String,
    pub failure: Option<ProbeFailure>,
}

impl ProbeResult {
    pub fn passed(&self) -> bool {
        self.failure.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestModeReport {
    pub mode: TestMode,
    pub results: Vec<ProbeResult>,
    skipped: usize,
}

impl TestModeReport {
    pub fn passed_count(&self) -> usize {
        self.results.iter().filter(|r| r.passed()).count()
    }

    pub fn failed_count(&self) -> usize {
        self.results.len() - self.passed_count()
    }

    pub fn skipped_count(&self) -> usize {
        self.skipped
    }

    pub fn failed(&self) -> impl Iterator<Item = &ProbeResult> {
        self.results.iter().filter(|r| !r.passed())
    }
}

impl ProbeFailure {
    pub(super) fn local(summary: impl Into<String>) -> Self {
        Self {
            summary: summary.into(),
            http_status: None,
            error_code: None,
            detail: String::new(),
        }
    }
}

struct ProbeRecorder<'a> {
    key: &'a str,
    pace: Duration,
    results: Vec<ProbeResult>,
    skipped: usize,
}

impl ProbeRecorder<'_> {
    async fn run<T>(
        &mut self,
        scope: ProbeScope,
        name: &str,
        api: &str,
        permission: &str,
        future: impl Future<Output = Result<T, ProbeFailure>>,
    ) -> Option<T> {
        if !self.pace.is_zero() && !self.results.is_empty() {
            tokio::time::sleep(self.pace).await;
        }
        let (value, failure) = match future.await {
            Ok(value) => {
                println!("[PASS] [{scope}] {name} ({api})");
                (Some(value), None)
            }
            Err(mut failure) => {
                if !self.key.is_empty() {
                    failure.summary = failure.summary.replace(self.key, "[redacted]");
                    failure.detail = failure.detail.replace(self.key, "[redacted]");
                    failure.error_code = failure
                        .error_code
                        .map(|s| s.replace(self.key, "[redacted]"));
                }
                println!(
                    "[FAIL] [{scope}] {name} ({api}) | needs: {permission} | {}",
                    failure.summary
                );
                if !failure.detail.is_empty() && failure.detail != failure.summary {
                    println!("       detail: {}", failure.detail);
                }
                (None, Some(failure))
            }
        };
        self.results.push(ProbeResult {
            scope,
            name: name.to_owned(),
            api: api.to_owned(),
            required_permission: permission.to_owned(),
            failure,
        });
        value
    }

    fn skip(&mut self, scope: ProbeScope, name: &str, reason: &str) {
        println!("[SKIP] [{scope}] {name} | {reason}");
        self.skipped += 1;
    }
}

struct ProbeContext<'a> {
    config: &'a Config,
    backend: BackendContext<'a>,
    run_id: Uuid,
    scratch_table: String,
    scratch_view: String,
}

impl ProbeContext<'_> {
    fn identifier(&self, name: &str) -> String {
        [&*self.config.database, &*self.config.schema, name]
            .map(|part| format!("`{}`", part.replace('\\', "\\\\").replace('`', "\\`")))
            .join(".")
    }

    async fn run_readonly(&self, rec: &mut ProbeRecorder<'_>, mode: TestMode) -> bool {
        use ProbeScope::Readonly as Read;
        use StatementAction::Finish;
        let target = self.identifier(&self.config.table);
        for (name, sql, permission) in [
            (
                "table-free query (SELECT 1)",
                "SELECT 1 AS ready".into(),
                "Statements: read + any Tables: read",
            ),
            (
                "query target table (SELECT)",
                format!("FROM {target} SELECT time, service, name, message, var LIMIT 5"),
                "Statements: read + Tables(target): read",
            ),
            (
                "aggregate target table",
                format!(
                    "FROM {target} GROUP BY service, name AGGREGATE count() AS events ORDER BY events DESC LIMIT 5"
                ),
                "Statements: read + Tables(target): read",
            ),
            (
                "join target table with VALUES",
                format!(
                    "FROM {target} AS e JOIN (VALUES ('checkout', 'payments') SELECT $0 AS name, $1 AS team) AS s ON e.service = s.name GROUP BY s.team, e.name AGGREGATE count() AS events LIMIT 5"
                ),
                "Statements: read + Tables(target): read",
            ),
            (
                "explain query",
                format!("EXPLAIN FROM {target} SELECT time, service LIMIT 1"),
                "Statements: read + Tables(target): read",
            ),
        ] {
            rec.run(
                Read,
                name,
                "POST /v1/statements",
                permission,
                self.backend.statement(&sql, Finish),
            )
            .await;
        }
        rec.run(
            Read,
            "statement submit and lookup",
            "POST /v1/statements → GET /v1/statements/{id}",
            "Statements: read + Tables(target): read + same owning key",
            self.backend.statement(
                &format!("FROM {target} SELECT time, service LIMIT 1"),
                StatementAction::Lookup,
            ),
        )
        .await;
        rec.run(
            Read,
            "statement with caller statement_id",
            "POST /v1/statements",
            "Unrestricted key only (restricted keys get 400)",
            self.backend
                .statement("SELECT 1 AS ready", StatementAction::CallerId(self.run_id)),
        )
        .await;
        for (name, sql, permission) in [
            (
                "SHOW DATABASES",
                "SHOW DATABASES".into(),
                "Statements: read + Tables(scopedb.system.databases): read",
            ),
            (
                "SHOW SCHEMAS",
                "SHOW SCHEMAS".into(),
                "Statements: read + Tables(scopedb.system.schemas): read",
            ),
            (
                "SHOW TABLES",
                "SHOW TABLES".into(),
                "Statements: read + Tables(scopedb.system.tables,views): read",
            ),
            (
                "SHOW VIEWS",
                "SHOW VIEWS".into(),
                "Statements: read + Tables(scopedb.system.views): read",
            ),
            (
                "SHOW JOBS",
                "SHOW JOBS".into(),
                "Statements: read + Tables(scopedb.system.jobs): read",
            ),
            (
                "SHOW CREATE TABLE target",
                format!("SHOW CREATE TABLE {target}"),
                "Statements: read + Tables(target): read",
            ),
            (
                "DESCRIBE TABLE target",
                format!("DESCRIBE TABLE {target}"),
                "Statements: read + Tables(target, scopedb.system.columns): read",
            ),
            (
                "query system.tables",
                "FROM scopedb.system.tables SELECT database_name, schema_name, table_name LIMIT 5"
                    .into(),
                "Statements: read + Tables(scopedb.system.tables): read",
            ),
        ] {
            rec.run(
                Read,
                name,
                "POST /v1/statements",
                permission,
                self.backend.statement(&sql, Finish),
            )
            .await;
        }

        rec.run(
            Read,
            "catalog root get",
            "GET /v1/catalog",
            "Catalog: read",
            self.backend.catalog_get(CatalogResource::Root),
        )
        .await;
        rec.run(
            Read,
            "catalog database get",
            "GET /v1/catalog/databases/{db}",
            "Catalog: read",
            self.backend.catalog_get(CatalogResource::Database),
        )
        .await;
        let schema = rec
            .run(
                Read,
                "catalog schema get",
                "GET /v1/catalog/databases/{db}/schemas/{schema}",
                "Catalog: read",
                self.backend.catalog_get(CatalogResource::Schema),
            )
            .await;
        let view = schema.as_ref().and_then(|snapshot| {
            snapshot.definition["views"]
                .as_array()?
                .iter()
                .find_map(|view| {
                    view["name"].as_str().filter(|name| {
                        !matches!(*name, "" | "." | "..") && !name.chars().any(char::is_control)
                    })
                })
        });
        let read_scratch_view = schema.is_some() && view.is_none() && mode == TestMode::All;
        let view = view.or_else(|| schema.is_none().then_some(self.config.probe_view.as_str()));
        if let Some(view) = view {
            rec.run(
                Read,
                "catalog view get",
                "GET /v1/catalog/.../views/{view}",
                "Catalog: read",
                self.backend.catalog_get(CatalogResource::View(view)),
            )
            .await;
        } else if mode == TestMode::Readonly {
            rec.skip(Read, "catalog view get", "no usable view in schema");
        }

        let table = CatalogResource::Table(&self.config.table);
        let snapshot = rec
            .run(
                Read,
                "catalog table get",
                "GET /v1/catalog/.../tables/{table}",
                "Catalog: read",
                self.backend.catalog_get(table),
            )
            .await;
        let (definition, if_match) = match snapshot {
            Some(snapshot) => (snapshot.definition, snapshot.etag),
            None => (
                json!({"name": self.config.table, "columns": [
                    {"name": "time", "data_type": "timestamp"},
                    {"name": "service", "data_type": "string"},
                    {"name": "name", "data_type": "string"},
                    {"name": "message", "data_type": "string"},
                    {"name": "var", "data_type": "object"},
                ]}),
                None,
            ),
        };
        rec.run(
            Read,
            "catalog table apply dry-run preview",
            "PUT /v1/catalog/.../tables/{table}?dry_run=true",
            "Catalog: write",
            self.backend.catalog_apply(
                table,
                &definition,
                CatalogOptions {
                    dry_run: true,
                    if_match,
                    ..Default::default()
                },
            ),
        )
        .await;
        rec.run(
            Read,
            "catalog target table delete dry-run preview",
            "DELETE /v1/catalog/.../tables/{table}?dry_run=true",
            "Catalog: write",
            self.backend.catalog_delete(
                table,
                CatalogOptions {
                    dry_run: true,
                    allow_destructive: true,
                    ..Default::default()
                },
            ),
        )
        .await;

        let db = encode_segment(&self.config.database);
        let schema = encode_segment(&self.config.schema);
        for (name, path) in [
            ("legacy list databases", "v1/databases".into()),
            ("legacy list schemas", format!("v1/databases/{db}/schemas")),
            (
                "legacy list tables",
                format!("v1/databases/{db}/schemas/{schema}/tables"),
            ),
        ] {
            rec.run(
                Read,
                name,
                &format!("GET /{path}"),
                "Catalog: read",
                self.backend.raw_request("GET", &path, None),
            )
            .await;
        }
        read_scratch_view
    }

    async fn run_writeonly(
        &self,
        rec: &mut ProbeRecorder<'_>,
        mode: TestMode,
        read_scratch_view: bool,
    ) {
        use ProbeScope::{ReadWrite, Writeonly as Write};
        use StatementAction::Finish;
        let target = self.identifier(&self.config.table);
        let event = |tag: &str| {
            json!({
                "time": jiff::Timestamp::now().to_string(),
                "service": "checkout",
                "name": "permission_probe",
                "message": format!("API key permission probe ({tag})"),
                "var": {"probe": true, "run_id": self.run_id, "tag": tag},
            })
        };
        rec.run(
            Write,
            "table append single row",
            "POST /v1/catalog/.../tables/{table}/ingest",
            "Tables(target): write",
            self.backend.append(&[event("append")], false),
        )
        .await;
        rec.run(
            Write,
            "table append two rows",
            "POST /v1/catalog/.../tables/{table}/ingest",
            "Tables(target): write",
            self.backend
                .append(&[event("batch-1"), event("batch-2")], true),
        )
        .await;
        let legacy = format!(
            "v1/databases/{}/schemas/{}/tables/{}/rows",
            encode_segment(&self.config.database),
            encode_segment(&self.config.schema),
            encode_segment(&self.config.table)
        );
        rec.run(
            Write,
            "legacy append rows",
            &format!("POST /{legacy}"),
            "Tables(target): write",
            self.backend.raw_request(
                "POST",
                &legacy,
                Some(("application/x-ndjson", format!("{}\n", event("legacy")))),
            ),
        )
        .await;
        let ingest_payload = json!({
            "data": {"format": "json", "rows": event("transform").to_string()},
            "statement": format!("SELECT NOW() AS time, $0['service']::string AS service, $0['name']::string AS name, $0['message']::string AS message, $0['var']::object AS var INSERT INTO {target}"),
        });
        rec.run(
            Write,
            "transform ingest",
            "POST /v1/ingest",
            "Unrestricted key only (proxy denies /v1/ingest for restricted keys)",
            self.backend.raw_request(
                "POST",
                "v1/ingest",
                Some(("application/json", ingest_payload.to_string())),
            ),
        )
        .await;

        let insert = |tag: &str| {
            let metadata = json!({"probe": true, "run_id": self.run_id, "tag": tag});
            format!(
                "SELECT NOW() AS time, 'checkout' AS service, 'permission_probe' AS name, '{tag} permission probe' AS message, PARSE_JSON('{metadata}')::object AS var INSERT INTO {target}"
            )
        };
        let statement_write = "Statements: read + Tables(target): write";
        rec.run(
            Write,
            "ScopeQL INSERT without table read",
            "POST /v1/statements",
            statement_write,
            self.backend.statement(&insert("insert"), Finish),
        )
        .await;
        rec.run(
            Write,
            "submit and cancel write statement",
            "POST /v1/statements → POST /v1/statements/{id}/cancel",
            "Statements: read+write + Tables(target): write + same owning key",
            self.backend
                .statement(&insert("cancel"), StatementAction::Cancel),
        )
        .await;

        let ddl = self.identifier(&format!("{}_ddl", self.scratch_table));
        let ddl_permission = "Unrestricted key only (restricted keys reject DDL)";
        if rec
            .run(
                Write,
                "DDL CREATE TABLE probe table",
                "POST /v1/statements",
                ddl_permission,
                self.backend
                    .statement(&format!("CREATE TABLE {ddl} (id int, note string)"), Finish),
            )
            .await
            .is_some()
        {
            rec.run(
                Write,
                "DDL DROP TABLE probe table",
                "POST /v1/statements",
                ddl_permission,
                self.backend.statement(&format!("DROP TABLE {ddl}"), Finish),
            )
            .await;
        } else {
            rec.skip(
                Write,
                "DDL DROP TABLE probe table",
                "create did not succeed",
            );
        }

        let table = CatalogResource::Table(&self.scratch_table);
        let definition = json!({"name": self.scratch_table, "columns": [{"name": "id", "data_type": "int"}, {"name": "note", "data_type": "string"}]});
        if rec
            .run(
                Write,
                "catalog create probe table",
                "PUT /v1/catalog/.../tables/{table}",
                "Catalog: write",
                self.backend
                    .catalog_apply(table, &definition, CatalogOptions::default()),
            )
            .await
            .is_none()
        {
            rec.skip(
                Write,
                "dependent catalog checks",
                "probe table create did not succeed",
            );
            if read_scratch_view {
                rec.skip(
                    ReadWrite,
                    "catalog view get",
                    "probe table create did not succeed",
                );
            }
            return;
        }
        if mode == TestMode::All {
            rec.run(
                ReadWrite,
                "catalog read-then-apply ETag roundtrip",
                "GET → PUT (dry run) → PUT /v1/catalog/.../tables/{table}",
                "Catalog: read + Catalog: write",
                async {
                    let snapshot = self.backend.catalog_get(table).await?;
                    let etag = snapshot.etag.ok_or_else(|| {
                        ProbeFailure::local("catalog read did not provide an ETag")
                    })?;
                    let preview_etag = self
                        .backend
                        .catalog_apply(
                            table,
                            &snapshot.definition,
                            CatalogOptions {
                                dry_run: true,
                                if_match: Some(etag),
                                ..Default::default()
                            },
                        )
                        .await?
                        .ok_or_else(|| {
                            ProbeFailure::local("catalog preview did not provide an ETag")
                        })?;
                    self.backend
                        .catalog_apply(
                            table,
                            &snapshot.definition,
                            CatalogOptions {
                                if_match: Some(preview_etag),
                                ..Default::default()
                            },
                        )
                        .await
                },
            )
            .await;
        }
        let view = CatalogResource::View(&self.scratch_view);
        let view_definition = json!({"name": self.scratch_view, "statement": format!("FROM {} SELECT id, note", self.identifier(&self.scratch_table))});
        let delete_options = CatalogOptions {
            allow_destructive: true,
            ..Default::default()
        };
        if rec
            .run(
                Write,
                "catalog create probe view",
                "PUT /v1/catalog/.../views/{view}",
                "Catalog: write",
                self.backend
                    .catalog_apply(view, &view_definition, CatalogOptions::default()),
            )
            .await
            .is_some()
        {
            if read_scratch_view {
                rec.run(
                    ReadWrite,
                    "catalog view get",
                    "GET /v1/catalog/.../views/{view}",
                    "Catalog: read",
                    self.backend.catalog_get(view),
                )
                .await;
            }
            rec.run(
                Write,
                "catalog delete probe view",
                "DELETE /v1/catalog/.../views/{view}",
                "Catalog: write",
                self.backend.catalog_delete(view, delete_options.clone()),
            )
            .await;
        } else {
            if read_scratch_view {
                rec.skip(
                    ReadWrite,
                    "catalog view get",
                    "probe view create did not succeed",
                );
            }
            rec.skip(
                Write,
                "catalog delete probe view",
                "probe view create did not succeed",
            );
        }
        rec.run(
            Write,
            "catalog delete probe table",
            "DELETE /v1/catalog/.../tables/{table}",
            "Catalog: write",
            self.backend.catalog_delete(table, delete_options),
        )
        .await;
    }
}

pub async fn run_permission_tests(
    config: &Config,
    mode: TestMode,
    transport: Transport,
) -> Result<TestModeReport, Box<dyn Error>> {
    for part in [
        &config.database,
        &config.schema,
        &config.table,
        &config.probe_table,
        &config.probe_view,
    ] {
        if matches!(part.as_str(), "" | "." | "..") || part.chars().any(char::is_control) {
            return Err("database, schema, table, and scratch prefixes must be non-empty identifiers without control characters".into());
        }
    }
    let backend = BackendContext::new(config, transport).map_err(|err| err.summary)?;
    let run_id = Uuid::now_v7();
    let ctx = ProbeContext {
        config,
        backend,
        run_id,
        scratch_table: format!("{}_{}", config.probe_table, run_id.simple()),
        scratch_view: format!("{}_{}", config.probe_view, run_id.simple()),
    };
    let mut rec = ProbeRecorder {
        key: &config.api_key,
        pace: config.pace,
        results: Vec::new(),
        skipped: 0,
    };
    println!(
        "Running API key permission tests: {mode} via {transport:?} (target: {})",
        ctx.identifier(&config.table)
    );
    if mode != TestMode::Readonly {
        println!(
            "This run appends sample data (var.run_id = {run_id}). Scratch objects: {}_ddl, {}, {}",
            ctx.scratch_table, ctx.scratch_table, ctx.scratch_view
        );
    }
    let read_scratch_view = mode != TestMode::Writeonly && ctx.run_readonly(&mut rec, mode).await;
    if mode != TestMode::Readonly {
        ctx.run_writeonly(&mut rec, mode, read_scratch_view).await;
    }
    if mode == TestMode::All {
        let target = ctx.identifier(&config.table);
        rec.run(ProbeScope::ReadWrite, "ScopeQL read and insert a probe row", "POST /v1/statements", "Statements: read + Tables(target): read+write",
            ctx.backend.statement(&format!("FROM {target} WHERE var['run_id']::string = '{run_id}' SELECT time, service, name, message, var LIMIT 1 INSERT INTO {target}"), StatementAction::Finish),
        ).await;
    }
    let report = TestModeReport {
        mode,
        results: rec.results,
        skipped: rec.skipped,
    };
    print_summary(&report);
    Ok(report)
}

fn print_summary(report: &TestModeReport) {
    println!();
    println!(
        "=== Permission Test Summary (mode: {}, total: {}, passed: {}, failed: {}, skipped: {}) ===",
        report.mode,
        report.results.len() + report.skipped_count(),
        report.passed_count(),
        report.failed_count(),
        report.skipped_count()
    );

    if report.failed_count() == 0 {
        if report.skipped_count() == 0 {
            println!("All API checks passed.");
        }
        return;
    }

    println!("Failed APIs:");
    for (idx, item) in report.failed().enumerate() {
        let failure = item.failure.as_ref().expect("failed item has failure");
        let status = failure
            .http_status
            .map(|s| format!("HTTP {s}"))
            .unwrap_or_else(|| "client/network error".to_string());
        let code = failure
            .error_code
            .as_deref()
            .map(|c| format!(" code={c}"))
            .unwrap_or_default();
        println!(
            "  {}. [{}] {} | api: {} | {}{} | needs: {}",
            idx + 1,
            item.scope,
            item.name,
            item.api,
            status,
            code,
            item.required_permission,
        );
        println!("     error: {}", failure.summary);
        if !failure.detail.is_empty() && failure.detail != failure.summary {
            println!("     detail: {}", failure.detail);
        }
    }
}

fn extract_error_fields(body: &str) -> (Option<String>, Option<String>) {
    let Ok(val) = serde_json::from_str::<JsonValue>(body) else {
        return (None, None);
    };
    if let Some(err_obj) = val.get("error").and_then(JsonValue::as_object) {
        let code = err_obj
            .get("code")
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        let msg = err_obj
            .get("message")
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        return (code, msg);
    }
    let code = val
        .get("code")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let msg = val
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    (code, msg)
}

fn join_endpoint_url(endpoint: &str, relative_path: &str) -> Result<Url, ProbeFailure> {
    let mut base = Url::parse(endpoint).map_err(|err| ProbeFailure {
        summary: format!("invalid endpoint URL: {err}"),
        http_status: None,
        error_code: None,
        detail: String::new(),
    })?;
    if !base.path().ends_with('/') {
        base.path_segments_mut()
            .map_err(|_| ProbeFailure::local("endpoint URL must have a host"))?
            .push("");
    }
    base.join(relative_path).map_err(|err| ProbeFailure {
        summary: format!("failed to join path '{relative_path}': {err}"),
        http_status: None,
        error_code: None,
        detail: String::new(),
    })
}

fn bearer_header(api_key: &str) -> Result<HeaderValue, ProbeFailure> {
    let mut header =
        HeaderValue::from_str(&format!("Bearer {api_key}")).map_err(|err| ProbeFailure {
            summary: format!("invalid API key header: {err}"),
            http_status: None,
            error_code: None,
            detail: String::new(),
        })?;
    header.set_sensitive(true);
    Ok(header)
}

fn encode_segment(raw: &str) -> String {
    let mut url = Url::parse("https://example.invalid").expect("static URL parses");
    url.path_segments_mut()
        .expect("static URL is a base")
        .push(raw);
    url.path().trim_start_matches('/').to_string()
}
