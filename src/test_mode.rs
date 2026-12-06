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

use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use clap::ValueEnum;
use scopedb_client::CatalogColumn;
use scopedb_client::CatalogDistinct;
use scopedb_client::CatalogOptions;
use scopedb_client::CatalogTable;
use scopedb_client::CatalogView;
use scopedb_client::Client;
use scopedb_client::DataType;
use scopedb_client::Error as SdkError;
use scopedb_client::Table;
use scopedb_client::reqwest;
use scopedb_client::reqwest::Url;
use scopedb_client::reqwest::header::AUTHORIZATION;
use scopedb_client::reqwest::header::CONTENT_TYPE;
use scopedb_client::reqwest::header::HeaderValue;
use serde::Serialize;
use serde_json::Value as JsonValue;
use serde_json::json;
use uuid::Uuid;

use crate::Config;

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
}

impl TestModeReport {
    pub fn passed_count(&self) -> usize {
        self.results.iter().filter(|r| r.passed()).count()
    }

    pub fn failed_count(&self) -> usize {
        self.results.len() - self.passed_count()
    }

    pub fn failed(&self) -> impl Iterator<Item = &ProbeResult> {
        self.results.iter().filter(|r| !r.passed())
    }
}

#[derive(Debug, Serialize)]
struct IngestRequest {
    data: IngestData,
    statement: String,
}

#[derive(Debug, Serialize)]
struct IngestData {
    format: &'static str,
    rows: String,
}

struct ProbeRecorder {
    pace: Duration,
    results: Vec<ProbeResult>,
}

impl ProbeRecorder {
    fn new(pace: Duration) -> Self {
        Self {
            pace,
            results: Vec::new(),
        }
    }

    async fn pace_before_probe(&self) {
        if !self.pace.is_zero() && !self.results.is_empty() {
            tokio::time::sleep(self.pace).await;
        }
    }

    fn record(
        &mut self,
        scope: ProbeScope,
        name: &str,
        api: &str,
        required_permission: &str,
        outcome: Result<(), ProbeFailure>,
    ) {
        let result = match outcome {
            Ok(()) => {
                println!("[PASS] [{scope}] {name} ({api})");
                ProbeResult {
                    scope,
                    name: name.to_string(),
                    api: api.to_string(),
                    required_permission: required_permission.to_string(),
                    failure: None,
                }
            }
            Err(failure) => {
                println!(
                    "[FAIL] [{scope}] {name} ({api}) | needs: {required_permission} | {}",
                    failure.summary
                );
                if !failure.detail.is_empty() && failure.detail != failure.summary {
                    println!("       detail: {}", failure.detail);
                }
                ProbeResult {
                    scope,
                    name: name.to_string(),
                    api: api.to_string(),
                    required_permission: required_permission.to_string(),
                    failure: Some(failure),
                }
            }
        };
        self.results.push(result);
    }

    async fn run_http<Fut>(
        &mut self,
        scope: ProbeScope,
        name: &str,
        api: &str,
        required_permission: &str,
        fut: Fut,
    ) where
        Fut: Future<Output = Result<(), ProbeFailure>>,
    {
        self.pace_before_probe().await;
        let outcome = fut.await;
        self.record(scope, name, api, required_permission, outcome);
    }

    async fn run_sdk<Fut, T>(
        &mut self,
        scope: ProbeScope,
        name: &str,
        api: &str,
        required_permission: &str,
        fut: Fut,
    ) -> Option<T>
    where
        Fut: Future<Output = Result<T, SdkError>>,
    {
        self.pace_before_probe().await;
        match fut.await {
            Ok(value) => {
                self.record(scope, name, api, required_permission, Ok(()));
                Some(value)
            }
            Err(err) => {
                self.record(
                    scope,
                    name,
                    api,
                    required_permission,
                    Err(failure_from_sdk_error(&err)),
                );
                None
            }
        }
    }
}

struct ProbeContext {
    config: Config,
    client: Client,
    http_client: reqwest::Client,
    table: Table,
    probe_table: Table,
}

impl ProbeContext {
    fn new(config: Config, client: Client, http_client: reqwest::Client) -> Self {
        let table = client
            .table(&config.table)
            .with_database(&config.database)
            .with_schema(&config.schema);
        let probe_table = client
            .table(&config.probe_table)
            .with_database(&config.database)
            .with_schema(&config.schema);
        Self {
            config,
            client,
            http_client,
            table,
            probe_table,
        }
    }

    async fn run_readonly(&self, rec: &mut ProbeRecorder) {
        let target_ident = self.table.identifier();
        let db = &self.config.database;
        let schema = &self.config.schema;
        let table_name = &self.config.table;

        rec.run_sdk(
            ProbeScope::Readonly,
            "table-free query (SELECT 1)",
            "Client::query (POST /v1/statements)",
            "Statements: read + any Tables: read",
            self.client.query("SELECT 1 AS ready"),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "query target table (SELECT)",
            "Client::query (POST /v1/statements)",
            "Statements: read + Tables(target): read",
            self.client.query(format!(
                "FROM {target_ident} SELECT time, service, name, message, var LIMIT 5"
            )),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "aggregate target table",
            "Client::query (POST /v1/statements)",
            "Statements: read + Tables(target): read",
            self.client.query(format!(
                "FROM {target_ident} GROUP BY service, name AGGREGATE count() AS events ORDER BY events DESC LIMIT 5"
            )),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "join target table with VALUES",
            "Client::query (POST /v1/statements)",
            "Statements: read + Tables(target): read",
            self.client.query(format!(
                "FROM {target_ident} AS e \
                 JOIN (VALUES ('checkout', 'payments') SELECT $0 AS name, $1 AS team) AS s \
                 ON e.service = s.name \
                 GROUP BY s.team, e.name \
                 AGGREGATE count() AS events LIMIT 5"
            )),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "explain query",
            "Client::query (EXPLAIN)",
            "Statements: read + Tables(target): read",
            self.client.query(format!(
                "EXPLAIN FROM {target_ident} SELECT time, service LIMIT 1"
            )),
        )
        .await;

        let submitted_id = rec
            .run_sdk(
                ProbeScope::Readonly,
                "statement submit + handle refresh/wait",
                "Statement::with_max_elapsed/with_max_estimated/submit + StatementHandle::refresh/wait",
                "Statements: read + Tables(target): read",
                async {
                    let mut handle = self
                        .client
                        .statement(format!("FROM {target_ident} SELECT time, service LIMIT 1"))
                        .with_max_elapsed(Duration::from_secs(30))
                        .with_max_estimated(Duration::from_secs(30))
                        .submit()
                        .await?;
                    let id = handle.statement_id();
                    handle.refresh().await?;
                    handle.wait().await?;
                    Ok(id)
                },
            )
            .await;

        let handle_id = submitted_id.unwrap_or_else(Uuid::nil);
        rec.run_sdk(
            ProbeScope::Readonly,
            "statement handle lookup by uuid",
            "Client::statement_handle(uuid).refresh() (GET /v1/statements/{id})",
            "Statements: read + same owning key",
            async {
                let mut handle = self.client.statement_handle(handle_id);
                handle.refresh().await?;
                Ok(())
            },
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "statement with caller statement_id",
            "Statement::with_statement_id().execute()",
            "Unrestricted key only (restricted keys get 400)",
            self.client
                .statement("SELECT 1 AS ready")
                .with_statement_id(Uuid::now_v7())
                .execute(),
        )
        .await;

        for (name, stmt, perm) in [
            (
                "SHOW DATABASES",
                "SHOW DATABASES".to_string(),
                "Statements: read + Tables(scopedb.system.databases): read",
            ),
            (
                "SHOW SCHEMAS",
                "SHOW SCHEMAS".to_string(),
                "Statements: read + Tables(scopedb.system.schemas): read",
            ),
            (
                "SHOW TABLES",
                "SHOW TABLES".to_string(),
                "Statements: read + Tables(scopedb.system.tables,views): read",
            ),
            (
                "SHOW VIEWS",
                "SHOW VIEWS".to_string(),
                "Statements: read + Tables(scopedb.system.views): read",
            ),
            (
                "SHOW JOBS",
                "SHOW JOBS".to_string(),
                "Statements: read + Tables(scopedb.system.jobs): read",
            ),
            (
                "SHOW CREATE TABLE target",
                format!("SHOW CREATE TABLE {target_ident}"),
                "Statements: read + Tables(target): read",
            ),
            (
                "DESCRIBE TABLE target",
                format!("DESCRIBE TABLE {target_ident}"),
                "Statements: read + Tables(target, scopedb.system.columns): read",
            ),
            (
                "query system.tables",
                "FROM scopedb.system.tables SELECT database_name, schema_name, table_name LIMIT 5"
                    .to_string(),
                "Statements: read + Tables(scopedb.system.tables): read",
            ),
        ] {
            rec.run_sdk(
                ProbeScope::Readonly,
                name,
                "Client::query (POST /v1/statements)",
                perm,
                self.client.query(stmt),
            )
            .await;
        }

        let catalog_root = self.client.catalog();
        rec.run_sdk(
            ProbeScope::Readonly,
            "catalog root get",
            "Client::catalog().get() (GET /v1/catalog)",
            "Catalog: read",
            catalog_root.get(),
        )
        .await;

        let catalog_raw = self.client.catalog().raw();
        rec.run_sdk(
            ProbeScope::Readonly,
            "catalog root raw get",
            "Client::catalog().raw().get() (GET /v1/catalog)",
            "Catalog: read",
            catalog_raw.get(),
        )
        .await;

        let catalog_db = self.client.catalog().database(db);
        rec.run_sdk(
            ProbeScope::Readonly,
            "catalog database get",
            "Client::catalog().database(db).get()",
            "Catalog: read",
            catalog_db.get(),
        )
        .await;

        let catalog_schema = self.client.catalog().schema(db, schema);
        let schema_snapshot = rec
            .run_sdk(
                ProbeScope::Readonly,
                "catalog schema get",
                "Client::catalog().schema(db, schema).get()",
                "Catalog: read",
                catalog_schema.get(),
            )
            .await;

        let catalog_table = self.table.catalog();
        let table_snapshot = rec
            .run_sdk(
                ProbeScope::Readonly,
                "catalog table get",
                "Table::catalog().get() (GET /v1/catalog/.../tables/{table})",
                "Catalog: read",
                catalog_table.get(),
            )
            .await;

        if let Some(snap) = &schema_snapshot {
            if let Some(view) = snap.definition.views.first() {
                let catalog_view = self.client.catalog().view(db, schema, &view.name);
                rec.run_sdk(
                    ProbeScope::Readonly,
                    "catalog view get",
                    "Client::catalog().view(db, schema, view).get()",
                    "Catalog: read",
                    catalog_view.get(),
                )
                .await;
            } else {
                println!(
                    "[SKIP] [readonly] catalog view get (Client::catalog().view(db, schema, view).get()) | no views in {db}.{schema}"
                );
            }
        } else {
            let catalog_view = self
                .client
                .catalog()
                .view(db, schema, &self.config.probe_view);
            rec.run_sdk(
                ProbeScope::Readonly,
                "catalog view get",
                "Client::catalog().view(db, schema, view).get()",
                "Catalog: read",
                catalog_view.get(),
            )
            .await;
        }

        let dry_run_table = table_snapshot
            .as_ref()
            .map(|snap| snap.definition.clone())
            .unwrap_or_else(|| sample_catalog_table(table_name));
        rec.run_sdk(
            ProbeScope::Readonly,
            "catalog table apply dry-run preview",
            "Table::catalog().apply(..., dry_run=true) (PUT /v1/catalog/...?dry_run=true)",
            "Catalog: write (proxy gates all PUT/DELETE regardless of dry_run)",
            catalog_table.apply(
                &dry_run_table,
                CatalogOptions {
                    dry_run: true,
                    if_match: table_snapshot.as_ref().map(|s| s.etag.clone()),
                    ..Default::default()
                },
            ),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Readonly,
            "catalog target table delete dry-run preview",
            "Table::catalog().delete(dry_run=true) (DELETE /v1/catalog/...?dry_run=true)",
            "Catalog: write (proxy gates all PUT/DELETE regardless of dry_run)",
            catalog_table.delete(CatalogOptions {
                dry_run: true,
                allow_destructive: true,
                ..Default::default()
            }),
        )
        .await;

        let db_path = encode_segment(db);
        let schema_path = encode_segment(schema);
        for (name, path) in [
            ("legacy list databases", "v1/databases".to_string()),
            (
                "legacy list schemas",
                format!("v1/databases/{db_path}/schemas"),
            ),
            (
                "legacy list tables",
                format!("v1/databases/{db_path}/schemas/{schema_path}/tables"),
            ),
        ] {
            rec.run_http(
                ProbeScope::Readonly,
                name,
                &format!("GET /{path}"),
                "Catalog: read",
                self.http_get(&path),
            )
            .await;
        }
    }

    async fn run_writeonly(&self, rec: &mut ProbeRecorder) {
        let target_ident = self.table.identifier();
        let probe_ident = self.probe_table.identifier();
        let db = &self.config.database;
        let schema = &self.config.schema;
        let table_name = &self.config.table;
        let probe_table_name = &self.config.probe_table;
        let probe_view_name = &self.config.probe_view;

        let single_row = serde_json::to_string(&sample_event("writeonly-append"))
            .expect("event serialization succeeds");
        rec.run_sdk(
            ProbeScope::Writeonly,
            "table append single row",
            "Table::append (POST /v1/catalog/.../tables/{table}/ingest)",
            "Tables(target): write",
            self.table.append(single_row),
        )
        .await;

        let stream_rows = vec![
            sample_event("writeonly-stream-1"),
            sample_event("writeonly-stream-2"),
        ];
        rec.run_sdk(
            ProbeScope::Writeonly,
            "table append_stream batch",
            "Table::append_stream().send_all/shutdown (POST /v1/catalog/.../ingest)",
            "Tables(target): write",
            async {
                let stream = self.table.append_stream().build()?;
                if let Err(err) = stream.send_all(&stream_rows).await {
                    let _ = stream.shutdown().await;
                    return Err(err);
                }
                stream.shutdown().await?;
                Ok(())
            },
        )
        .await;

        let legacy_rows_path = format!(
            "v1/databases/{}/schemas/{}/tables/{}/rows",
            encode_segment(db),
            encode_segment(schema),
            encode_segment(table_name),
        );
        let legacy_ndjson = format!(
            "{}\n",
            serde_json::to_string(&sample_event("writeonly-legacy-rows"))
                .expect("event serialization succeeds")
        );
        rec.run_http(
            ProbeScope::Writeonly,
            "legacy append rows",
            &format!("POST /{legacy_rows_path}"),
            "Tables(target): write",
            self.http_post_ndjson(&legacy_rows_path, legacy_ndjson),
        )
        .await;

        let ingest_payload = IngestRequest {
            data: IngestData {
                format: "json",
                rows: serde_json::to_string(&json!({
                    "service": "checkout",
                    "name": "permission_probe",
                    "message": "POST /v1/ingest permission probe",
                    "probe": true
                }))
                .expect("ingest row serialization succeeds"),
            },
            statement: format!(
                "SELECT NOW() AS time, $0['service']::string AS service, \
                 $0['name']::string AS name, $0['message']::string AS message, \
                 $0::object AS var INSERT INTO {target_ident}"
            ),
        };
        rec.run_http(
            ProbeScope::Writeonly,
            "transform ingest (basic_ingest path)",
            "POST /v1/ingest",
            "Unrestricted key only (proxy denies /v1/ingest for all restricted keys)",
            self.http_post_json("v1/ingest", &ingest_payload),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "ScopeQL INSERT without table read",
            "Client::query (SELECT ... INSERT INTO target)",
            "Statements: read + Tables(target): write",
            self.client.query(format!(
                "SELECT NOW() AS time, 'checkout' AS service, 'permission_probe' AS name, \
                 'ScopeQL INSERT probe' AS message, PARSE_JSON('{{\"probe\":true}}')::object AS var \
                 INSERT INTO {target_ident}"
            )),
        )
        .await;

        let submitted = rec
            .run_sdk(
                ProbeScope::Writeonly,
                "submit write statement for cancel probe",
                "Statement::submit() (POST /v1/statements)",
                "Statements: read + Tables(target): write",
                self.client
                    .statement(format!(
                        "SELECT NOW() AS time, 'checkout' AS service, 'permission_probe_cancel' AS name, \
                         'cancel probe' AS message, PARSE_JSON('{{\"probe\":true}}')::object AS var \
                         INSERT INTO {target_ident}"
                    ))
                    .submit(),
            )
            .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "statement cancel",
            "StatementHandle::cancel() (POST /v1/statements/{id}/cancel)",
            "Statements: write + same owning key",
            async {
                let mut handle = match submitted {
                    Some(handle) => handle,
                    None => self.client.statement_handle(Uuid::nil()),
                };
                handle.cancel().await?;
                Ok(())
            },
        )
        .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "DDL CREATE TABLE probe table",
            "Client::query (CREATE TABLE IF NOT EXISTS)",
            "Unrestricted key only (restricted keys reject DDL)",
            self.client.query(format!(
                "CREATE TABLE IF NOT EXISTS {probe_ident} (id int, note string)"
            )),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "SDK Table::drop probe table",
            "Table::drop() (DROP TABLE via POST /v1/statements)",
            "Unrestricted key only (restricted keys reject DDL)",
            self.probe_table.drop(),
        )
        .await;

        let probe_table_def = sample_catalog_table(probe_table_name);
        let probe_table_res = self.client.catalog().table(db, schema, probe_table_name);
        rec.run_sdk(
            ProbeScope::Writeonly,
            "catalog create probe table",
            "Catalog::table(probe).apply(dry_run=false) (PUT /v1/catalog/...)",
            "Catalog: write",
            probe_table_res.apply(&probe_table_def, CatalogOptions::default()),
        )
        .await;

        let probe_view_def = CatalogView {
            name: probe_view_name.clone(),
            statement: format!("FROM {probe_ident} SELECT id, note"),
            comment: Some("scopedb-practice permission probe view".to_string()),
        };
        let probe_view_res = self.client.catalog().view(db, schema, probe_view_name);
        rec.run_sdk(
            ProbeScope::Writeonly,
            "catalog create probe view",
            "Catalog::view(probe).apply(dry_run=false) (PUT /v1/catalog/.../views/...)",
            "Catalog: write",
            probe_view_res.apply(&probe_view_def, CatalogOptions::default()),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "catalog delete probe view",
            "Catalog::view(probe).delete(allow_destructive=true) (DELETE /v1/catalog/...)",
            "Catalog: write",
            probe_view_res.delete(CatalogOptions {
                allow_destructive: true,
                ..Default::default()
            }),
        )
        .await;

        rec.run_sdk(
            ProbeScope::Writeonly,
            "catalog delete probe table",
            "Catalog::table(probe).delete(allow_destructive=true) (DELETE /v1/catalog/...)",
            "Catalog: write",
            probe_table_res.delete(CatalogOptions {
                allow_destructive: true,
                ..Default::default()
            }),
        )
        .await;
    }

    async fn run_combined_read_write(&self, rec: &mut ProbeRecorder) {
        let target_ident = self.table.identifier();

        rec.run_sdk(
            ProbeScope::ReadWrite,
            "ScopeQL read+write query (FROM ... INSERT INTO ...)",
            "Client::query (FROM target ... INSERT INTO target)",
            "Statements: read + Tables(target): read+write",
            self.client.query(format!(
                "FROM {target_ident} SELECT time, service, name, message, var LIMIT 1 INSERT INTO {target_ident}"
            )),
        )
        .await;

        rec.run_sdk(
            ProbeScope::ReadWrite,
            "catalog read-then-apply ETag roundtrip",
            "Table::catalog().get() -> apply(if_match=etag)",
            "Catalog: read + Catalog: write",
            async {
                let resource = self.table.catalog();
                let snapshot = resource.get().await?;
                let preview = resource
                    .apply(
                        &snapshot.definition,
                        CatalogOptions {
                            dry_run: true,
                            if_match: Some(snapshot.etag),
                            ..Default::default()
                        },
                    )
                    .await?;
                resource
                    .apply(
                        &snapshot.definition,
                        CatalogOptions {
                            if_match: Some(preview.etag),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(())
            },
        )
        .await;
    }

    async fn http_get(&self, relative_path: &str) -> Result<(), ProbeFailure> {
        let url = join_endpoint_url(&self.config.endpoint, relative_path)?;
        let auth = bearer_header(&self.config.api_key)?;
        let response = self
            .http_client
            .get(url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|err| failure_from_reqwest(relative_path, err))?;
        decode_http_response(response).await
    }

    async fn http_post_json<T: Serialize>(
        &self,
        relative_path: &str,
        payload: &T,
    ) -> Result<(), ProbeFailure> {
        let url = join_endpoint_url(&self.config.endpoint, relative_path)?;
        let auth = bearer_header(&self.config.api_key)?;
        let response = self
            .http_client
            .post(url)
            .header(AUTHORIZATION, auth)
            .header(CONTENT_TYPE, "application/json")
            .json(payload)
            .send()
            .await
            .map_err(|err| failure_from_reqwest(relative_path, err))?;
        decode_http_response(response).await
    }

    async fn http_post_ndjson(
        &self,
        relative_path: &str,
        ndjson: String,
    ) -> Result<(), ProbeFailure> {
        let url = join_endpoint_url(&self.config.endpoint, relative_path)?;
        let auth = bearer_header(&self.config.api_key)?;
        let response = self
            .http_client
            .post(url)
            .header(AUTHORIZATION, auth)
            .header(CONTENT_TYPE, "application/x-ndjson")
            .body(ndjson)
            .send()
            .await
            .map_err(|err| failure_from_reqwest(relative_path, err))?;
        decode_http_response(response).await
    }
}

pub async fn run_permission_tests(
    config: &Config,
    mode: TestMode,
) -> Result<TestModeReport, Box<dyn StdError>> {
    let http_client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()?;

    let client = Client::builder(&config.endpoint)
        .api_key(&config.api_key)
        .http_client(http_client.clone())
        .build()?;

    let ctx = ProbeContext::new(config.clone(), client, http_client);
    let mut rec = ProbeRecorder::new(config.pace);

    println!(
        "Running scopedb-practice API permission test mode: {mode} (target: {}, probe table: {})",
        ctx.table.identifier(),
        ctx.probe_table.identifier(),
    );

    match mode {
        TestMode::Readonly => {
            ctx.run_readonly(&mut rec).await;
        }
        TestMode::Writeonly => {
            ctx.run_writeonly(&mut rec).await;
        }
        TestMode::All => {
            ctx.run_readonly(&mut rec).await;
            ctx.run_writeonly(&mut rec).await;
            ctx.run_combined_read_write(&mut rec).await;
        }
    }

    let report = TestModeReport {
        mode,
        results: rec.results,
    };
    print_summary(&report);
    Ok(report)
}

fn print_summary(report: &TestModeReport) {
    println!();
    println!(
        "=== Permission Test Summary (mode: {}, total: {}, passed: {}, failed: {}) ===",
        report.mode,
        report.results.len(),
        report.passed_count(),
        report.failed_count()
    );

    if report.failed_count() == 0 {
        println!("All API checks passed.");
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

fn sample_event(tag: &str) -> JsonValue {
    json!({
        "time": jiff::Timestamp::now().to_string(),
        "service": "checkout",
        "name": "permission_probe",
        "message": format!("API key permission probe ({tag})"),
        "var": {
            "probe": true,
            "tag": tag
        }
    })
}

fn sample_catalog_table(name: &str) -> CatalogTable {
    CatalogTable {
        name: name.to_string(),
        comment: Some("scopedb-practice permission probe table".to_string()),
        columns: vec![
            CatalogColumn {
                name: "id".to_string(),
                data_type: DataType::Int,
                expression: None,
                comment: None,
                indexes: Vec::new(),
            },
            CatalogColumn {
                name: "note".to_string(),
                data_type: DataType::String,
                expression: None,
                comment: None,
                indexes: Vec::new(),
            },
        ],
        partition_by: Vec::new(),
        cluster_by: Vec::new(),
        distinct: CatalogDistinct::default(),
        retention_days: None,
        storage: None,
    }
}

fn failure_from_sdk_error(err: &SdkError) -> ProbeFailure {
    let http_status = err.http_status().map(|s| s.as_u16());
    let error_code = err.code().map(str::to_string);
    let mut detail_parts = vec![format!("kind={}", err.kind())];
    if let Some(req_id) = err.request_id() {
        detail_parts.push(format!("request_id={req_id}"));
    }
    if let Some(source) = err.source() {
        detail_parts.push(format!("source={source:#}"));
    }
    ProbeFailure {
        summary: err.to_string(),
        http_status,
        error_code,
        detail: detail_parts.join(", "),
    }
}

fn failure_from_reqwest(path: &str, err: reqwest::Error) -> ProbeFailure {
    ProbeFailure {
        summary: format!("request to /{path} failed: {err}"),
        http_status: err.status().map(|s| s.as_u16()),
        error_code: None,
        detail: String::new(),
    }
}

async fn decode_http_response(response: reqwest::Response) -> Result<(), ProbeFailure> {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    let (error_code, message) = extract_error_fields(&body);
    let summary = match message {
        Some(msg) => format!("HTTP {}: {msg}", status.as_u16()),
        None if !body.trim().is_empty() => format!("HTTP {}: {}", status.as_u16(), body.trim()),
        None => format!("HTTP {}", status.as_u16()),
    };
    Err(ProbeFailure {
        summary,
        http_status: Some(status.as_u16()),
        error_code,
        detail: body.trim().to_string(),
    })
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
        summary: format!("invalid endpoint URL '{endpoint}': {err}"),
        http_status: None,
        error_code: None,
        detail: String::new(),
    })?;
    if !base.path().ends_with('/') {
        let path = format!("{}/", base.path());
        base.set_path(&path);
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
