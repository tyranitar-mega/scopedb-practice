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
use std::future::{Future, poll_fn};
use std::io::{self, BufWriter, Write};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use clap::ValueEnum;
use scopedb_client::CatalogOptions;
use scopedb_client::reqwest::Url;
use scopedb_client::reqwest::header::HeaderValue;
use serde_json::{Value as JsonValue, json};
use tokio::sync::Semaphore;
use uuid::Uuid;

use self::backend::{BackendContext, CatalogResource, CatalogSnapshot, StatementAction};
use crate::Config;
use crate::access_policy::{AccessPolicy, Action, Expectation, Requirement, Resource};

const STATEMENT_CONCURRENCY: usize = 12;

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
    pub statement: Option<String>,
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

enum ProbeEntry {
    Result {
        result: ProbeResult,
        note: Option<&'static str>,
    },
    Skipped {
        scope: ProbeScope,
        name: &'static str,
        statement: Option<String>,
        reason: &'static str,
    },
}

struct StatementSpec {
    name: &'static str,
    api: &'static str,
    requirement: Requirement,
    sql: String,
    action: StatementAction,
}

struct PacedRecorder<'a> {
    pace: Duration,
    results: Vec<ProbeResult>,
    skipped: usize,
    key: &'a str,
    policy: Option<&'a AccessPolicy>,
}

impl PacedRecorder<'_> {
    async fn pace_before_next(&self) {
        if !self.pace.is_zero() && !self.results.is_empty() {
            tokio::time::sleep(self.pace).await;
        }
    }

    async fn run<T>(
        &mut self,
        scope: ProbeScope,
        name: &'static str,
        api: &str,
        requirement: Requirement,
        future: impl Future<Output = Result<T, ProbeFailure>>,
    ) -> Option<T> {
        self.run_with_statement(scope, name, api, requirement, None, future)
            .await
    }

    async fn run_with_statement<T>(
        &mut self,
        scope: ProbeScope,
        name: &'static str,
        api: &str,
        requirement: Requirement,
        statement: Option<&str>,
        future: impl Future<Output = Result<T, ProbeFailure>>,
    ) -> Option<T> {
        self.pace_before_next().await;
        let expectation = requirement.expectation(self.policy);
        let (entry, value) = run_probe(
            self.key,
            Probe {
                scope,
                name,
                api,
                requirement: &requirement,
                statement,
            },
            expectation,
            future,
        )
        .await;
        self.record(entry);
        value
    }

    async fn run_statement(
        &mut self,
        scope: ProbeScope,
        name: &'static str,
        api: &str,
        requirement: Requirement,
        statement: &str,
        future: impl Future<Output = Result<Option<&'static str>, ProbeFailure>>,
    ) -> bool {
        self.pace_before_next().await;
        let expectation = requirement.expectation(self.policy);
        let (entry, ok) = run_statement_probe(
            self.key,
            Probe {
                scope,
                name,
                api,
                requirement: &requirement,
                statement: Some(statement),
            },
            expectation,
            future,
        )
        .await;
        self.record(entry);
        ok
    }

    fn record(&mut self, entry: ProbeEntry) {
        let mut out = io::stdout().lock();
        let _ = write_entry(&mut out, &entry);
        let _ = out.flush();
        match entry {
            ProbeEntry::Result { result, .. } => self.results.push(result),
            ProbeEntry::Skipped { .. } => self.skipped += 1,
        }
    }

    fn skip(
        &mut self,
        scope: ProbeScope,
        name: &'static str,
        statement: Option<&str>,
        reason: &'static str,
    ) {
        self.record(ProbeEntry::Skipped {
            scope,
            name,
            statement: statement.map(str::to_owned),
            reason,
        });
    }
}

async fn join_vec<T>(mut futs: Vec<Pin<Box<dyn Future<Output = T> + '_>>>) -> Vec<T> {
    let mut results: Vec<Option<T>> = (0..futs.len()).map(|_| None).collect();
    let mut remaining = futs.len();
    poll_fn(|cx| {
        for (fut, slot) in futs.iter_mut().zip(results.iter_mut()) {
            if slot.is_none()
                && let Poll::Ready(val) = fut.as_mut().poll(cx)
            {
                *slot = Some(val);
                remaining -= 1;
            }
        }
        if remaining == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    results
        .into_iter()
        .map(|slot| slot.expect("all futures completed"))
        .collect()
}

fn redact_failure(key: &str, failure: &mut ProbeFailure) {
    if !key.is_empty() {
        failure.summary = failure.summary.replace(key, "[redacted]");
        failure.detail = failure.detail.replace(key, "[redacted]");
        failure.error_code = failure
            .error_code
            .take()
            .map(|s| s.replace(key, "[redacted]"));
    }
}

struct Probe<'a> {
    scope: ProbeScope,
    name: &'static str,
    api: &'a str,
    requirement: &'a Requirement,
    statement: Option<&'a str>,
}

impl Probe<'_> {
    fn passed(&self, note: Option<&'static str>) -> ProbeEntry {
        ProbeEntry::Result {
            result: ProbeResult {
                scope: self.scope,
                name: self.name.to_owned(),
                api: self.api.to_owned(),
                required_permission: self.requirement.description(),
                statement: self.statement.map(str::to_owned),
                failure: None,
            },
            note,
        }
    }

    fn failed(&self, failure: ProbeFailure, note: Option<&'static str>) -> ProbeEntry {
        ProbeEntry::Result {
            result: ProbeResult {
                scope: self.scope,
                name: self.name.to_owned(),
                api: self.api.to_owned(),
                required_permission: self.requirement.description(),
                statement: self.statement.map(str::to_owned),
                failure: Some(failure),
            },
            note,
        }
    }

    fn skipped(&self, reason: &'static str) -> ProbeEntry {
        ProbeEntry::Skipped {
            scope: self.scope,
            name: self.name,
            statement: self.statement.map(str::to_owned),
            reason,
        }
    }
}

fn is_forbidden(failure: &ProbeFailure) -> bool {
    failure.error_code.as_deref() == Some("forbidden") || failure.http_status == Some(403)
}

fn is_feature_disabled(failure: &ProbeFailure) -> bool {
    let disabled = |text: &str| {
        text.contains("legacy statements are disabled")
            || text.contains("system views are disabled")
    };
    disabled(&failure.summary) || disabled(&failure.detail)
}

async fn run_probe<T>(
    key: &str,
    probe: Probe<'_>,
    expectation: Expectation,
    future: impl Future<Output = Result<T, ProbeFailure>>,
) -> (ProbeEntry, Option<T>) {
    match future.await {
        Ok(value) => match expectation {
            Expectation::Deny => {
                let denied = probe
                    .requirement
                    .checks()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                (
                    probe.failed(
                        ProbeFailure::local(format!(
                            "operation succeeded but the provided policy denies {denied}"
                        )),
                        None,
                    ),
                    Some(value),
                )
            }
            _ => (probe.passed(None), Some(value)),
        },
        Err(mut failure) => {
            redact_failure(key, &mut failure);
            if is_feature_disabled(&failure) {
                return (
                    probe.skipped("server has legacy statements or system views disabled"),
                    None,
                );
            }
            if expectation == Expectation::Deny && is_forbidden(&failure) {
                return (
                    probe.passed(Some("denied by the provided policy as expected")),
                    None,
                );
            }
            (probe.failed(failure, None), None)
        }
    }
}

async fn run_statement_probe(
    key: &str,
    probe: Probe<'_>,
    expectation: Expectation,
    future: impl Future<Output = Result<Option<&'static str>, ProbeFailure>>,
) -> (ProbeEntry, bool) {
    match future.await {
        Ok(note) => match expectation {
            Expectation::Deny => {
                let denied = probe
                    .requirement
                    .checks()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                (
                    probe.failed(
                        ProbeFailure::local(format!(
                            "operation succeeded but the provided policy denies {denied}"
                        )),
                        note,
                    ),
                    true,
                )
            }
            _ => (probe.passed(note), true),
        },
        Err(mut failure) => {
            redact_failure(key, &mut failure);
            if is_feature_disabled(&failure) {
                return (
                    probe.skipped("server has legacy statements or system views disabled"),
                    false,
                );
            }
            if expectation == Expectation::Deny && is_forbidden(&failure) {
                return (
                    probe.passed(Some("denied by the provided policy as expected")),
                    false,
                );
            }
            (probe.failed(failure, None), false)
        }
    }
}

fn system_table(name: &str) -> Resource {
    Resource::table("scopedb", "system", name)
}

fn expect_not_found(result: Result<(), ProbeFailure>) -> Result<(), ProbeFailure> {
    match result {
        Err(failure) if failure.http_status == Some(404) => Ok(()),
        Err(failure) => Err(ProbeFailure {
            summary: format!("expected HTTP 404, got {}", failure.summary),
            ..failure
        }),
        Ok(()) => Err(ProbeFailure::local(
            "expected HTTP 404, got a successful response",
        )),
    }
}

struct ProbeContext<'a> {
    config: &'a Config,
    backend: BackendContext<'a>,
    other_backend: Option<BackendContext<'a>>,
    run_id_str: String,
    timestamp: String,
    target: String,
    encoded_db: String,
    encoded_schema: String,
    encoded_table: String,
    scratch_table: String,
    scratch_view: String,
}

impl ProbeContext<'_> {
    fn identifier(&self, name: &str) -> String {
        quote_identifier(&self.config.database, &self.config.schema, name)
    }

    fn target_resource(&self) -> Resource {
        self.table_resource(&self.config.table)
    }

    fn table_resource(&self, name: &str) -> Resource {
        Resource::table(&self.config.database, &self.config.schema, name)
    }

    fn database_resource(&self) -> Resource {
        Resource::database(&self.config.database)
    }

    fn schema_resource(&self) -> Resource {
        Resource::schema(&self.config.database, &self.config.schema)
    }

    fn scratch_table_resource(&self) -> Resource {
        self.table_resource(&self.scratch_table)
    }

    fn scratch_view_resource(&self) -> Resource {
        self.table_resource(&self.scratch_view)
    }

    fn readonly_statement_specs(&self) -> Vec<StatementSpec> {
        use StatementAction::Finish;
        let t = &self.target;
        let read_target = || Requirement::new([(Action::DataRead, self.target_resource())]);
        let legacy_and_system = "requires legacy statements and system views enabled";
        vec![
            StatementSpec {
                name: "table-free query (SELECT 1)",
                api: "POST /v1/statements",
                requirement: Requirement::default(),
                sql: "SELECT 1 AS ready".into(),
                action: Finish,
            },
            StatementSpec {
                name: "query target table (SELECT)",
                api: "POST /v1/statements",
                requirement: read_target(),
                sql: format!("FROM {t} SELECT time, service, name, message, var LIMIT 5"),
                action: Finish,
            },
            StatementSpec {
                name: "aggregate target table",
                api: "POST /v1/statements",
                requirement: read_target(),
                sql: format!(
                    "FROM {t} GROUP BY service, name AGGREGATE count() AS events ORDER BY events DESC LIMIT 5"
                ),
                action: Finish,
            },
            StatementSpec {
                name: "join target table with VALUES",
                api: "POST /v1/statements",
                requirement: read_target(),
                sql: format!(
                    "FROM {t} AS e JOIN (VALUES ('checkout', 'payments') SELECT $0 AS name, $1 AS team) AS s ON e.service = s.name GROUP BY s.team, e.name AGGREGATE count() AS events LIMIT 5"
                ),
                action: Finish,
            },
            StatementSpec {
                name: "explain query",
                api: "POST /v1/statements",
                requirement: read_target(),
                sql: format!("EXPLAIN FROM {t} SELECT time, service LIMIT 1"),
                action: Finish,
            },
            StatementSpec {
                name: "statement submit and lookup",
                api: "POST /v1/statements → GET /v1/statements/{id}",
                requirement: read_target()
                    .with_note("same key for lookup (statement ownership)"),
                sql: format!("FROM {t} SELECT time, service LIMIT 1"),
                action: StatementAction::Lookup,
            },
            StatementSpec {
                name: "SHOW DATABASES",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("databases"))])
                    .with_note(legacy_and_system),
                sql: "SHOW DATABASES".into(),
                action: Finish,
            },
            StatementSpec {
                name: "SHOW SCHEMAS",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("schemas"))])
                    .with_note(legacy_and_system),
                sql: "SHOW SCHEMAS".into(),
                action: Finish,
            },
            StatementSpec {
                name: "SHOW TABLES",
                api: "POST /v1/statements",
                requirement: Requirement::new([
                    (Action::DataRead, system_table("tables")),
                    (Action::DataRead, system_table("views")),
                ])
                .with_note(legacy_and_system),
                sql: "SHOW TABLES".into(),
                action: Finish,
            },
            StatementSpec {
                name: "SHOW VIEWS",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("views"))])
                    .with_note(legacy_and_system),
                sql: "SHOW VIEWS".into(),
                action: Finish,
            },
            StatementSpec {
                name: "SHOW JOBS",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("jobs"))])
                    .with_note(legacy_and_system),
                sql: "SHOW JOBS".into(),
                action: Finish,
            },
            StatementSpec {
                name: "SHOW CREATE TABLE target",
                api: "POST /v1/statements",
                requirement: Requirement::note(
                    "requires legacy statements enabled (outside access-policy scope)",
                ),
                sql: format!("SHOW CREATE TABLE {t}"),
                action: Finish,
            },
            StatementSpec {
                name: "DESCRIBE TABLE target",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("columns"))])
                    .with_note(legacy_and_system),
                sql: format!("DESCRIBE TABLE {t}"),
                action: Finish,
            },
            StatementSpec {
                name: "query system.tables",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataRead, system_table("tables"))])
                    .with_note("requires system views enabled"),
                sql: "FROM scopedb.system.tables SELECT database_name, schema_name, table_name LIMIT 5"
                    .into(),
                action: Finish,
            },
        ]
    }

    fn event(&self, tag: &str) -> JsonValue {
        json!({
            "time": self.timestamp,
            "service": "checkout",
            "name": "permission_probe",
            "message": format!("API key permission probe ({tag})"),
            "var": {"probe": true, "run_id": self.run_id_str, "tag": tag},
        })
    }

    fn insert_sql(&self, tag: &str) -> String {
        format!(
            "SELECT NOW() AS time, 'checkout' AS service, 'permission_probe' AS name, '{tag} permission probe' AS message, PARSE_JSON('{{\"probe\":true,\"run_id\":\"{}\",\"tag\":\"{tag}\"}}')::object AS var INSERT INTO {}",
            self.run_id_str, self.target
        )
    }

    fn fallback_table_definition(&self) -> JsonValue {
        json!({"name": self.config.table, "columns": [
            {"name": "time", "data_type": "timestamp"},
            {"name": "service", "data_type": "string"},
            {"name": "name", "data_type": "string"},
            {"name": "message", "data_type": "string"},
            {"name": "var", "data_type": "object"},
        ]})
    }

    fn scratch_table_definition(&self) -> JsonValue {
        json!({"name": self.scratch_table, "columns": [{"name": "id", "data_type": "int"}, {"name": "note", "data_type": "string"}]})
    }

    fn scratch_view_definition(&self) -> JsonValue {
        json!({"name": self.scratch_view, "statement": format!("FROM {} SELECT id, note", self.identifier(&self.scratch_table))})
    }

    fn legacy_append_path(&self) -> String {
        format!(
            "v1/databases/{}/schemas/{}/tables/{}/rows",
            self.encoded_db, self.encoded_schema, self.encoded_table
        )
    }

    fn transform_statement(&self) -> String {
        format!(
            "SELECT NOW() AS time, $0['service']::string AS service, $0['name']::string AS name, $0['message']::string AS message, $0['var']::object AS var INSERT INTO {}",
            self.target
        )
    }

    fn transform_ingest_body(&self) -> String {
        json!({
            "data": {"format": "json", "rows": self.event("transform").to_string()},
            "statement": self.transform_statement(),
        })
        .to_string()
    }

    fn read_insert_sql(&self) -> String {
        format!(
            "FROM {} WHERE var['run_id']::string = '{}' SELECT time, service, name, message, var LIMIT 1 INSERT INTO {}",
            self.target, self.run_id_str, self.target
        )
    }

    fn resolve_schema_view(
        &self,
        schema: Option<&CatalogSnapshot>,
        mode: TestMode,
    ) -> (Option<String>, bool) {
        let view = schema.and_then(|snapshot| {
            snapshot.definition["views"]
                .as_array()?
                .iter()
                .find_map(|view| {
                    view["name"]
                        .as_str()
                        .filter(|name| {
                            !matches!(*name, "" | "." | "..") && !name.chars().any(char::is_control)
                        })
                        .map(str::to_owned)
                })
        });
        let read_scratch_view = schema.is_some() && view.is_none() && mode == TestMode::All;
        let view = view.or_else(|| schema.is_none().then(|| self.config.probe_view.clone()));
        (view, read_scratch_view)
    }

    async fn probe_stmt(
        &self,
        scope: ProbeScope,
        spec: &StatementSpec,
        sem: &Semaphore,
    ) -> (ProbeEntry, bool) {
        let _permit = sem.acquire().await.expect("semaphore open");
        let expectation = spec.requirement.expectation(self.config.policy.as_ref());
        run_statement_probe(
            &self.config.api_key,
            Probe {
                scope,
                name: spec.name,
                api: spec.api,
                requirement: &spec.requirement,
                statement: Some(&spec.sql),
            },
            expectation,
            self.backend.statement(&spec.sql, spec.action),
        )
        .await
    }

    async fn probe_simple<T>(
        &self,
        scope: ProbeScope,
        name: &'static str,
        api: &str,
        requirement: Requirement,
        future: impl Future<Output = Result<T, ProbeFailure>>,
    ) -> (ProbeEntry, Option<T>) {
        let expectation = requirement.expectation(self.config.policy.as_ref());
        run_probe(
            &self.config.api_key,
            Probe {
                scope,
                name,
                api,
                requirement: &requirement,
                statement: None,
            },
            expectation,
            future,
        )
        .await
    }

    async fn probe_with_statement<T>(
        &self,
        scope: ProbeScope,
        name: &'static str,
        api: &str,
        requirement: Requirement,
        statement: &str,
        future: impl Future<Output = Result<T, ProbeFailure>>,
    ) -> (ProbeEntry, Option<T>) {
        let expectation = requirement.expectation(self.config.policy.as_ref());
        run_probe(
            &self.config.api_key,
            Probe {
                scope,
                name,
                api,
                requirement: &requirement,
                statement: Some(statement),
            },
            expectation,
            future,
        )
        .await
    }

    async fn probe_schema_get(&self) -> (ProbeEntry, Option<CatalogSnapshot>) {
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog schema get",
            "GET /v1/catalog/databases/{db}/schemas/{schema}",
            Requirement::new([(Action::CatalogRead, self.schema_resource())]),
            self.backend.catalog_get(CatalogResource::Schema),
        )
        .await
    }

    async fn probe_view_get(&self, scope: ProbeScope, view: &str) -> ProbeEntry {
        self.probe_simple(
            scope,
            "catalog view get",
            "GET /v1/catalog/.../views/{view}",
            Requirement::new([(Action::CatalogRead, self.table_resource(view))]),
            self.backend.catalog_get(CatalogResource::View(view)),
        )
        .await
        .0
    }

    async fn probe_target_table_and_dry_run(&self) -> [ProbeEntry; 2] {
        let (get_entry, snapshot) = self.probe_target_table_get().await;
        let apply_entry = self.probe_target_table_apply_dry_run(snapshot).await;
        [get_entry, apply_entry]
    }

    async fn probe_catalog_root(&self) -> ProbeEntry {
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog root get",
            "GET /v1/catalog",
            Requirement::new([(Action::CatalogRead, Resource::Catalog)]),
            self.backend.catalog_get(CatalogResource::Root),
        )
        .await
        .0
    }

    async fn probe_catalog_database(&self) -> ProbeEntry {
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog database get",
            "GET /v1/catalog/databases/{db}",
            Requirement::new([(Action::CatalogRead, self.database_resource())]),
            self.backend.catalog_get(CatalogResource::Database),
        )
        .await
        .0
    }

    async fn probe_target_delete_dry_run(&self) -> ProbeEntry {
        let table = CatalogResource::Table(&self.config.table);
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog target table delete dry-run preview",
            "DELETE /v1/catalog/.../tables/{table}?dry_run=true",
            Requirement::new([
                (Action::CatalogRead, self.target_resource()),
                (Action::CatalogWrite, self.target_resource()),
                (Action::CatalogDelete, self.target_resource()),
            ]),
            self.backend.catalog_delete(
                table,
                CatalogOptions {
                    dry_run: true,
                    allow_destructive: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .0
    }

    async fn probe_legacy_lists(&self) -> [ProbeEntry; 3] {
        let db = &self.encoded_db;
        let schema = &self.encoded_schema;
        let p1 = "v1/databases";
        let p2 = format!("v1/databases/{db}/schemas");
        let p3 = format!("v1/databases/{db}/schemas/{schema}/tables");
        let e1 = self
            .probe_simple(
                ProbeScope::Readonly,
                "legacy list databases",
                "GET /v1/databases",
                Requirement::new([(Action::CatalogRead, Resource::Catalog)]),
                self.backend.raw_request("GET", p1, None),
            )
            .await
            .0;
        let e2 = self
            .probe_simple(
                ProbeScope::Readonly,
                "legacy list schemas",
                &format!("GET /{p2}"),
                Requirement::new([(Action::CatalogRead, self.database_resource())])
                    .with_note("also needs catalog:read on schema scopedb.system"),
                self.backend.raw_request("GET", &p2, None),
            )
            .await
            .0;
        let e3 = self
            .probe_simple(
                ProbeScope::Readonly,
                "legacy list tables",
                &format!("GET /{p3}"),
                Requirement::new([(Action::CatalogRead, self.schema_resource())]),
                self.backend.raw_request("GET", &p3, None),
            )
            .await
            .0;
        [e1, e2, e3]
    }

    async fn probe_scratch_create(&self) -> (ProbeEntry, bool) {
        let table = CatalogResource::Table(&self.scratch_table);
        let definition = self.scratch_table_definition();
        let (entry, created) = self
            .probe_simple(
                ProbeScope::Writeonly,
                "catalog create probe table",
                "PUT /v1/catalog/.../tables/{table}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_table_resource()),
                    (Action::CatalogWrite, self.scratch_table_resource()),
                ]),
                self.backend
                    .catalog_apply(table, &definition, CatalogOptions::default()),
            )
            .await;
        (entry, created.is_some())
    }

    async fn probe_scratch_after_create(
        &self,
        mode: TestMode,
        created: bool,
        read_scratch_view: bool,
    ) -> Vec<ProbeEntry> {
        use ProbeScope::{ReadWrite, Writeonly as Write};
        let mut entries = Vec::with_capacity(6);
        if !created {
            entries.push(ProbeEntry::Skipped {
                scope: Write,
                name: "dependent catalog checks",
                statement: None,
                reason: "probe table create did not succeed",
            });
            if read_scratch_view {
                entries.push(ProbeEntry::Skipped {
                    scope: ReadWrite,
                    name: "catalog view get",
                    statement: None,
                    reason: "probe table create did not succeed",
                });
            }
            return entries;
        }
        if mode == TestMode::All {
            let table = CatalogResource::Table(&self.scratch_table);
            let (entry, _) = self
                .probe_simple(
                    ReadWrite,
                    "catalog read-then-apply ETag roundtrip",
                    "GET → PUT (dry run) → PUT /v1/catalog/.../tables/{table}",
                    Requirement::new([
                        (Action::CatalogRead, self.scratch_table_resource()),
                        (Action::CatalogWrite, self.scratch_table_resource()),
                    ]),
                    self.run_etag_roundtrip(table),
                )
                .await;
            entries.push(entry);
        }
        entries.extend(self.probe_scratch_views_and_delete(read_scratch_view).await);
        entries
    }

    async fn run_etag_roundtrip(
        &self,
        table: CatalogResource<'_>,
    ) -> Result<Option<String>, ProbeFailure> {
        let snapshot = self.backend.catalog_get(table).await?;
        let etag = snapshot
            .etag
            .ok_or_else(|| ProbeFailure::local("catalog read did not provide an ETag"))?;
        let preview_etag = self
            .backend
            .catalog_apply(
                table,
                &snapshot.definition,
                CatalogOptions {
                    dry_run: true,
                    expected_version: Some(etag),
                    ..Default::default()
                },
            )
            .await?
            .ok_or_else(|| ProbeFailure::local("catalog preview did not provide an ETag"))?;
        self.backend
            .catalog_apply(
                table,
                &snapshot.definition,
                CatalogOptions {
                    expected_version: Some(preview_etag),
                    ..Default::default()
                },
            )
            .await
    }

    async fn probe_other_key_lookup(&self) -> ProbeEntry {
        let Some(other) = self.other_backend.as_ref() else {
            return ProbeEntry::Skipped {
                scope: ProbeScope::Readonly,
                name: "statement lookup from another key is hidden",
                statement: Some("SELECT 1 AS ready".to_owned()),
                reason: "SCOPEDB_OTHER_API_KEY is not set",
            };
        };
        let requirement = Requirement::note(
            "statement ownership is built in by key (principal); another key receives 404",
        );
        self.probe_with_statement(
            ProbeScope::Readonly,
            "statement lookup from another key is hidden",
            "POST /v1/statements → GET /v1/statements/{id}",
            requirement,
            "SELECT 1 AS ready",
            async {
                let id = self
                    .backend
                    .submit_statement_id("SELECT 1 AS ready")
                    .await?;
                let path = format!("v1/statements/{}", encode_segment(&id));
                expect_not_found(other.raw_request("GET", &path, None).await)?;
                self.backend.raw_request("GET", &path, None).await?;
                Ok(())
            },
        )
        .await
        .0
    }

    async fn probe_other_key_cancel(&self) -> ProbeEntry {
        let Some(other) = self.other_backend.as_ref() else {
            return ProbeEntry::Skipped {
                scope: ProbeScope::Readonly,
                name: "statement cancel from another key is hidden",
                statement: Some("SELECT 1 AS ready".to_owned()),
                reason: "SCOPEDB_OTHER_API_KEY is not set",
            };
        };
        let requirement = Requirement::note(
            "statement ownership is built in by key (principal); another key receives 404",
        );
        self.probe_with_statement(
            ProbeScope::Readonly,
            "statement cancel from another key is hidden",
            "POST /v1/statements → POST /v1/statements/{id}/cancel",
            requirement,
            "SELECT 1 AS ready",
            async {
                let id = self
                    .backend
                    .submit_statement_id("SELECT 1 AS ready")
                    .await?;
                let path = format!("v1/statements/{}/cancel", encode_segment(&id));
                expect_not_found(other.raw_request("POST", &path, None).await)?;
                self.backend.raw_request("POST", &path, None).await?;
                Ok(())
            },
        )
        .await
        .0
    }

    async fn run_ownership_checks(&self) -> Vec<ProbeEntry> {
        if self.other_backend.is_none() {
            return Vec::new();
        }
        let lookup = self.probe_other_key_lookup().await;
        let cancel = self.probe_other_key_cancel().await;
        vec![lookup, cancel]
    }

    async fn run_readonly_statements(&self, sem: &Semaphore) -> Vec<ProbeEntry> {
        let specs = self.readonly_statement_specs();
        let futs: Vec<Pin<Box<dyn Future<Output = ProbeEntry> + '_>>> = specs
            .into_iter()
            .map(|spec| {
                Box::pin(async move { self.probe_stmt(ProbeScope::Readonly, &spec, sem).await.0 })
                    as Pin<Box<dyn Future<Output = ProbeEntry> + '_>>
            })
            .collect();
        join_vec(futs).await
    }

    async fn run_writeonly_non_catalog(
        &self,
        sem: &Semaphore,
        mode: TestMode,
        include_ddl: bool,
    ) -> (Vec<ProbeEntry>, Option<ProbeEntry>) {
        use ProbeScope::{ReadWrite, Writeonly as Write};
        use StatementAction::Finish;
        let legacy = self.legacy_append_path();
        let legacy_api = format!("POST /{legacy}");
        let legacy_body = format!("{}\n", self.event("legacy"));
        let ingest_statement = self.transform_statement();
        let ingest_body = self.transform_ingest_body();
        let insert_sql = self.insert_sql("insert");
        let cancel_sql = self.insert_sql("cancel");
        let read_insert_sql = self.read_insert_sql();

        let append_and_read_insert = Box::pin(async {
            let append_entry = {
                let _permit = sem.acquire().await.expect("semaphore open");
                self.probe_simple(
                    Write,
                    "table append single row",
                    "POST /v1/catalog/.../tables/{table}/ingest",
                    Requirement::new([(Action::DataWrite, self.target_resource())]),
                    self.backend.append(&[self.event("append")], false),
                )
                .await
                .0
            };
            let read_insert = if mode == TestMode::All {
                let spec = StatementSpec {
                    name: "ScopeQL read and insert a probe row",
                    api: "POST /v1/statements",
                    requirement: Requirement::new([
                        (Action::DataRead, self.target_resource()),
                        (Action::DataWrite, self.target_resource()),
                    ]),
                    sql: read_insert_sql,
                    action: Finish,
                };
                Some(self.probe_stmt(ReadWrite, &spec, sem).await.0)
            } else {
                None
            };
            (append_entry, read_insert)
        });

        let append_batch = Box::pin(async {
            let _permit = sem.acquire().await.expect("semaphore open");
            self.probe_simple(
                Write,
                "table append two rows",
                "POST /v1/catalog/.../tables/{table}/ingest",
                Requirement::new([(Action::DataWrite, self.target_resource())]),
                self.backend
                    .append(&[self.event("batch-1"), self.event("batch-2")], true),
            )
            .await
            .0
        });

        let legacy_append = Box::pin(async {
            let _permit = sem.acquire().await.expect("semaphore open");
            self.probe_simple(
                Write,
                "legacy append rows",
                &legacy_api,
                Requirement::new([(Action::DataWrite, self.target_resource())]),
                self.backend.raw_request(
                    "POST",
                    &legacy,
                    Some(("application/x-ndjson", legacy_body)),
                ),
            )
            .await
            .0
        });

        let transform_ingest = Box::pin(async {
            let _permit = sem.acquire().await.expect("semaphore open");
            self.probe_with_statement(
                Write,
                "transform ingest",
                "POST /v1/ingest",
                Requirement::new([(Action::DataWrite, self.target_resource())]),
                &ingest_statement,
                self.backend.raw_request(
                    "POST",
                    "v1/ingest",
                    Some(("application/json", ingest_body)),
                ),
            )
            .await
            .0
        });

        let scopeql_insert = Box::pin(async {
            let spec = StatementSpec {
                name: "ScopeQL INSERT without table read",
                api: "POST /v1/statements",
                requirement: Requirement::new([(Action::DataWrite, self.target_resource())]),
                sql: insert_sql,
                action: Finish,
            };
            self.probe_stmt(Write, &spec, sem).await.0
        });

        let submit_cancel = Box::pin(async {
            let spec = StatementSpec {
                name: "submit and cancel write statement",
                api: "POST /v1/statements → POST /v1/statements/{id}/cancel",
                requirement: Requirement::new([(Action::DataWrite, self.target_resource())])
                    .with_note("same key for cancel (statement ownership)"),
                sql: cancel_sql,
                action: StatementAction::Cancel,
            };
            self.probe_stmt(Write, &spec, sem).await.0
        });

        let ddl_chain = Box::pin(async {
            if include_ddl {
                Some(self.probe_ddl_chain(sem).await)
            } else {
                None
            }
        });

        let (
            (e_append, e_read_insert),
            e_batch,
            e_legacy,
            e_ingest,
            e_insert,
            e_cancel,
            ddl_entries,
        ) = tokio::join!(
            append_and_read_insert,
            append_batch,
            legacy_append,
            transform_ingest,
            scopeql_insert,
            submit_cancel,
            ddl_chain,
        );

        let mut entries = vec![e_append, e_batch, e_legacy, e_ingest, e_insert, e_cancel];
        if let Some([e_ddl_create, e_ddl_drop]) = ddl_entries {
            entries.push(e_ddl_create);
            entries.push(e_ddl_drop);
        }
        (entries, e_read_insert)
    }

    async fn probe_ddl_chain(&self, sem: &Semaphore) -> [ProbeEntry; 2] {
        use ProbeScope::Writeonly as Write;
        use StatementAction::Finish;
        let ddl = self.identifier(&format!("{}_ddl", self.scratch_table));
        let ddl_requirement = || {
            Requirement::note("requires legacy statements enabled (outside access-policy scope)")
        };
        let create_spec = StatementSpec {
            name: "DDL CREATE TABLE probe table",
            api: "POST /v1/statements",
            requirement: ddl_requirement(),
            sql: format!("CREATE TABLE {ddl} (id int, note string)"),
            action: Finish,
        };
        let (create_entry, ok) = self.probe_stmt(Write, &create_spec, sem).await;
        let drop_sql = format!("DROP TABLE {ddl}");
        let drop_entry = if ok {
            let drop_spec = StatementSpec {
                name: "DDL DROP TABLE probe table",
                api: "POST /v1/statements",
                requirement: ddl_requirement(),
                sql: drop_sql,
                action: Finish,
            };
            self.probe_stmt(Write, &drop_spec, sem).await.0
        } else {
            ProbeEntry::Skipped {
                scope: Write,
                name: "DDL DROP TABLE probe table",
                statement: Some(drop_sql),
                reason: "create did not succeed",
            }
        };
        [create_entry, drop_entry]
    }

    async fn probe_target_table_get(&self) -> (ProbeEntry, Option<CatalogSnapshot>) {
        let table = CatalogResource::Table(&self.config.table);
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog table get",
            "GET /v1/catalog/.../tables/{table}",
            Requirement::new([(Action::CatalogRead, self.target_resource())]),
            self.backend.catalog_get(table),
        )
        .await
    }

    async fn probe_target_table_apply_dry_run(
        &self,
        snapshot: Option<CatalogSnapshot>,
    ) -> ProbeEntry {
        let table = CatalogResource::Table(&self.config.table);
        let (definition, if_match) = match snapshot {
            Some(snapshot) => (snapshot.definition, snapshot.etag),
            None => (self.fallback_table_definition(), None),
        };
        self.probe_simple(
            ProbeScope::Readonly,
            "catalog table apply dry-run preview",
            "PUT /v1/catalog/.../tables/{table}?dry_run=true",
            Requirement::new([
                (Action::CatalogRead, self.target_resource()),
                (Action::CatalogWrite, self.target_resource()),
            ]),
            self.backend.catalog_apply(
                table,
                &definition,
                CatalogOptions {
                    dry_run: true,
                    expected_version: if_match,
                    ..Default::default()
                },
            ),
        )
        .await
        .0
    }

    async fn probe_scratch_views_and_delete(&self, read_scratch_view: bool) -> Vec<ProbeEntry> {
        use ProbeScope::{ReadWrite, Writeonly as Write};
        let mut entries = Vec::with_capacity(4);
        let table = CatalogResource::Table(&self.scratch_table);
        let view = CatalogResource::View(&self.scratch_view);
        let view_definition = self.scratch_view_definition();
        let delete_options = CatalogOptions {
            allow_destructive: true,
            ..Default::default()
        };
        let (view_create_entry, view_created) = self
            .probe_simple(
                Write,
                "catalog create probe view",
                "PUT /v1/catalog/.../views/{view}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_view_resource()),
                    (Action::CatalogWrite, self.scratch_view_resource()),
                    (Action::DataRead, self.scratch_table_resource()),
                ]),
                self.backend
                    .catalog_apply(view, &view_definition, CatalogOptions::default()),
            )
            .await;
        entries.push(view_create_entry);
        if view_created.is_some() {
            if read_scratch_view {
                entries.push(self.probe_view_get(ReadWrite, &self.scratch_view).await);
            }
            entries.push(
                self.probe_simple(
                    Write,
                    "catalog delete probe view",
                    "DELETE /v1/catalog/.../views/{view}",
                    Requirement::new([
                        (Action::CatalogRead, self.scratch_view_resource()),
                        (Action::CatalogWrite, self.scratch_view_resource()),
                        (Action::CatalogDelete, self.scratch_view_resource()),
                    ]),
                    self.backend.catalog_delete(view, delete_options.clone()),
                )
                .await
                .0,
            );
        } else {
            if read_scratch_view {
                entries.push(ProbeEntry::Skipped {
                    scope: ReadWrite,
                    name: "catalog view get",
                    statement: None,
                    reason: "probe view create did not succeed",
                });
            }
            entries.push(ProbeEntry::Skipped {
                scope: Write,
                name: "catalog delete probe view",
                statement: None,
                reason: "probe view create did not succeed",
            });
        }
        entries.push(
            self.probe_simple(
                Write,
                "catalog delete probe table",
                "DELETE /v1/catalog/.../tables/{table}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_table_resource()),
                    (Action::CatalogWrite, self.scratch_table_resource()),
                    (Action::CatalogDelete, self.scratch_table_resource()),
                ]),
                self.backend.catalog_delete(table, delete_options),
            )
            .await
            .0,
        );
        entries
    }

    async fn run_concurrent(&self, mode: TestMode) -> Vec<ProbeEntry> {
        let sem = Semaphore::new(STATEMENT_CONCURRENCY);
        match mode {
            TestMode::Readonly => {
                // Warm up a single HTTP/2 connection and resolve schema views before fanning out.
                let (schema_entry, schema) = self.probe_schema_get().await;
                let (view, _) = self.resolve_schema_view(schema.as_ref(), mode);
                // Keep catalog concurrency <= 2 across two balanced tracks to respect server catalog capacity.
                let track1 = Box::pin(async {
                    let root = self.probe_catalog_root().await;
                    let db = self.probe_catalog_database().await;
                    let view_entry = match view.as_deref() {
                        Some(v) => self.probe_view_get(ProbeScope::Readonly, v).await,
                        None => ProbeEntry::Skipped {
                            scope: ProbeScope::Readonly,
                            name: "catalog view get",
                            statement: None,
                            reason: "no usable view in schema",
                        },
                    };
                    let [table_get, table_dry_run] = self.probe_target_table_and_dry_run().await;
                    (root, db, view_entry, table_get, table_dry_run)
                });
                let track2 = Box::pin(async {
                    let target_del = self.probe_target_delete_dry_run().await;
                    let legacy = self.probe_legacy_lists().await;
                    (target_del, legacy)
                });
                let (stmts, (root, db, view_entry, table_get, table_dry_run), (target_del, legacy)) =
                    tokio::join!(Box::pin(self.run_readonly_statements(&sem)), track1, track2);
                let mut all = Vec::with_capacity(26);
                all.extend(stmts);
                all.extend([
                    root,
                    db,
                    schema_entry,
                    view_entry,
                    table_get,
                    table_dry_run,
                    target_del,
                ]);
                all.extend(legacy);
                all
            }
            TestMode::Writeonly => {
                let (scratch_create_entry, created) = self.probe_scratch_create().await;
                let ((write_non_cat, _), scratch_rest) = tokio::join!(
                    Box::pin(self.run_writeonly_non_catalog(&sem, mode, true)),
                    Box::pin(self.probe_scratch_after_create(mode, created, false)),
                );
                let mut all = Vec::with_capacity(14);
                all.extend(write_non_cat);
                all.push(scratch_create_entry);
                all.extend(scratch_rest);
                all
            }
            TestMode::All => {
                // Warm up a single HTTP/2 connection with the target table GET so its dry-run If-Match finishes first.
                let (table_get, table_snapshot) = self.probe_target_table_get().await;

                // Catalog ETags are workspace-wide, so gate catalog mutations (scratch create, view ops, DDL) across
                // three phases while keeping <= 2 catalog requests in flight and running non-DDL statements/ingests
                // throughout.
                let catalog_and_ddl = Box::pin(async {
                    // Phase A: dry-run If-Match preview + schema get (no catalog mutations in flight).
                    let (table_dry_run, (schema_entry, schema)) = tokio::join!(
                        Box::pin(self.probe_target_table_apply_dry_run(table_snapshot)),
                        Box::pin(self.probe_schema_get()),
                    );
                    let (existing_view, read_scratch_view) =
                        self.resolve_schema_view(schema.as_ref(), mode);

                    // Phase B: scratch table create + ETag roundtrip alongside read-only catalog probes (no DDL yet).
                    let phase_b_track1 = Box::pin(async {
                        let (scratch_create_entry, created) = self.probe_scratch_create().await;
                        let etag_entry = if created {
                            let table = CatalogResource::Table(&self.scratch_table);
                            Some(
                                self.probe_simple(
                                    ProbeScope::ReadWrite,
                                    "catalog read-then-apply ETag roundtrip",
                                    "GET → PUT (dry run) → PUT /v1/catalog/.../tables/{table}",
                                    Requirement::new([
                                        (Action::CatalogRead, self.scratch_table_resource()),
                                        (Action::CatalogWrite, self.scratch_table_resource()),
                                    ]),
                                    self.run_etag_roundtrip(table),
                                )
                                .await
                                .0,
                            )
                        } else {
                            None
                        };
                        (scratch_create_entry, created, etag_entry)
                    });
                    let phase_b_track2 = Box::pin(async {
                        let root = self.probe_catalog_root().await;
                        let db = self.probe_catalog_database().await;
                        let target_del = self.probe_target_delete_dry_run().await;
                        let legacy_db = self
                            .probe_simple(
                                ProbeScope::Readonly,
                                "legacy list databases",
                                "GET /v1/databases",
                                Requirement::new([(Action::CatalogRead, Resource::Catalog)]),
                                self.backend.raw_request("GET", "v1/databases", None),
                            )
                            .await
                            .0;
                        (root, db, target_del, legacy_db)
                    });
                    let (
                        (scratch_create_entry, created, etag_entry),
                        (root, db, target_del, legacy_db),
                    ) = tokio::join!(phase_b_track1, phase_b_track2);

                    // Phase C: no If-Match probes remain; run scratch view/delete, remaining legacy reads, and DDL.
                    let phase_c_track1 = Box::pin(async {
                        if !created {
                            let mut skipped = vec![ProbeEntry::Skipped {
                                scope: ProbeScope::Writeonly,
                                name: "dependent catalog checks",
                                statement: None,
                                reason: "probe table create did not succeed",
                            }];
                            if read_scratch_view {
                                skipped.push(ProbeEntry::Skipped {
                                    scope: ProbeScope::ReadWrite,
                                    name: "catalog view get",
                                    statement: None,
                                    reason: "probe table create did not succeed",
                                });
                            }
                            skipped
                        } else {
                            let mut rest = Vec::with_capacity(5);
                            if let Some(etag_entry) = etag_entry {
                                rest.push(etag_entry);
                            }
                            rest.extend(
                                self.probe_scratch_views_and_delete(read_scratch_view).await,
                            );
                            rest
                        }
                    });
                    let phase_c_track2 = Box::pin(async {
                        let p2 = format!("v1/databases/{}/schemas", self.encoded_db);
                        let p3 = format!(
                            "v1/databases/{}/schemas/{}/tables",
                            self.encoded_db, self.encoded_schema
                        );
                        let legacy_schemas = self
                            .probe_simple(
                                ProbeScope::Readonly,
                                "legacy list schemas",
                                &format!("GET /{p2}"),
                                Requirement::new([(Action::CatalogRead, self.database_resource())])
                                    .with_note("also needs catalog:read on schema scopedb.system"),
                                self.backend.raw_request("GET", &p2, None),
                            )
                            .await
                            .0;
                        let legacy_tables = self
                            .probe_simple(
                                ProbeScope::Readonly,
                                "legacy list tables",
                                &format!("GET /{p3}"),
                                Requirement::new([(Action::CatalogRead, self.schema_resource())]),
                                self.backend.raw_request("GET", &p3, None),
                            )
                            .await
                            .0;
                        let existing_view_entry = match existing_view.as_deref() {
                            Some(v) => Some(self.probe_view_get(ProbeScope::Readonly, v).await),
                            None => None,
                        };
                        (legacy_schemas, legacy_tables, existing_view_entry)
                    });
                    let (
                        scratch_rest,
                        (legacy_schemas, legacy_tables, existing_view_entry),
                        ddl_entries,
                    ) = tokio::join!(
                        phase_c_track1,
                        phase_c_track2,
                        Box::pin(self.probe_ddl_chain(&sem))
                    );

                    (
                        root,
                        db,
                        schema_entry,
                        existing_view_entry,
                        table_dry_run,
                        target_del,
                        [legacy_db, legacy_schemas, legacy_tables],
                        ddl_entries,
                        scratch_create_entry,
                        scratch_rest,
                    )
                });

                let (
                    read_stmts,
                    (mut write_non_cat, read_insert),
                    (
                        root,
                        db,
                        schema_entry,
                        existing_view_entry,
                        table_dry_run,
                        target_del,
                        legacy,
                        ddl_entries,
                        scratch_create_entry,
                        scratch_rest,
                    ),
                ) = tokio::join!(
                    Box::pin(self.run_readonly_statements(&sem)),
                    Box::pin(self.run_writeonly_non_catalog(&sem, mode, false)),
                    catalog_and_ddl,
                );
                write_non_cat.extend(ddl_entries);

                let mut all = Vec::with_capacity(40);
                all.extend(read_stmts);
                all.extend([root, db, schema_entry]);
                if let Some(view_entry) = existing_view_entry {
                    all.push(view_entry);
                }
                all.extend([table_get, table_dry_run, target_del]);
                all.extend(legacy);
                all.extend(write_non_cat);
                all.push(scratch_create_entry);
                all.extend(scratch_rest);
                if let Some(read_insert) = read_insert {
                    all.push(read_insert);
                }
                all
            }
        }
    }

    async fn run_paced_readonly(&self, rec: &mut PacedRecorder<'_>, mode: TestMode) -> bool {
        use ProbeScope::Readonly as Read;
        for spec in self.readonly_statement_specs() {
            rec.run_statement(
                Read,
                spec.name,
                spec.api,
                spec.requirement,
                &spec.sql,
                self.backend.statement(&spec.sql, spec.action),
            )
            .await;
        }

        rec.run(
            Read,
            "catalog root get",
            "GET /v1/catalog",
            Requirement::new([(Action::CatalogRead, Resource::Catalog)]),
            self.backend.catalog_get(CatalogResource::Root),
        )
        .await;
        rec.run(
            Read,
            "catalog database get",
            "GET /v1/catalog/databases/{db}",
            Requirement::new([(Action::CatalogRead, self.database_resource())]),
            self.backend.catalog_get(CatalogResource::Database),
        )
        .await;
        let schema = rec
            .run(
                Read,
                "catalog schema get",
                "GET /v1/catalog/databases/{db}/schemas/{schema}",
                Requirement::new([(Action::CatalogRead, self.schema_resource())]),
                self.backend.catalog_get(CatalogResource::Schema),
            )
            .await;
        let (view, read_scratch_view) = self.resolve_schema_view(schema.as_ref(), mode);
        if let Some(view) = view {
            rec.run(
                Read,
                "catalog view get",
                "GET /v1/catalog/.../views/{view}",
                Requirement::new([(Action::CatalogRead, self.table_resource(&view))]),
                self.backend.catalog_get(CatalogResource::View(&view)),
            )
            .await;
        } else if mode == TestMode::Readonly {
            rec.skip(Read, "catalog view get", None, "no usable view in schema");
        }

        let table = CatalogResource::Table(&self.config.table);
        let snapshot = rec
            .run(
                Read,
                "catalog table get",
                "GET /v1/catalog/.../tables/{table}",
                Requirement::new([(Action::CatalogRead, self.target_resource())]),
                self.backend.catalog_get(table),
            )
            .await;
        let (definition, expected_version) = match snapshot {
            Some(snapshot) => (snapshot.definition, snapshot.etag),
            None => (self.fallback_table_definition(), None),
        };
        rec.run(
            Read,
            "catalog table apply dry-run preview",
            "PUT /v1/catalog/.../tables/{table}?dry_run=true",
            Requirement::new([
                (Action::CatalogRead, self.target_resource()),
                (Action::CatalogWrite, self.target_resource()),
            ]),
            self.backend.catalog_apply(
                table,
                &definition,
                CatalogOptions {
                    dry_run: true,
                    expected_version,
                    ..Default::default()
                },
            ),
        )
        .await;
        rec.run(
            Read,
            "catalog target table delete dry-run preview",
            "DELETE /v1/catalog/.../tables/{table}?dry_run=true",
            Requirement::new([
                (Action::CatalogRead, self.target_resource()),
                (Action::CatalogWrite, self.target_resource()),
                (Action::CatalogDelete, self.target_resource()),
            ]),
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

        let db = &self.encoded_db;
        let schema = &self.encoded_schema;
        rec.run(
            Read,
            "legacy list databases",
            "GET /v1/databases",
            Requirement::new([(Action::CatalogRead, Resource::Catalog)]),
            self.backend.raw_request("GET", "v1/databases", None),
        )
        .await;
        rec.run(
            Read,
            "legacy list schemas",
            &format!("GET /v1/databases/{db}/schemas"),
            Requirement::new([(Action::CatalogRead, self.database_resource())])
                .with_note("also needs catalog:read on schema scopedb.system"),
            self.backend
                .raw_request("GET", &format!("v1/databases/{db}/schemas"), None),
        )
        .await;
        rec.run(
            Read,
            "legacy list tables",
            &format!("GET /v1/databases/{db}/schemas/{schema}/tables"),
            Requirement::new([(Action::CatalogRead, self.schema_resource())]),
            self.backend.raw_request(
                "GET",
                &format!("v1/databases/{db}/schemas/{schema}/tables"),
                None,
            ),
        )
        .await;
        read_scratch_view
    }

    async fn run_paced_writeonly(
        &self,
        rec: &mut PacedRecorder<'_>,
        mode: TestMode,
        read_scratch_view: bool,
    ) {
        use ProbeScope::{ReadWrite, Writeonly as Write};
        use StatementAction::Finish;
        let write_target = || Requirement::new([(Action::DataWrite, self.target_resource())]);
        rec.run(
            Write,
            "table append single row",
            "POST /v1/catalog/.../tables/{table}/ingest",
            write_target(),
            self.backend.append(&[self.event("append")], false),
        )
        .await;
        rec.run(
            Write,
            "table append two rows",
            "POST /v1/catalog/.../tables/{table}/ingest",
            write_target(),
            self.backend
                .append(&[self.event("batch-1"), self.event("batch-2")], true),
        )
        .await;
        let legacy = self.legacy_append_path();
        rec.run(
            Write,
            "legacy append rows",
            &format!("POST /{legacy}"),
            write_target(),
            self.backend.raw_request(
                "POST",
                &legacy,
                Some((
                    "application/x-ndjson",
                    format!("{}\n", self.event("legacy")),
                )),
            ),
        )
        .await;
        let transform_statement = self.transform_statement();
        rec.run_with_statement(
            Write,
            "transform ingest",
            "POST /v1/ingest",
            write_target(),
            Some(&transform_statement),
            self.backend.raw_request(
                "POST",
                "v1/ingest",
                Some(("application/json", self.transform_ingest_body())),
            ),
        )
        .await;

        let insert_sql = self.insert_sql("insert");
        rec.run_statement(
            Write,
            "ScopeQL INSERT without table read",
            "POST /v1/statements",
            write_target(),
            &insert_sql,
            self.backend.statement(&insert_sql, Finish),
        )
        .await;
        let cancel_sql = self.insert_sql("cancel");
        rec.run_statement(
            Write,
            "submit and cancel write statement",
            "POST /v1/statements → POST /v1/statements/{id}/cancel",
            write_target().with_note("same key for cancel (statement ownership)"),
            &cancel_sql,
            self.backend.statement(&cancel_sql, StatementAction::Cancel),
        )
        .await;

        let ddl = self.identifier(&format!("{}_ddl", self.scratch_table));
        let ddl_requirement = || {
            Requirement::note("requires legacy statements enabled (outside access-policy scope)")
        };
        let create_sql = format!("CREATE TABLE {ddl} (id int, note string)");
        let drop_sql = format!("DROP TABLE {ddl}");
        if rec
            .run_statement(
                Write,
                "DDL CREATE TABLE probe table",
                "POST /v1/statements",
                ddl_requirement(),
                &create_sql,
                self.backend.statement(&create_sql, Finish),
            )
            .await
        {
            rec.run_statement(
                Write,
                "DDL DROP TABLE probe table",
                "POST /v1/statements",
                ddl_requirement(),
                &drop_sql,
                self.backend.statement(&drop_sql, Finish),
            )
            .await;
        } else {
            rec.skip(
                Write,
                "DDL DROP TABLE probe table",
                Some(&drop_sql),
                "create did not succeed",
            );
        }

        let table = CatalogResource::Table(&self.scratch_table);
        let definition = self.scratch_table_definition();
        if rec
            .run(
                Write,
                "catalog create probe table",
                "PUT /v1/catalog/.../tables/{table}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_table_resource()),
                    (Action::CatalogWrite, self.scratch_table_resource()),
                ]),
                self.backend
                    .catalog_apply(table, &definition, CatalogOptions::default()),
            )
            .await
            .is_none()
        {
            rec.skip(
                Write,
                "dependent catalog checks",
                None,
                "probe table create did not succeed",
            );
            if read_scratch_view {
                rec.skip(
                    ReadWrite,
                    "catalog view get",
                    None,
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
                Requirement::new([
                    (Action::CatalogRead, self.scratch_table_resource()),
                    (Action::CatalogWrite, self.scratch_table_resource()),
                ]),
                self.run_etag_roundtrip(table),
            )
            .await;
        }
        let view = CatalogResource::View(&self.scratch_view);
        let view_definition = self.scratch_view_definition();
        let delete_options = CatalogOptions {
            allow_destructive: true,
            ..Default::default()
        };
        if rec
            .run(
                Write,
                "catalog create probe view",
                "PUT /v1/catalog/.../views/{view}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_view_resource()),
                    (Action::CatalogWrite, self.scratch_view_resource()),
                    (Action::DataRead, self.scratch_table_resource()),
                ]),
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
                    Requirement::new([(Action::CatalogRead, self.scratch_view_resource())]),
                    self.backend.catalog_get(view),
                )
                .await;
            }
            rec.run(
                Write,
                "catalog delete probe view",
                "DELETE /v1/catalog/.../views/{view}",
                Requirement::new([
                    (Action::CatalogRead, self.scratch_view_resource()),
                    (Action::CatalogWrite, self.scratch_view_resource()),
                    (Action::CatalogDelete, self.scratch_view_resource()),
                ]),
                self.backend.catalog_delete(view, delete_options.clone()),
            )
            .await;
        } else {
            if read_scratch_view {
                rec.skip(
                    ReadWrite,
                    "catalog view get",
                    None,
                    "probe view create did not succeed",
                );
            }
            rec.skip(
                Write,
                "catalog delete probe view",
                None,
                "probe view create did not succeed",
            );
        }
        rec.run(
            Write,
            "catalog delete probe table",
            "DELETE /v1/catalog/.../tables/{table}",
            Requirement::new([
                (Action::CatalogRead, self.scratch_table_resource()),
                (Action::CatalogWrite, self.scratch_table_resource()),
                (Action::CatalogDelete, self.scratch_table_resource()),
            ]),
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
    let other_backend = config
        .other_api_key
        .as_deref()
        .map(|key| BackendContext::new_with_key(config, transport, key))
        .transpose()
        .map_err(|err| err.summary)?;
    let run_id = Uuid::now_v7();
    let run_id_simple = run_id.simple().to_string();
    let ctx = ProbeContext {
        config,
        backend,
        other_backend,
        run_id_str: run_id.to_string(),
        timestamp: jiff::Timestamp::now().to_string(),
        target: quote_identifier(&config.database, &config.schema, &config.table),
        encoded_db: encode_segment(&config.database),
        encoded_schema: encode_segment(&config.schema),
        encoded_table: encode_segment(&config.table),
        scratch_table: format!("{}_{run_id_simple}", config.probe_table),
        scratch_view: format!("{}_{run_id_simple}", config.probe_view),
    };
    println!(
        "Running API key permission tests: {mode} via {transport:?} (target: {}){}",
        ctx.target,
        if config.policy.is_some() {
            "; verifying allowed and denied operations against the provided policy"
        } else {
            ""
        }
    );
    if mode != TestMode::Readonly {
        println!(
            "This run appends sample data (var.run_id = {run_id}). Scratch objects: {}_ddl, {}, {}",
            ctx.scratch_table, ctx.scratch_table, ctx.scratch_view
        );
    }

    let report = if config.pace.is_zero() {
        let mut entries = ctx.run_concurrent(mode).await;
        entries.extend(ctx.run_ownership_checks().await);
        let mut results = Vec::with_capacity(entries.len());
        let mut skipped = 0usize;
        let mut out = BufWriter::new(io::stdout().lock());
        for entry in entries {
            let _ = write_entry(&mut out, &entry);
            match entry {
                ProbeEntry::Result { result, .. } => results.push(result),
                ProbeEntry::Skipped { .. } => skipped += 1,
            }
        }
        let report = TestModeReport {
            mode,
            results,
            skipped,
        };
        let _ = write_summary(&mut out, &report);
        let _ = out.flush();
        report
    } else {
        let mut rec = PacedRecorder {
            key: &config.api_key,
            pace: config.pace,
            results: Vec::new(),
            skipped: 0,
            policy: config.policy.as_ref(),
        };
        let read_scratch_view =
            mode != TestMode::Writeonly && ctx.run_paced_readonly(&mut rec, mode).await;
        if mode != TestMode::Readonly {
            ctx.run_paced_writeonly(&mut rec, mode, read_scratch_view)
                .await;
        }
        if mode == TestMode::All {
            let read_insert_sql = ctx.read_insert_sql();
            rec.run_statement(
                ProbeScope::ReadWrite,
                "ScopeQL read and insert a probe row",
                "POST /v1/statements",
                Requirement::new([
                    (Action::DataRead, ctx.target_resource()),
                    (Action::DataWrite, ctx.target_resource()),
                ]),
                &read_insert_sql,
                ctx.backend
                    .statement(&read_insert_sql, StatementAction::Finish),
            )
            .await;
        }
        for entry in ctx.run_ownership_checks().await {
            rec.record(entry);
        }
        let report = TestModeReport {
            mode,
            results: rec.results,
            skipped: rec.skipped,
        };
        let mut out = BufWriter::new(io::stdout().lock());
        let _ = write_summary(&mut out, &report);
        let _ = out.flush();
        report
    };
    Ok(report)
}

fn write_entry(out: &mut impl Write, entry: &ProbeEntry) -> io::Result<()> {
    match entry {
        ProbeEntry::Result { result, note } => {
            if let Some(note) = note {
                writeln!(out, "       {note}")?;
            }
            match &result.failure {
                None => writeln!(
                    out,
                    "[PASS] [{}] {} ({})",
                    result.scope, result.name, result.api
                )?,
                Some(failure) => writeln!(
                    out,
                    "[FAIL] [{}] {} ({}) | needs: {} | {}",
                    result.scope,
                    result.name,
                    result.api,
                    result.required_permission,
                    failure.summary
                )?,
            }
            if let Some(statement) = &result.statement {
                writeln!(out, "       statement: {statement}")?;
            }
            if let Some(failure) = &result.failure
                && !failure.detail.is_empty()
                && failure.detail != failure.summary
            {
                writeln!(out, "       detail: {}", failure.detail)?;
            }
            Ok(())
        }
        ProbeEntry::Skipped {
            scope,
            name,
            statement,
            reason,
        } => {
            writeln!(out, "[SKIP] [{scope}] {name} | {reason}")?;
            if let Some(statement) = statement {
                writeln!(out, "       statement: {statement}")?;
            }
            Ok(())
        }
    }
}

fn write_summary(out: &mut impl Write, report: &TestModeReport) -> io::Result<()> {
    writeln!(out)?;
    writeln!(
        out,
        "=== Permission Test Summary (mode: {}, total: {}, passed: {}, failed: {}, skipped: {}) ===",
        report.mode,
        report.results.len() + report.skipped_count(),
        report.passed_count(),
        report.failed_count(),
        report.skipped_count()
    )?;

    if report.failed_count() == 0 {
        if report.skipped_count() == 0 {
            writeln!(out, "All API checks passed.")?;
        }
        return Ok(());
    }

    writeln!(out, "Failed APIs:")?;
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
        writeln!(
            out,
            "  {}. [{}] {} | api: {} | {}{} | needs: {}",
            idx + 1,
            item.scope,
            item.name,
            item.api,
            status,
            code,
            item.required_permission,
        )?;
        writeln!(out, "     error: {}", failure.summary)?;
        if !failure.detail.is_empty() && failure.detail != failure.summary {
            writeln!(out, "     detail: {}", failure.detail)?;
        }
    }
    Ok(())
}

fn quote_identifier(database: &str, schema: &str, name: &str) -> String {
    let mut out = String::with_capacity(database.len() + schema.len() + name.len() + 8);
    for (idx, part) in [database, schema, name].into_iter().enumerate() {
        if idx > 0 {
            out.push('.');
        }
        out.push('`');
        for ch in part.chars() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '`' => out.push_str("\\`"),
                _ => out.push(ch),
            }
        }
        out.push('`');
    }
    out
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

fn parse_base_url(endpoint: &str) -> Result<Url, ProbeFailure> {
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
    Ok(base)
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
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let is_unreserved = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
    if raw.bytes().all(is_unreserved) {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len() + 6);
    for b in raw.bytes() {
        if is_unreserved(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(entry: &ProbeEntry) -> String {
        let mut out = Vec::new();
        write_entry(&mut out, entry).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn write_entry_prints_the_statement_below_each_probe() {
        let requirement = Requirement::default();
        let probe = Probe {
            scope: ProbeScope::Readonly,
            name: "query",
            api: "POST /v1/statements",
            requirement: &requirement,
            statement: Some("SELECT 1 AS ready"),
        };
        assert_eq!(
            write(&probe.passed(None)),
            "[PASS] [readonly] query (POST /v1/statements)\n       statement: SELECT 1 AS ready\n"
        );
        assert_eq!(
            write(&probe.failed(ProbeFailure::local("denied"), None)),
            "[FAIL] [readonly] query (POST /v1/statements) | needs: no table policy required | denied\n       statement: SELECT 1 AS ready\n"
        );
        assert_eq!(
            write(&probe.skipped("disabled")),
            "[SKIP] [readonly] query | disabled\n       statement: SELECT 1 AS ready\n"
        );
        let no_statement = Probe {
            statement: None,
            ..probe
        };
        assert_eq!(
            write(&no_statement.passed(None)),
            "[PASS] [readonly] query (POST /v1/statements)\n"
        );
    }
}
