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

use std::time::Duration;

use scopedb_client::reqwest::Url;
use scopedb_client::reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use scopedb_client::reqwest::{self, Method};
use scopedb_client::{
    CatalogOptions, CatalogResource as SdkCatalog, Client, ErrorKind, StatementStatus,
};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use uuid::Uuid;

use super::curl::Curl;
use super::{
    ProbeFailure, Transport, bearer_header, encode_segment, extract_error_fields, parse_base_url,
};
use crate::Config;

enum Backend {
    Sdk {
        client: Client,
        http: reqwest::Client,
        base_url: Url,
        auth: reqwest::header::HeaderValue,
    },
    Curl(Curl),
}

#[derive(Clone, Copy)]
pub(super) enum StatementAction {
    Finish,
    Lookup,
    CallerId(Uuid),
    Cancel,
}

#[derive(Clone, Copy)]
pub(super) enum CatalogResource<'a> {
    Root,
    Database,
    Schema,
    Table(&'a str),
    View(&'a str),
}

impl CatalogResource<'_> {
    fn path(self, encoded_db: &str, encoded_schema: &str) -> String {
        let root = "v1/catalog";
        if matches!(self, Self::Root) {
            return root.into();
        }
        let db = format!("{root}/databases/{encoded_db}");
        if matches!(self, Self::Database) {
            return db;
        }
        let schema = format!("{db}/schemas/{encoded_schema}");
        match self {
            Self::Table(name) => format!("{schema}/tables/{}", encode_segment(name)),
            Self::View(name) => format!("{schema}/views/{}", encode_segment(name)),
            _ => schema,
        }
    }

    fn sdk(self, client: &Client, db: &str, schema: &str) -> SdkCatalog<JsonValue> {
        let catalog = client.catalog();
        match self {
            Self::Root => catalog.raw(),
            Self::Database => catalog.database(db).raw(),
            Self::Schema => catalog.schema(db, schema).raw(),
            Self::Table(name) => catalog.table(db, schema, name).raw(),
            Self::View(name) => catalog.view(db, schema, name).raw(),
        }
    }
}

pub(super) struct CatalogSnapshot {
    pub(super) definition: JsonValue,
    pub(super) etag: Option<String>,
}

pub(super) struct BackendContext<'a> {
    transport: Backend,
    config: &'a Config,
    encoded_db: String,
    encoded_schema: String,
}

impl<'a> BackendContext<'a> {
    pub(super) fn new(config: &'a Config, transport: Transport) -> Result<Self, ProbeFailure> {
        let transport = match transport {
            Transport::Sdk => {
                let base_url = parse_base_url(&config.endpoint)?;
                let http = reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .build()
                    .map_err(|err| ProbeFailure::local(err.to_string()))?;
                let client = Client::builder(&config.endpoint)
                    .api_key(&config.api_key)
                    .http_client(http.clone())
                    .build()?;
                Backend::Sdk {
                    client,
                    http,
                    base_url,
                    auth: bearer_header(&config.api_key)?,
                }
            }
            Transport::Curl => Backend::Curl(Curl::new(&config.endpoint, &config.api_key)?),
        };
        Ok(Self {
            transport,
            config,
            encoded_db: encode_segment(&config.database),
            encoded_schema: encode_segment(&config.schema),
        })
    }

    pub(super) async fn statement(
        &self,
        sql: &str,
        action: StatementAction,
    ) -> Result<Option<&'static str>, ProbeFailure> {
        match &self.transport {
            Backend::Sdk { client, .. } => {
                let statement = client
                    .statement(sql)
                    .with_max_elapsed(Duration::from_secs(30));
                match action {
                    StatementAction::Finish => {
                        statement.execute().await?;
                    }
                    StatementAction::CallerId(id) => {
                        statement.with_statement_id(id).execute().await?;
                    }
                    StatementAction::Lookup => {
                        let mut handle = statement
                            .with_max_estimated(Duration::from_secs(30))
                            .submit()
                            .await?;
                        handle.wait().await?;
                        client
                            .statement_handle(handle.statement_id())
                            .wait()
                            .await?;
                    }
                    StatementAction::Cancel => {
                        let mut submitted = statement.submit().await?;
                        if matches!(submitted.snapshot(), Some(StatementStatus::Failed(_))) {
                            submitted.wait().await?;
                        }
                        // ScopeDB v0.8 answers /cancel with `{statement_id, status}` only, which scopedb-client 0.6.0
                        // and earlier decode as a full statement status, so talk to /cancel directly until the SDK
                        // ships v0.8 support.
                        let body = self
                            .raw_request_body(
                                "POST",
                                &format!("v1/statements/{}/cancel", submitted.statement_id()),
                                None,
                            )
                            .await?;
                        #[derive(Deserialize)]
                        struct CancelStatus {
                            status: String,
                        }
                        if let Ok(resp) = serde_json::from_str::<CancelStatus>(&body) {
                            match resp.status.as_str() {
                                "cancelled" => return Ok(None),
                                "finished" => {
                                    return Ok(Some("Statement finished before cancellation."));
                                }
                                _ => (),
                            }
                        }
                        let mut handle = client.statement_handle(submitted.statement_id());
                        match handle.wait().await {
                            Ok(_) => return Ok(Some("Statement finished before cancellation.")),
                            Err(err) if err.kind() == ErrorKind::StatementCancelled => (),
                            Err(err) => return Err(err.into()),
                        }
                    }
                }
                Ok(None)
            }
            Backend::Curl(client) => {
                let caller_id = match action {
                    StatementAction::CallerId(id) => Some(id),
                    _ => None,
                };
                let mut stmt = client
                    .submit(sql, caller_id, matches!(action, StatementAction::Lookup))
                    .await?;
                match action {
                    StatementAction::Lookup => stmt = client.refresh(stmt.id()).await?,
                    StatementAction::Cancel => stmt = client.cancel(stmt.id()).await?,
                    _ => (),
                }
                client
                    .wait(stmt, matches!(action, StatementAction::Cancel))
                    .await
            }
        }
    }

    pub(super) async fn append(
        &self,
        rows: &[JsonValue],
        stream: bool,
    ) -> Result<(), ProbeFailure> {
        match &self.transport {
            Backend::Sdk { client, .. } => {
                let target = client
                    .table(&self.config.table)
                    .with_database(&self.config.database)
                    .with_schema(&self.config.schema);
                if stream {
                    let stream = target.append_stream().build()?;
                    let sent = stream.send_all(rows).await;
                    let flushed = stream.shutdown().await;
                    sent?;
                    flushed?;
                } else {
                    target.append(ndjson(rows)).await?;
                }
            }
            Backend::Curl(client) => {
                let target = CatalogResource::Table(&self.config.table)
                    .path(&self.encoded_db, &self.encoded_schema);
                let response = client
                    .request(
                        "POST",
                        &format!("{target}/ingest"),
                        Some(("application/x-ndjson", ndjson(rows))),
                        None,
                    )
                    .await?;
                if response.json::<JsonValue>()?["num_rows_inserted"].as_u64()
                    != Some(rows.len() as u64)
                {
                    return Err(ProbeFailure::local(format!(
                        "response did not confirm {} inserted row(s)",
                        rows.len()
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn raw_request(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, String)>,
    ) -> Result<(), ProbeFailure> {
        match &self.transport {
            Backend::Curl(client) => {
                client.request(method, path, body, None).await?;
            }
            Backend::Sdk { .. } => {
                self.send_sdk_raw(method, path, body).await?;
            }
        }
        Ok(())
    }

    async fn raw_request_body(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, String)>,
    ) -> Result<String, ProbeFailure> {
        let response = self.send_sdk_raw(method, path, body).await?;
        response
            .text()
            .await
            .map_err(|err| ProbeFailure::local(format!("failed to read /{path} response: {err}")))
    }

    async fn send_sdk_raw(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, String)>,
    ) -> Result<reqwest::Response, ProbeFailure> {
        let Backend::Sdk {
            http,
            base_url,
            auth,
            ..
        } = &self.transport
        else {
            unreachable!("send_sdk_raw called on non-SDK backend")
        };
        let url = base_url.join(path).map_err(|err| ProbeFailure {
            summary: format!("failed to join path '{path}': {err}"),
            http_status: None,
            error_code: None,
            detail: String::new(),
        })?;
        let mut request = http
            .request(method.parse::<Method>().expect("known HTTP method"), url)
            .header(AUTHORIZATION, auth.clone());
        if let Some((media_type, body)) = body {
            request = request.header(CONTENT_TYPE, media_type).body(body);
        }
        let response = request.send().await.map_err(|err| {
            ProbeFailure::local(format!("request to /{path} failed: {}", err.without_url()))
        })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            let (error_code, message) = extract_error_fields(&body);
            return Err(ProbeFailure {
                summary: format!(
                    "HTTP {}: {}",
                    status.as_u16(),
                    message.as_deref().unwrap_or(body.trim())
                ),
                http_status: Some(status.as_u16()),
                error_code,
                detail: body.trim().into(),
            });
        }
        Ok(response)
    }

    pub(super) async fn catalog_get(
        &self,
        resource: CatalogResource<'_>,
    ) -> Result<CatalogSnapshot, ProbeFailure> {
        match &self.transport {
            Backend::Sdk { client, .. } => {
                let snapshot = resource
                    .sdk(client, &self.config.database, &self.config.schema)
                    .get()
                    .await?;
                Ok(CatalogSnapshot {
                    definition: snapshot.definition,
                    etag: Some(snapshot.etag),
                })
            }
            Backend::Curl(client) => {
                let response = client
                    .request(
                        "GET",
                        &resource.path(&self.encoded_db, &self.encoded_schema),
                        None,
                        None,
                    )
                    .await?;
                Ok(CatalogSnapshot {
                    definition: response.json()?,
                    etag: response.etag,
                })
            }
        }
    }

    pub(super) async fn catalog_apply(
        &self,
        resource: CatalogResource<'_>,
        definition: &JsonValue,
        options: CatalogOptions,
    ) -> Result<Option<String>, ProbeFailure> {
        match &self.transport {
            Backend::Sdk { client, .. } => {
                let result = resource
                    .sdk(client, &self.config.database, &self.config.schema)
                    .apply(definition, options)
                    .await?;
                Ok(Some(result.etag))
            }
            Backend::Curl(client) => {
                let mut path = resource.path(&self.encoded_db, &self.encoded_schema);
                if options.dry_run {
                    path.push_str("?dry_run=true");
                }
                let response = client
                    .request(
                        "PUT",
                        &path,
                        Some(("application/json", definition.to_string())),
                        options.if_match.as_deref(),
                    )
                    .await?;
                Ok(response.etag)
            }
        }
    }

    pub(super) async fn catalog_delete(
        &self,
        resource: CatalogResource<'_>,
        options: CatalogOptions,
    ) -> Result<(), ProbeFailure> {
        match &self.transport {
            Backend::Sdk { client, .. } => {
                resource
                    .sdk(client, &self.config.database, &self.config.schema)
                    .delete(options)
                    .await?;
            }
            Backend::Curl(client) => {
                let mut path = resource.path(&self.encoded_db, &self.encoded_schema);
                if options.dry_run && options.allow_destructive {
                    path.push_str("?dry_run=true&allow_destructive=true");
                } else if options.dry_run {
                    path.push_str("?dry_run=true");
                } else if options.allow_destructive {
                    path.push_str("?allow_destructive=true");
                }
                client
                    .request("DELETE", &path, None, options.if_match.as_deref())
                    .await?;
            }
        }
        Ok(())
    }
}

impl From<scopedb_client::Error> for ProbeFailure {
    fn from(err: scopedb_client::Error) -> Self {
        use std::error::Error;
        let mut detail = format!("kind={}", err.kind());
        if let Some(request_id) = err.request_id() {
            detail.push_str(&format!(", request_id={request_id}"));
        }
        if let Some(source) = err.source() {
            detail.push_str(&format!(", source={source:#}"));
        }
        Self {
            summary: err.to_string(),
            http_status: err.http_status().map(|s| s.as_u16()),
            error_code: err.code().map(str::to_owned),
            detail,
        }
    }
}

fn ndjson(rows: &[JsonValue]) -> String {
    let mut out = Vec::with_capacity(rows.len() * 192);
    for row in rows {
        serde_json::to_writer(&mut out, row).expect("serializing JsonValue cannot fail");
        out.push(b'\n');
    }
    String::from_utf8(out).expect("serde_json outputs valid UTF-8")
}
