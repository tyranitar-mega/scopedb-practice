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

use std::io::Write;
use std::net::IpAddr;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use scopedb_client::reqwest::Url;
use scopedb_client::reqwest::header::HeaderValue;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use uuid::Uuid;

use super::ProbeFailure;
use super::bearer_header;
use super::encode_segment;
use super::extract_error_fields;

const STATEMENTS: &str = "v1/statements";

pub(super) struct Curl {
    base: Url,
    api_key: String,
}

pub(super) struct HttpResponse {
    pub(super) body: String,
    pub(super) etag: Option<String>,
    status: u16,
}

impl HttpResponse {
    pub(super) fn json<T: DeserializeOwned>(&self) -> Result<T, ProbeFailure> {
        serde_json::from_str(&self.body).map_err(|err| {
            self.failure(format!(
                "invalid JSON response at line {}, column {}",
                err.line(),
                err.column()
            ))
        })
    }

    fn failure(&self, reason: impl AsRef<str>) -> ProbeFailure {
        http_failure(self.status, reason.as_ref())
    }
}

pub(super) struct Statement {
    id: String,
    status: StatementStatus,
    http_status: u16,
}

impl Statement {
    pub(super) fn id(&self) -> &str {
        &self.id
    }
}

enum StatementStatus {
    Pending,
    Running,
    Finished,
    Cancelled,
}

impl Curl {
    pub(super) fn new(endpoint: &str, api_key: &str) -> Result<Self, ProbeFailure> {
        let mut parsed =
            Url::parse(endpoint).map_err(|_| ProbeFailure::local("invalid endpoint URL"))?;
        if !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(ProbeFailure::local(
                "endpoint cannot contain credentials, a query, or a fragment",
            ));
        }
        if parsed.scheme() != "https" && !(parsed.scheme() == "http" && is_loopback_host(&parsed)) {
            return Err(ProbeFailure::local(
                "endpoint must use HTTPS or loopback HTTP",
            ));
        }
        if !parsed.path().ends_with('/') {
            parsed
                .path_segments_mut()
                .map_err(|_| ProbeFailure::local("endpoint URL must have a host"))?
                .push("");
        }
        if api_key.is_empty() {
            return Err(ProbeFailure::local("API key is empty"));
        }
        bearer_header(api_key).map_err(|_| ProbeFailure::local("invalid API key header"))?;
        Ok(Self {
            base: parsed,
            api_key: api_key.to_owned(),
        })
    }

    pub(super) async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, String)>,
        if_match: Option<&str>,
    ) -> Result<HttpResponse, ProbeFailure> {
        let url = self
            .base
            .join(path)
            .map_err(|_| ProbeFailure::local("invalid probe request path"))?;
        if url.origin() != self.base.origin()
            || !url.path().starts_with(self.base.path())
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(ProbeFailure::local(
                "probe request path is outside the endpoint",
            ));
        }
        if method.is_empty()
            || !method
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        {
            return Err(ProbeFailure::local("invalid probe request method"));
        }
        let mut config = String::new();
        config_value(&mut config, "url", url.as_str());
        config_value(&mut config, "request", method);
        if is_loopback_host(&url) {
            config_value(&mut config, "noproxy", "*");
        }
        config_value(
            &mut config,
            "header",
            &format!("Authorization: Bearer {}", self.api_key),
        );
        if let Some(tag) = if_match {
            config_header(&mut config, "If-Match", tag)?;
        }
        if let Some((mime, body)) = body {
            if body.contains('\0') {
                return Err(ProbeFailure::local(
                    "probe request body contains a NUL byte",
                ));
            }
            config_header(&mut config, "Content-Type", mime)?;
            config_value(&mut config, "data-raw", &body);
        }

        let response = tokio::task::spawn_blocking(move || run_curl(config))
            .await
            .map_err(|_| ProbeFailure::local("curl worker did not complete"))??;
        if (200..300).contains(&response.status) {
            Ok(response)
        } else {
            Err(response_failure(&response, ""))
        }
    }

    pub(super) async fn submit(
        &self,
        sql: &str,
        caller_id: Option<Uuid>,
        bounded: bool,
    ) -> Result<Statement, ProbeFailure> {
        let mut body = json!({"statement": sql, "format": "json", "max_elapsed_seconds": 30});
        if bounded {
            body["max_estimated_seconds"] = json!(30);
        }
        if let Some(id) = caller_id {
            body["statement_id"] = json!(id.to_string());
        }
        let response = self
            .request(
                "POST",
                &format!("{STATEMENTS}?format=json"),
                Some(("application/json", body.to_string())),
                None,
            )
            .await?;
        decode_statement(response, None)
    }

    pub(super) async fn refresh(&self, id: &str) -> Result<Statement, ProbeFailure> {
        self.statement_request("GET", id, "").await
    }

    pub(super) async fn cancel(&self, id: &str) -> Result<Statement, ProbeFailure> {
        self.statement_request("POST", id, "/cancel").await
    }

    pub(super) async fn wait(
        &self,
        mut stmt: Statement,
        allow_cancelled: bool,
    ) -> Result<(), ProbeFailure> {
        tokio::time::timeout(Duration::from_secs(35), async {
            loop {
                match stmt.status {
                    StatementStatus::Finished => {
                        if allow_cancelled {
                            println!("       Statement finished before cancellation.");
                        }
                        return Ok(());
                    }
                    StatementStatus::Cancelled if allow_cancelled => return Ok(()),
                    StatementStatus::Cancelled => {
                        return Err(http_failure(stmt.http_status, "statement was cancelled"));
                    }
                    StatementStatus::Pending | StatementStatus::Running => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        stmt = self.refresh(stmt.id()).await?;
                    }
                }
            }
        })
        .await
        .map_err(|_| ProbeFailure::local("timed out waiting for the statement"))?
    }

    async fn statement_request(
        &self,
        method: &str,
        id: &str,
        suffix: &str,
    ) -> Result<Statement, ProbeFailure> {
        if !valid_statement_id(id) {
            return Err(ProbeFailure::local("missing or invalid statement_id"));
        }
        let path = format!("{STATEMENTS}/{}{suffix}?format=json", encode_segment(id));
        let response = self.request(method, &path, None, None).await?;
        decode_statement(response, Some(id))
    }
}

fn decode_statement(
    response: HttpResponse,
    expected_id: Option<&str>,
) -> Result<Statement, ProbeFailure> {
    #[derive(Deserialize)]
    struct Snapshot {
        statement_id: String,
        status: String,
    }

    let snapshot: Snapshot = response.json()?;
    if !valid_statement_id(&snapshot.statement_id) {
        return Err(response.failure("missing or invalid statement_id"));
    }
    if expected_id.is_some_and(|id| id != snapshot.statement_id) {
        return Err(response.failure("response returned a different statement_id"));
    }
    let status = match snapshot.status.as_str() {
        "pending" => StatementStatus::Pending,
        "running" => StatementStatus::Running,
        "finished" => StatementStatus::Finished,
        "cancelled" => StatementStatus::Cancelled,
        "failed" => return Err(response_failure(&response, "statement failed")),
        _ => return Err(response.failure("unknown statement status")),
    };
    Ok(Statement {
        id: snapshot.statement_id,
        status,
        http_status: response.status,
    })
}

fn response_failure(response: &HttpResponse, reason: &str) -> ProbeFailure {
    let trimmed = response.body.trim();
    let (code, message) = extract_error_fields(&response.body);
    let mut failure = response.failure(reason);
    if let Some(text) = message
        .as_deref()
        .or(code.as_deref())
        .or((!trimmed.is_empty()).then_some(trimmed))
    {
        failure.summary.push_str(": ");
        failure.summary.push_str(text);
    }
    failure.error_code = code;
    failure.detail = trimmed.to_owned();
    failure
}

fn is_loopback_host(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    })
}

fn valid_statement_id(id: &str) -> bool {
    !matches!(id, "" | "." | "..")
}

fn config_header(config: &mut String, name: &str, value: &str) -> Result<(), ProbeFailure> {
    HeaderValue::from_str(value)
        .map_err(|_| ProbeFailure::local("invalid probe request header"))?;
    config_value(config, "header", &format!("{name}: {value}"));
    Ok(())
}

fn config_value(config: &mut String, name: &str, value: &str) {
    config.push_str(name);
    config.push_str(" = \"");
    for c in value.chars() {
        match c {
            '\\' => config.push_str("\\\\"),
            '"' => config.push_str("\\\""),
            '\n' => config.push_str("\\n"),
            '\r' => config.push_str("\\r"),
            '\t' => config.push_str("\\t"),
            '\x0b' => config.push_str("\\v"),
            _ => config.push(c),
        }
    }
    config.push_str("\"\n");
}

fn run_curl(config: String) -> Result<HttpResponse, ProbeFailure> {
    let mut command = Command::new("curl");
    command.args([
        "--disable",
        "--silent",
        "--globoff",
        "--proto",
        "=http,https",
        "--no-location",
        "--connect-timeout",
        "5",
        "--max-time",
        "40",
        "--header",
        "Accept: application/json",
        "--header",
        "Accept-Encoding: identity",
        "--suppress-connect-headers",
        "--dump-header",
        "-",
        "--output",
        "-",
        "--write-out",
        r"\n%{http_code} %{size_download}",
        "--config",
        "-",
    ]);
    let mut child = command
        .env_remove("SCOPEDB_API_KEY")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| ProbeFailure::local(format!("could not start curl: {err}")))?;
    let input = child
        .stdin
        .take()
        .expect("curl stdin is piped")
        .write_all(config.as_bytes());
    let output = child.wait_with_output().map_err(|_| {
        ProbeFailure::local("could not collect curl output (request outcome may be unknown)")
    })?;
    if !output.status.success() {
        return Err(ProbeFailure::local(format!(
            "curl error {} (request outcome may be unknown)",
            output.status
        )));
    }
    input.map_err(|_| {
        ProbeFailure::local("could not write curl request (request outcome may be unknown)")
    })?;
    parse_response(&output.stdout)
        .ok_or_else(|| ProbeFailure::local("invalid curl response metadata"))
}

fn parse_response(output: &[u8]) -> Option<HttpResponse> {
    let footer = output.iter().rposition(|&b| b == b'\n')?;
    let (status, length) = std::str::from_utf8(&output[footer + 1..])
        .ok()?
        .split_once(' ')?;
    let status = status.parse::<u16>().ok()?;
    let length = length.parse::<usize>().ok()?;
    let data = &output[..footer];
    let mut lines = data.split_inclusive(|&b| b == b'\n');
    let mut offset = 0;
    loop {
        let line = lines.next()?;
        offset += line.len();
        let mut tokens = line
            .split(u8::is_ascii_whitespace)
            .filter(|s| !s.is_empty());
        if !tokens.next()?.starts_with(b"HTTP/") {
            return None;
        }
        let block_status = std::str::from_utf8(tokens.next()?)
            .ok()?
            .parse::<u16>()
            .ok()?;
        let mut etag = None;
        loop {
            let line = lines.next()?;
            offset += line.len();
            if matches!(line, b"\r\n" | b"\n") {
                break;
            }
            if line
                .get(..5)
                .is_some_and(|name| name.eq_ignore_ascii_case(b"etag:"))
            {
                etag = std::str::from_utf8(&line[5..])
                    .ok()
                    .map(str::trim_ascii)
                    .filter(|tag| !tag.is_empty())
                    .map(str::to_owned);
            }
        }
        if (100..200).contains(&block_status) && block_status != 101 {
            continue;
        }
        if block_status != status {
            return None;
        }
        let body = data.get(offset..)?.get(..length)?;
        return Some(HttpResponse {
            body: String::from_utf8_lossy(body).into_owned(),
            etag,
            status,
        });
    }
}

fn http_failure(status: u16, reason: &str) -> ProbeFailure {
    let mut failure = if reason.is_empty() {
        ProbeFailure::local(format!("HTTP {status}"))
    } else {
        ProbeFailure::local(format!("HTTP {status}: {reason}"))
    };
    failure.http_status = Some(status);
    failure
}
