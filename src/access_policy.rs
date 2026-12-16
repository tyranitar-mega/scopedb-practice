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

use std::fmt;
use std::fs;
use std::path::Path;

use serde_json::Value as JsonValue;

const MAX_RULES: usize = 32;
const MAX_RESOURCES_PER_RULE: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    DataRead,
    DataWrite,
    DataDelete,
    CatalogRead,
    CatalogWrite,
    CatalogDelete,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DataRead => "data:read",
            Self::DataWrite => "data:write",
            Self::DataDelete => "data:delete",
            Self::CatalogRead => "catalog:read",
            Self::CatalogWrite => "catalog:write",
            Self::CatalogDelete => "catalog:delete",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "data:read" => Some(Self::DataRead),
            "data:write" => Some(Self::DataWrite),
            "data:delete" => Some(Self::DataDelete),
            "catalog:read" => Some(Self::CatalogRead),
            "catalog:write" => Some(Self::CatalogWrite),
            "catalog:delete" => Some(Self::CatalogDelete),
            _ => None,
        }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Resource {
    Catalog,
    Database {
        name: String,
    },
    Schema {
        database: String,
        name: String,
    },
    Table {
        database: String,
        schema: String,
        name: String,
    },
}

impl Resource {
    pub fn database(name: &str) -> Self {
        Self::Database {
            name: name.to_owned(),
        }
    }

    pub fn schema(database: &str, name: &str) -> Self {
        Self::Schema {
            database: database.to_owned(),
            name: name.to_owned(),
        }
    }

    pub fn table(database: &str, schema: &str, name: &str) -> Self {
        Self::Table {
            database: database.to_owned(),
            schema: schema.to_owned(),
            name: name.to_owned(),
        }
    }

    fn matches(&self, target: &Self) -> bool {
        match (self, target) {
            (Self::Catalog, Self::Catalog) => true,
            (Self::Catalog, _) => true,
            (_, Self::Catalog) => false,
            (Self::Database { name }, Self::Database { name: target }) => name == target,
            (
                Self::Database { name },
                Self::Schema { database, .. } | Self::Table { database, .. },
            ) => name == database,
            (
                Self::Schema { database, name },
                Self::Schema {
                    database: target_database,
                    name: target_name,
                },
            ) => database == target_database && name == target_name,
            (
                Self::Schema { database, name },
                Self::Table {
                    database: target_database,
                    schema: target_schema,
                    ..
                },
            ) => database == target_database && name == target_schema,
            (
                Self::Table {
                    database,
                    schema,
                    name,
                },
                Self::Table {
                    database: target_database,
                    schema: target_schema,
                    name: target_name,
                },
            ) => database == target_database && schema == target_schema && name == target_name,
            _ => false,
        }
    }

    fn parse(value: &JsonValue) -> Result<Self, String> {
        let object = value
            .as_object()
            .ok_or_else(|| "resource must be a JSON object".to_string())?;
        let kind = object
            .get("type")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| "resource type must be a string".to_string())?;
        let fields: &[&str] = match kind {
            "catalog" => &["type"],
            "database" => &["type", "name"],
            "schema" => &["type", "database", "name"],
            "table" => &["type", "database", "schema", "name"],
            _ => return Err(format!("unsupported resource type: {kind}")),
        };
        if object.len() != fields.len() || fields.iter().any(|field| !object.contains_key(*field)) {
            return Err(format!("invalid fields for {kind} resource"));
        }
        let string_field = |name: &str| -> Result<String, String> {
            let text = object
                .get(name)
                .and_then(JsonValue::as_str)
                .ok_or_else(|| format!("resource {name} must be a string"))?;
            if text.contains('\0') {
                return Err(format!("resource {name} must not contain NUL bytes"));
            }
            Ok(text.to_owned())
        };
        match kind {
            "catalog" => Ok(Self::Catalog),
            "database" => Ok(Self::database(&string_field("name")?)),
            "schema" => Ok(Self::schema(
                &string_field("database")?,
                &string_field("name")?,
            )),
            "table" => Ok(Self::table(
                &string_field("database")?,
                &string_field("schema")?,
                &string_field("name")?,
            )),
            _ => unreachable!("resource type was matched above"),
        }
    }
}

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog => f.write_str("catalog"),
            Self::Database { name } => write!(f, "database {name}"),
            Self::Schema { database, name } => write!(f, "schema {database}.{name}"),
            Self::Table {
                database,
                schema,
                name,
            } => write!(f, "table {database}.{schema}.{name}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Effect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PolicyRule {
    effect: Effect,
    actions: Vec<Action>,
    resources: Vec<Resource>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessPolicy {
    rules: Vec<PolicyRule>,
}

impl AccessPolicy {
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|err| format!("failed to read policy file {}: {err}", path.display()))?;
        Self::from_json_str(&raw)
    }

    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let value: JsonValue =
            serde_json::from_str(raw).map_err(|err| format!("invalid policy JSON: {err}"))?;
        Self::from_value(&value)
    }

    pub fn from_value(value: &JsonValue) -> Result<Self, String> {
        let object = value
            .as_object()
            .ok_or_else(|| "policy must be a JSON object".to_string())?;
        if object.len() != 1 || !object.contains_key("rules") {
            return Err("policy must contain only \"rules\"".to_string());
        }
        let raw_rules = object["rules"]
            .as_array()
            .ok_or_else(|| "policy rules must be an array".to_string())?;
        if raw_rules.len() > MAX_RULES {
            return Err(format!("policy must contain at most {MAX_RULES} rules"));
        }
        let mut rules = Vec::with_capacity(raw_rules.len());
        for (index, raw_rule) in raw_rules.iter().enumerate() {
            rules.push(PolicyRule::parse(raw_rule, index)?);
        }
        Ok(Self { rules })
    }

    pub fn allows(&self, action: Action, resource: &Resource) -> bool {
        let mut allowed = false;
        for rule in &self.rules {
            if rule.actions.contains(&action)
                && rule
                    .resources
                    .iter()
                    .any(|rule_resource| rule_resource.matches(resource))
            {
                match rule.effect {
                    Effect::Allow => allowed = true,
                    Effect::Deny => return false,
                }
            }
        }
        allowed
    }
}

impl PolicyRule {
    fn parse(value: &JsonValue, index: usize) -> Result<Self, String> {
        let label = |message: &str| format!("rules[{index}]: {message}");
        let object = value
            .as_object()
            .ok_or_else(|| label("rule must be a JSON object"))?;
        let fields = ["effect", "actions", "resources"];
        if object.len() != fields.len() || fields.iter().any(|field| !object.contains_key(*field)) {
            return Err(label(
                "rule must contain only effect, actions, and resources",
            ));
        }
        let effect = match object["effect"].as_str() {
            Some("allow") => Effect::Allow,
            Some("deny") => Effect::Deny,
            Some(other) => return Err(label(&format!("unsupported effect: {other}"))),
            None => return Err(label("effect must be a string")),
        };
        let raw_actions = object["actions"]
            .as_array()
            .ok_or_else(|| label("actions must be an array"))?;
        if raw_actions.is_empty() {
            return Err(label("actions must not be empty"));
        }
        let actions = raw_actions
            .iter()
            .enumerate()
            .map(|(action_index, raw_action)| {
                let raw_action = raw_action
                    .as_str()
                    .ok_or_else(|| label(&format!("actions[{action_index}] must be a string")))?;
                Action::parse(raw_action).ok_or_else(|| {
                    label(&format!(
                        "actions[{action_index}]: unsupported action {raw_action:?}"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let raw_resources = object["resources"]
            .as_array()
            .ok_or_else(|| label("resources must be an array"))?;
        if raw_resources.is_empty() {
            return Err(label("resources must not be empty"));
        }
        if raw_resources.len() > MAX_RESOURCES_PER_RULE {
            return Err(label(&format!(
                "resources must contain at most {MAX_RESOURCES_PER_RULE} entries"
            )));
        }
        let resources = raw_resources
            .iter()
            .enumerate()
            .map(|(resource_index, raw_resource)| {
                Resource::parse(raw_resource)
                    .map_err(|message| label(&format!("resources[{resource_index}]: {message}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            effect,
            actions,
            resources,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyCheck {
    pub action: Action,
    pub resource: Resource,
}

impl From<(Action, Resource)> for PolicyCheck {
    fn from((action, resource): (Action, Resource)) -> Self {
        Self { action, resource }
    }
}

impl fmt::Display for PolicyCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} on {}", self.action, self.resource)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expectation {
    Any,
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Requirement {
    checks: Vec<PolicyCheck>,
    note: Option<&'static str>,
}

impl Requirement {
    pub fn new(checks: impl IntoIterator<Item = impl Into<PolicyCheck>>) -> Self {
        Self {
            checks: checks.into_iter().map(Into::into).collect(),
            note: None,
        }
    }

    pub fn note(note: &'static str) -> Self {
        Self {
            checks: Vec::new(),
            note: Some(note),
        }
    }

    pub fn with_note(mut self, note: &'static str) -> Self {
        self.note = Some(note);
        self
    }

    pub fn checks(&self) -> &[PolicyCheck] {
        &self.checks
    }

    pub fn description(&self) -> String {
        let mut out = if self.checks.is_empty() {
            self.note.unwrap_or("no table policy required").to_string()
        } else {
            self.checks
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        };
        if !self.checks.is_empty()
            && let Some(note) = self.note
        {
            out.push_str(" (");
            out.push_str(note);
            out.push(')');
        }
        out
    }

    pub fn expectation(&self, policy: Option<&AccessPolicy>) -> Expectation {
        match policy {
            None => Expectation::Any,
            Some(policy) => {
                if self
                    .checks
                    .iter()
                    .all(|check| policy.allows(check.action, &check.resource))
                {
                    Expectation::Allow
                } else {
                    Expectation::Deny
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(raw: &str) -> AccessPolicy {
        AccessPolicy::from_json_str(raw).unwrap()
    }

    #[test]
    fn allow_and_deny_precedence_matches_kernel_rules() {
        let policy = policy(
            r#"{"rules":[
                {"effect":"allow","actions":["data:read","catalog:read"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"events"}]},
                {"effect":"deny","actions":["data:read"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"secret"}]}
            ]}"#,
        );
        let events = Resource::table("scopedb", "public", "events");
        let other = Resource::table("scopedb", "public", "other");
        assert!(policy.allows(Action::DataRead, &events));
        assert!(!policy.allows(Action::DataWrite, &events));
        assert!(!policy.allows(Action::DataRead, &other));
        assert!(policy.allows(Action::CatalogRead, &events));
        assert!(!policy.allows(Action::CatalogRead, &other));
        assert!(!policy.allows(Action::DataRead, &Resource::Catalog));
    }

    #[test]
    fn deny_overrides_allow_and_containers_match_descendants() {
        let policy = policy(
            r#"{"rules":[
                {"effect":"allow","actions":["catalog:read"],"resources":[{"type":"catalog"}]},
                {"effect":"allow","actions":["data:read"],"resources":[{"type":"schema","database":"scopedb","name":"public"}]},
                {"effect":"deny","actions":["data:read"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"secret"}]}
            ]}"#,
        );
        assert!(policy.allows(Action::CatalogRead, &Resource::Catalog));
        assert!(policy.allows(Action::CatalogRead, &Resource::schema("scopedb", "system")));
        assert!(policy.allows(
            Action::DataRead,
            &Resource::table("scopedb", "public", "events")
        ));
        assert!(!policy.allows(
            Action::DataRead,
            &Resource::table("scopedb", "public", "secret")
        ));
        assert!(!policy.allows(
            Action::DataRead,
            &Resource::table("scopedb", "other", "events")
        ));
    }

    #[test]
    fn rejects_invalid_policy_shapes() {
        for invalid in [
            r#"[]"#,
            r#"{}"#,
            r#"{"rules":[],"extra":true}"#,
            r#"{"rules":[{"effect":"allow","actions":[],"resources":[{"type":"catalog"}]}]}"#,
            r#"{"rules":[{"effect":"allow","actions":["data:read"],"resources":[]}]}"#,
            r#"{"rules":[{"effect":"maybe","actions":["data:read"],"resources":[{"type":"catalog"}]}]}"#,
            r#"{"rules":[{"effect":"allow","actions":["*"],"resources":[{"type":"catalog"}]}]}"#,
            r#"{"rules":[{"effect":"allow","actions":["data:read"],"resources":[{"type":"database"}]}]}"#,
            r#"{"rules":[{"effect":"allow","actions":["data:read"],"resources":[{"type":"table","database":"d","schema":"s","name":"t","extra":"x"}]}]}"#,
        ] {
            assert!(AccessPolicy::from_json_str(invalid).is_err(), "{invalid}");
        }
        let empty = policy(r#"{"rules":[]}"#);
        assert!(!empty.allows(Action::DataRead, &Resource::Catalog));
    }

    #[test]
    fn expectations_follow_all_checks_and_policy_absence() {
        let requirement = Requirement::new([
            (
                Action::CatalogRead,
                Resource::table("scopedb", "public", "events"),
            ),
            (
                Action::CatalogWrite,
                Resource::table("scopedb", "public", "events"),
            ),
        ]);
        assert_eq!(requirement.expectation(None), Expectation::Any);
        assert_eq!(
            requirement.expectation(Some(&policy(
                r#"{"rules":[{"effect":"allow","actions":["catalog:read"],"resources":[{"type":"catalog"}]}]}"#
            ))),
            Expectation::Deny
        );
        assert_eq!(
            requirement.expectation(Some(&policy(
                r#"{"rules":[{"effect":"allow","actions":["catalog:read","catalog:write"],"resources":[{"type":"table","database":"scopedb","schema":"public","name":"events"}]}]}"#
            ))),
            Expectation::Allow
        );
        assert_eq!(
            Requirement::default().expectation(Some(&policy(r#"{"rules":[]}"#))),
            Expectation::Allow
        );
    }
}
