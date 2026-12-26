// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Consume exactly the fields supported by each Trino rule. Unknown fields
//! (including row filters, masks and their environments) must never be
//! ignored: dropping a condition can turn a deny into an allow.
use super::patterns::{ResourcePattern, compile};
use super::rules::*;
use super::{ColumnMasks, Names, PolicyExpression};
use novarocks_java_pattern::{JavaPattern, Replacer, Template, TemplateError};
use serde_json::{Map, Value};

type Parsed<T> = Result<T, &'static str>;
const INVALID: &str = "Invalid authorization rule";
const TABLE: &[&str] = &[
    "SELECT",
    "GRANT_SELECT",
    "INSERT",
    "DELETE",
    "UPDATE",
    "OWNERSHIP",
];
const EXECUTE: &[&str] = &["EXECUTE", "GRANT_EXECUTE"];
const FUNCTION: &[&str] = &["EXECUTE", "GRANT_EXECUTE", "OWNERSHIP"];

struct Fields(Map<String, Value>);

impl Fields {
    fn new(value: Value) -> Parsed<Self> {
        match value {
            Value::Object(map) => Ok(Self(map)),
            _ => Err("Authorization rules must be objects"),
        }
    }

    fn finish(self) -> Parsed<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err("Unsupported authorization field")
        }
    }

    fn alias(&mut self, key: &str, alias: &str) -> Parsed<()> {
        if let Some(value) = self.0.remove(alias)
            && self.0.insert(key.into(), value).is_some()
        {
            return Err("Duplicate authorization field");
        }
        Ok(())
    }

    fn string(&mut self, key: &str) -> Parsed<Option<String>> {
        self.0
            .remove(key)
            .map(|v| match v {
                Value::String(text) => Ok(text),
                _ => Err(INVALID),
            })
            .transpose()
    }

    fn pattern(&mut self, key: &str) -> Parsed<Option<JavaPattern>> {
        self.string(key)?.map(|s| compile(&s)).transpose()
    }

    fn resource(&mut self, key: &str) -> Parsed<ResourcePattern> {
        Ok(self
            .string(key)?
            .map(|s| ResourcePattern::parse(&s))
            .transpose()?
            .unwrap_or_default())
    }

    fn boolean(&mut self, key: &str, default: bool) -> Parsed<bool> {
        self.0
            .remove(key)
            .map_or(Ok(default), |v| v.as_bool().ok_or(INVALID))
    }

    fn list<T>(
        &mut self,
        key: &str,
        mut parse: impl FnMut(&mut Fields) -> Parsed<T>,
    ) -> Parsed<Option<Vec<T>>> {
        let Some(value) = self.0.remove(key) else {
            return Ok(None);
        };
        let Value::Array(entries) = value else {
            return Err(INVALID);
        };
        entries
            .into_iter()
            .map(|entry| {
                let mut fields = Fields::new(entry)?;
                let parsed = parse(&mut fields)?;
                fields.finish()?;
                Ok(parsed)
            })
            .collect::<Parsed<Vec<T>>>()
            .map(Some)
    }

    fn rights(&mut self, key: &str, known: &[&str]) -> Parsed<Names> {
        let Some(Value::Array(items)) = self.0.remove(key) else {
            return Err("Missing authorization grants");
        };
        items
            .into_iter()
            .map(|value| {
                let Value::String(mut grant) = value else {
                    return Err(INVALID);
                };
                if key == "allow" {
                    grant.make_ascii_uppercase();
                }
                if !known.contains(&grant.as_str()) {
                    return Err("Unsupported authorization grant");
                }
                Ok(grant)
            })
            .collect()
    }

    fn identity(&mut self, system: bool) -> Parsed<Identity> {
        Ok(Identity {
            user: self.pattern("user")?,
            group: self.pattern("group")?,
            requires_role: system && self.pattern("role")?.is_some(),
        })
    }

    fn selector(&mut self, system: bool, schema: bool) -> Parsed<Selector> {
        Ok(Selector {
            identity: self.identity(system)?,
            catalog: if system {
                self.resource("catalog")?
            } else {
                ResourcePattern::Any
            },
            schema: if schema {
                self.resource("schema")?
            } else {
                ResourcePattern::Any
            },
            name: ResourcePattern::Any,
        })
    }

    fn expression(&mut self, key: &str, environment: &str) -> Parsed<Option<PolicyExpression>> {
        let sql = self.string(key)?;
        let environment_user = match self.0.remove(environment) {
            None => None,
            Some(value) => {
                let mut fields = Fields::new(value)?;
                let user = fields.string("user")?;
                fields.finish()?;
                user
            }
        };
        Ok(sql.map(|sql| PolicyExpression {
            sql,
            environment_user,
        }))
    }

    fn table(&mut self, system: bool, policies: bool) -> Parsed<(Selector, TableGrants)> {
        let mut selector = self.selector(system, true)?;
        selector.name = self.resource("table")?;
        let privileges = self.rights("privileges", TABLE)?;
        let filter = if policies {
            self.expression("filter", "filter_environment")?
        } else {
            None
        };
        let mut masks = ColumnMasks::new();
        let mut restricted = Names::new();
        let mut seen = Names::new();
        self.list("columns", |column| {
            let name = column.string("name")?.ok_or(INVALID)?;
            if !seen.insert(name.clone()) {
                return Err("Duplicate column constraint");
            }
            if policies && let Some(mask) = column.expression("mask", "mask_environment")? {
                masks.insert(name.clone(), mask);
            }
            if !column.boolean("allow", true)? {
                restricted.insert(name);
            }
            Ok(())
        })?;
        Ok((
            selector,
            TableGrants {
                privileges,
                restricted,
                filter,
                masks,
            },
        ))
    }

    fn routines(&mut self, system: bool, function: bool) -> Parsed<Entries<Names>> {
        let (section, key, allowed) = if function {
            ("functions", "function", FUNCTION)
        } else {
            ("procedures", "procedure", EXECUTE)
        };
        let parsed = self.list(section, |row| {
            let mut selector = row.selector(system, true)?;
            selector.name = row
                .pattern(key)?
                .map(ResourcePattern::Fixed)
                .unwrap_or_default();
            if function {
                row.alias("function_kinds", "functionKinds")?;
                if let Some(value) = row.0.remove("function_kinds")
                    && !value.as_array().is_some_and(Vec::is_empty)
                {
                    return Err("Unsupported authorization function kinds");
                }
            }
            Ok((selector, row.rights("privileges", allowed)?))
        })?;
        if let Some(entries) = parsed {
            return Ok(entries);
        }
        if !system {
            return Ok(Vec::new());
        }
        Ok(vec![(
            Selector {
                catalog: ResourcePattern::parse("system")?,
                schema: ResourcePattern::parse("builtin")?,
                ..Selector::default()
            },
            names(EXECUTE),
        )])
    }

    fn properties(&mut self, key: &str, system: bool, catalog: bool) -> Parsed<Entries<bool>> {
        Ok(self
            .list(key, |row| {
                let mut selector = Selector {
                    identity: row.identity(system)?,
                    name: row
                        .pattern("property")?
                        .map(ResourcePattern::Fixed)
                        .unwrap_or_default(),
                    ..Selector::default()
                };
                if catalog {
                    selector.catalog = row.resource("catalog")?;
                }
                Ok((selector, row.boolean("allow", false)?))
            })?
            .unwrap_or_else(|| vec![(Selector::default(), true)]))
    }

    fn principal(&mut self) -> Parsed<PrincipalRule> {
        let principal = self.pattern("principal")?.ok_or(INVALID)?;
        let user = self.pattern("user")?;
        let extract = self
            .string("principal_to_user")?
            .map(|text| Replacer::new(&principal, &text).map_err(template_error))
            .transpose()?;
        if user.is_none() && extract.is_none() {
            return Err("Missing principal mapping");
        }
        Ok(PrincipalRule {
            principal,
            user,
            extract,
            allow: self.boolean("allow", false)?,
        })
    }

    fn impersonation(&mut self) -> Parsed<(bool, Impersonation, bool)> {
        self.alias("original_user", "originalUser")?;
        self.alias("new_user", "newUser")?;
        let requires_role = self.pattern("original_role")?.is_some();
        let target = self.string("new_user")?.ok_or(INVALID)?;
        let matcher = if let Some(original) = self.pattern("original_user")? {
            let template = Template::parse(&target, &original).map_err(template_error)?;
            compile(&before_substitution(&target)?)?;
            // Check the shape once, because every request fills in its own text.
            compile(&template.expand_with("x"))?;
            Impersonation::Substitute(original, template)
        } else {
            Impersonation::Direct(compile(&target)?)
        };
        Ok((requires_role, matcher, self.boolean("allow", true)?))
    }

    fn authorization(&mut self, system: bool) -> Parsed<(Identity, Option<JavaPattern>, bool)> {
        self.alias("original_user", "originalUser")?;
        self.alias("original_group", "originalGroup")?;
        self.alias("original_role", "originalRole")?;
        self.alias("new_user", "newUser")?;
        self.alias("new_role", "newRole")?;
        let identity = Identity {
            user: self.pattern("original_user")?,
            group: self.pattern("original_group")?,
            requires_role: system && self.pattern("original_role")?.is_some(),
        };
        let user = self.pattern("new_user")?;
        let role = system && self.pattern("new_role")?.is_some();
        if user.is_none() && !role {
            return Err("Missing authorization target");
        }
        Ok((identity, user, self.boolean("allow", true)?))
    }

    fn catalog(&mut self) -> Parsed<(Selector, Level)> {
        let access = match self.0.remove("allow") {
            Some(Value::Bool(true)) => Level::All,
            Some(Value::Bool(false)) => Level::None,
            Some(Value::String(text)) => match text.to_ascii_lowercase().as_str() {
                "none" => Level::None,
                "read-only" => Level::Read,
                "all" => Level::All,
                "owner" => Level::Owner,
                _ => return Err(INVALID),
            },
            _ => return Err(INVALID),
        };
        Ok((self.selector(true, false)?, access))
    }

    fn query(&mut self) -> Parsed<QueryRule> {
        let identity = self.identity(true)?;
        let owner = self.pattern("queryOwner")?;
        let allow = self.rights("allow", &["EXECUTE", "VIEW", "KILL"])?;
        if owner.is_some() && allow.contains("EXECUTE") {
            return Err("queryOwner cannot be combined with execute");
        }
        Ok(QueryRule {
            identity,
            owner,
            allow,
        })
    }
}

/// Trino reads `new_user` as an expression before it fills in the groups, so
/// the text has to be legal there too. `$` is an anchor in that reading, and
/// a literal character has the same syntax around it.
fn before_substitution(text: &str) -> Parsed<String> {
    let mut output = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match (c, chars.peek()) {
            ('$', Some('{')) => return Err("new_user can only refer to groups by number"),
            ('$', _) => output.push('\\'),
            _ => {}
        }
        output.push(c);
        if c == '\\' {
            output.extend(chars.next());
        }
    }
    Ok(output)
}

fn template_error(error: TemplateError) -> &'static str {
    error.error().reason
}

fn names(values: &[&str]) -> Names {
    values.iter().map(|v| (*v).to_owned()).collect()
}

pub(super) fn parse(value: &Value, system: bool) -> Parsed<Rules> {
    let mut root = Fields::new(value.clone())?;
    let mut rules = Rules {
        system,
        schemas: root
            .list("schemas", |row| {
                Ok((row.selector(system, true)?, row.boolean("owner", false)?))
            })?
            .unwrap_or_else(|| vec![(Selector::default(), true)]),
        tables: root
            .list("tables", |row| row.table(system, false))?
            .unwrap_or_else(|| {
                vec![(
                    Selector::default(),
                    TableGrants {
                        privileges: names(TABLE),
                        ..TableGrants::default()
                    },
                )]
            }),
        functions: root.routines(system, true)?,
        procedures: root.routines(system, false)?,
        authorization: root
            .list("authorization", |row| row.authorization(system))?
            .unwrap_or_default(),
        ..Rules::default()
    };
    if system {
        rules.catalogs = match root.list("catalogs", Fields::catalog)? {
            None => vec![(Selector::default(), Level::All)],
            Some(mut catalogs) => {
                catalogs.push((
                    Selector {
                        identity: Identity {
                            user: Some(compile(".*")?),
                            ..Identity::default()
                        },
                        catalog: ResourcePattern::parse("system")?,
                        ..Selector::default()
                    },
                    Level::All,
                ));
                catalogs
            }
        };
        rules.principals = root.list("principals", Fields::principal)?;
        rules.impersonation = root.list("impersonation", Fields::impersonation)?;
        rules.queries = root.list("queries", Fields::query)?;
        rules.information = root
            .list("system_information", |row| {
                Ok((
                    Identity {
                        user: row.pattern("user")?,
                        requires_role: row.pattern("role")?.is_some(),
                        group: None,
                    },
                    row.rights("allow", &["READ", "WRITE"])?,
                ))
            })?
            .unwrap_or_default();
        rules.system_properties = root.properties("system_session_properties", true, false)?;
        rules.properties = root.properties("catalog_session_properties", true, true)?;
    } else {
        root.alias("session_properties", "sessionProperties")?;
        rules.properties = root.properties("session_properties", false, false)?;
    }
    root.finish()?;
    Ok(rules)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn grants(value: Value) -> Parsed<TableGrants> {
        let mut fields = Fields::new(value)?;
        let (_, grants) = fields.table(true, true)?;
        fields.finish()?;
        Ok(grants)
    }

    #[test]
    fn expressions_keep_the_original_sql_and_optional_identity() {
        let table = grants(json!({
            "privileges": ["SELECT"],
            "filter": "region = 'east'",
            "filter_environment": {"user": "reader"},
            "columns": [
                {"name":"id","mask":"NULL","mask_environment":{}},
                {"name":"region","allow":false,"mask_environment":{"user":"reader"}}
            ]
        }))
        .unwrap();
        let filter = table.filter.unwrap();
        assert_eq!(filter.sql, "region = 'east'");
        assert_eq!(filter.environment_user.as_deref(), Some("reader"));
        assert_eq!(table.masks.len(), 1);
        assert_eq!(table.masks["id"].sql, "NULL");
        assert_eq!(table.masks["id"].environment_user, None);
        assert!(table.restricted.contains("region"));
        for invalid in [
            json!({"privileges":[],"filter":true}),
            json!({"privileges":[],"filter_environment":{"other":"x"}}),
            json!({"privileges":[],"columns":[{"name":"x","mask_environment":{"user":1}}]}),
            json!({"privileges":[],"columns":[{"name":"x","mask":0}]}),
        ] {
            assert!(grants(invalid).is_err());
        }
    }
}
