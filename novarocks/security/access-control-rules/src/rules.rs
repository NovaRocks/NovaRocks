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

use super::patterns::{ResourcePattern, compile_expanded};
use super::*;
use novarocks_java_pattern::{JavaPattern, Replacer, Template};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Level {
    None,
    Read,
    All,
    Owner,
}

#[derive(Default)]
pub(super) struct Identity {
    pub user: Option<JavaPattern>,
    pub group: Option<JavaPattern>,
    pub requires_role: bool,
}

impl Identity {
    fn matches(&self, subject: &AccessSubject) -> bool {
        // No enabled roles in this version. Even a wildcard role needs a role.
        !self.requires_role
            && self
                .user
                .as_ref()
                .is_none_or(|user| user.is_match(subject.user()))
            && self
                .group
                .as_ref()
                .is_none_or(|group| subject.groups().iter().any(|name| group.is_match(name)))
    }
}

#[derive(Default)]
pub(super) struct Selector {
    pub identity: Identity,
    pub catalog: ResourcePattern,
    pub schema: ResourcePattern,
    pub name: ResourcePattern,
}

struct Target<'a> {
    subject: &'a AccessSubject,
    catalog: &'a str,
}

impl Selector {
    // Discovery drops more specific selectors and considers all granting
    // rules. Ordinary checks below always stop at the first complete match.
    fn matches(
        &self,
        target: &Target<'_>,
        schema: Option<&str>,
        name: Option<&str>,
    ) -> AccessResult<bool> {
        let user = target.subject.user();
        if !self.identity.matches(target.subject) || !self.catalog.matches(user, target.catalog)? {
            return Ok(false);
        }
        if let Some(schema) = schema
            && !self.schema.matches(user, schema)?
        {
            return Ok(false);
        }
        if let Some(name) = name
            && !self.name.matches(user, name)?
        {
            return Ok(false);
        }
        Ok(true)
    }
}

pub(super) type Entries<T> = Vec<(Selector, T)>;

fn first<'a, T>(
    entries: &'a Entries<T>,
    target: &Target<'_>,
    schema: Option<&str>,
    name: Option<&str>,
) -> AccessResult<Option<&'a T>> {
    for (selector, grants) in entries {
        if selector.matches(target, schema, name)? {
            return Ok(Some(grants));
        }
    }
    Ok(None)
}

#[derive(Default)]
pub(super) struct TableGrants {
    pub filter: Option<PolicyExpression>,
    pub masks: ColumnMasks,
    pub privileges: Names,
    pub restricted: Names,
}

pub(super) struct QueryRule {
    pub identity: Identity,
    pub owner: Option<JavaPattern>,
    pub allow: Names,
}

pub(super) struct PrincipalRule {
    pub principal: JavaPattern,
    pub user: Option<JavaPattern>,
    pub extract: Option<Replacer>,
    pub allow: bool,
}

pub(super) enum Impersonation {
    Direct(JavaPattern),
    Substitute(JavaPattern, Template),
}

#[derive(Default)]
pub(super) struct Rules {
    pub system: bool,
    pub catalogs: Entries<Level>,
    pub schemas: Entries<bool>,
    pub tables: Entries<TableGrants>,
    pub functions: Entries<Names>,
    pub procedures: Entries<Names>,
    pub properties: Entries<bool>,
    pub system_properties: Entries<bool>,
    pub queries: Option<Vec<QueryRule>>,
    pub information: Vec<(Identity, Names)>,
    pub principals: Option<Vec<PrincipalRule>>,
    pub impersonation: Option<Vec<(bool, Impersonation, bool)>>,
    pub authorization: Vec<(Identity, Option<JavaPattern>, bool)>,
}

impl Rules {
    fn level(&self, target: &Target<'_>) -> AccessResult<Level> {
        if !self.system {
            return Ok(Level::All);
        }
        Ok(first(&self.catalogs, target, None, None)?
            .copied()
            .unwrap_or(Level::None))
    }

    fn may_set_user(&self, principal: &str, user: &str) -> bool {
        let Some(rules) = &self.principals else {
            return true;
        };
        for rule in rules {
            if rule.principal.is_match(principal)
                && (rule
                    .user
                    .as_ref()
                    .is_some_and(|pattern| pattern.is_match(user))
                    || rule
                        .extract
                        .as_ref()
                        .is_some_and(|replacement| replacement.replace_all(principal) == user))
            {
                return rule.allow;
            }
        }
        false
    }

    fn may_impersonate(&self, subject: &AccessSubject, user: &str) -> AccessResult<bool> {
        let Some(rules) = &self.impersonation else {
            return Ok(self.principals.is_some());
        };
        for (requires_role, matcher, allow) in rules {
            if *requires_role {
                continue;
            }
            let matches = match matcher {
                Impersonation::Direct(target) => target.is_match(user),
                Impersonation::Substitute(original, target) => {
                    let Some(captures) = original.captures(subject.user()) else {
                        continue;
                    };
                    compile_expanded(&target.expand(&captures))?.is_match(user)
                }
            };
            if matches {
                return Ok(*allow);
            }
        }
        Ok(false)
    }

    fn query(&self, subject: &AccessSubject, owner: Option<&str>, mode: &str) -> bool {
        self.queries.as_ref().is_none_or(|rules| {
            rules
                .iter()
                .find(|rule| {
                    rule.identity.matches(subject)
                        && rule
                            .owner
                            .as_ref()
                            .is_none_or(|pattern| owner.is_some_and(|name| pattern.is_match(name)))
                })
                .is_some_and(|rule| rule.allow.contains(mode))
        })
    }

    pub fn view_query(&self, subject: &AccessSubject, owner: &str) -> bool {
        self.query(subject, Some(owner), "VIEW")
    }

    pub fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult {
        use SystemAction::*;
        let allowed = match action {
            SetUser { principal, user } => self.may_set_user(principal, user),
            Impersonate(user) => self.may_impersonate(subject, user)?,
            ExecuteQuery(_) => self.query(subject, None, "EXECUTE"),
            ViewQueryOwnedBy(owner) => self.view_query(subject, owner),
            KillQueryOwnedBy(owner) => self.query(subject, Some(owner), "KILL"),
            ReadSystemInformation | WriteSystemInformation => self
                .information
                .iter()
                .find(|(identity, _)| identity.matches(subject))
                .is_some_and(|(_, rights)| {
                    rights.contains(if matches!(action, ReadSystemInformation) {
                        "READ"
                    } else {
                        "WRITE"
                    })
                }),
            SetSystemSessionProperty(property) => {
                first(
                    &self.system_properties,
                    &Target {
                        subject,
                        catalog: "",
                    },
                    None,
                    Some(property),
                )? == Some(&true)
            }
            AccessCatalog(catalog) => self.level(&Target { subject, catalog })? >= Level::Read,
            CreateCatalog(catalog) | DropCatalog(catalog) => {
                self.level(&Target { subject, catalog })? >= Level::Owner
            }
        };
        permit_system(allowed, action)
    }

    fn discover(&self, target: &Target<'_>, schema: Option<&str>) -> AccessResult<bool> {
        let level = self.level(target)?;
        if level < Level::Read {
            return Ok(false);
        }
        if schema.is_none() && level == Level::Owner {
            return Ok(true);
        }
        let grants = self
            .schemas
            .iter()
            .filter(|(_, owner)| *owner)
            .map(|(s, _)| s)
            .chain(
                self.tables
                    .iter()
                    .filter(|(_, t)| !t.privileges.is_empty())
                    .map(|(s, _)| s),
            )
            .chain(
                self.functions
                    .iter()
                    .chain(&self.procedures)
                    .filter(|(_, p)| !p.is_empty())
                    .map(|(s, _)| s),
            )
            .chain(
                self.properties
                    .iter()
                    .filter(|(_, allow)| schema.is_none() && *allow)
                    .map(|(s, _)| s),
            );
        for selector in grants {
            if selector.matches(target, schema, None)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn visible_catalog(&self, subject: &AccessSubject, catalog: &str) -> AccessResult<bool> {
        self.discover(&Target { subject, catalog }, None)
    }
    pub fn visible_schema(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        schema: &str,
    ) -> AccessResult<bool> {
        self.discover(&Target { subject, catalog }, Some(schema))
    }

    fn owner(&self, target: &Target<'_>, schema: &str) -> AccessResult<bool> {
        Ok(self.level(target)? >= Level::All
            && first(&self.schemas, target, Some(schema), None)? == Some(&true))
    }

    fn grants(&self, target: &Target<'_>, table: &TableName) -> AccessResult<Option<&TableGrants>> {
        first(
            &self.tables,
            target,
            Some(&table.schema),
            Some(&table.table),
        )
    }

    pub fn policies(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
    ) -> AccessResult<Option<&TableGrants>> {
        if table.schema == "information_schema" {
            return Ok(None);
        }
        self.grants(&Target { subject, catalog }, table)
    }

    fn table_permitted(
        &self,
        target: &Target<'_>,
        table: &TableName,
        privilege: Option<&str>,
    ) -> AccessResult<bool> {
        let level = if privilege.is_none() {
            Level::Read
        } else {
            Level::All
        };
        Ok(self.level(target)? >= level
            && (table.schema == "information_schema"
                || self.grants(target, table)?.is_some_and(|t| {
                    privilege.map_or_else(|| !t.privileges.is_empty(), |p| t.privileges.contains(p))
                })))
    }

    fn select(
        &self,
        target: &Target<'_>,
        table: &TableName,
        columns: &Names,
        delegated: bool,
    ) -> AccessResult<bool> {
        let level = if delegated { Level::All } else { Level::Read };
        Ok(self.level(target)? >= level
            && (table.schema == "information_schema"
                || self.grants(target, table)?.is_some_and(|t| {
                    (t.privileges.contains("GRANT_SELECT")
                        || (!delegated && t.privileges.contains("SELECT")))
                        && columns.is_disjoint(&t.restricted)
                })))
    }

    pub fn visible_table(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
    ) -> AccessResult<bool> {
        let target = Target { subject, catalog };
        Ok(self.owner(&target, &table.schema)? || self.table_permitted(&target, table, None)?)
    }

    pub fn filter_columns(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
        columns: &mut Names,
    ) -> AccessResult {
        let target = Target { subject, catalog };
        if self.level(&target)? < Level::Read {
            columns.clear();
            return Ok(());
        }
        if table.schema == "information_schema" {
            return Ok(());
        }
        let Some(grants) = self
            .grants(&target, table)?
            .filter(|g| !g.privileges.is_empty())
        else {
            columns.clear();
            return Ok(());
        };
        // Connector FILE treats GRANT_SELECT as a non-SELECT privilege for
        // listing names. Both policies still enforce restrictions on reads.
        if grants
            .privileges
            .iter()
            .all(|p| p == "SELECT" || (self.system && p == "GRANT_SELECT"))
        {
            columns.retain(|name| !grants.restricted.contains(name));
        }
        Ok(())
    }

    fn execute(
        &self,
        entries: &Entries<Names>,
        target: &Target<'_>,
        schema: &str,
        name: &str,
        delegated: bool,
    ) -> AccessResult<bool> {
        Ok(self.level(target)? >= Level::Read
            && first(entries, target, Some(schema), Some(name))?.is_some_and(|p| {
                p.contains("GRANT_EXECUTE") || (!delegated && p.contains("EXECUTE"))
            }))
    }

    pub fn check_catalog(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        use CatalogAction::*;
        let target = Target { subject, catalog };
        let owns = |table: &TableName| self.table_permitted(&target, table, Some("OWNERSHIP"));
        let allowed = match action {
            ShowBranches(_)
            | CreateBranch { .. }
            | DropBranch { .. }
            | FastForwardBranch { .. }
                if self.system =>
            {
                return Err(AccessError::NotSupported(
                    "Branch management is not supported by file system access control".into(),
                ));
            }
            SetCatalogSessionProperty(name) => {
                self.level(&target)? >= Level::Read
                    && first(&self.properties, &target, None, Some(name))? == Some(&true)
            }
            ShowSchemas => !self.system || self.visible_catalog(subject, catalog)?,
            ShowTables(schema) => self.visible_schema(subject, catalog, schema)?,
            ShowColumns(table) | ShowBranches(table) => {
                self.table_permitted(&target, table, None)?
            }
            CreateSchema(schema) | DropSchema(schema) | ShowCreateSchema(schema) => {
                self.owner(&target, schema)?
            }
            RenameSchema { from, to } => self.owner(&target, from)? && self.owner(&target, to)?,
            RenameTable { from, to }
            | RenameView { from, to }
            | RenameMaterializedView { from, to } => owns(from)? && owns(to)?,
            SelectFromColumns { table, columns, .. } => {
                self.select(&target, table, columns, false)?
            }
            CreateViewWithSelectFromColumns { table, columns, .. } => {
                self.select(&target, table, columns, true)?
            }
            InsertIntoTable { table, .. } => {
                self.table_permitted(&target, table, Some("INSERT"))?
            }
            DeleteFromTable { table, .. } | TruncateTable(table) => {
                self.table_permitted(&target, table, Some("DELETE"))?
            }
            UpdateTableColumns { table, .. } | RefreshMaterializedView(table) => {
                self.table_permitted(&target, table, Some("UPDATE"))?
            }
            SetViewAuthorization { view, user }
            | SetMaterializedViewAuthorization { view, user } => {
                owns(view)?
                    && self
                        .authorization
                        .iter()
                        .find(|(identity, target, _)| {
                            identity.matches(subject)
                                && target.as_ref().is_some_and(|p| p.is_match(user))
                        })
                        .is_some_and(|(_, _, allow)| *allow)
            }
            ExecuteProcedure { schema, procedure } => {
                self.execute(&self.procedures, &target, schema, procedure, false)?
            }
            ExecuteFunction { schema, function } => {
                self.execute(&self.functions, &target, schema, function, false)?
            }
            CreateViewWithExecuteFunction { schema, function } => {
                self.execute(&self.functions, &target, schema, function, true)?
            }
            ExecuteTableProcedure { .. } => true,
            ShowCreateTable(table)
            | CreateTable(table)
            | DropTable(table)
            | SetTableProperties(table)
            | SetTableComment(table)
            | SetColumnComment(table)
            | AddColumn(table)
            | AlterColumn(table)
            | DropColumn(table)
            | RenameColumn(table)
            | CreateView(table)
            | DropView(table)
            | SetViewComment(table)
            | CreateMaterializedView(table)
            | DropMaterializedView(table)
            | SetMaterializedViewProperties(table)
            | CreateBranch { table, .. }
            | DropBranch { table, .. }
            | FastForwardBranch { table, .. } => owns(table)?,
        };
        permit_catalog(allowed, subject, catalog, action)
    }
}
