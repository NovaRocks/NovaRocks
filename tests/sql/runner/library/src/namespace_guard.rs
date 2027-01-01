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

//! Case namespace ownership and exact REST fixture bindings.
use crate::types::{ConnectionConfig, IcebergViewFixtureTarget};
use anyhow::{Context, Result, ensure};
use novarocks_sql_parser::ast::{
    Expr, LiteralKind, ObjectName, Relation, TrinoCreateCatalog, TrinoStatement,
};
use novarocks_sql_parser::parser;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone, Debug)]
pub(crate) enum Catalog {
    Rest(String),
    ReadyDataset,
    Other,
}

#[derive(Debug)]
pub(crate) enum PreparedTrinoNamespace {
    None,
    RejectedSyntax,
    CatalogCreated(String, Catalog),
    CatalogDropped(String),
}

fn fixture_catalog(value: &TrinoCreateCatalog) -> Result<Catalog> {
    if !value.connector_name.value.eq_ignore_ascii_case("iceberg") {
        return Ok(Catalog::Other);
    }
    let mut properties = BTreeMap::new();
    for property in &value.properties {
        let key = property.name.value.to_ascii_lowercase();
        if !matches!(
            key.as_str(),
            "iceberg.catalog.type" | "uri" | "iceberg.catalog.uri"
        ) {
            continue;
        }
        let Some(Expr::Literal(literal)) = &property.value else {
            anyhow::bail!("fixture catalog ownership requires a literal {key}");
        };
        let LiteralKind::String(interpreted) = &literal.kind else {
            anyhow::bail!("fixture catalog ownership requires a string {key}");
        };
        ensure!(
            properties.insert(key, interpreted).is_none(),
            "fixture catalog repeats an ownership property"
        );
    }
    // The connector's two accepted aliases have ordered precedence.
    match properties
        .get("iceberg.catalog.type")
        .map(|kind| kind.to_ascii_lowercase())
        .as_deref()
    {
        Some("rest") => Ok(Catalog::Rest(
            properties
                .get("uri")
                .or_else(|| properties.get("iceberg.catalog.uri"))
                .context("REST catalog omitted exact URI")?
                .trim_end_matches('/')
                .to_owned(),
        )),
        _ => Ok(Catalog::Other),
    }
}

#[derive(Clone, Default, Debug)]
pub(crate) struct CatalogFacts(
    Arc<Mutex<BTreeMap<String, Catalog>>>,
    Arc<Mutex<BTreeMap<String, String>>>,
);
impl CatalogFacts {
    pub(crate) fn bind_preconfigured(&self, name: &str, fact: Catalog) -> Result<()> {
        let mut catalogs = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL catalog facts lock poisoned"))?;
        ensure!(
            !catalogs.contains_key(name),
            "fixture catalog {name} was bound more than once"
        );
        catalogs.insert(name.to_owned(), fact);
        Ok(())
    }

    pub fn bind_fixture_rest(&self, origins: &[&str]) -> Result<()> {
        for origin in origins {
            self.bind_physical_origin(origin, origin)?;
        }
        Ok(())
    }
    fn bind_physical_origin(&self, origin: &str, physical: &str) -> Result<()> {
        let origin = origin.trim_end_matches('/');
        let physical = physical.trim_end_matches('/');
        ensure!(
            !origin.is_empty() && !physical.is_empty(),
            "owned REST endpoint is empty"
        );
        let mut facts = self
            .1
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL REST owner facts lock poisoned"))?;
        ensure!(
            facts.get(origin).is_none_or(|prior| prior == physical),
            "owned REST endpoint changed its physical catalog"
        );
        facts.insert(origin.to_string(), physical.to_string());
        Ok(())
    }
    pub fn bind_owned_proxy_alias(&self, alias: &str, downstream: &str) -> Result<()> {
        let physical = self
            .physical_origin(downstream)?
            .context("owned REST proxy downstream has no fixture binding")?;
        self.bind_physical_origin(alias, &physical)
    }
    fn physical_origin(&self, origin: &str) -> Result<Option<String>> {
        Ok(self
            .1
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL REST owner facts lock poisoned"))?
            .get(origin.trim_end_matches('/'))
            .cloned())
    }

    /// Installed writable catalogs keyed by the physical REST they reach.
    /// A transient SQL-created alias and a READY-only catalog do not acquire
    /// cleanup authority over an otherwise unselected physical service.
    pub(crate) fn cleanup_catalogs(&self, installed: &[&str]) -> Result<BTreeMap<String, String>> {
        let catalogs = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL catalog facts lock poisoned"))?;
        let mut by_origin = BTreeMap::new();
        for &name in installed {
            if let Some(Catalog::Rest(origin)) = catalogs.get(name)
                && let Some(physical) = self.physical_origin(origin)?
            {
                by_origin.entry(physical).or_insert_with(|| name.to_owned());
            }
        }
        Ok(by_origin)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct NamespaceGuard {
    run_id: String,
    facts: CatalogFacts,
    catalog: Option<String>,
    namespace: Option<String>,
    read_only: bool,
    case_scope: Option<BTreeSet<(String, String)>>,
    add_files_targets: BTreeSet<(String, String, String)>,
    local_views: BTreeSet<(String, String, crate::suite_manifest::LocalViewOperation)>,
    deadline: Option<Instant>,
}
impl NamespaceGuard {
    pub fn new(run_id: &str, facts: CatalogFacts, conn: &ConnectionConfig) -> Self {
        Self {
            run_id: run_id.to_owned(),
            facts,
            catalog: conn.catalog.clone(),
            namespace: conn.db.clone(),
            read_only: false,
            case_scope: None,
            add_files_targets: BTreeSet::new(),
            local_views: BTreeSet::new(),
            deadline: None,
        }
    }
    pub(crate) fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    pub(crate) fn with_case_scope(mut self, owned: BTreeSet<(String, String)>) -> Self {
        self.case_scope = Some(owned);
        self
    }
    pub(crate) fn has_case_scope(&self) -> bool {
        self.case_scope.is_some()
    }

    pub(crate) fn with_add_files_targets(
        mut self,
        targets: BTreeSet<(String, String, String)>,
    ) -> Self {
        self.add_files_targets = targets;
        self
    }

    pub(crate) fn with_local_views(
        mut self,
        targets: BTreeSet<(String, String, crate::suite_manifest::LocalViewOperation)>,
    ) -> Self {
        self.local_views = targets;
        self
    }

    fn owns_local_view(
        &self,
        name: &ObjectName,
        operation: crate::suite_manifest::LocalViewOperation,
    ) -> Result<bool> {
        Ok(self
            .target(name, false)?
            .is_some_and(|(catalog, schema, view)| {
                catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG
                    && view
                        .is_some_and(|view| self.local_views.contains(&(schema, view, operation)))
            }))
    }

    fn require_case_scope(&self, catalog: &str, schema: &str) -> Result<()> {
        if let Some(owned) = &self.case_scope {
            ensure!(
                owned.contains(&(catalog.to_owned(), schema.to_owned())),
                "case does not own catalog schema {catalog}.{schema}"
            );
        }
        Ok(())
    }
    pub(crate) fn require_case_cleanup(
        &self,
        connection: &ConnectionConfig,
        schema: &str,
    ) -> Result<()> {
        if self.case_scope.is_some() {
            ensure!(
                self.deadline
                    .is_none_or(|deadline| Instant::now() < deadline),
                "original SQL namespace clock expired"
            );
            let catalog = self
                .catalog
                .as_deref()
                .context("case cleanup requires an exact bound catalog")?;
            ensure!(
                connection.catalog.as_deref() == Some(catalog),
                "case cleanup connection differs from its bound catalog"
            );
            self.require_case_scope(catalog, schema)?;
            self.require_writable_catalog(catalog, schema)?;
        }
        Ok(())
    }
    pub fn for_cleanup(&self, deadline: Instant) -> Self {
        let mut guard = self.clone();
        guard.deadline = Some(deadline);
        guard
    }
    pub fn set_session_context(&mut self, catalog: Option<String>, schema: Option<String>) {
        self.catalog = catalog;
        self.namespace = schema;
    }
    fn catalog_fact(&self, name: &str) -> Result<Option<Catalog>> {
        Ok(self
            .facts
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL catalog facts lock poisoned"))?
            .get(name)
            .cloned())
    }
    fn target(
        &self,
        name: &ObjectName,
        database: bool,
    ) -> Result<Option<(String, String, Option<String>)>> {
        let parts = name
            .parts
            .iter()
            .map(|i| i.value.clone())
            .collect::<Vec<_>>();
        ensure!(
            (1..=if database { 2 } else { 3 }).contains(&parts.len()),
            "unproven qualification for guarded SQL object"
        );
        Ok(match (database, parts.as_slice()) {
            (true, [catalog, namespace]) => Some((catalog.clone(), namespace.clone(), None)),
            (true, [namespace]) => self
                .catalog
                .clone()
                .map(|catalog| (catalog, namespace.clone(), None)),
            (false, [catalog, namespace, table]) => {
                Some((catalog.clone(), namespace.clone(), Some(table.clone())))
            }
            (false, [namespace, table]) => self
                .catalog
                .clone()
                .map(|catalog| (catalog, namespace.clone(), Some(table.clone()))),
            (false, [table]) => self
                .catalog
                .clone()
                .zip(self.namespace.clone())
                .map(|(catalog, namespace)| (catalog, namespace, Some(table.clone()))),
            _ => None,
        })
    }
    fn owned(&self, namespace: &str) -> bool {
        namespace
            .strip_prefix(&format!("{}_", self.run_id))
            .is_some_and(|purpose| {
                namespace.len() <= 63
                    && (1..=5).contains(&purpose.len())
                    && purpose.as_bytes()[0].is_ascii_lowercase()
                    && purpose
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
    }
    fn ensure_write(&self, name: &ObjectName, database: bool) -> Result<()> {
        let Some((catalog, namespace, _)) = self.target(name, database)? else {
            ensure!(
                self.case_scope.is_none(),
                "case write requires an exact bound catalog and schema"
            );
            return Ok(());
        };
        self.require_case_scope(&catalog, &namespace)?;
        self.require_writable_catalog(&catalog, &namespace)
    }

    fn require_writable_catalog(&self, catalog: &str, namespace: &str) -> Result<()> {
        match self.catalog_fact(catalog)? {
            Some(Catalog::ReadyDataset) => anyhow::bail!("prepared benchmark catalog is read-only"),
            Some(Catalog::Rest(_)) => {
                ensure!(
                    self.owned(namespace),
                    "shared REST write requires an exact namespace of the admitted run"
                );
            }
            _ => {}
        }
        Ok(())
    }
    pub(crate) fn prepare_trino(
        &self,
        sql: &str,
        enrolled_syntax_negative: bool,
    ) -> Result<PreparedTrinoNamespace> {
        ensure!(
            self.deadline
                .is_none_or(|deadline| Instant::now() < deadline),
            "original SQL namespace clock expired"
        );
        let parsed = match parser::parse_statement(sql) {
            Ok(parsed) => parsed,
            Err(
                novarocks_sql_parser::ParserError::Lex(_)
                | novarocks_sql_parser::ParserError::Parse(_),
            ) if enrolled_syntax_negative && !self.read_only => {
                return Ok(PreparedTrinoNamespace::RejectedSyntax);
            }
            Err(error) => return Err(error).context("prove guarded SQL namespace ownership"),
        };
        if self.read_only {
            use crate::session::replay::Effect;
            ensure!(
                Effect::of_parsed(&parsed) == Effect::ReadOnly,
                "prepared Hive input only permits read-only SQL"
            );
        }
        self.prepare_statement(&parsed)
    }

    fn prepare_statement(&self, parsed: &TrinoStatement) -> Result<PreparedTrinoNamespace> {
        use crate::suite_manifest::LocalViewOperation;
        use TrinoStatement::*;
        let (name, database) = match parsed {
            CreateCatalog(value) => {
                let name = novarocks_catalog_types::naming::normalize_identifier(
                    &value.catalog_name.value,
                )
                .map_err(anyhow::Error::msg)?;
                // A conditional attachment cannot overwrite an already known effective fact.
                if value.not_exists && self.catalog_fact(&name)?.is_some() {
                    return Ok(PreparedTrinoNamespace::None);
                }
                return Ok(PreparedTrinoNamespace::CatalogCreated(
                    name,
                    fixture_catalog(value)?,
                ));
            }
            DropCatalog(value) => {
                return Ok(PreparedTrinoNamespace::CatalogDropped(
                    value.catalog_name.value.to_ascii_lowercase(),
                ));
            }
            CreateSchema(value) => (&value.schema_name, true),
            DropSchema(value) => (&value.schema_name, true),
            RenameSchema(value) => {
                if let Some((catalog, _, _)) = self.target(&value.source, true)? {
                    self.require_case_scope(&catalog, &value.target.value)?;
                    self.require_writable_catalog(&catalog, &value.target.value)?;
                }
                (&value.source, true)
            }
            CreateTable(value) => (&value.name, false),
            CreateTableAsSelect(value) => (&value.name, false),
            CreateView(value) if self.owns_local_view(&value.name, LocalViewOperation::View)? => {
                return Ok(PreparedTrinoNamespace::None);
            }
            CreateView(value) => (&value.name, false),
            CreateMaterializedView(value)
                if self
                    .owns_local_view(&value.name, LocalViewOperation::CreateMaterializedView)? =>
            {
                return Ok(PreparedTrinoNamespace::None);
            }
            CreateMaterializedView(value) => (&value.name, false),
            DropTable(value) => (&value.table_name, false),
            DropView(value) if self.owns_local_view(&value.name, LocalViewOperation::View)? => {
                return Ok(PreparedTrinoNamespace::None);
            }
            DropView(value) => (&value.name, false),
            DropMaterializedView(value) => (&value.name, false),
            RefreshView(value) => (&value.name, false),
            RefreshMaterializedView(value) => (&value.table.name, false),
            MaterializedViewExecute(value) => (&value.table.name, false),
            TruncateTable(value) => (&value.table_name, false),
            Insert(value) => (&value.table.name, false),
            Delete(value) => (&value.table.name, false),
            Update(value) => (&value.table.name, false),
            Merge(value) => {
                let mut relation = &value.target;
                while let Relation::Aliased(alias) = relation {
                    relation = alias.relation.as_ref();
                }
                let Relation::Table(table) = relation else {
                    anyhow::bail!("guarded MERGE target is not a table");
                };
                (&table.name, false)
            }
            TableExecute(value) => {
                if !value.procedure_name.quoted
                    && value.procedure_name.value.eq_ignore_ascii_case("add_files")
                    && let Some((catalog, schema, Some(table))) =
                        self.target(&value.table.name, false)?
                    && self
                        .add_files_targets
                        .contains(&(catalog.clone(), schema.clone(), table))
                {
                    self.require_writable_catalog(&catalog, &schema)?;
                    return Ok(PreparedTrinoNamespace::None);
                }
                (&value.table.name, false)
            }
            RenameTable(value) => {
                self.ensure_write(&value.target, false)?;
                (&value.source, false)
            }
            RenameView(value) => {
                self.ensure_write(&value.target, false)?;
                (&value.source, false)
            }
            RenameMaterializedView(value) => {
                self.ensure_write(&value.target, false)?;
                (&value.source, false)
            }
            SetProperties(value) => (&value.name, false),
            AddColumn(value) => (&value.name, false),
            DropColumn(value) => (&value.table, false),
            RenameColumn(value) => (&value.table, false),
            SetDefaultValue(value) => (&value.table_name, false),
            DropDefaultValue(value) => (&value.table_name, false),
            SetColumnType(value) => (&value.table_name, false),
            DropNotNullConstraint(value) => (&value.table, false),
            CreateBranch(value) => (&value.table_name, false),
            DropBranch(value) => (&value.table_name, false),
            FastForwardBranch(value) => (&value.table_name, false),
            ExplainAnalyze(value) => return self.prepare_statement(&value.statement),
            // Role, query, session and procedure admission remain with the FE.
            _ => return Ok(PreparedTrinoNamespace::None),
        };
        self.ensure_write(name, database)?;
        Ok(PreparedTrinoNamespace::None)
    }

    pub(crate) fn complete_trino(&mut self, prepared: PreparedTrinoNamespace) -> Result<()> {
        match prepared {
            PreparedTrinoNamespace::None => {}
            PreparedTrinoNamespace::RejectedSyntax => {
                anyhow::bail!("guarded syntax-negative SQL unexpectedly succeeded")
            }
            PreparedTrinoNamespace::CatalogCreated(name, fact) => {
                self.facts
                    .0
                    .lock()
                    .map_err(|_| anyhow::anyhow!("SQL catalog facts lock poisoned"))?
                    .insert(name, fact);
            }
            PreparedTrinoNamespace::CatalogDropped(name) => {
                self.facts
                    .0
                    .lock()
                    .map_err(|_| anyhow::anyhow!("SQL catalog facts lock poisoned"))?
                    .remove(&name);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn before(&self, sql: &str) -> Result<()> {
        for frame in crate::session::split_trino_sql_statements(sql)? {
            self.prepare_trino(&frame, false)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn after(&mut self, sql: &str) -> Result<()> {
        for frame in crate::session::split_trino_sql_statements(sql)? {
            let effect = self.prepare_trino(&frame, false)?;
            self.complete_trino(effect)?;
        }
        Ok(())
    }

    fn namespace_url(base: &str, namespace: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&format!("{base}/v1/namespaces/"))?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid REST namespace base URI"))?
            .pop_if_empty()
            .push(namespace);
        Ok(url)
    }
    pub(crate) fn orphan_fixture_table_url(
        &self,
        catalog: Option<&str>,
        namespace: &str,
        table: &str,
        rest_endpoint: &str,
    ) -> Result<reqwest::Url> {
        ensure!(
            self.owned(namespace) && self.namespace.as_deref() == Some(namespace),
            "orphan fixture must address the original case namespace"
        );
        let catalog = catalog
            .or(self.catalog.as_deref())
            .context("orphan fixture has no bound catalog")?;
        self.require_case_scope(catalog, namespace)?;
        let Some(Catalog::Rest(base)) = self.catalog_fact(catalog)? else {
            anyhow::bail!("orphan fixture catalog {catalog} is not a bound REST catalog");
        };
        ensure!(
            base == rest_endpoint.trim_end_matches('/')
                && self.facts.physical_origin(&base)?.is_some(),
            "orphan fixture catalog differs from the original REST fixture"
        );
        let mut url = Self::namespace_url(&base, namespace)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid orphan fixture table URI"))?
            .push("tables")
            .push(table);
        Ok(url)
    }

    pub(crate) fn view_fixture_catalog<'a>(
        &'a self,
        target: &'a IcebergViewFixtureTarget,
    ) -> Result<&'a str> {
        target
            .catalog
            .as_deref()
            .or(self.catalog.as_deref())
            .context("Iceberg view fixture has no bound catalog")
    }

    pub(crate) fn view_fixture_url(
        &self,
        target: &IcebergViewFixtureTarget,
        rest_endpoint: &str,
        owns_case_namespace: impl FnOnce(&str) -> bool,
    ) -> Result<reqwest::Url> {
        let namespace = &target.namespace;
        ensure!(
            self.owned(namespace) && owns_case_namespace(namespace),
            "Iceberg view fixture must address a namespace declared by the original case"
        );
        let catalog = self.view_fixture_catalog(target)?;
        self.require_case_scope(catalog, namespace)?;
        let Some(Catalog::Rest(base)) = self.catalog_fact(catalog)? else {
            anyhow::bail!("Iceberg view fixture catalog {catalog} is not a bound REST catalog");
        };
        ensure!(
            base == rest_endpoint.trim_end_matches('/')
                && self.facts.physical_origin(&base)?.is_some(),
            "Iceberg view fixture catalog differs from the original REST fixture"
        );
        let mut url = Self::namespace_url(&base, namespace)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid Iceberg view fixture URI"))?
            .push("views")
            .push(&target.view);
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::Duration;

    fn guard() -> NamespaceGuard {
        NamespaceGuard::new(
            "nr_sql_001",
            CatalogFacts::default(),
            &ConnectionConfig {
                time_zone: "Asia/Shanghai".into(),

                host: "127.0.0.1".into(),
                port: "0".into(),
                user: "root".into(),

                catalog: Some("catalog".into()),
                db: None,
            },
        )
    }
    #[test]
    fn orphan_fixture_requires_the_bound_rest_catalog_and_exact_case_namespace() {
        let mut guard = guard();
        let namespace = format!("{}_case", guard.run_id);
        guard.set_session_context(Some("catalog".into()), Some(namespace.clone()));
        let endpoint = "http://127.0.0.1:1";
        guard
            .after(r#"CREATE CATALOG catalog USING iceberg WITH ("iceberg.catalog.type" = 'hive', "hive.metastore.uris" = 'thrift://127.0.0.1:1')"#)
            .unwrap();
        assert!(
            guard
                .orphan_fixture_table_url(None, &namespace, "test", endpoint)
                .is_err()
        );

        guard.after("CREATE CATALOG owned_rest USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', \"uri\" = 'http://127.0.0.1:1')").unwrap();
        assert!(
            guard
                .orphan_fixture_table_url(Some("owned_rest"), &namespace, "test", endpoint)
                .is_err()
        );
        guard.facts.bind_fixture_rest(&[endpoint]).unwrap();
        let url = guard
            .orphan_fixture_table_url(Some("owned_rest"), &namespace, "test", endpoint)
            .unwrap();
        assert_eq!(
            url.as_str(),
            format!("{endpoint}/v1/namespaces/{namespace}/tables/test")
        );
        assert!(
            guard
                .orphan_fixture_table_url(
                    Some("owned_rest"),
                    &namespace,
                    "test",
                    "http://127.0.0.1:2"
                )
                .is_err()
        );
        let foreign_case = format!("{}_peer", guard.run_id);
        assert!(guard.owned(&foreign_case));
        assert!(
            guard
                .orphan_fixture_table_url(Some("owned_rest"), &foreign_case, "test", endpoint)
                .is_err()
        );
    }

    #[test]
    fn view_fixture_uses_the_published_endpoint_and_the_declared_case_namespace() {
        let mut guard = guard();
        let endpoint = "http://127.0.0.1:1";
        let different_endpoint = "http://127.0.0.1:2";
        let namespace = format!("{}_case", guard.run_id);
        let mut target = IcebergViewFixtureTarget {
            catalog: None,
            namespace: namespace.clone(),
            view: "fixture".into(),
        };
        guard.set_session_context(Some("mv".into()), Some("different_schema".into()));
        guard
            .after("CREATE CATALOG mv USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', \"uri\" = 'http://127.0.0.1:1')")
            .unwrap();
        assert!(guard.view_fixture_url(&target, endpoint, |_| true).is_err());
        guard
            .facts
            .bind_fixture_rest(&[endpoint, different_endpoint])
            .unwrap();
        let url = guard
            .view_fixture_url(&target, endpoint, |name| name == namespace)
            .unwrap();
        assert_eq!(
            url.as_str(),
            format!("{endpoint}/v1/namespaces/{namespace}/views/fixture")
        );
        assert!(
            guard
                .view_fixture_url(&target, endpoint, |_| false)
                .is_err()
        );
        assert!(
            guard
                .view_fixture_url(&target, different_endpoint, |_| true)
                .is_err()
        );
        target.namespace = "foreign".into();
        assert!(guard.view_fixture_url(&target, endpoint, |_| true).is_err());
        target.namespace = namespace;
        target.catalog = Some("different_catalog".into());
        assert!(guard.view_fixture_url(&target, endpoint, |_| true).is_err());
    }

    #[test]
    fn declared_local_view_does_not_grant_other_objects_or_schema_cleanup() {
        use crate::suite_manifest::LocalViewOperation;
        let guard = guard()
            .with_case_scope(BTreeSet::from([("ice_rest".into(), "case_a".into())]))
            .with_local_views(BTreeSet::from([
                ("case_a".into(), "view_a".into(), LocalViewOperation::View),
                (
                    "case_a".into(),
                    "mv_a".into(),
                    LocalViewOperation::CreateMaterializedView,
                ),
            ]));
        for sql in [
            "CREATE OR REPLACE VIEW default_catalog.case_a.view_a AS SELECT 1",
            "DROP VIEW default_catalog.case_a.view_a",
            "CREATE MATERIALIZED VIEW default_catalog.case_a.mv_a AS SELECT 1",
        ] {
            assert!(guard.prepare_trino(sql, false).is_ok(), "{sql}");
        }
        for sql in [
            "DROP VIEW default_catalog.case_a.view_b",
            "DROP VIEW default_catalog.case_b.view_a",
            "DROP TABLE default_catalog.case_a.view_a",
            "DROP SCHEMA default_catalog.case_a CASCADE",
            "CREATE MATERIALIZED VIEW default_catalog.case_a.view_a AS SELECT 1",
            "DROP MATERIALIZED VIEW default_catalog.case_a.mv_a",
        ] {
            assert!(guard.prepare_trino(sql, false).is_err(), "{sql}");
        }
    }

    #[test]
    fn owned_proxy_alias_requires_exact_downstream_and_shares_cleanup_identity() {
        let facts = CatalogFacts::default();
        let physical = "http://127.0.0.1:38001";
        let proxy = "http://127.0.0.1:38002";
        assert!(facts.bind_owned_proxy_alias(proxy, physical).is_err());
        facts.bind_fixture_rest(&[physical]).unwrap();
        facts
            .bind_owned_proxy_alias(proxy, &format!("{physical}/"))
            .unwrap();
        facts
            .bind_preconfigured("ice_rest", Catalog::Rest(proxy.into()))
            .unwrap();
        facts
            .bind_preconfigured("ice_rest_stock", Catalog::Rest(physical.into()))
            .unwrap();
        facts
            .bind_preconfigured("ice_tpch", Catalog::ReadyDataset)
            .unwrap();
        assert_eq!(
            facts
                .cleanup_catalogs(&["ice_rest", "ice_rest_stock", "ice_tpch"])
                .unwrap(),
            BTreeMap::from([(physical.to_owned(), "ice_rest".to_owned())])
        );
        assert!(facts.cleanup_catalogs(&["ice_tpch"]).unwrap().is_empty());
        assert!(
            facts
                .bind_owned_proxy_alias(proxy, "http://127.0.0.1:38003")
                .is_err()
        );
    }

    #[test]
    fn rest_catalog_aliases_follow_connector_uri_precedence() {
        for (properties, expected) in [
            (r#""uri" = 'http://127.0.0.1:1/'"#, "http://127.0.0.1:1"),
            (
                r#""iceberg.catalog.uri" = 'http://127.0.0.1:2'"#,
                "http://127.0.0.1:2",
            ),
            (
                r#""uri" = 'http://127.0.0.1:3', "iceberg.catalog.uri" = 'http://127.0.0.1:4'"#,
                "http://127.0.0.1:3",
            ),
        ] {
            let mut guard = guard();
            guard.after(&format!(
                r#"CREATE CATALOG catalog USING iceberg WITH ("iceberg.catalog.type" = 'REST', {properties});"#
            )).unwrap();
            assert!(
                matches!(guard.catalog_fact("catalog").unwrap(), Some(Catalog::Rest(uri)) if uri == expected)
            );
        }
        let mut guard = guard();
        assert!(guard.after(r#"CREATE CATALOG catalog USING iceberg WITH ("iceberg.catalog.type" = 'rest');"#).is_err());
    }
    #[test]
    fn non_iceberg_catalog_does_not_acquire_a_rest_write_guard() {
        let mut guard = guard();
        guard.after(r#"CREATE CATALOG catalog USING paimon WITH ("warehouse" = 's3://novarocks/ready');"#).unwrap();
        assert!(matches!(
            guard.catalog_fact("catalog").unwrap(),
            Some(Catalog::Other)
        ));
    }
    #[test]
    fn create_database_keeps_jdbc_layout_without_rest_property_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut guard = guard();
        guard.facts.0.lock().unwrap().insert(
            "catalog".into(),
            Catalog::Rest(format!("http://{}", listener.local_addr().unwrap())),
        );
        let namespace = format!("{}_db", guard.run_id);
        guard
            .before(&format!("CREATE SCHEMA {namespace};"))
            .unwrap();
        guard.after(&format!("CREATE SCHEMA {namespace};")).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        for bad in [
            &guard.run_id,
            &format!("{}_123", guard.run_id),
            &format!("{}_a12345", guard.run_id),
        ] {
            assert!(guard.before(&format!("CREATE SCHEMA {bad};")).is_err());
        }
    }

    #[test]
    fn table_and_view_creation_validate_names_without_rest_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut guard = guard();
        guard
            .facts
            .bind_preconfigured(
                "catalog",
                Catalog::Rest(format!("http://{}", listener.local_addr().unwrap())),
            )
            .unwrap();
        let schema = format!("{}_d0000", guard.run_id);
        for sql in [
            format!("CREATE TABLE {schema}.t (id INT)"),
            format!("CREATE TABLE {schema}.t AS SELECT 1"),
            format!("CREATE VIEW {schema}.t AS SELECT 1"),
            format!("CREATE MATERIALIZED VIEW {schema}.t AS SELECT 1"),
            format!("ALTER TABLE {schema}.t RENAME TO {schema}.u"),
        ] {
            guard.after(&sql).unwrap();
        }
        assert!(
            guard
                .before(&format!("ALTER TABLE {schema}.t RENAME TO another.t"))
                .is_err()
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn readonly_warehouses_and_foreign_rest_namespaces_reject_mutation() {
        let guard = guard();
        guard
            .facts
            .0
            .lock()
            .unwrap()
            .insert("catalog".into(), Catalog::ReadyDataset);
        for sql in [
            "CREATE TABLE ns.t (id INT)",
            "INSERT INTO ns.t SELECT 1",
            "DROP SCHEMA ns",
            "DELETE FROM ns.t",
        ] {
            assert!(guard.before(sql).is_err(), "{sql}");
        }
        guard
            .facts
            .0
            .lock()
            .unwrap()
            .insert("catalog".into(), Catalog::Rest("http://127.0.0.1:1".into()));
        assert!(guard.before("CREATE SCHEMA readonly_namespace").is_err());
        assert!(guard.before("SELECT * FROM readonly_namespace.t").is_ok());
    }
    #[test]
    fn qualified_branch_writes_require_the_original_rest_namespace() {
        let guard = guard();
        let namespace = format!("{}_d0000", guard.run_id);
        guard
            .facts
            .0
            .lock()
            .unwrap()
            .insert("catalog".into(), Catalog::Rest("http://127.0.0.1:1".into()));
        for reference in ["dev", "release"] {
            assert!(
                guard
                    .before(&format!(
                        "INSERT INTO catalog.foreign.t@{reference} VALUES (1)"
                    ))
                    .unwrap_err()
                    .to_string()
                    .contains("exact namespace")
            );
            assert!(
                guard
                    .before(&format!(
                        "INSERT INTO catalog.{namespace}.t@{reference} VALUES (1)"
                    ))
                    .is_ok()
            );
        }
        for reference in ["unknown", "branch_", "tag_"] {
            assert!(
                guard
                    .before(&format!(
                        "INSERT INTO catalog.foreign.t.{reference} VALUES (1)"
                    ))
                    .is_err()
            );
        }
    }
    #[test]
    fn expired_clock_rejects_before_rest_network_access() {
        let mut guard = guard();
        let namespace = format!("{}_d0000", guard.run_id);
        guard
            .facts
            .0
            .lock()
            .unwrap()
            .insert("catalog".into(), Catalog::Rest("http://127.0.0.1:1".into()));
        guard.deadline = Some(Instant::now());
        assert!(guard.before(&format!("CREATE SCHEMA {namespace}")).is_err());
        guard
            .for_cleanup(Instant::now() + Duration::from_secs(10))
            .before(&format!("DROP SCHEMA {namespace}"))
            .unwrap();
    }
}
