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

//! The databases, connections and write scope one case owns on one engine.

use crate::namespace_guard::NamespaceGuard;
use crate::suite_manifest::LocalViewOperation;
use crate::types::{ConnectionConfig, SqlCase};
use crate::{SuiteRunContext, config, fixture_context, session};
use anyhow::Result;
use std::collections::BTreeSet;

pub(crate) struct CaseBinding {
    /// Per-case databases, the primary one first.
    pub databases: Vec<String>,
    /// Creates and drops the databases, so it selects none of them.
    pub admin: ConnectionConfig,
    pub session: ConnectionConfig,
    catalogs: BTreeSet<String>,
    owned_schemas: BTreeSet<(String, String)>,
    add_files_targets: BTreeSet<(String, String, String)>,
    local_views: BTreeSet<(String, String, LocalViewOperation)>,
}

impl CaseBinding {
    /// Databases come from `${case_db}` placeholders in the SQL, or from the
    /// suite-level `auto_case_db` condition when the case names none.
    pub(crate) fn new(ctx: &SuiteRunContext, case: &SqlCase) -> Self {
        let databases = if !case.case_dbs.is_empty() {
            case.case_dbs.clone()
        } else if ctx.auto_case_db {
            vec![case.auto_db.clone()]
        } else {
            Vec::new()
        };
        let primary = databases.first().cloned();
        let catalogs = ctx
            .fixture_manifest
            .catalogs_for_case(&case.case_id)
            .map(|purpose| purpose.name().to_owned())
            .collect::<BTreeSet<_>>();
        let base = &ctx.target_conn_base;
        let catalog = base
            .catalog
            .as_ref()
            .filter(|catalog| catalogs.is_empty() || catalogs.contains(*catalog))
            .cloned()
            .or_else(|| catalogs.first().filter(|_| catalogs.len() == 1).cloned());
        let mut owned_schemas =
            fixture_context::case_owned_schemas(case, &catalogs, catalog.as_deref(), &databases);
        if let Some(db) = case.expected_variables.get("mysql_db") {
            owned_schemas.extend(
                ctx.fixture_manifest
                    .catalogs_for_case(&case.case_id)
                    .filter(|p| p.is_mysql())
                    .map(|p| (p.name().to_owned(), db.clone())),
            );
        }
        let resolve = |value: &str, role: &str| {
            config::substitute_placeholders(value, &case.expected_variables, role).ok()
        };
        let add_files_targets = ctx
            .fixture_manifest
            .fixture_case_add_files_targets
            .get(&case.case_id)
            .into_iter()
            .flatten()
            .filter_map(|target| {
                let table = resolve(&target.table, "fixture ADD FILES comparison table")?;
                Some((target.catalog.name().to_owned(), primary.clone()?, table))
            })
            .collect();
        let local_views = ctx
            .fixture_manifest
            .fixture_case_local_views
            .get(&case.case_id)
            .into_iter()
            .flatten()
            .filter_map(|target| {
                let schema = resolve(&target.schema, "fixture local view schema")?;
                let view = resolve(&target.view, "fixture local view name")?;
                Some((schema, view, target.operation))
            })
            .collect();
        Self {
            admin: ConnectionConfig {
                catalog: catalog.clone(),
                db: None,
                ..base.clone()
            },
            session: ConnectionConfig {
                catalog,
                db: primary.or_else(|| base.db.clone()),
                ..base.clone()
            },
            databases,
            catalogs,
            owned_schemas,
            add_files_targets,
            local_views,
        }
    }

    pub(crate) fn guard(
        &self,
        ctx: &SuiteRunContext,
        connection: &ConnectionConfig,
        cleanup: bool,
    ) -> NamespaceGuard {
        let guard = ctx.namespace_guard(connection, cleanup);
        if self.catalogs.is_empty() {
            return guard;
        }
        guard
            .with_case_scope(self.owned_schemas.clone())
            .with_add_files_targets(self.add_files_targets.clone())
            .with_local_views(self.local_views.clone())
    }

    pub(crate) fn reset_database(
        &self,
        ctx: &SuiteRunContext,
        database: &str,
        label: &str,
    ) -> Result<()> {
        session::reset_case_database_scoped_until(
            &self.admin,
            ctx.query_timeout,
            database,
            label,
            Some(ctx.work_deadline()),
            Some(self.guard(ctx, &self.admin, false)),
        )
    }

    pub(crate) fn drop_database(
        &self,
        ctx: &SuiteRunContext,
        database: &str,
        label: &str,
    ) -> Result<()> {
        session::drop_case_database_until(
            &self.admin,
            ctx.query_timeout,
            database,
            label,
            Some(ctx.cleanup_deadline()),
            Some(self.guard(ctx, &self.admin, true)),
        )
    }
}
