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

//! Compose checks in declaration order. Filters receive only the subset left
//! by the previous policy. A source failure is never an empty collection.
use super::*;
use std::sync::Arc;

type Resolver = dyn Fn(&str) -> AccessResult<Option<Arc<dyn ConnectorAccessControl>>> + Send + Sync;

// Design: ADR-0362 (docs/adr/ADR-0362-authorize-original-operations-with-role-local-policies.md)
pub struct AccessControlManager {
    systems: Vec<Arc<dyn SystemAccessControl>>,
    connector: Box<Resolver>,
}

impl AccessControlManager {
    pub fn new(
        systems: Vec<Arc<dyn SystemAccessControl>>,
        connector: impl Fn(&str) -> AccessResult<Option<Arc<dyn ConnectorAccessControl>>>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self, String> {
        if systems.is_empty() {
            return Err("At least one system access control is required".into());
        }
        Ok(Self {
            systems,
            connector: Box::new(connector),
        })
    }

    async fn catalog_visible(&self, subject: &AccessSubject, catalog: &str) -> AccessResult<bool> {
        Ok(self
            .filter_catalogs(subject, Names::from([catalog.to_owned()]))
            .await?
            .contains(catalog))
    }
}

#[async_trait]
impl SystemAccessControl for AccessControlManager {
    async fn check_system(&self, subject: &AccessSubject, action: &SystemAction) -> AccessResult {
        for policy in &self.systems {
            policy.check_system(subject, action).await?;
        }
        Ok(())
    }
    async fn filter_catalogs(
        &self,
        subject: &AccessSubject,
        mut catalogs: Names,
    ) -> AccessResult<Names> {
        if catalogs.is_empty() {
            return Ok(catalogs);
        }
        for policy in &self.systems {
            catalogs = policy.filter_catalogs(subject, catalogs).await?;
        }
        Ok(catalogs)
    }
    async fn filter_view_query_owned_by(
        &self,
        subject: &AccessSubject,
        mut owners: Names,
    ) -> AccessResult<Names> {
        if owners.is_empty() {
            return Ok(owners);
        }
        for policy in &self.systems {
            owners = policy.filter_view_query_owned_by(subject, owners).await?;
        }
        Ok(owners)
    }
}

// A confirmed metadata relation may inherit only connector column
// privileges. In particular the system checks, table listing, filters and
// masks above and below this boundary always receive the actual table.
fn column_action(action: &CatalogAction) -> Option<CatalogAction> {
    use CatalogAction::*;
    Some(match action {
        ShowColumns(table) => ShowColumns(table.connector_column_source()?),
        SelectFromColumns {
            table,
            branch,
            columns,
        } => SelectFromColumns {
            table: table.connector_column_source()?,
            branch: branch.clone(),
            columns: columns.clone(),
        },
        _ => return None,
    })
}

#[async_trait]
impl ConnectorAccessControl for AccessControlManager {
    fn may_supply_policies(&self, catalog: &str) -> AccessResult<bool> {
        for system in &self.systems {
            if system.may_supply_policies(catalog)? {
                return Ok(true);
            }
        }
        match (self.connector)(catalog)? {
            Some(connector) => connector.may_supply_policies(catalog),
            None => Ok(false),
        }
    }

    async fn get_row_filters(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
    ) -> AccessResult<Vec<PolicyExpression>> {
        // 484 composes expressions in connector-first order, unlike privilege checks.
        let mut filters = match (self.connector)(catalog)? {
            Some(policy) => policy.get_row_filters(subject, catalog, table).await?,
            None => Vec::new(),
        };
        for system in &self.systems {
            filters.extend(system.get_row_filters(subject, catalog, table).await?);
        }
        Ok(filters)
    }

    async fn get_column_masks(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
        columns: &Names,
    ) -> Result<ColumnMasks, ColumnMaskError> {
        let mut masks = match (self.connector)(catalog)? {
            Some(policy) => {
                policy
                    .get_column_masks(subject, catalog, table, columns)
                    .await?
            }
            None => ColumnMasks::new(),
        };
        for system in &self.systems {
            for (column, mask) in system
                .get_column_masks(subject, catalog, table, columns)
                .await?
            {
                match masks.entry(column) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(mask);
                    }
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        return Err(ColumnMaskError::Duplicate {
                            column: entry.key().clone(),
                        });
                    }
                }
            }
        }
        Ok(masks)
    }

    async fn check_catalog(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        action: &CatalogAction,
    ) -> AccessResult {
        // 484 checks table procedures and entity transfers directly. Their
        // policies still receive the resolved catalog and target.
        if !matches!(
            action,
            CatalogAction::ExecuteTableProcedure { .. }
                | CatalogAction::SetViewAuthorization { .. }
                | CatalogAction::SetMaterializedViewAuthorization { .. }
        ) {
            self.check_system(subject, &SystemAction::AccessCatalog(catalog.into()))
                .await?;
        }
        for policy in &self.systems {
            policy.check_catalog(subject, catalog, action).await?;
        }
        if let Some(policy) = (self.connector)(catalog)? {
            if let Some(mapped) = column_action(action) {
                return match policy.check_catalog(subject, catalog, &mapped).await {
                    Err(AccessError::Denied(_)) => permit_catalog(false, subject, catalog, action),
                    result => result,
                };
            }
            policy.check_catalog(subject, catalog, action).await?;
        }
        Ok(())
    }
    async fn filter_schemas(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        mut schemas: Names,
    ) -> AccessResult<Names> {
        if schemas.is_empty() || !self.catalog_visible(subject, catalog).await? {
            return Ok(Names::new());
        }
        for policy in &self.systems {
            schemas = policy.filter_schemas(subject, catalog, schemas).await?;
        }
        if let Some(policy) = (self.connector)(catalog)? {
            schemas = policy.filter_schemas(subject, catalog, schemas).await?;
        }
        Ok(schemas)
    }
    async fn filter_tables(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        mut tables: Tables,
    ) -> AccessResult<Tables> {
        if tables.is_empty() || !self.catalog_visible(subject, catalog).await? {
            return Ok(Tables::new());
        }
        for policy in &self.systems {
            tables = policy.filter_tables(subject, catalog, tables).await?;
        }
        if let Some(policy) = (self.connector)(catalog)? {
            tables = policy.filter_tables(subject, catalog, tables).await?;
        }
        Ok(tables)
    }
    async fn filter_columns(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        mut columns: Columns,
    ) -> AccessResult<Columns> {
        let visible = self
            .filter_tables(subject, catalog, columns.keys().cloned().collect())
            .await?;
        columns.retain(|table, _| visible.contains(table));
        if columns.is_empty() {
            return Ok(columns);
        }
        for policy in &self.systems {
            columns = policy.filter_columns(subject, catalog, columns).await?;
        }
        if let Some(policy) = (self.connector)(catalog)? {
            // Two derived tables and their base can share the same source
            // but expose distinct columns. Keep those requests separate.
            let mut inherited = Columns::new();
            for (table, names) in
                columns.extract_if(.., |table, _| table.inherits_column_permissions())
            {
                let base = table.connector_column_source().expect("selected source");
                let mut visible = policy
                    .filter_columns(subject, catalog, Columns::from([(base.clone(), names)]))
                    .await?;
                if let Some(allowed) = visible.remove(&base) {
                    inherited.insert(table, allowed);
                }
            }
            if !columns.is_empty() {
                columns = policy.filter_columns(subject, catalog, columns).await?;
            }
            columns.extend(inherited);
        }
        Ok(columns)
    }
}
