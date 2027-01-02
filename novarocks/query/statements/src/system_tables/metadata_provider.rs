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

use super::{Batches, CoordinatorSystemTableProvider, SystemTableBinding};
use crate::system_tables::metadata_type::{JdbcColumnType, MetadataTypeName};
use crate::system_tables::source::SystemValueRef as V;
use crate::system_tables::{SystemTableError, SystemTableRequest};
use novarocks_access_control::{Columns, TableName};
use novarocks_catalog_types::naming::{DEFAULT_CATALOG, INFORMATION_SCHEMA, SYSTEM_CATALOG};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, DiscoveredColumn, DiscoveredRelation, DiscoveryColumnProjection,
    DiscoveryProjection, DiscoveryRelationKind, DiscoveryTableColumnsUnavailable,
    DiscoveryViewDomainUnavailable, ListedRelation, ListedRelationKind, RelationListing,
};
use novarocks_sql::system_table::SystemTableKeyValues;

#[derive(Clone, Copy, Eq, PartialEq)]
enum DiscoveryTable {
    Schemas,
    Relations,
    Columns,
    ViewDefinitions,
}

#[derive(Clone, Copy)]
struct DiscoveryOutput {
    table: DiscoveryTable,
    projection: DiscoveryProjection,
    jdbc: bool,
}

fn discovery_projection(
    request: &SystemTableRequest<'_>,
    table: DiscoveryTable,
    jdbc: bool,
) -> DiscoveryProjection {
    DiscoveryProjection {
        columns: (table == DiscoveryTable::Columns).then(|| {
            if jdbc {
                DiscoveryColumnProjection {
                    data_type: [4, 5, 6, 8, 9, 15].into_iter().any(|n| request.requires(n)),
                    comment: request.requires(11),
                    default_expression: false,
                }
            } else {
                DiscoveryColumnProjection {
                    data_type: request.requires(7),
                    comment: request.requires(8) || request.requires(10),
                    default_expression: request.requires(5),
                }
            }
        }),
        view_definition: table == DiscoveryTable::ViewDefinitions && request.requires(3),
    }
}

impl CoordinatorSystemTableProvider {
    async fn visible_catalogs(
        &self,
        batches: &Batches<'_>,
    ) -> Result<crate::system_tables::MetadataNames, SystemTableError> {
        let mut names = self.source.catalog_names()?;
        let visible = batches
            .listing()
            .catalogs(names.iter().cloned().collect())
            .await?;
        names.retain_visible(&visible);
        Ok(names)
    }

    pub(super) async fn discovery_snapshot(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
    ) -> Result<(), SystemTableError> {
        if let SystemTableBinding::Catalog(catalog) = &request.declaration.binding
            && request.declaration.schema == "system"
            && request.declaration.table == "iceberg_tables"
        {
            if !batches
                .listing()
                .catalogs([catalog.clone()].into())
                .await?
                .contains(catalog)
            {
                return Ok(());
            }
            return self
                .discover_catalog(
                    batches,
                    request,
                    catalog,
                    DiscoveryTable::Relations,
                    false,
                    0,
                )
                .await;
        }
        let jdbc = request.declaration.schema == "jdbc";
        let table = match (jdbc, request.declaration.table.as_str()) {
            (false, "schemata") | (true, "schemas") => DiscoveryTable::Schemas,
            (_, "tables") => DiscoveryTable::Relations,
            (_, "columns") => DiscoveryTable::Columns,
            (false, "views") => DiscoveryTable::ViewDefinitions,
            (true, "catalogs") => {
                for catalog in &self.visible_catalogs(batches).await? {
                    if request.key_constraint.allows(0, catalog) {
                        batches.push(&[Some(catalog)]).await?;
                    }
                }
                return Ok(());
            }
            (true, "table_types") => {
                for name in ["TABLE", "VIEW"] {
                    if request.key_constraint.allows(0, name) {
                        batches.push(&[Some(name)]).await?;
                    }
                }
                return Ok(());
            }
            (true, "types") => return self.jdbc_types(batches, request).await,
            (
                true,
                "attributes" | "procedure_columns" | "procedures" | "pseudo_columns"
                | "super_tables" | "super_types" | "udts",
            ) => return Ok(()),
            _ => {
                return Err(SystemTableError::InvalidRequest(
                    "unknown discovery relation".into(),
                ));
            }
        };
        let catalog_key = usize::from(jdbc && table == DiscoveryTable::Schemas);
        let schema_key = 1 - catalog_key;
        if jdbc {
            let explicit = request
                .key_constraint
                .values_for(catalog_key)
                .is_some_and(|v| matches!(v, SystemTableKeyValues::Values(_)));
            for catalog in &self.visible_catalogs(batches).await? {
                if !request.key_constraint.allows(catalog_key, catalog) {
                    continue;
                }
                if !explicit
                    && catalog != SYSTEM_CATALOG
                    && !self.source.supports_discovery(catalog)?
                {
                    continue;
                }
                self.discover_catalog(batches, request, catalog, table, true, schema_key)
                    .await?;
            }
        } else {
            let catalog = match &request.declaration.binding {
                SystemTableBinding::System => SYSTEM_CATALOG,
                SystemTableBinding::Catalog(catalog) => catalog,
            };
            if request.key_constraint.allows(catalog_key, catalog)
                && batches
                    .listing()
                    .catalogs([catalog.to_owned()].into())
                    .await?
                    .contains(catalog)
            {
                self.discover_catalog(batches, request, catalog, table, false, schema_key)
                    .await?;
            }
        }
        Ok(())
    }

    async fn discover_catalog(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        table: DiscoveryTable,
        jdbc: bool,
        schema_key: usize,
    ) -> Result<(), SystemTableError> {
        let builtin = catalog == SYSTEM_CATALOG;
        let binding = if builtin {
            SystemTableBinding::System
        } else {
            SystemTableBinding::Catalog(catalog.to_owned())
        };
        let mut selected = Vec::new();
        if builtin {
            let schemas = self.registry.schemas(&binding);
            let names = schemas
                .iter()
                .map(String::as_str)
                .chain(std::iter::once(INFORMATION_SCHEMA));
            let visible = batches
                .listing()
                .schemas(catalog, names.clone().map(str::to_owned).collect())
                .await?;
            for schema in names {
                if visible.contains(schema) && request.key_constraint.allows(schema_key, schema) {
                    selected.push(schema.to_owned());
                }
            }
        } else if let Some(SystemTableKeyValues::Values(values)) =
            request.key_constraint.values_for(schema_key)
        {
            let mut inventory = None;
            let visible = batches.listing().schemas(catalog, values.clone()).await?;
            for schema in values {
                if !visible.contains(schema) {
                    continue;
                }
                let exists = if schema == INFORMATION_SCHEMA {
                    if !self.source.supports_discovery(catalog)? {
                        self.source.schema_names(catalog, request.context).await?;
                    }
                    true
                } else if self.source.can_probe_discovery_name(catalog, schema)? {
                    self.source
                        .schema_exists(catalog, schema, request.context)
                        .await?
                } else {
                    if inventory.is_none() {
                        inventory = Some(self.source.schema_names(catalog, request.context).await?);
                    }
                    inventory
                        .as_ref()
                        .is_some_and(|listed| listed.contains(schema))
                };
                if exists {
                    selected.push(schema.to_owned());
                }
            }
        } else {
            let names = self.source.schema_names(catalog, request.context).await?;
            let information_schema = (!names.iter().any(|name| name == INFORMATION_SCHEMA))
                .then_some(INFORMATION_SCHEMA);
            let schemas = names.iter().map(String::as_str).chain(information_schema);
            let visible = batches
                .listing()
                .schemas(catalog, schemas.clone().map(str::to_owned).collect())
                .await?;
            for schema in schemas {
                if visible.contains(schema) && request.key_constraint.allows(schema_key, schema) {
                    selected.push(schema.to_owned());
                }
            }
        }
        let native_tables =
            request.declaration.schema == "system" && request.declaration.table == "iceberg_tables";
        // The statement owns a single I/O receiver. Submit all already
        // authorized schemas together and let the connector schedule pages.
        let mut inventory = None;
        if !builtin
            && (table == DiscoveryTable::Relations
                || (table == DiscoveryTable::Columns
                    && !matches!(
                        request.key_constraint.values_for(2),
                        Some(SystemTableKeyValues::Values(_))
                    )))
        {
            let external = selected
                .iter()
                .filter(|name| name.as_str() != INFORMATION_SCHEMA)
                .cloned()
                .collect::<Vec<_>>();
            if !external.is_empty() {
                inventory = self
                    .source
                    .list_relations(
                        catalog,
                        &external,
                        if native_tables {
                            RelationListing::NativeTables
                        } else if table == DiscoveryTable::Columns {
                            RelationListing::Columns
                        } else {
                            RelationListing::Names
                        },
                    )
                    .await?
                    .map(|entries| {
                        let mut grouped = std::collections::BTreeMap::<_, Vec<_>>::new();
                        for entry in entries {
                            grouped
                                .entry(entry.identity.namespace.clone())
                                .or_default()
                                .push(entry);
                        }
                        grouped
                    });
            }
        }
        for schema in selected {
            if native_tables {
                if schema == INFORMATION_SCHEMA {
                    continue;
                }
                let eligible = |name: &str| {
                    request.key_constraint.allows(1, name)
                        && !novarocks_connector_api::connector::is_private_mv_table_name(name)
                };
                let names = if let Some(grouped) = &mut inventory {
                    grouped
                        .get(schema.as_str())
                        .into_iter()
                        .flatten()
                        .filter(|entry| {
                            entry.kind == ListedRelationKind::Table
                                && eligible(&entry.identity.table)
                        })
                        .map(|entry| entry.identity.table.to_string())
                        .collect()
                } else {
                    self.source
                        .table_names(catalog, &schema, request.context)
                        .await?
                        .iter()
                        .filter(|name| eligible(name))
                        .cloned()
                        .collect()
                };
                for table in batches.listing().tables(catalog, &schema, names).await? {
                    batches.push(&[Some(&schema), Some(&table)]).await?;
                }
                continue;
            }
            if let Some(grouped) = &mut inventory
                && schema != INFORMATION_SCHEMA
            {
                let entries = grouped.remove(schema.as_str()).unwrap_or_default();
                self.discover_listed_schema(
                    batches, request, catalog, &schema, table, jdbc, entries,
                )
                .await?;
            } else {
                self.discover_schema(batches, request, &binding, catalog, &schema, table, jdbc)
                    .await?;
            }
        }
        Ok(())
    }

    async fn discover_listed_schema(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        schema: &str,
        table: DiscoveryTable,
        jdbc: bool,
        mut entries: Vec<ListedRelation>,
    ) -> Result<(), SystemTableError> {
        entries.retain(|entry| {
            let name = &entry.identity.table;
            request.key_constraint.allows(2, name)
                && !novarocks_connector_api::connector::is_private_mv_table_name(name)
                && (table == DiscoveryTable::Relations || entry.kind == ListedRelationKind::Table)
        });
        let visible = batches
            .listing()
            .tables(
                catalog,
                schema,
                entries
                    .iter()
                    .map(|e| e.identity.table.to_string())
                    .collect(),
            )
            .await?;
        let output = DiscoveryOutput {
            table,
            projection: discovery_projection(request, table, jdbc),
            jdbc,
        };
        let mut pending = ColumnBatch::default();
        for entry in entries {
            let name = entry.identity.table.clone();
            if !visible.contains(name.as_ref()) {
                continue;
            }
            if table == DiscoveryTable::Relations {
                // Trino exposes materialized views as tables in both listings.
                let kind = if entry.kind == ListedRelationKind::View {
                    DiscoveryRelationKind::View
                } else {
                    DiscoveryRelationKind::Table
                };
                emit_relation(batches, request, catalog, schema, &name, kind, jdbc).await?;
            } else {
                self.emit_observed(
                    batches,
                    request,
                    catalog,
                    schema,
                    &name,
                    Some(DiscoveryRelationKind::Table),
                    output,
                    &mut pending,
                    Some(entry),
                )
                .await?;
            }
        }
        pending.emit(batches, request, catalog, schema, jdbc).await
    }

    async fn discover_schema(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        binding: &SystemTableBinding,
        catalog: &str,
        schema: &str,
        table: DiscoveryTable,
        jdbc: bool,
    ) -> Result<(), SystemTableError> {
        if table == DiscoveryTable::Schemas {
            let row = if jdbc {
                [Some(schema), Some(catalog)]
            } else {
                [Some(catalog), Some(schema)]
            };
            batches.push(&row).await
        } else if catalog == SYSTEM_CATALOG || schema == INFORMATION_SCHEMA {
            self.discover_registered(batches, request, binding, catalog, schema, table, jdbc)
                .await
        } else {
            self.discover_connector(batches, request, catalog, schema, table, jdbc)
                .await
        }
    }

    async fn discover_registered(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        binding: &SystemTableBinding,
        catalog: &str,
        schema: &str,
        table: DiscoveryTable,
        jdbc: bool,
    ) -> Result<(), SystemTableError> {
        if table == DiscoveryTable::ViewDefinitions {
            return Ok(());
        }
        let declarations = || {
            self.registry
                .declarations(binding)
                .filter(|d| d.schema == schema && request.key_constraint.allows(2, &d.table))
        };
        let visible = batches
            .listing()
            .tables(
                catalog,
                schema,
                declarations().map(|d| d.table.clone()).collect(),
            )
            .await?;
        let allowed = || declarations().filter(|d| visible.contains(&d.table));
        let columns = if table == DiscoveryTable::Columns {
            let proposed = allowed()
                .map(|d| {
                    (
                        TableName::new(schema, &d.table),
                        d.columns
                            .iter()
                            .filter(|column| !column.hidden)
                            .map(|column| column.name.clone())
                            .collect(),
                    )
                })
                .collect();
            batches.listing().columns(catalog, proposed).await?
        } else {
            Columns::new()
        };
        for declaration in allowed() {
            let name = declaration.table.as_str();
            if table == DiscoveryTable::Relations {
                emit_relation(
                    batches,
                    request,
                    catalog,
                    schema,
                    name,
                    DiscoveryRelationKind::Table,
                    jdbc,
                )
                .await?;
            } else {
                let Some(names) = columns.get(&TableName::new(schema, name)) else {
                    continue;
                };
                for (index, column) in declaration
                    .columns
                    .iter()
                    .filter(|column| !column.hidden && names.contains(&column.name))
                    .enumerate()
                {
                    if !request.key_constraint.allows(3, &column.name) {
                        continue;
                    }
                    emit_column(
                        batches,
                        catalog,
                        schema,
                        name,
                        index,
                        ColumnRow {
                            extra_info: None,
                            name: &column.name,
                            nullable: column.value_type.nullable(),
                            value_type: Some(column.value_type.value_type()),
                            comment: None,
                            default_expression: None,
                        },
                        jdbc,
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn discover_connector(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        schema: &str,
        table: DiscoveryTable,
        jdbc: bool,
    ) -> Result<(), SystemTableError> {
        let iceberg = self.source.has_public_iceberg_views(catalog)?;
        if iceberg
            && matches!(
                table,
                DiscoveryTable::Relations | DiscoveryTable::ViewDefinitions
            )
        {
            return self
                .discover_iceberg_view_domain(batches, request, catalog, schema, table, jdbc)
                .await;
        }
        let public = |name: &str| {
            !iceberg || !novarocks_connector_api::connector::is_private_mv_table_name(name)
        };
        let projection = discovery_projection(request, table, jdbc);
        let output = DiscoveryOutput {
            table,
            projection,
            jdbc,
        };
        let mut pending = ColumnBatch::default();
        let mut exact_names = None;
        if let Some(SystemTableKeyValues::Values(names)) = request.key_constraint.values_for(2) {
            let kind = if table == DiscoveryTable::ViewDefinitions {
                Some(DiscoveryRelationKind::View)
            } else if table == DiscoveryTable::Relations {
                let base = request
                    .key_constraint
                    .allows(3, table_kind_name(DiscoveryRelationKind::Table, jdbc));
                let view = request.key_constraint.allows(3, "VIEW");
                match (base, view) {
                    (false, false) => return Ok(()),
                    (true, false) => Some(DiscoveryRelationKind::Table),
                    (false, true) => Some(DiscoveryRelationKind::View),
                    (true, true) => None,
                }
            } else {
                None
            };
            let visible = batches
                .listing()
                .tables(
                    catalog,
                    schema,
                    names.iter().filter(|name| public(name)).cloned().collect(),
                )
                .await?;
            let mut list = false;
            for name in names {
                if !visible.contains(name) {
                    continue;
                }
                if self.source.can_probe_discovery_name(catalog, name)? {
                    self.emit_observed(
                        batches,
                        request,
                        catalog,
                        schema,
                        name,
                        kind,
                        output,
                        &mut pending,
                        None,
                    )
                    .await?;
                } else {
                    list = true;
                }
            }
            if !list {
                return pending.emit(batches, request, catalog, schema, jdbc).await;
            }
            exact_names = Some(visible);
        }

        for kind in [DiscoveryRelationKind::Table, DiscoveryRelationKind::View] {
            if table == DiscoveryTable::Relations
                && !request
                    .key_constraint
                    .allows(3, table_kind_name(kind, jdbc))
            {
                continue;
            }
            let listing = match kind {
                DiscoveryRelationKind::Table
                    if table == DiscoveryTable::ViewDefinitions || catalog == DEFAULT_CATALOG =>
                {
                    continue;
                }
                DiscoveryRelationKind::Table => Some(
                    self.source
                        .table_names(catalog, schema, request.context)
                        .await?,
                ),
                DiscoveryRelationKind::View if catalog == DEFAULT_CATALOG => None,
                DiscoveryRelationKind::View => match self
                    .source
                    .view_names(catalog, schema, request.context)
                    .await
                {
                    Ok(names) => Some(names),
                    Err(SystemTableError::Connector(error))
                        if DiscoveryViewDomainUnavailable::is_reported(&error) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                },
            };
            let connector_names = listing
                .iter()
                .flat_map(|names| names.iter().map(String::as_str));
            let local_names = listing.is_none().then(|| {
                self.source
                    .local_view_snapshot()
                    .names_in_namespace(catalog, schema)
            });
            let names = connector_names
                .chain(local_names.into_iter().flatten())
                .filter(|name| public(name))
                .collect::<Vec<_>>();
            let listed;
            let visible = if let Some(exact) = &exact_names {
                exact
            } else {
                listed = batches
                    .listing()
                    .tables(
                        catalog,
                        schema,
                        names.iter().map(|s| (*s).to_owned()).collect(),
                    )
                    .await?;
                &listed
            };
            let mut selected = Vec::new();
            for name in names {
                if visible.contains(name)
                    && request.key_constraint.allows(2, name)
                    && (exact_names.is_none()
                        || !self.source.can_probe_discovery_name(catalog, name)?)
                {
                    selected.push(name);
                }
            }
            let size = novarocks_connector_api::connector::ConnectorListingPageSize::DEFAULT.get();
            for page in selected.chunks(size) {
                if table == DiscoveryTable::Columns
                    && kind == DiscoveryRelationKind::Table
                    && page.len() > 1
                {
                    self.source
                        .prefetch_table_columns(
                            catalog,
                            schema,
                            page.iter().map(|s| (*s).to_owned()).collect(),
                        )
                        .await?;
                }
                for &name in page {
                    if table == DiscoveryTable::Relations {
                        emit_relation(batches, request, catalog, schema, name, kind, jdbc).await?;
                    } else if table == DiscoveryTable::ViewDefinitions
                        && !projection.view_definition
                    {
                        batches
                            .push(&[Some(catalog), Some(schema), Some(name), None])
                            .await?;
                    } else {
                        self.emit_observed(
                            batches,
                            request,
                            catalog,
                            schema,
                            name,
                            Some(kind),
                            output,
                            &mut pending,
                            None,
                        )
                        .await?;
                    }
                }
            }
        }
        pending.emit(batches, request, catalog, schema, jdbc).await
    }

    async fn discover_iceberg_view_domain(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        schema: &str,
        table: DiscoveryTable,
        jdbc: bool,
    ) -> Result<(), SystemTableError> {
        use novarocks_connector_api::connector::is_private_mv_table_name;
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_connector_types::ConnectorObjectKind;

        let views = match self
            .source
            .view_names(catalog, schema, request.context)
            .await
        {
            Ok(names) => Some(names),
            Err(SystemTableError::Connector(error))
                if DiscoveryViewDomainUnavailable::is_reported(&error) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        let tables = if table == DiscoveryTable::Relations {
            Some(
                self.source
                    .table_names(catalog, schema, request.context)
                    .await?,
            )
        } else {
            None
        };
        let names = tables
            .iter()
            .chain(views.iter())
            .flat_map(|names| names.iter())
            .filter(|name| {
                request.key_constraint.allows(2, name) && !is_private_mv_table_name(name)
            })
            .cloned()
            .collect();
        let visible = batches.listing().tables(catalog, schema, names).await?;
        let needs_kind = table == DiscoveryTable::ViewDefinitions
            || request.requires(3)
            || request.key_constraint.values_for(3).is_some();
        // The table and view listings are each sorted and charged by their original owner.
        let mut tables = tables.as_deref().unwrap_or_default().iter().peekable();
        let mut views = views.as_deref().unwrap_or_default().iter().peekable();
        loop {
            let (name, has_table, has_view) = match (tables.peek(), views.peek()) {
                (Some(left), Some(right)) if left == right => {
                    views.next();
                    (tables.next().expect("peeked table"), true, true)
                }
                (Some(left), Some(right)) if left < right => {
                    (tables.next().expect("peeked table"), true, false)
                }
                (_, Some(_)) => (views.next().expect("peeked view"), false, true),
                (Some(_), None) => (tables.next().expect("peeked table"), true, false),
                (None, None) => break,
            };
            if !visible.contains(name) {
                continue;
            }
            if !needs_kind {
                let mut row = [None; 10];
                row[..3].copy_from_slice(&[Some(catalog), Some(schema), Some(name)]);
                batches.push(&row).await?;
                continue;
            }
            let view = if has_view {
                match self
                    .source
                    .observed_public_iceberg_view(catalog, schema, name)
                    .await
                {
                    Ok(view) => view,
                    Err(SystemTableError::Connector(error))
                        if matches!(
                            error.kind(),
                            ConnectorErrorKind::CorruptData
                                | ConnectorErrorKind::NotFound
                                | ConnectorErrorKind::PermissionDenied
                                | ConnectorErrorKind::Unsupported
                                | ConnectorErrorKind::Unavailable
                        ) =>
                    {
                        tracing::debug!(%error, "Public view classification is unavailable during relation discovery");
                        None
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            match (table, view) {
                (DiscoveryTable::ViewDefinitions, Some(view))
                    if matches!(view.kind, ConnectorObjectKind::View) =>
                {
                    let definition = request
                        .requires(3)
                        .then(|| view.metadata.as_ref().ok())
                        .flatten()
                        .map(|metadata| metadata.definition.raw_sql.as_ref());
                    batches
                        .push(&[Some(catalog), Some(schema), Some(name), definition])
                        .await?;
                }
                (DiscoveryTable::Relations, view) if has_table || view.is_some() => {
                    let kind = if view
                        .is_some_and(|view| matches!(view.kind, ConnectorObjectKind::View))
                    {
                        DiscoveryRelationKind::View
                    } else {
                        DiscoveryRelationKind::Table
                    };
                    emit_relation(batches, request, catalog, schema, name, kind, jdbc).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    // Design: ADR-0351 (docs/adr/ADR-0351-isolate-iceberg-base-table-failures-in-column-listings.md)
    async fn emit_observed(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        schema: &str,
        name: &str,
        kind: Option<DiscoveryRelationKind>,
        output: DiscoveryOutput,
        pending: &mut ColumnBatch,
        listed: Option<ListedRelation>,
    ) -> Result<(), SystemTableError> {
        let DiscoveryOutput {
            table,
            projection,
            jdbc,
        } = output;
        // Table visibility has already been checked at the source. HMS
        // summaries identify foreign tables but cannot supply their columns.
        // Only a column inventory may omit a broken redirection.
        let destination = if table == DiscoveryTable::Columns
            && kind != Some(DiscoveryRelationKind::View)
            && listed.is_none()
        {
            use novarocks_sql::{analyze_error::AnalyzeErrorKind, compiler::SqlCompileError};
            match self.source.redirected_catalog(catalog, schema, name).await {
                Ok(target) => target,
                Err(SqlCompileError::Analyze(error))
                    if error.kind() == AnalyzeErrorKind::TableRedirection =>
                {
                    return Ok(());
                }
                Err(error) => return Err(SystemTableError::Redirection(Box::new(error))),
            }
        } else {
            None
        };
        let actual = destination.as_deref().unwrap_or(catalog);
        let result = match listed {
            Some(entry) => {
                self.source
                    .discover_listed_relation(entry, projection)
                    .await
            }
            None => {
                self.source
                    .discover_relation(actual, schema, name, kind, projection)
                    .await
            }
        };
        let observed = match result {
            Ok(Some(observed)) => observed,
            Ok(None) => return Ok(()),
            Err(SystemTableError::Connector(error))
                if table == DiscoveryTable::Columns
                    && kind != Some(DiscoveryRelationKind::View) =>
            {
                let Some(stage) = DiscoveryTableColumnsUnavailable::stage(&error) else {
                    return Err(error.into());
                };
                // Even the last observation can race the original cancellation or deadline.
                request
                    .context
                    .original_operation_control()
                    .check_active()?;
                tracing::info!(
                    query_id = self.source.query_id(),
                    ?catalog, ?schema, table = ?name, ?stage,
                    "Skipping unavailable table in column listing"
                );
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        match table {
            DiscoveryTable::Relations => {
                emit_relation(batches, request, catalog, schema, name, observed.kind, jdbc).await
            }
            DiscoveryTable::ViewDefinitions => {
                batches
                    .push(&[
                        Some(catalog),
                        Some(schema),
                        Some(name),
                        observed.view_definition.as_deref(),
                    ])
                    .await
            }
            DiscoveryTable::Columns => {
                if !observed.columns.is_empty() {
                    if pending.relations.first().is_some_and(|first| {
                        first.identity.catalog_name != observed.identity.catalog_name
                    }) {
                        pending
                            .emit(batches, request, catalog, schema, jdbc)
                            .await?;
                    }
                    pending.rows += observed.columns.len();
                    pending.relations.push(observed);
                    if pending.rows >= request.batch_target_rows {
                        pending
                            .emit(batches, request, catalog, schema, jdbc)
                            .await?;
                    }
                }
                Ok(())
            }
            DiscoveryTable::Schemas => unreachable!("schemas do not observe individual relations"),
        }
    }
}

/// Keep each relation's original storage while authorizing one output-sized
/// batch. Even an oversized table must be numbered against its full schema.
#[derive(Default)]
struct ColumnBatch {
    rows: usize,
    relations: Vec<DiscoveredRelation>,
}

impl ColumnBatch {
    async fn emit(
        &mut self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
        catalog: &str,
        schema: &str,
        jdbc: bool,
    ) -> Result<(), SystemTableError> {
        // Authorize against the catalog that owns this batch. Emit the
        // original SQL prefix, numbering only the surviving columns.
        let Some(first) = self.relations.first() else {
            return Ok(());
        };
        let actual = first.identity.catalog_name.as_str();
        let proposed = self
            .relations
            .iter()
            .map(|relation| {
                (
                    TableName::for_column_access(
                        schema,
                        relation.identity.table.as_ref(),
                        relation.connector_column_source.as_deref(),
                    ),
                    relation
                        .columns
                        .iter()
                        .map(|column| column.name.to_string())
                        .collect(),
                )
            })
            .collect();
        let columns = batches.listing().columns(actual, proposed).await?;
        for relation in self.relations.drain(..) {
            let name = relation.identity.table.as_ref();
            let Some(names) = columns.get(&TableName::for_column_access(
                schema,
                name,
                relation.connector_column_source.as_deref(),
            )) else {
                continue;
            };
            for (index, column) in relation
                .columns
                .iter()
                .filter(|column| names.contains(column.name.as_ref()))
                .enumerate()
            {
                if request.key_constraint.allows(3, &column.name) {
                    emit_column(batches, catalog, schema, name, index, column.into(), jdbc).await?;
                }
            }
        }
        self.rows = 0;
        Ok(())
    }
}

const fn table_kind_name(kind: DiscoveryRelationKind, jdbc: bool) -> &'static str {
    match kind {
        DiscoveryRelationKind::View => "VIEW",
        DiscoveryRelationKind::Table if jdbc => "TABLE",
        DiscoveryRelationKind::Table => "BASE TABLE",
    }
}

async fn emit_relation(
    batches: &mut Batches<'_>,
    request: &SystemTableRequest<'_>,
    catalog: &str,
    schema: &str,
    name: &str,
    kind: DiscoveryRelationKind,
    jdbc: bool,
) -> Result<(), SystemTableError> {
    let kind = table_kind_name(kind, jdbc);
    if request.key_constraint.allows(3, kind) {
        let mut row = [None; 10];
        row[..4].copy_from_slice(&[Some(catalog), Some(schema), Some(name), Some(kind)]);
        batches.push(&row).await?;
    }
    Ok(())
}

struct ColumnRow<'a> {
    extra_info: Option<&'a str>,
    name: &'a str,
    nullable: bool,
    value_type: Option<&'a novarocks_scalar_types::ValueTypeRef>,
    comment: Option<&'a str>,
    default_expression: Option<&'a str>,
}

impl<'a> From<&'a DiscoveredColumn> for ColumnRow<'a> {
    fn from(column: &'a DiscoveredColumn) -> Self {
        Self {
            name: &column.name,
            nullable: column.nullable,
            value_type: column.data_type.as_ref().map(|ty| ty.value_type()),
            comment: column.comment.as_deref(),
            extra_info: column.extra_info,
            default_expression: column.default_expression.as_deref(),
        }
    }
}

async fn emit_column(
    batches: &mut Batches<'_>,
    catalog: &str,
    schema: &str,
    relation: &str,
    index: usize,
    column: ColumnRow<'_>,
    jdbc: bool,
) -> Result<(), SystemTableError> {
    let ordinal = i64::try_from(index)
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| {
            SystemTableError::Internal("catalog column ordinal exceeds bigint".into())
        })?;
    let declaration = column.value_type.map(MetadataTypeName);
    let type_name = declaration
        .as_ref()
        .map_or(V::Null, |ty| V::FormattedText(ty));
    let nullable = V::Utf8(if column.nullable { "YES" } else { "NO" });
    let names = [
        V::Utf8(catalog),
        V::Utf8(schema),
        V::Utf8(relation),
        V::Utf8(column.name),
    ];
    if jdbc {
        let ty = column.value_type.map(JdbcColumnType::from_value);
        let mut values = [V::Null; 24];
        values[..4].copy_from_slice(&names);
        values[4] = ty.map_or(V::Null, |ty| V::Int64(ty.code));
        values[5] = type_name;
        values[6] = optional_bigint(ty.and_then(|ty| ty.column_size));
        values[7] = V::Int64(0);
        values[8] = optional_bigint(ty.and_then(|ty| ty.decimal_digits));
        values[9] = optional_bigint(ty.and_then(|ty| ty.radix));
        values[10] = V::Int64(i64::from(column.nullable));
        values[11] = column.comment.into();
        values[15] = optional_bigint(ty.and_then(|ty| ty.char_octet_length));
        values[16] = V::Int64(ordinal);
        values[17] = nullable;
        batches.push_values(&values).await
    } else {
        let mut values = [V::Null; 11];
        values[..4].copy_from_slice(&names);
        values[4] = V::Int64(ordinal);
        values[5] = column.default_expression.into();
        values[6] = nullable;
        values[7] = type_name;
        values[8] = column.comment.into();
        values[9] = column.extra_info.into();
        values[10] = column.comment.into();
        batches.push_values(&values).await
    }
}

fn optional_bigint(value: Option<i64>) -> V<'static> {
    value.map_or(V::Null, V::Int64)
}

impl CoordinatorSystemTableProvider {
    async fn jdbc_types(
        &self,
        batches: &mut Batches<'_>,
        request: &SystemTableRequest<'_>,
    ) -> Result<(), SystemTableError> {
        // Concrete SQL types currently published by the engine. Types with a
        // length, precision, element, field or argument declaration use the
        // parameterized metadata shape, as in Trino's TypesJdbcTable.
        let concrete = [
            ("tinyint", -6, Some(3), Some(10)),
            ("smallint", 5, Some(5), Some(10)),
            ("integer", 4, Some(10), Some(10)),
            ("bigint", -5, Some(19), Some(10)),
            ("real", 7, Some(24), Some(2)),
            ("double", 8, Some(53), Some(2)),
            ("boolean", 16, None, None),
            ("date", 91, Some(14), None),
            ("varbinary", -3, Some(i64::from(i32::MAX)), None),
            ("json", 2000, None, None),
            ("uuid", 2000, None, None),
            ("variant", 2000, None, None),
        ];
        for (name, code, size, radix) in concrete {
            if request.key_constraint.allows(0, name) {
                emit_jdbc_type(batches, name, code, size, radix, 3).await?;
            }
        }
        for name in [
            "array",
            "char",
            "decimal",
            "map",
            "row",
            "varchar",
            "time",
            "time with time zone",
            "timestamp",
            "timestamp with time zone",
            "interval year to month",
            "interval day to second",
        ] {
            if request.key_constraint.allows(0, name) {
                let code = if name == "array" { 2003 } else { 2000 };
                emit_jdbc_type(batches, name, code, None, None, 0).await?;
            }
        }
        Ok(())
    }
}

async fn emit_jdbc_type(
    batches: &mut Batches<'_>,
    name: &str,
    code: i64,
    size: Option<i64>,
    radix: Option<i64>,
    searchable: i64,
) -> Result<(), SystemTableError> {
    batches
        .push_values(&[
            V::Utf8(name),
            V::Int64(code),
            optional_bigint(size),
            V::Null,
            V::Null,
            V::Null,
            V::Int64(1),
            V::Boolean(false),
            V::Int64(searchable),
            V::Null,
            V::Boolean(false),
            V::Null,
            V::Null,
            V::Int64(0),
            V::Int64(0),
            V::Null,
            V::Null,
            optional_bigint(radix),
        ])
        .await
}

#[cfg(test)]
#[path = "metadata_provider/tests.rs"]
mod tests;
