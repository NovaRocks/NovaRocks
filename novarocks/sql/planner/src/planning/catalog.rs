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

//! Narrow catalog and view-analysis handoffs.
//!
//! This module carries catalog materialization and typed view-analysis facts;
//! it does not expose a parser or planner implementation tree.

use crate::column_value_type::ColumnValueType;
use std::collections::{BTreeMap, BTreeSet};

use crate::analyze_error::AnalyzeError;
use crate::planner::table::TableDef;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::{CatalogTable, ColumnDef};
#[cfg(test)]
use novarocks_sql_parser::ast::SetExpr;
use novarocks_sql_parser::ast::{Query, QueryPeriod};

/// The frozen column contract for one metadata relation.
///
/// SQL owns it because no typed column binding carries a type: the connector
/// names a metadata relation's columns and this states what they are. It is
/// re-exported through the planning surface so an application catalog can
/// analyze the same columns the connector reader produces, rather than whatever
/// shape a provider's own alias materialization happens to report.
pub use crate::analyzer::iceberg_metadata::{MetadataColumn, metadata_table_schema};
pub use crate::catalog::memory::PlannerMemoryCatalog;
pub use crate::catalog::{
    IcebergMetadataTableProvider, PlannerTableProvider, ResolvedAnalyzerTable, SqlMvViewDependency,
    SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin, TableLookupMode,
};
/// SQL metadata-relation vocabulary needed by application catalog admission.
/// This is a value-only DTO; it carries neither a table definition nor a
/// provider handle.
pub use crate::planner::table::SqlMetadataTableKind as MetadataTableKind;

/// The kind of a named Iceberg snapshot reference copied from an admitted
/// connector metadata observation.  This stays a value fact: it carries no
/// provider object, catalog handle, or metadata lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlTimeTravelReferenceKind {
    Branch,
    Tag,
}

/// One immutable snapshot-log entry copied from an admitted connector
/// metadata observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlTimeTravelSnapshotLogFacts {
    snapshot_id: i64,
    timestamp_millis: i64,
}

impl SqlTimeTravelSnapshotLogFacts {
    pub fn new(snapshot_id: i64, timestamp_millis: i64) -> Self {
        Self {
            snapshot_id,
            timestamp_millis,
        }
    }
}

/// One immutable named-reference fact copied from an admitted connector
/// metadata observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlTimeTravelNamedReferenceFacts {
    name: String,
    kind: SqlTimeTravelReferenceKind,
    snapshot_id: i64,
}

impl SqlTimeTravelNamedReferenceFacts {
    pub fn try_new(
        name: String,
        kind: SqlTimeTravelReferenceKind,
        snapshot_id: i64,
    ) -> Result<Self, String> {
        if name.is_empty() {
            return Err("iceberg time travel: named reference cannot be empty".to_string());
        }
        Ok(Self {
            name,
            kind,
            snapshot_id,
        })
    }
}

/// Validated immutable snapshot-reference facts consumed by the SQL
/// time-travel resolver.  Applications can only copy already-admitted
/// metadata into this value; SQL keeps its internal metadata representation
/// private.
pub struct SqlTimeTravelReferenceMetadataFacts {
    snapshot_ids: BTreeSet<i64>,
    snapshot_log: Vec<SqlTimeTravelSnapshotLogFacts>,
    named_references: Vec<SqlTimeTravelNamedReferenceFacts>,
    current_snapshot_id: Option<i64>,
}

impl SqlTimeTravelReferenceMetadataFacts {
    pub fn try_new(
        snapshot_ids: Vec<i64>,
        snapshot_log: Vec<SqlTimeTravelSnapshotLogFacts>,
        named_references: Vec<SqlTimeTravelNamedReferenceFacts>,
        current_snapshot_id: Option<i64>,
    ) -> Result<Self, String> {
        let mut unique_snapshot_ids = BTreeSet::new();
        for snapshot_id in snapshot_ids {
            if !unique_snapshot_ids.insert(snapshot_id) {
                return Err(
                    "iceberg time travel: snapshot facts contain duplicate snapshot IDs"
                        .to_string(),
                );
            }
        }

        Self::from_parts(
            unique_snapshot_ids,
            snapshot_log,
            named_references,
            current_snapshot_id,
        )
    }

    fn from_parts(
        snapshot_ids: BTreeSet<i64>,
        snapshot_log: Vec<SqlTimeTravelSnapshotLogFacts>,
        named_references: Vec<SqlTimeTravelNamedReferenceFacts>,
        current_snapshot_id: Option<i64>,
    ) -> Result<Self, String> {
        if current_snapshot_id.is_some_and(|snapshot_id| !snapshot_ids.contains(&snapshot_id)) {
            return Err(
                "iceberg time travel: current snapshot is not listed in snapshot facts".to_string(),
            );
        }

        let mut seen_log_entries = BTreeSet::new();
        for entry in &snapshot_log {
            if !snapshot_ids.contains(&entry.snapshot_id) {
                return Err(
                    "iceberg time travel: snapshot log references an unknown snapshot".to_string(),
                );
            }
            if !seen_log_entries.insert((entry.timestamp_millis, entry.snapshot_id)) {
                return Err(
                    "iceberg time travel: snapshot facts contain duplicate snapshot-log entries"
                        .to_string(),
                );
            }
        }

        let mut seen_reference_names = BTreeSet::new();
        for reference in &named_references {
            if !snapshot_ids.contains(&reference.snapshot_id) {
                return Err(
                    "iceberg time travel: named reference points to an unknown snapshot"
                        .to_string(),
                );
            }
            if !seen_reference_names.insert(reference.name.as_str()) {
                return Err(
                    "iceberg time travel: snapshot facts contain duplicate named references"
                        .to_string(),
                );
            }
        }

        Ok(Self {
            snapshot_ids,
            snapshot_log,
            named_references,
            current_snapshot_id,
        })
    }

    fn as_iceberg_ref_metadata(&self) -> crate::analyzer::iceberg_ref::SqlIcebergRefMetadata {
        use crate::analyzer::iceberg_ref::{
            IcebergRefKind, SqlIcebergNamedRef, SqlIcebergSnapshotLog,
        };

        crate::analyzer::iceberg_ref::SqlIcebergRefMetadata::new(
            self.snapshot_ids.iter().copied(),
            self.snapshot_log
                .iter()
                .map(|entry| SqlIcebergSnapshotLog {
                    snapshot_id: entry.snapshot_id,
                    timestamp_ms: entry.timestamp_millis,
                })
                .collect(),
            self.named_references
                .iter()
                .map(|entry| {
                    (
                        entry.name.clone(),
                        SqlIcebergNamedRef {
                            snapshot_id: entry.snapshot_id,
                            kind: match entry.kind {
                                SqlTimeTravelReferenceKind::Branch => IcebergRefKind::Branch,
                                SqlTimeTravelReferenceKind::Tag => IcebergRefKind::Tag,
                            },
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>(),
            self.current_snapshot_id,
        )
    }
}

pub use crate::analyzer::iceberg_ref::{
    SqlTimeTravelSelection, parse_time_travel_selection, query_period_end,
};

/// The logical request at one MV source occurrence. Named references retain
/// their resolved kind, while timestamps retain the original normalized bound.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum SqlMvReadChoice {
    Current,
    Branch(String),
    Tag(String),
    Snapshot(i64),
    TimestampMillis(i64),
}

impl SqlMvReadChoice {
    pub(crate) fn from_selection(
        class: crate::planner::table::SqlMvReadSelection,
        key: Option<&SqlTimeTravelSelection>,
    ) -> Result<Self, AnalyzeError> {
        use crate::planner::table::SqlMvReadSelection as Class;
        use SqlTimeTravelSelection as Key;
        match (class, key) {
            (Class::Current, None) => Ok(Self::Current),
            (Class::Branch, Some(Key::NamedReference(name))) => Ok(Self::Branch(name.clone())),
            (Class::Tag, Some(Key::NamedReference(name))) => Ok(Self::Tag(name.clone())),
            (Class::Snapshot, Some(Key::SnapshotId(id))) => Ok(Self::Snapshot(*id)),
            (Class::Snapshot, Some(Key::TimestampMillis(ms))) => Ok(Self::TimestampMillis(*ms)),
            _ => Err(AnalyzeError::internal(
                "MV source selection does not match its original request",
            )),
        }
    }

    /// Reopen with the same request key, even if several keys selected one snapshot.
    pub fn selection_key(&self) -> Option<SqlTimeTravelSelection> {
        match self {
            Self::Current => None,
            Self::Branch(name) | Self::Tag(name) => {
                Some(SqlTimeTravelSelection::NamedReference(name.clone()))
            }
            Self::Snapshot(id) => Some(SqlTimeTravelSelection::SnapshotId(*id)),
            Self::TimestampMillis(ms) => Some(SqlTimeTravelSelection::TimestampMillis(*ms)),
        }
    }

    pub fn read_selection(&self) -> crate::planner::table::SqlMvReadSelection {
        use crate::planner::table::SqlMvReadSelection as Class;
        match self {
            Self::Current => Class::Current,
            Self::Branch(_) => Class::Branch,
            Self::Tag(_) => Class::Tag,
            Self::Snapshot(_) | Self::TimestampMillis(_) => Class::Snapshot,
        }
    }
}

/// Sealed result of resolving one parsed time-travel clause against validated
/// immutable snapshot facts. Retain the original selection kind separately
/// from the snapshot used by the executable read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlTimeTravelSnapshotBindingFacts {
    snapshot_id: i64,
    selection: SqlTimeTravelSelection,
    read_selection: crate::planner::table::SqlMvReadSelection,
    relation_fqn: Box<str>,
}

impl SqlTimeTravelSnapshotBindingFacts {
    pub fn relation_fqn(&self) -> &str {
        &self.relation_fqn
    }
    pub const fn selection(&self) -> &SqlTimeTravelSelection {
        &self.selection
    }

    pub const fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub fn choice(&self) -> Result<SqlMvReadChoice, AnalyzeError> {
        SqlMvReadChoice::from_selection(self.read_selection(), Some(self.selection()))
    }

    pub(crate) const fn read_selection(&self) -> crate::planner::table::SqlMvReadSelection {
        self.read_selection
    }
}

/// Resolve a parsed `FOR VERSION/SYSTEM_TIME AS OF` clause from copied,
/// validated snapshot-reference facts.  Unknown requested snapshots and refs
/// fail closed in SQL before Core creates a synthetic table identity.
pub fn resolve_time_travel_snapshot_binding(
    version: &QueryPeriod,
    metadata: &SqlTimeTravelReferenceMetadataFacts,
    fully_qualified_name: &str,
) -> Result<SqlTimeTravelSnapshotBindingFacts, AnalyzeError> {
    let metadata = metadata.as_iceberg_ref_metadata();
    let binding = crate::analyzer::iceberg_ref::resolve_read_binding(
        version,
        &metadata,
        fully_qualified_name,
    )?;
    Ok(SqlTimeTravelSnapshotBindingFacts {
        snapshot_id: binding.snapshot_id,
        read_selection: binding.read_selection(),
        selection: parse_time_travel_selection(version, fully_qualified_name)?,
        relation_fqn: fully_qualified_name.into(),
    })
}

/// Immutable provider-neutral facts for one connector read admitted by the
/// application boundary.  This contains no connector handle or lease: those
/// remain paired with the binding token in the application request store.
pub struct ConnectorReadTableFacts {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub columns: Vec<ColumnDef>,
    pub iceberg_row_lineage_metadata_columns: Vec<ColumnDef>,
    pub schema: arrow::datatypes::SchemaRef,
    pub binding: crate::binding::SqlTableBindingId,
    pub selector: novarocks_connector_types::ConnectorReadSelector,
    pub planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts,
}

/// Opaque SQL materialization for one admitted connector read.  The embedded
/// analyzer relation is intentionally inaccessible outside this crate.
pub struct ConnectorReadTableMaterialization {
    resolved: crate::catalog::ResolvedAnalyzerTable,
    frozen_snapshot_id: Option<i64>,
}

impl ConnectorReadTableMaterialization {
    pub fn frozen_snapshot_id(&self) -> Option<i64> {
        self.frozen_snapshot_id
    }

    pub fn into_resolved_table(self) -> crate::catalog::ResolvedAnalyzerTable {
        self.resolved
    }
}

/// Copied identity facts from an opaque SQL materialization.
///
/// This is deliberately not a planner table or scan source. Consumers can
/// compare a candidate identity or form a stable digest, but cannot recreate
/// the SQL graph that carried it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlCatalogIdentityFacts {
    catalog: String,
    namespace: String,
    table: String,
}

impl SqlCatalogIdentityFacts {
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn fqn(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.namespace, self.table)
    }

    pub fn matches(&self, catalog: &str, namespace: &str, table: &str) -> bool {
        self.catalog == catalog && self.namespace == namespace && self.table == table
    }
}

/// Copied relation facts required to request connector statistics for an
/// already admitted table. This does not reveal the analyzer relation, scan
/// source, or any provider authority, so it cannot be used to rebuild a SQL
/// graph or reopen a catalog lookup.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlCatalogStatisticsFacts {
    label: String,
    columns: Vec<ColumnDef>,
}

impl SqlCatalogStatisticsFacts {
    pub fn label(&self) -> &str {
        &self.label
    }

    pub fn columns(&self) -> &[ColumnDef] {
        &self.columns
    }
}

/// Materialize immutable connector metadata facts as one SQL analyzer table.
/// The request-local binding is the only route from this table to later scan
/// preparation, so this constructor cannot recreate or replace an admission.
pub fn materialize_connector_read_table(
    facts: ConnectorReadTableFacts,
) -> Result<ConnectorReadTableMaterialization, String> {
    use crate::planner::table::{
        ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
    };

    let (scan_kind, frozen_snapshot_id) = match facts.selector {
        novarocks_connector_types::ConnectorReadSelector::Current => (
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
            None,
        ),
        novarocks_connector_types::ConnectorReadSelector::SnapshotId(snapshot_id) => (
            SqlScanKind::FrozenInputSet {
                version: SqlTableVersionSelector::Snapshot(snapshot_id),
            },
            Some(snapshot_id),
        ),
        novarocks_connector_types::ConnectorReadSelector::TimestampMicros(timestamp_micros) => {
            return Err(format!(
                "connector read selector timestamp {timestamp_micros} must resolve to a snapshot before SQL materialization"
            ));
        }
    };
    let ukfk_facts = crate::planner::table::SqlUkFkTableFacts::from_connector_planning_facts(
        &facts.schema,
        &facts.planning_facts,
    );
    let mut source = SqlScanSource::new(
        facts.binding,
        SqlTableIdentity {
            catalog: facts.catalog.clone(),
            namespace: facts.namespace.clone(),
            table: facts.table.clone(),
        },
        scan_kind,
    )
    .with_ukfk_facts(ukfk_facts);
    source.pushdown = facts.planning_facts.relation_pushdown();
    source.row_count_column = facts.planning_facts.row_count_column().cloned();
    let planner = TableDef {
        name: facts.table.clone(),
        columns: facts.columns,
        iceberg_row_lineage_metadata_columns: facts.iceberg_row_lineage_metadata_columns,
        source: ScanSource::Sql(source),
    };
    Ok(ConnectorReadTableMaterialization {
        resolved: crate::catalog::ResolvedAnalyzerTable::from_planner(
            Some(&facts.catalog),
            &facts.namespace,
            planner,
        ),
        frozen_snapshot_id,
    })
}

/// Project an admitted query-local overlay into the local SQL namespace.
/// The analyzer and planner share this logical relation name. The original
/// request binding still restores the exact Connector identity and frozen read;
/// neither the binding nor the scan kind/selector changes with the local name.
/// It cannot substitute a different table or namespace behind that lookup.
pub fn project_query_local_overlay_name(
    mut materialization: crate::catalog::ResolvedAnalyzerTable,
    namespace: &str,
    table: &str,
) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
    let identity = &materialization.catalog.identity;
    if !identity.namespace.eq_ignore_ascii_case(namespace)
        || !identity.table.eq_ignore_ascii_case(table)
    {
        return Err(format!(
            "query-local overlay `{}` does not match `default_catalog.{namespace}.{table}`",
            identity.fqn()
        ));
    }
    let crate::planner::table::ScanSource::Sql(source) = &mut materialization.planner.source;
    if source.table.catalog != identity.catalog
        || source.table.namespace != identity.namespace
        || source.table.table != identity.table
    {
        return Err("query-local overlay carries a different planner source identity".to_string());
    }
    // Project both SQL identity carriers together; the physical binding store
    // retains the unchanged original materialization behind this same token.
    source.table.catalog = "default_catalog".to_string();
    materialization.catalog.identity.catalog = "default_catalog".to_string();
    Ok(materialization)
}

/// Project one application-verified alias of the same frozen snapshot. The
/// original binding remains the physical/read authority; only this need's SQL
/// identity changes. Applications must first verify the canonical input key.
pub fn project_frozen_snapshot_sql_name(
    mut materialization: crate::catalog::ResolvedAnalyzerTable,
    target: &TableIdentity,
    snapshot: i64,
) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
    use crate::planner::table::{ScanSource, SqlScanKind, SqlTableVersionSelector};
    for name in [&target.catalog, &target.namespace, &target.table] {
        if novarocks_catalog_types::naming::normalize_identifier(name)? != *name {
            return Err("snapshot SQL alias requires canonical catalog identifiers".into());
        }
    }
    let original = &materialization.catalog.identity;
    if original.catalog != target.catalog || original.namespace != target.namespace {
        return Err("snapshot SQL alias cannot change the captured catalog or namespace".into());
    }
    let ScanSource::Sql(source) = &mut materialization.planner.source;
    if source.table.catalog != original.catalog
        || source.table.namespace != original.namespace
        || source.table.table != original.table
        || materialization.planner.name != original.table
    {
        return Err("snapshot SQL alias has inconsistent original identity carriers".into());
    }
    if !matches!(source.kind,
        SqlScanKind::FrozenInputSet { version: SqlTableVersionSelector::Snapshot(actual) }
        | SqlScanKind::Data { version: SqlTableVersionSelector::Snapshot(actual) } if actual == snapshot)
    {
        return Err("snapshot SQL alias cannot change the captured input selector".into());
    }
    source.table.table = target.table.clone();
    materialization.planner.name = target.table.clone();
    materialization.catalog.identity = target.clone();
    Ok(materialization)
}

/// Expose the selected public view columns while retaining the original
/// physical field order, names, token, and exact storage snapshot.
pub fn project_public_mv_storage(
    mut materialization: ResolvedAnalyzerTable,
    identity: &TableIdentity,
    columns: &[SqlViewColumn],
    storage_names: &[String],
    snapshot: i64,
) -> Result<ResolvedAnalyzerTable, String> {
    use crate::planner::table::{
        ScanSource, SqlMvViewProjection, SqlScanKind, SqlTableIdentity, SqlTableVersionSelector,
    };
    let ScanSource::Sql(source) = &mut materialization.planner.source;
    if !matches!(source.kind, SqlScanKind::FrozenInputSet { version: SqlTableVersionSelector::Snapshot(id) } if id == snapshot)
        || source.table.catalog != identity.catalog
        || source.mv_view.is_some()
        || columns.len() != storage_names.len()
    {
        return Err("Public MV output does not identify its exact frozen storage scan".into());
    }
    let mut projected = Vec::with_capacity(columns.len());
    let mut ordinals = Vec::with_capacity(columns.len());
    for (declared, physical) in columns.iter().zip(storage_names) {
        let (ordinal, field) = materialization
            .planner
            .columns
            .iter()
            .enumerate()
            .find(|(_, field)| &field.name == physical)
            .ok_or("Public MV output field is absent from its storage scan")?;
        let storage_type = field
            .declared_value_type()
            .map_err(|error| error.to_string())?;
        if !storage_type.same_semantics_ignoring_nullability_observed::<novarocks_functions::FunctionBindingError>(
            &declared.value_type, || Ok(()),
        ).map_err(|error| error.to_string())? || ordinals.contains(&ordinal) {
            return Err("Public MV output has a different or repeated storage field".into());
        }
        let mut field = field.clone();
        field.name = declared.name.to_string();
        projected.push(field);
        ordinals.push(ordinal);
    }
    materialization.catalog.identity = identity.clone();
    materialization.catalog.columns = projected;
    materialization.catalog.hidden_columns.clear();
    materialization
        .planner
        .iceberg_row_lineage_metadata_columns
        .clear();
    source.mv_view = Some(SqlMvViewProjection {
        identity: SqlTableIdentity {
            catalog: identity.catalog.clone(),
            namespace: identity.namespace.clone(),
            table: identity.table.clone(),
        },
        public_names: columns.iter().map(|c| c.name.to_string()).collect(),
        storage_ordinals: ordinals.into_boxed_slice(),
    });
    Ok(materialization)
}

/// Attach one application-reserved token to a local SQL relation.
///
/// Local catalog relations have no connector authority, but their scan source
/// must still carry the exact request-local token selected by the application
/// binding store. The planner table and scan source remain SQL-private.
pub fn attach_binding_to_local_materialization(
    mut materialization: crate::catalog::ResolvedAnalyzerTable,
    binding: crate::binding::SqlTableBindingId,
) -> crate::catalog::ResolvedAnalyzerTable {
    let identity = &materialization.catalog.identity;
    materialization.planner.source =
        crate::planner::table::ScanSource::Sql(crate::planner::table::SqlScanSource::new(
            binding,
            crate::planner::table::SqlTableIdentity {
                catalog: identity.catalog.clone(),
                namespace: identity.namespace.clone(),
                table: identity.table.clone(),
            },
            crate::planner::table::SqlScanKind::ConnectorRead,
        ));
    materialization
}

/// Verify that an opaque materialization carries the application-reserved
/// binding token. Any mismatch is a fail-closed admission error.
pub fn validate_materialization_binding(
    materialization: &crate::catalog::ResolvedAnalyzerTable,
    binding: crate::binding::SqlTableBindingId,
) -> Result<(), String> {
    if table_binding_id(materialization) == binding {
        Ok(())
    } else {
        Err(
            "catalog materialization produced a SQL scan with a different request binding"
                .to_string(),
        )
    }
}

/// Copy only catalog identity facts needed by application-side validation and
/// stable digest construction. The analyzer relation and SQL scan graph stay
/// inaccessible outside SQL.
pub fn materialization_identity_facts(
    materialization: &crate::catalog::ResolvedAnalyzerTable,
) -> SqlCatalogIdentityFacts {
    let identity = &materialization.catalog.identity;
    SqlCatalogIdentityFacts {
        catalog: identity.catalog.clone(),
        namespace: identity.namespace.clone(),
        table: identity.table.clone(),
    }
}

/// Copy the only SQL relation facts needed by the application statistics
/// resolver. Connector lease, table handle, version pin, and resolver stay
/// application-owned; planner and analyzer internals remain in SQL.
pub fn materialization_statistics_facts(
    materialization: &crate::catalog::ResolvedAnalyzerTable,
) -> SqlCatalogStatisticsFacts {
    SqlCatalogStatisticsFacts {
        label: materialization.catalog.identity.fqn(),
        columns: materialization.planner.columns.clone(),
    }
}

/// Build the SQL-owned analyzer relation for an already admitted metadata
/// table. Application code supplies only immutable identity/schema facts and
/// the request-local binding token; the planner graph remains internal.
pub fn resolved_metadata_table(
    catalog: &str,
    namespace: &str,
    table: &str,
    metadata_table_type: MetadataTableKind,
    columns: Vec<ColumnDef>,
    iceberg_row_lineage_metadata_columns: Vec<ColumnDef>,
    binding: crate::binding::SqlTableBindingId,
) -> crate::catalog::ResolvedAnalyzerTable {
    use crate::planner::table::{
        ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector,
    };

    let planner = TableDef {
        name: table.to_string(),
        columns,
        iceberg_row_lineage_metadata_columns,
        source: ScanSource::Sql(SqlScanSource::new(
            binding,
            SqlTableIdentity {
                catalog: catalog.to_string(),
                namespace: namespace.to_string(),
                table: table.to_string(),
            },
            SqlScanKind::Metadata {
                kind: metadata_table_type,
                version: SqlTableVersionSelector::Current,
            },
        )),
    };
    crate::catalog::ResolvedAnalyzerTable::from_planner(Some(catalog), namespace, planner)
}

/// Attach a generated SQL definition to the request-local scan that authored it.
pub fn bind_derived_metadata_view(
    mut source: ResolvedAnalyzerTable,
    binding: crate::binding::SqlTableBindingId,
    name: &str,
    raw_sql: std::sync::Arc<str>,
    columns: std::sync::Arc<[SqlViewColumn]>,
) -> Result<ResolvedAnalyzerTable, String> {
    validate_materialization_binding(&source, binding)?;
    if name.is_empty() || raw_sql.is_empty() || columns.is_empty() || source.derived_view.is_some()
    {
        return Err("connector derived view definition is invalid".into());
    }
    let identity = &source.catalog.identity;
    source.derived_view = Some(std::sync::Arc::new(crate::catalog::SqlDerivedView {
        identity: novarocks_catalog_types::naming::TableIdentity::new(
            &identity.catalog,
            &identity.namespace,
            name,
        ),
        binding,
        raw_sql,
        columns,
    }));
    Ok(source)
}
/// Resolve one local-catalog entry into SQL's opaque analyzer materialization.
/// The application may hold the catalog service, but only SQL may inspect its
/// table definition or create an analyzer relation from it.
pub fn resolve_local_catalog_table(
    catalog: &PlannerMemoryCatalog,
    database: &str,
    table: &str,
) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
    let planner = catalog.get(database, table)?;
    Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
        Some("default_catalog"),
        database,
        planner,
    ))
}

/// Read the neutral catalog schema carried by an opaque analyzer
/// materialization. This never exposes the SQL planner table or scan graph.
pub fn catalog_table(materialization: &crate::catalog::ResolvedAnalyzerTable) -> CatalogTable {
    materialization.catalog.clone()
}

/// Read durable local-catalog schema facts without exposing the SQL planner
/// entry used to store them.
pub fn local_catalog_table(
    catalog: &PlannerMemoryCatalog,
    database: &str,
    table: &str,
) -> Result<CatalogTable, String> {
    let planner = catalog.get(database, table)?;
    Ok(local_catalog_table_from_planner(database, planner))
}

/// Return the request-local binding token carried by an opaque analyzer
/// materialization.  Application validation may compare this value, but it
/// cannot inspect or mutate the SQL scan source.
pub fn table_binding_id(
    materialization: &crate::catalog::ResolvedAnalyzerTable,
) -> crate::binding::SqlTableBindingId {
    match &materialization.planner.source {
        crate::planner::table::ScanSource::Sql(source) => source.binding,
    }
}

/// Return the frozen snapshot only when this table is an admitted frozen-input
/// scan. All other SQL scan forms intentionally collapse to `None`.
pub fn frozen_input_snapshot_id(
    materialization: &crate::catalog::ResolvedAnalyzerTable,
) -> Option<i64> {
    match &materialization.planner.source {
        crate::planner::table::ScanSource::Sql(source) => match source.kind {
            crate::planner::table::SqlScanKind::FrozenInputSet {
                version: crate::planner::table::SqlTableVersionSelector::Snapshot(snapshot_id),
            } => Some(snapshot_id),
            _ => None,
        },
    }
}

fn local_catalog_table_from_planner(database: &str, planner: TableDef) -> CatalogTable {
    CatalogTable {
        identity: TableIdentity::new("default_catalog", database, &planner.name),
        columns: planner.columns,
        hidden_columns: planner.iceberg_row_lineage_metadata_columns,
    }
}

/// Register one closed connector-read relation for an application behavior
/// test. The fixture keeps the `TableDef` and scan-source construction inside
/// SQL; callers supply only catalog-visible schema facts.
#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub fn register_test_connector_read_table(
    catalog: &mut PlannerMemoryCatalog,
    database: &str,
    table: &str,
    columns: Vec<ColumnDef>,
) -> Result<(), String> {
    catalog.register(
        database,
        TableDef {
            name: table.to_string(),
            columns,
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: crate::planner::table::test_sql_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
    )
}

/// Register a current Iceberg data scan for MV maintenance tests.
#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub fn register_test_iceberg_data_table(
    catalog: &mut PlannerMemoryCatalog,
    database: &str,
    table: &str,
    columns: Vec<ColumnDef>,
) -> Result<(), String> {
    catalog.register(
        database,
        TableDef {
            name: table.to_string(),
            columns,
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: crate::planner::table::test_sql_scan_source(
                crate::planner::table::SqlScanKind::Data {
                    version: crate::planner::table::SqlTableVersionSelector::Current,
                },
            ),
        },
    )
}

/// Test-only sealed local table facts for Core behavior tests that validate
/// catalog-visible schema changes. The planner table and scan source remain
/// private to SQL; callers cannot construct or inspect either raw type.
#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub struct SqlTestDeltaTableFacts(TableDef);

#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub fn test_delta_table_facts(
    columns: Vec<ColumnDef>,
    iceberg_row_lineage_metadata_columns: Vec<ColumnDef>,
) -> SqlTestDeltaTableFacts {
    SqlTestDeltaTableFacts(TableDef {
        name: "test_delta_table".to_string(),
        columns,
        iceberg_row_lineage_metadata_columns,
        source: crate::planner::table::test_sql_scan_source(
            crate::planner::table::SqlScanKind::FrozenInputSet {
                version: crate::planner::table::SqlTableVersionSelector::Snapshot(1),
            },
        ),
    })
}

#[cfg(any(test, novarocks_dev_controls))]
impl SqlTestDeltaTableFacts {
    #[doc(hidden)]
    pub fn columns(&self) -> &[ColumnDef] {
        &self.0.columns
    }

    #[doc(hidden)]
    pub fn iceberg_row_lineage_metadata_columns(&self) -> &[ColumnDef] {
        &self.0.iceberg_row_lineage_metadata_columns
    }

    #[doc(hidden)]
    pub fn push_iceberg_row_lineage_metadata_column(&mut self, column: ColumnDef) {
        self.0.iceberg_row_lineage_metadata_columns.push(column);
    }
}

/// One visible output column of a validated external view definition.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewOutputColumn {
    pub name: String,
    pub data_type: arrow::datatypes::DataType,
    pub nullable: bool,
}

/// Analyze a view query using only the immutable table-provider contract.
/// Catalog application retains the provider and any connector authority.
pub fn analyze_view_query(
    query: &Query,
    provider: &dyn PlannerTableProvider,
    database: &str,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<Vec<ViewOutputColumn>, crate::compiler::SqlCompileError> {
    let (resolved, _ctes, factory) = crate::analyzer::analyze_with_function_catalog(
        query,
        provider,
        database,
        functions,
        constant_policy,
        control,
    )
    .map_err(crate::compiler::SqlCompileError::from)?;
    super::mv::validate_persistable_output(&resolved, &factory)
        .map_err(crate::compiler::SqlCompileError::Compilation)?;
    Ok(resolved
        .output_columns
        .into_iter()
        .filter(|column| !column.is_internal)
        .map(|column| ViewOutputColumn {
            name: column.name,
            data_type: column.value_type.data_type().clone(),
            nullable: column.value_type.nullable(),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn m07_external_view_rejects_complete_nested_private_type_without_top_domain() {
        use arrow::datatypes::{DataType, Field};
        use novarocks_scalar_types::arrow_logical_type::{LogicalType, field_with_logical_type};
        use std::sync::Arc;

        let mut catalog = PlannerMemoryCatalog::default();
        register_test_connector_read_table(
            &mut catalog,
            "default",
            "nested",
            vec![ColumnDef {
                name: "state".into(),
                data_type: DataType::List(Arc::new(field_with_logical_type(
                    Field::new("item", DataType::Binary, true),
                    LogicalType::Percentile,
                ))),
                nullable: true,
                write_default: None,
                logical_type: Some(novarocks_catalog_types::schema::SqlType::Array(Box::new(
                    novarocks_catalog_types::schema::SqlType::Percentile,
                ))),
            }],
        )
        .unwrap();
        let query = &novarocks_sql_parser::parser::parse_query("SELECT state FROM nested").unwrap();
        let functions = sql_catalog![Identity];
        assert_eq!(
            analyze_view_query(
                query,
                &catalog,
                "default",
                functions,
                crate::constant::test_constant_policy(),
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .map_err(|error| error.to_string()),
            Err(
                "Object and Percentile result domains are unsupported for persisted schemas".into()
            )
        );
    }

    fn test_binding_allocator() -> crate::binding::SqlTableBindingAllocator {
        crate::binding::SqlTableBindingAllocator::try_new_for_test(
            NonZeroU64::new(17).expect("test scope is nonzero"),
        )
        .expect("test allocator")
    }

    fn connector_read_materialization(
        binding: crate::binding::SqlTableBindingId,
    ) -> crate::catalog::ResolvedAnalyzerTable {
        materialize_connector_read_table(ConnectorReadTableFacts {
            catalog: "ice".to_string(),
            namespace: "analytics".to_string(),
            table: "orders".to_string(),
            columns: vec![ColumnDef {
                name: "order_id".to_string(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            schema: Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("order_id", arrow::datatypes::DataType::Int64, false),
            ])),
            binding,
            selector: novarocks_connector_types::ConnectorReadSelector::Current,
            planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
        })
        .expect("materialize connector test facts")
        .into_resolved_table()
    }

    fn parsed_time_travel_clause(sql: &str) -> QueryPeriod {
        let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse time travel");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select query");
        };
        let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
            panic!("table relation");
        };
        let version = table.query_period.as_ref().expect("query period");
        version.clone()
    }

    fn time_travel_metadata() -> SqlTimeTravelReferenceMetadataFacts {
        SqlTimeTravelReferenceMetadataFacts::try_new(
            vec![10, 20],
            vec![
                SqlTimeTravelSnapshotLogFacts::new(10, 1_700_000_000_000),
                SqlTimeTravelSnapshotLogFacts::new(20, 1_700_000_001_000),
            ],
            vec![
                SqlTimeTravelNamedReferenceFacts::try_new(
                    "dev".to_string(),
                    SqlTimeTravelReferenceKind::Branch,
                    20,
                )
                .expect("valid named reference"),
                SqlTimeTravelNamedReferenceFacts::try_new(
                    "backup".to_string(),
                    SqlTimeTravelReferenceKind::Tag,
                    20,
                )
                .expect("valid named reference"),
            ],
            Some(20),
        )
        .expect("valid snapshot facts")
    }

    #[test]
    fn test_catalog_fixture_registers_only_catalog_visible_schema_facts() {
        let mut catalog = PlannerMemoryCatalog::default();
        catalog
            .create_database("analytics")
            .expect("create database");
        register_test_connector_read_table(
            &mut catalog,
            "analytics",
            "orders",
            vec![ColumnDef {
                name: "order_id".to_string(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
        )
        .expect("register sealed connector fixture");
        assert!(catalog.get("analytics", "orders").is_ok());
    }

    #[test]
    fn sqlx4a_catalog_binding_facts_are_opaque_and_fail_closed() {
        let mut allocator = test_binding_allocator();
        let original = allocator.allocate().expect("original binding");
        let replacement = allocator.allocate().expect("replacement binding");
        let materialization = connector_read_materialization(original);

        let identity = materialization_identity_facts(&materialization);
        assert_eq!(identity.fqn(), "ice.analytics.orders");
        assert!(identity.matches("ice", "analytics", "orders"));
        assert!(!identity.matches("ice", "analytics", "customers"));
        validate_materialization_binding(&materialization, original)
            .expect("original binding validates");
        assert!(validate_materialization_binding(&materialization, replacement).is_err());

        let local = attach_binding_to_local_materialization(materialization, replacement);
        validate_materialization_binding(&local, replacement)
            .expect("local materialization carries the replacement token");
        assert!(validate_materialization_binding(&local, original).is_err());
        assert_eq!(materialization_identity_facts(&local), identity);
    }

    #[test]
    fn query_local_overlay_name_keeps_the_original_binding_and_scan_contract() {
        let mut allocator = test_binding_allocator();
        let binding = allocator.allocate().unwrap();
        let original = connector_read_materialization(binding);
        let projected = project_query_local_overlay_name(original.clone(), "ANALYTICS", "OrDeRs")
            .expect("same relation in the query-local SQL catalog");
        assert_eq!(
            materialization_identity_facts(&projected).fqn(),
            "default_catalog.analytics.orders"
        );
        assert_eq!(
            materialization_identity_facts(&original).fqn(),
            "ice.analytics.orders"
        );
        let (
            crate::planner::table::ScanSource::Sql(projected_source),
            crate::planner::table::ScanSource::Sql(original_source),
        ) = (&projected.planner.source, &original.planner.source);
        let mut expected_source = original_source.clone();
        expected_source.table.catalog = "default_catalog".to_string();
        assert_eq!(projected_source, &expected_source);
        assert_eq!(projected.planner.name, original.planner.name);
        assert_eq!(projected.catalog.columns, original.catalog.columns);
        assert_eq!(table_binding_id(&projected), binding);
    }

    #[test]
    fn query_local_overlay_name_refuses_a_different_relation() {
        let mut allocator = test_binding_allocator();
        let binding = allocator.allocate().unwrap();
        let original = connector_read_materialization(binding);
        assert!(project_query_local_overlay_name(original.clone(), "other", "orders").is_err());
        assert!(project_query_local_overlay_name(original, "analytics", "customers").is_err());
    }

    #[test]
    fn query_local_overlay_name_does_not_hide_a_mismatched_planner_source() {
        let mut allocator = test_binding_allocator();
        let binding = allocator.allocate().unwrap();
        let mut original = connector_read_materialization(binding);
        let crate::planner::table::ScanSource::Sql(source) = &mut original.planner.source;
        source.table.catalog = "other".to_string();
        assert!(project_query_local_overlay_name(original, "analytics", "orders").is_err());
    }

    #[test]
    fn public_mv_storage_projects_mapping_without_changing_scan_names_or_binding() {
        use crate::planner::table::{ScanSource, SqlScanKind, SqlTableVersionSelector};
        use novarocks_scalar_types::FunctionValueType;

        let mut allocator = test_binding_allocator();
        let binding = allocator.allocate().unwrap();
        let mut original = connector_read_materialization(binding);
        let mut second = original.planner.columns[0].clone();
        second.name = "physical_second".into();
        original.planner.columns.push(second);
        let ScanSource::Sql(source) = &mut original.planner.source;
        source.kind = SqlScanKind::FrozenInputSet {
            version: SqlTableVersionSelector::Snapshot(420),
        };
        let public = TableIdentity::new("ice", "public_schema", "a_view");
        let columns = ["logical_second", "logical_first"].map(|name| SqlViewColumn {
            name: name.into(),
            value_type: FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
        });
        let fields = ["physical_second".to_string(), "order_id".to_string()];
        let projection =
            project_public_mv_storage(original.clone(), &public, &columns, &fields, 420).unwrap();
        assert_eq!(table_binding_id(&projection), binding);
        assert_eq!(projection.catalog.identity, public);
        assert_eq!(projection.catalog.columns[0].name, "logical_second");
        assert_eq!(projection.catalog.columns[1].name, "logical_first");
        assert_eq!(projection.planner.columns, original.planner.columns);
        let ScanSource::Sql(projected) = &projection.planner.source;
        assert_eq!(projected.table.table, "orders");
        assert_eq!(
            projected
                .mv_view
                .as_ref()
                .map(|view| view.storage_ordinals.as_ref()),
            Some([1, 0].as_slice())
        );
        let mut table = projection.planner;
        let ScanSource::Sql(source) = &mut table.source;
        source.display_mv = source.mv_view.take().map(std::sync::Arc::new);
        let scan = crate::planner::payload::PlanScanNode {
            database: "private".into(),
            table,
            alias: None,
            columns: vec![],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        };
        use crate::explain::visibility;
        assert_eq!(visibility::table(&scan), ("ice", "public_schema", "a_view"));
        assert_eq!(
            visibility::column(&scan, "order_id").unwrap(),
            "logical_first"
        );
        assert_eq!(
            visibility::column(&scan, "physical_second").unwrap(),
            "logical_second"
        );
        assert!(visibility::column(&scan, "unknown_helper").is_err());
        assert!(project_public_mv_storage(original, &public, &columns, &fields, 421).is_err());
    }

    #[test]
    fn statistics_facts_copy_only_label_and_columns() {
        let mut allocator = test_binding_allocator();
        let binding = allocator.allocate().expect("binding");
        let materialization = connector_read_materialization(binding);

        let facts = materialization_statistics_facts(&materialization);
        assert_eq!(facts.label(), "ice.analytics.orders");
        assert_eq!(facts.columns().len(), 1);
        assert_eq!(facts.columns()[0].name, "order_id");
    }

    #[test]
    fn time_travel_binding_resolves_parsed_snapshot_and_named_ref() {
        use crate::planner::table::SqlMvReadSelection;

        let metadata = time_travel_metadata();

        let snapshot = resolve_time_travel_snapshot_binding(
            &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 10"),
            &metadata,
            "ice.analytics.t",
        )
        .expect("known snapshot resolves");
        assert_eq!(snapshot.snapshot_id(), 10);
        assert_eq!(snapshot.read_selection(), SqlMvReadSelection::Snapshot);
        assert_eq!(
            snapshot.selection(),
            &SqlTimeTravelSelection::SnapshotId(10)
        );

        let named_ref = resolve_time_travel_snapshot_binding(
            &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 'dev'"),
            &metadata,
            "ice.analytics.t",
        )
        .expect("known named reference resolves");
        assert_eq!(named_ref.snapshot_id(), 20);
        assert_eq!(named_ref.read_selection(), SqlMvReadSelection::Branch);
        assert_eq!(
            named_ref.selection(),
            &SqlTimeTravelSelection::NamedReference("dev".into())
        );

        let tag = resolve_time_travel_snapshot_binding(
            &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 'backup'"),
            &metadata,
            "ice.analytics.t",
        )
        .expect("known tag resolves");
        assert_eq!(tag.snapshot_id(), 20);
        assert_eq!(tag.read_selection(), SqlMvReadSelection::Tag);

        let timestamp = resolve_time_travel_snapshot_binding(
            &parsed_time_travel_clause("SELECT id FROM t FOR TIMESTAMP AS OF 1700000000500"),
            &metadata,
            "ice.analytics.t",
        )
        .expect("snapshot log resolves timestamp");
        assert_eq!(timestamp.snapshot_id(), 10);
        assert_eq!(timestamp.read_selection(), SqlMvReadSelection::Snapshot);
        assert_eq!(
            timestamp.selection(),
            &SqlTimeTravelSelection::TimestampMillis(1700000000500)
        );
    }

    #[test]
    fn time_travel_request_identity_reuses_the_original_literal_parser_without_syntax_spans() {
        let number =
            parsed_time_travel_clause("SELECT id FROM t FOR TIMESTAMP AS OF 1700000000000");
        let text = parsed_time_travel_clause(
            "SELECT id FROM ice.analytics.t FOR TIMESTAMP AS OF '2023-11-14 22:13:20'",
        );
        assert_ne!(number.span, text.span);
        assert_eq!(
            parse_time_travel_selection(&number, "t").unwrap(),
            parse_time_travel_selection(&text, "ice.analytics.t").unwrap()
        );
    }

    #[test]
    fn time_travel_facts_reject_duplicate_and_unknown_snapshot_links() {
        let Err(duplicate) = SqlTimeTravelReferenceMetadataFacts::try_new(
            vec![10, 10],
            Vec::new(),
            Vec::new(),
            None,
        ) else {
            panic!("duplicate snapshots must fail closed");
        };
        assert!(duplicate.contains("duplicate snapshot IDs"));

        let Err(unknown_reference) = SqlTimeTravelReferenceMetadataFacts::try_new(
            vec![10],
            Vec::new(),
            vec![
                SqlTimeTravelNamedReferenceFacts::try_new(
                    "dev".to_string(),
                    SqlTimeTravelReferenceKind::Branch,
                    11,
                )
                .expect("nonempty reference name"),
            ],
            None,
        ) else {
            panic!("unknown named-reference snapshot must fail closed");
        };
        assert!(unknown_reference.contains("unknown snapshot"));

        let Err(unknown_current) = SqlTimeTravelReferenceMetadataFacts::try_new(
            vec![10],
            Vec::new(),
            Vec::new(),
            Some(11),
        ) else {
            panic!("unknown current snapshot must fail closed");
        };
        assert!(unknown_current.contains("current snapshot is not listed"));
    }

    #[test]
    fn time_travel_binding_rejects_unknown_requested_snapshot() {
        let Err(err) = resolve_time_travel_snapshot_binding(
            &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 999"),
            &time_travel_metadata(),
            "ice.analytics.t",
        ) else {
            panic!("unknown requested snapshot must fail closed");
        };
        assert!(err.message().contains("snapshot 999 not found"));
    }
}
