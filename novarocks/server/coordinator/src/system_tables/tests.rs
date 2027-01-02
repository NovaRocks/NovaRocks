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

//! Focused provider facts from fake statement sources. No external service or
//! process is started; held fixture storage proves snapshot custody transfers.
use super::*;
use arrow::{
    array::{Array, StringViewArray},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorRequestContext, DiscoveredColumn, DiscoveredRelation, DiscoveryProjection,
    DiscoveryRelationKind,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_mv::persistence::codec::BindingDocument;
use novarocks_query::{
    system_tables::{
        SystemTableError, SystemTableLookup, SystemTableProvider, SystemTableRegistry,
        SystemTableRequest, SystemTableSnapshot,
    },
    view::{LocalViewSnapshot, QueryViewService, ViewService},
};
use novarocks_resource_api::stop::StopSource;
use novarocks_scalar_types::{ValueTypeStorageHold, ValueTypeStorageLifetime};
use novarocks_sql::system_table::{
    SystemTableBinding, SystemTableDeclaration, SystemTableKeyConstraint, SystemTableKeyValues,
};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

mod columns;

struct Hold {
    _batches: Vec<ValueTypeStorageLifetime>,
}
impl ValueTypeStorageHold for Hold {}
fn held() -> ValueTypeStorageLifetime {
    ValueTypeStorageLifetime::held(Arc::new(Hold { _batches: vec![] }))
}
struct Inventory(std::vec::IntoIter<MaterializedViewFacts>);
#[async_trait]
impl MaterializedViewInventory for Inventory {
    async fn next(&mut self) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
        Ok(self.0.next())
    }
}
struct SnapshotInput {
    declaration: Arc<SystemTableDeclaration>,
    columns: Vec<usize>,
    rows: Vec<SystemTableRow>,
    batches: Vec<MaterializedSystemTableBatch>,
}
struct Source {
    policy: Arc<novarocks_access_control_testkit::TestPolicy>,
    runtime: Option<(
        CoordinatorRuntimeMetadata,
        novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    )>,
    local: LocalViewSnapshot,
    calls: Mutex<Vec<String>>,
    schemas: Vec<String>,
    tables: Vec<String>,
    views: Result<Vec<String>, ConnectorError>,
    iceberg_public_views: bool,
    table_error: Option<ConnectorError>,
    relation_error: Option<ConnectorError>,
    on_relation_error: Option<Box<dyn Fn() + Send + Sync>>,
    output_error: Option<ConnectorError>,
    stop_after_view: Option<StopSource>,
    mvs: Vec<MaterializedViewFacts>,
    observed: Result<Option<&'static str>, ConnectorError>,
    upstream: Result<Vec<String>, ConnectorError>,
    batch_sizes: Mutex<Vec<usize>>,
    snapshot: Mutex<Option<SnapshotInput>>,
}
impl Source {
    fn new() -> Self {
        Self {
            policy: Arc::default(),
            runtime: None,
            local: QueryViewService::new().catalog_snapshot().unwrap(),
            calls: Mutex::new(vec![]),
            schemas: vec!["db".into(), "other".into()],
            tables: vec!["t".into()],
            views: Ok(vec!["v".into()]),
            iceberg_public_views: false,
            table_error: None,
            relation_error: None,
            on_relation_error: None,
            output_error: None,
            stop_after_view: None,
            mvs: vec![],
            observed: Ok(None),
            upstream: Ok(vec![]),
            batch_sizes: Mutex::new(vec![]),
            snapshot: Mutex::new(None),
        }
    }
    fn call(&self, name: impl Into<String>) {
        self.calls.lock().unwrap().push(name.into());
    }
}
#[async_trait]
impl novarocks_mv::system_tables::MaterializedViewSource for Source {
    async fn materialized_views(
        &self,
        fresh: bool,
        _definition: bool,
        keys: &novarocks_sql::system_table::SystemTableKeyConstraint,
        _context: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError> {
        self.call("inventory");
        let mut rows = self.mvs.clone();
        for row in &mut rows {
            if fresh
                && !row.unavailable
                && keys.allows(0, &row.catalog)
                && keys.allows(1, &row.schema)
                && keys.allows(2, &row.name)
            {
                self.call("observe");
                row.qualified_freshness = self.observed.clone()?;
            }
        }
        Ok(Box::new(Inventory(rows.into_iter())))
    }
    async fn materialized_view_states(
        &self,
        keys: &novarocks_sql::system_table::SystemTableKeyConstraint,
        context: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError> {
        self.materialized_views(false, false, keys, context).await
    }
    async fn upstream_materialized_views(
        &self,
        _: &BindingDocument,
        _: &ConnectorRequestContext,
    ) -> Result<Vec<String>, SystemTableError> {
        self.call("dependencies");
        self.upstream.clone().map_err(Into::into)
    }
}
#[async_trait]
impl StatementSystemTableSource for Source {
    fn access(&self) -> Result<novarocks_access_control::StatementAccess, SystemTableError> {
        let novarocks_connector_types::OperationIdentity::Statement(subject) =
            novarocks_connector_types::testkit::statement_operation_identity()
        else {
            unreachable!()
        };
        Ok(novarocks_access_control::StatementAccess {
            subject,
            policy: self.policy.clone(),
        })
    }

    fn runtime_metadata(&self) -> Option<RuntimeMetadataObservation<'_>> {
        let (metadata, capacity) = self.runtime.as_ref()?;
        Some(RuntimeMetadataObservation { metadata, capacity })
    }
    fn catalog_names(&self) -> Result<super::MetadataNames, SystemTableError> {
        Ok(super::MetadataNames::fixture(vec![
            "ice".into(),
            "system".into(),
        ]))
    }
    fn supports_discovery(&self, _: &str) -> Result<bool, SystemTableError> {
        Ok(true)
    }
    fn can_probe_discovery_name(&self, _: &str, name: &str) -> Result<bool, SystemTableError> {
        Ok(
            novarocks_catalog_types::naming::normalize_identifier(name)
                .is_ok_and(|key| key == name),
        )
    }
    fn has_public_iceberg_views(&self, _: &str) -> Result<bool, SystemTableError> {
        Ok(self.iceberg_public_views)
    }

    async fn observed_public_iceberg_view(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
    ) -> Result<Option<novarocks_connector_types::ConnectorCurrentView>, SystemTableError> {
        use novarocks_connector_types::CatalogName;
        use novarocks_connector_types::{
            ConnectorCurrentView, ConnectorIcebergViewVersion, ConnectorObjectKind,
            ConnectorStorageTableIdentifier, ConnectorViewIdentity,
        };
        self.call(format!("load-view:{name}"));
        let unavailable =
            || ConnectorError::new(ConnectorErrorKind::CorruptData, "malformed fixture view");
        let kind = match name {
            "bad" => return Err(unavailable().into()),
            "m" => ConnectorObjectKind::MaterializedView {
                storage_table: ConnectorStorageTableIdentifier {
                    namespace: Arc::from([Arc::from(schema)]),
                    name: "__novarocks_mv_storage_backing".into(),
                    catalog: None,
                },
            },
            _ => ConnectorObjectKind::View,
        };
        Ok(Some(ConnectorCurrentView {
            identity: ConnectorViewIdentity {
                catalog_name: CatalogName::try_from_canonical(catalog).unwrap(),
                namespace: schema.into(),
                view: name.into(),
            },
            version: ConnectorIcebergViewVersion {
                uuid: [1; 16],
                version_id: 1,
            },
            version_timestamp_ms: Some(4),
            kind,
            creation_operation: None,
            metadata_location: None,
            storage_catalog_present: false,
            metadata: Err(unavailable()),
        }))
    }

    async fn discover_relation(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        kind: Option<DiscoveryRelationKind>,
        projection: DiscoveryProjection,
    ) -> Result<Option<DiscoveredRelation>, SystemTableError> {
        use novarocks_connector_types::{CatalogName, ConnectorTableIdentity};
        use novarocks_scalar_types::FunctionValueType;

        self.call(format!("discover:{name}:{kind:?}"));
        if let Some(error) = &self.relation_error
            && matches!(name, "t_bad" | "z_bad" | "MixedTable")
        {
            if let Some(on_error) = &self.on_relation_error {
                on_error();
            }
            return Err(error.clone().into());
        }
        if name == "view_sql" && projection.view_definition {
            return Ok(Some(DiscoveredRelation {
                connector_column_source: None,
                identity: ConnectorTableIdentity {
                    catalog_name: CatalogName::try_from_canonical(catalog).unwrap(),
                    namespace: schema.into(),
                    table: name.into(),
                },
                kind: DiscoveryRelationKind::View,
                columns: Vec::new(),
                view_definition: Some("SELECT /* original */ x FROM hidden_base".into()),
                version: None,
                retention: held(),
            }));
        }
        if !matches!(name, "t_ok" | "t_second") {
            return Ok(None);
        }
        let requested = projection.columns.expect("column discovery");
        let columns = [("id", DataType::Int32), ("raw", DataType::Binary)]
            .into_iter()
            .map(|(name, ty)| DiscoveredColumn {
                extra_info: None,
                name: name.into(),
                nullable: true,
                data_type: requested
                    .data_type
                    .then(|| FunctionValueType::new(ty, true)),
                comment: None,
                default_expression: None,
            })
            .collect();
        Ok(Some(DiscoveredRelation {
            connector_column_source: None,
            identity: ConnectorTableIdentity {
                catalog_name: CatalogName::try_from_canonical(catalog).unwrap(),
                namespace: schema.into(),
                table: name.into(),
            },
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version: None,
            retention: held(),
        }))
    }
    async fn schema_names(
        &self,
        _catalog: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        self.call("schemas");
        Ok(MetadataNames::fixture(self.schemas.clone()))
    }
    async fn schema_exists(
        &self,
        _catalog: &str,
        schema: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<bool, SystemTableError> {
        self.call(format!("exists:{schema}"));
        let key = novarocks_catalog_types::naming::normalize_identifier(schema).unwrap();
        Ok(self.schemas.contains(&key))
    }
    async fn table_names(
        &self,
        _catalog: &str,
        schema: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        self.call(format!("tables:{schema}"));
        if let Some(error) = &self.table_error {
            return Err(error.clone().into());
        }
        Ok(MetadataNames::fixture(self.tables.clone()))
    }
    async fn view_names(
        &self,
        _catalog: &str,
        schema: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        self.call(format!("views:{schema}"));
        if let Some(stop) = &self.stop_after_view {
            stop.request_stop();
        }
        self.views
            .clone()
            .map(MetadataNames::fixture)
            .map_err(Into::into)
    }
    fn local_view_snapshot(&self) -> &LocalViewSnapshot {
        &self.local
    }
    async fn project_product_rows(
        &self,
        request: &novarocks_query::system_tables::SystemTableRequest<'_>,
        batches: &mut novarocks_query::system_tables::Batches<'_>,
    ) -> Result<(), novarocks_query::system_tables::SystemTableError> {
        novarocks_mv::system_tables::project_rows(self, request, batches).await
    }
    fn begin_snapshot(
        &self,
        declaration: Arc<SystemTableDeclaration>,
        columns: &[usize],
    ) -> Result<(), SystemTableError> {
        *self.snapshot.lock().unwrap() = Some(SnapshotInput {
            declaration,
            columns: columns.to_vec(),
            rows: vec![],
            batches: vec![],
        });
        Ok(())
    }
    fn stage_row(&self, values: &[SystemValueRef<'_>]) -> Result<RowStage, SystemTableError> {
        if let Some(error) = &self.output_error {
            return Err(error.clone().into());
        }
        let mut snapshot = self.snapshot.lock().unwrap();
        let input = snapshot.as_mut().unwrap();
        input.rows.push(
            input
                .columns
                .iter()
                .map(|ordinal| {
                    novarocks_query::system_tables::copy_value(values[*ordinal]).unwrap()
                })
                .collect(),
        );
        Ok(RowStage::Staged)
    }
    async fn materialize_batch(&self) -> Result<(), SystemTableError> {
        let mut snapshot = self.snapshot.lock().unwrap();
        let input = snapshot.as_mut().unwrap();
        self.batch_sizes.lock().unwrap().push(input.rows.len());
        // This is a fake fact source, not a proof of production capacity. The
        // real CPU source owns the original-window construction tests.
        let mut exact =
            |_: std::alloc::Layout| Ok::<_, novarocks_scalar_types::CompileControlError>(());
        let mut opaque = |_: usize| Ok::<_, novarocks_scalar_types::CompileControlError>(());
        let storage = held();
        let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
            storage.clone(),
            &mut exact,
            &mut opaque,
        );
        let batch = build_system_table_batch(
            &input.declaration,
            &input.columns,
            &input.rows,
            &mut creation,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )?;
        input
            .batches
            .push(MaterializedSystemTableBatch { batch, storage });
        input.rows.clear();
        Ok(())
    }
    async fn finish_snapshot(&self) -> Result<SystemTableSnapshot, SystemTableError> {
        let input = self.snapshot.lock().unwrap().take().unwrap();
        let (data, storage): (Vec<_>, Vec<_>) = input
            .batches
            .into_iter()
            .map(|batch| (batch.batch, batch.storage))
            .unzip();
        SystemTableSnapshot::try_new(
            data,
            ValueTypeStorageLifetime::held(Arc::new(Hold { _batches: storage })),
        )
    }
}
fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}
fn declaration(
    registry: &SystemTableRegistry,
    binding: SystemTableBinding,
    schema: &str,
    table: &str,
) -> Arc<SystemTableDeclaration> {
    let SystemTableLookup::Declared(value) = registry.declare(&binding, schema, table) else {
        panic!("declared")
    };
    value
}
fn keys(values: &[(usize, &[&str])]) -> SystemTableKeyConstraint {
    let mut keys = SystemTableKeyConstraint::default();
    for (ordinal, values) in values {
        keys.set_values(
            *ordinal,
            SystemTableKeyValues::Values(values.iter().map(|v| (*v).into()).collect()),
        );
    }
    keys
}
async fn snapshot(
    source: Arc<Source>,
    binding: SystemTableBinding,
    schema: &str,
    table: &str,
    columns: Vec<usize>,
    keys: SystemTableKeyConstraint,
    target: usize,
) -> Result<SystemTableSnapshot, SystemTableError> {
    let registry = Arc::new(
        SystemTableRegistry::try_new(
            (table == "materialized_view_states").then(materialized_view_states_registration),
        )
        .unwrap(),
    );
    let declaration = declaration(&registry, binding, schema, table);
    let context = context();
    let request =
        SystemTableRequest::try_new(declaration, columns, keys, &context, target).unwrap();
    CoordinatorSystemTableProvider::new(registry, source)
        .snapshot(&request)
        .await
}
fn rows(snapshot: &SystemTableSnapshot) -> Vec<Vec<Option<String>>> {
    snapshot
        .batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if let Some(numbers) =
                            column.as_any().downcast_ref::<arrow::array::Int64Array>()
                        {
                            return numbers
                                .is_valid(row)
                                .then(|| numbers.value(row).to_string());
                        }
                        column
                            .as_any()
                            .downcast_ref::<StringViewArray>()
                            .unwrap()
                            .is_valid(row)
                            .then(|| {
                                column
                                    .as_any()
                                    .downcast_ref::<StringViewArray>()
                                    .unwrap()
                                    .value(row)
                                    .to_string()
                            })
                    })
                    .collect()
            })
        })
        .collect()
}
#[tokio::test]
async fn iceberg_names_only_merge_domains_and_type_projection_loads_only_public_views() {
    let mut source = Source::new();
    source.iceberg_public_views = true;
    source.tables = [
        "t",
        "v",
        "__novarocks_mv_storage_backing",
        "__novarocks_mv_state_backing",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    source.views = Ok(["m", "v", "bad"].into_iter().map(str::to_owned).collect());
    let source = Arc::new(source);
    let binding = SystemTableBinding::Catalog("ice".into());
    let keys = keys(&[(1, &["db"])]);
    let names = snapshot(
        source.clone(),
        binding.clone(),
        "information_schema",
        "tables",
        vec![2],
        keys.clone(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&names),
        ["bad", "m", "t", "v"].map(|name| vec![Some(name.into())])
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        ["exists:db", "views:db", "tables:db"]
    );
    source.calls.lock().unwrap().clear();
    let typed = snapshot(
        source.clone(),
        binding.clone(),
        "information_schema",
        "tables",
        vec![2, 3],
        keys.clone(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&typed),
        [("m", "BASE TABLE"), ("t", "BASE TABLE"), ("v", "VIEW")]
            .map(|(name, kind)| vec![Some(name.into()), Some(kind.into())])
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        [
            "exists:db",
            "views:db",
            "tables:db",
            "load-view:bad",
            "load-view:m",
            "load-view:v",
        ]
    );
    source.calls.lock().unwrap().clear();
    let views = snapshot(
        source.clone(),
        binding,
        "information_schema",
        "views",
        vec![2],
        keys,
        2,
    )
    .await
    .unwrap();
    assert_eq!(rows(&views), [vec![Some("v".into())]]);
    assert_eq!(
        *source.calls.lock().unwrap(),
        [
            "exists:db",
            "views:db",
            "load-view:bad",
            "load-view:m",
            "load-view:v",
        ]
    );
}

#[tokio::test]
async fn schema_and_type_constraints_prune_connector_calls_and_preserve_literals() {
    let source = Arc::new(Source::new());
    let result = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "tables",
        vec![0, 1, 2, 3],
        keys(&[(1, &["db"]), (3, &["VIEW"])]),
        1,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![
            Some("ice".into()),
            Some("db".into()),
            Some("v".into()),
            Some("VIEW".into())
        ]]
    );
    assert_eq!(*source.calls.lock().unwrap(), ["exists:db", "views:db"]);
    let source = Arc::new(Source::new());
    let result = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "schemata",
        vec![1],
        keys(&[(1, &["db", "DB"])]),
        2,
    )
    .await
    .unwrap();
    assert_eq!(rows(&result), vec![vec![Some("db".into())]]);
    assert_eq!(*source.calls.lock().unwrap(), ["schemas", "exists:db"]);
    let source = Arc::new(Source::new());
    let mut none = SystemTableKeyConstraint::default();
    none.set_values(1, SystemTableKeyValues::None);
    assert!(
        snapshot(
            source.clone(),
            SystemTableBinding::Catalog("ice".into()),
            "information_schema",
            "tables",
            vec![],
            none,
            2
        )
        .await
        .unwrap()
        .batches
        .is_empty()
    );
    assert!(source.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn discovery_filters_noncanonical_strings_against_original_inventory() {
    let mut source = Source::new();
    source.schemas.push("MixedSchema".into());
    source.tables.push("MixedTable".into());
    let source = Arc::new(source);

    let schemas = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "schemata",
        vec![1],
        keys(&[(1, &["", "DB", "MixedSchema", "db"])]),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&schemas),
        vec![vec![Some("MixedSchema".into())], vec![Some("db".into())]]
    );
    assert_eq!(*source.calls.lock().unwrap(), ["schemas", "exists:db"]);

    source.calls.lock().unwrap().clear();
    let tables = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "jdbc",
        "tables",
        vec![1, 2],
        keys(&[
            (0, &["ice"]),
            (1, &["MixedSchema"]),
            (2, &["", "T", "MixedTable", "t$files"]),
            (3, &["TABLE"]),
        ]),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&tables),
        vec![vec![Some("MixedSchema".into()), Some("MixedTable".into())]]
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        ["schemas", "tables:MixedSchema"]
    );
}

#[tokio::test]
async fn unsupported_views_are_empty_but_table_and_io_errors_keep_the_original_fact() {
    let mut source = Source::new();
    source.views = Err(ConnectorError::from_domain_static(
        ConnectorErrorKind::Unsupported,
        novarocks_connector_api::connector::DiscoveryViewDomainUnavailable("view listing"),
        "no view listing",
    ));
    assert!(
        snapshot(
            Arc::new(source),
            SystemTableBinding::Catalog("ice".into()),
            "information_schema",
            "tables",
            vec![2],
            keys(&[(1, &["db"]), (3, &["VIEW"])]),
            2
        )
        .await
        .unwrap()
        .batches
        .is_empty()
    );
    for kind in [
        ConnectorErrorKind::Unsupported,
        ConnectorErrorKind::Unavailable,
        ConnectorErrorKind::Cancelled,
        ConnectorErrorKind::DeadlineExceeded,
    ] {
        let original = ConnectorError::new(kind, "original listing failure");
        let mut source = Source::new();
        source.table_error = Some(original.clone());
        assert_eq!(
            snapshot(
                Arc::new(source),
                SystemTableBinding::Catalog("ice".into()),
                "information_schema",
                "tables",
                vec![2],
                keys(&[(1, &["db"]), (3, &["BASE TABLE"])]),
                2
            )
            .await
            .unwrap_err(),
            SystemTableError::Connector(original)
        );
    }
}
#[tokio::test]
async fn system_catalog_uses_registry_and_large_zero_column_snapshots_keep_cardinality() {
    let source = Arc::new(Source::new());
    assert_eq!(
        rows(
            &snapshot(
                source.clone(),
                SystemTableBinding::System,
                "information_schema",
                "schemata",
                vec![1],
                SystemTableKeyConstraint::default(),
                2
            )
            .await
            .unwrap()
        ),
        vec![
            vec![Some("jdbc".into())],
            vec![Some("metadata".into())],
            vec![Some("runtime".into())],
            vec![Some("information_schema".into())],
        ]
    );
    assert_eq!(
        rows(
            &snapshot(
                source.clone(),
                SystemTableBinding::System,
                "information_schema",
                "tables",
                vec![1, 2, 3],
                keys(&[(1, &["metadata"])]),
                2
            )
            .await
            .unwrap()
        ),
        vec![vec![
            Some("metadata".into()),
            Some("materialized_views".into()),
            Some("BASE TABLE".into())
        ]]
    );
    assert!(source.calls.lock().unwrap().is_empty());
    let mut source = Source::new();
    source.tables = (0..65537).map(|i| format!("t{i:08}")).collect();
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "tables",
        vec![],
        keys(&[(1, &["db"]), (3, &["BASE TABLE"])]),
        4096,
    )
    .await
    .unwrap();
    assert_eq!(
        result
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        65537
    );
    assert_eq!(result.batches.len(), 17);
    assert!(result.batches.iter().all(|batch| batch.num_columns() == 0));
    assert!(!result.storage.is_pure());
    assert_eq!(*source.batch_sizes.lock().unwrap().last().unwrap(), 1);
}
fn mv(unavailable: bool) -> MaterializedViewFacts {
    MaterializedViewFacts {
        catalog: "ice".into(),
        schema: "db".into(),
        name: "mv".into(),
        target_uuid: Some("00000000-0000-0000-0000-000000000101".into()),
        definition: Some("SELECT /* original */ x FROM base".into()),
        storage_catalog: Some("ice".into()),
        storage_schema: Some("storage".into()),
        storage_table: Some("__novarocks_mv_storage_internal".into()),
        comment: Some("MV comment".into()),
        unavailable,
        manageability: None,
        qualified_freshness: None,
        last_fresh_ms: None,
        state: None,
    }
}
#[tokio::test]
async fn mv_rows_keep_definition_storage_fields_and_only_observe_projected_freshness() {
    let mut source = Source::new();
    source.mvs = vec![mv(false)];
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "metadata",
        "materialized_views",
        vec![0, 1, 2, 3, 4, 5, 8, 9],
        SystemTableKeyConstraint::default(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&result)[0],
        vec![
            Some("ice".into()),
            Some("db".into()),
            Some("mv".into()),
            Some("ice".into()),
            Some("storage".into()),
            Some("__novarocks_mv_storage_internal".into()),
            Some("MV comment".into()),
            Some("SELECT /* original */ x FROM base".into())
        ]
    );
    assert_eq!(*source.calls.lock().unwrap(), ["inventory"]);
    let mut source = Source::new();
    source.mvs = vec![mv(true)];
    let source = Arc::new(source);
    assert_eq!(
        rows(
            &snapshot(
                source.clone(),
                SystemTableBinding::System,
                "metadata",
                "materialized_views",
                vec![6],
                SystemTableKeyConstraint::default(),
                2
            )
            .await
            .unwrap()
        ),
        vec![vec![Some("UNKNOWN".into())]]
    );
    assert_eq!(*source.calls.lock().unwrap(), ["inventory"]);
    let mut source = Source::new();
    source.mvs = vec![mv(false)];
    source.observed = Ok(Some("FRESH"));
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "metadata",
        "materialized_views",
        vec![6, 7],
        SystemTableKeyConstraint::default(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        result.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "FRESH"
    );
    assert!(result.batches[0].column(1).is_null(0));
    assert_eq!(
        result.batches[0].column(1).data_type(),
        &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some("UTC".into()))
    );
    let mut changed = Source::new();
    let mut row = mv(false);
    row.last_fresh_ms = Some(1_234);
    changed.mvs = vec![row];
    changed.observed = Ok(Some("STALE"));
    let result = snapshot(
        Arc::new(changed),
        SystemTableBinding::System,
        "metadata",
        "materialized_views",
        vec![7],
        SystemTableKeyConstraint::default(),
        2,
    )
    .await
    .unwrap();
    let values = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(values.value(0), 1_234_000_000);
    let mut source = Source::new();
    source.mvs = vec![mv(false)];
    let original = ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "original base read failure",
    );
    source.observed = Err(original.clone());
    assert_eq!(
        snapshot(
            Arc::new(source),
            SystemTableBinding::System,
            "metadata",
            "materialized_views",
            vec![6],
            SystemTableKeyConstraint::default(),
            2
        )
        .await
        .unwrap_err(),
        SystemTableError::Connector(original)
    );
}

struct ViewEngine;
impl novarocks_query::view::ViewEngine for ViewEngine {
    fn observe_view(
        &self,
        _target: &novarocks_query::view::ViewTarget,
        _purpose: novarocks_query::view::ViewObservation,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<novarocks_query::view::ViewObject>, novarocks_query::api::CommandError> {
        unreachable!("unexpected view observation")
    }

    fn set_view_owner(
        &self,
        _target: &novarocks_query::view::ViewTarget,
        _expected_uuid: [u8; 16],
        _owner: &str,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        unreachable!("unexpected view transfer")
    }

    fn create_external_view(
        &self,
        _request: novarocks_query::view::CreateExternalViewRequest,
        _context: &ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        panic!("local fixture never creates an external view")
    }
    fn drop_external_view(
        &self,
        _target: &novarocks_query::view::ViewTarget,
        _context: &ConnectorRequestContext,
        _policy: novarocks_connector_types::DropPolicy,
    ) -> Result<(), novarocks_query::api::CommandError> {
        panic!("local fixture never drops an external view")
    }
    fn load_external_view(
        &self,
        _target: &novarocks_query::view::ViewTarget,
        _context: &ConnectorRequestContext,
    ) -> Result<
        Option<novarocks_query::view::ResolvedExternalView>,
        novarocks_query::api::CommandError,
    > {
        panic!("local fixture never loads an external view")
    }
    fn analyze_view_definition(
        &self,
        _preparation: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        _statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<novarocks_query::view::ViewAnalysis, novarocks_sql::compiler::SqlCompileError> {
        Ok((
            vec![novarocks_query::view::ViewColumnDefinition {
                name: "x".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            }],
            vec![],
            Default::default(),
        ))
    }
}
#[tokio::test]
async fn default_catalog_reads_the_original_local_view_snapshot_without_table_listing() {
    let service = QueryViewService::new();
    let context = context();
    let sql = "CREATE VIEW v AS SELECT 1 AS x";
    let novarocks_sql_parser::ast::TrinoStatement::CreateView(statement) =
        novarocks_sql_parser::parser::parse_statement(sql).unwrap()
    else {
        panic!("view");
    };
    let command =
        novarocks_query::view::ViewCommand::trino_create(sql, &statement, "alice".into()).unwrap();
    let result = service
        .execute_command(
            &ViewEngine,
            command,
            novarocks_query::view::ViewRequestContext {
                current_catalog: None,
                current_database: "db",
                connector_context: Some(&context),
            },
        )
        .unwrap();
    let novarocks_query::view::ViewStatementResult::PendingCreate(pending) = result else {
        panic!("CREATE VIEW preparation")
    };
    let preparation = pending
        .capture_definition(
            novarocks_sql::compiler::SqlCompileControl::unbounded(),
            Default::default(),
        )
        .unwrap();
    let prepared = service
        .analyze_create(&ViewEngine, *pending, preparation, None)
        .unwrap();
    service
        .publish_create(&ViewEngine, prepared, sql, &context)
        .unwrap();
    let mut source = Source::new();
    source.local = service.catalog_snapshot().unwrap();
    let source = Arc::new(source);
    service.drop_database("default_catalog", "db").unwrap();
    let result = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("default_catalog".into()),
        "information_schema",
        "tables",
        vec![2, 3],
        keys(&[(1, &["db"])]),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![Some("v".into()), Some("VIEW".into())]]
    );
    assert_eq!(*source.calls.lock().unwrap(), ["exists:db"]);
}
#[tokio::test]
async fn mv_key_pruning_and_coverage_errors_do_not_hide_connector_failure() {
    let mut source = Source::new();
    source.mvs = vec![mv(false)];
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "metadata",
        "materialized_views",
        vec![6],
        keys(&[(2, &["other"])]),
        2,
    )
    .await
    .unwrap();
    assert!(result.batches.is_empty());
    assert_eq!(*source.calls.lock().unwrap(), ["inventory"]);
    let mut missing = Source::new();
    missing.mvs = vec![mv(false)];
    missing.observed = Ok(Some("STALE"));
    let result = snapshot(
        Arc::new(missing),
        SystemTableBinding::System,
        "metadata",
        "materialized_views",
        vec![6],
        SystemTableKeyConstraint::default(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(rows(&result), vec![vec![Some("STALE".into())]]);
    let mut failed = Source::new();
    failed.mvs = vec![mv(false)];
    let cause = ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "source metadata capacity",
    );
    failed.observed = Err(cause.clone());
    assert_eq!(
        snapshot(
            Arc::new(failed),
            SystemTableBinding::System,
            "metadata",
            "materialized_views",
            vec![6],
            SystemTableKeyConstraint::default(),
            2
        )
        .await
        .unwrap_err(),
        SystemTableError::Connector(cause)
    );
    let mut source = Source::new();
    source.mvs = vec![mv(false)];
    assert!(matches!(
        snapshot(
            Arc::new(source),
            SystemTableBinding::System,
            "metadata",
            "materialized_views",
            vec![6],
            SystemTableKeyConstraint::default(),
            2
        )
        .await,
        Err(SystemTableError::Internal(_))
    ));
}
#[tokio::test]
async fn request_stop_and_deadline_fail_before_any_listing() {
    let registry = Arc::new(SystemTableRegistry::try_new([]).unwrap());
    let declaration = declaration(
        &registry,
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "tables",
    );
    let stop = StopSource::new();
    let cancelled = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    stop.request_stop();
    let deadline = ConnectorRequestContext::try_new(
        Instant::now() - Duration::from_secs(1),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    for (context, kind) in [
        (&cancelled, ConnectorErrorKind::Cancelled),
        (&deadline, ConnectorErrorKind::DeadlineExceeded),
    ] {
        let source = Arc::new(Source::new());
        let request = SystemTableRequest::try_new(
            declaration.clone(),
            vec![2],
            SystemTableKeyConstraint::default(),
            context,
            2,
        )
        .unwrap();
        let error = CoordinatorSystemTableProvider::new(registry.clone(), source.clone())
            .snapshot(&request)
            .await
            .unwrap_err();
        assert!(matches!(error,SystemTableError::Connector(error) if error.kind()==kind));
        assert!(source.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn original_view_connector_failure_precedes_a_concurrent_stop() {
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let original = ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "original view provider failure",
    );
    let mut source = Source::new();
    source.stop_after_view = Some(stop);
    source.views = Err(original.clone());
    let registry = Arc::new(SystemTableRegistry::try_new([]).unwrap());
    let declaration = declaration(
        &registry,
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "tables",
    );
    let request = SystemTableRequest::try_new(
        declaration,
        vec![2],
        keys(&[(1, &["db"]), (3, &["VIEW"])]),
        &context,
        2,
    )
    .unwrap();
    assert_eq!(
        CoordinatorSystemTableProvider::new(registry, Arc::new(source))
            .snapshot(&request)
            .await
            .unwrap_err(),
        SystemTableError::Connector(original)
    );
    assert!(context.is_cancelled());
}

// These state-table assertions use immutable projection input and an isolated
// fake fact source; lake reads and full completion coverage live with the Source.
async fn state_mv(
    manageability: novarocks_mv::management::MvListedManageability,
    publication: bool,
) -> MaterializedViewFacts {
    use crate::mv::domain::test_admission::KeyedProjectionFixture;
    let mut facts = mv(false);
    let mut fixture = KeyedProjectionFixture::new(
        novarocks_mv::product::MvTarget::from_parts(
            Some("ice"),
            "db",
            facts.storage_table.as_deref().unwrap(),
        ),
        publication.then_some(1),
    );
    fixture.object_id = novarocks_connector_types::ConnectorTableObjectId::try_new(
        bytes::Bytes::copy_from_slice(facts.target_uuid.as_deref().unwrap().as_bytes()),
    )
    .unwrap();
    if publication {
        fixture
            .publication
            .as_mut()
            .unwrap()
            .publication_prepared_at_ms = 1_700_000_001_234;
        fixture.publication.as_mut().unwrap().logical_result_rows = Some(7);
    } else {
        fixture.publication = None;
    }
    let projection = fixture.build().unwrap();
    facts.name = projection.public_view().identity.view.to_string();
    facts.storage_schema = Some(projection.source_revision().target.namespace.to_string());
    facts.state = Some(novarocks_mv::system_tables::MaterializedViewStateFacts {
        projection,
        manageability,
    });
    facts
}
#[test]
fn state_extension_declares_real_types_and_creates_runtime_schema() {
    let registration = materialized_view_states_registration();
    let registry = SystemTableRegistry::try_new([registration.clone()]).unwrap();
    assert_eq!(
        registry.schemas(&SystemTableBinding::System),
        ["jdbc", "metadata", "runtime"]
    );
    assert_eq!(registration.columns.len(), 11);
    assert_eq!(
        registration.columns[3].value_type.data_type(),
        &DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some("UTC".into()))
    );
    assert_eq!(registration.columns[9].name, "target_uuid");
    assert_eq!(registration.columns[10].name, "data_eligibility");
    assert_eq!(
        registration.columns[9].value_type.data_type(),
        &DataType::Utf8View
    );
    assert_eq!(
        registration.columns[10].value_type.data_type(),
        &DataType::Utf8View
    );
    assert!(registration.columns[9].value_type.nullable());
    assert!(registration.columns[10].value_type.nullable());
    let DataType::List(child) = registration.columns[7].value_type.data_type() else {
        panic!("array(varchar)")
    };
    assert_eq!(child.data_type(), &DataType::Utf8View);
    assert!(!child.is_nullable());
}
#[tokio::test]
async fn state_rows_preserve_object_publication_arrays_and_projected_dependency_reads() {
    use arrow::array::{Int64Array, TimestampMillisecondArray};
    use novarocks_mv::management::MvListedManageability as R;
    let mut source = Source::new();
    source.mvs = vec![state_mv(R::Manageable, true).await];
    source.upstream = Ok(vec!["ice.db.upstream".into()]);
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "runtime",
        "materialized_view_states",
        (0..11).collect(),
        SystemTableKeyConstraint::default(),
        1,
    )
    .await
    .unwrap();
    let b = &result.batches[0];
    assert_eq!(
        b.column(3)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(0),
        1_700_000_001_234
    );
    assert_eq!(
        b.column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7
    );
    assert_eq!(
        b.column(5)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "MANAGEABLE"
    );
    assert!(b.column(6).is_null(0));
    let bases = b
        .column(7)
        .as_any()
        .downcast_ref::<arrow::array::ListArray>()
        .unwrap()
        .value(0);
    let bases = bases.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(bases.iter().collect::<Vec<_>>(), [Some("ice.sales.orders")]);
    let upstream = b
        .column(8)
        .as_any()
        .downcast_ref::<arrow::array::ListArray>()
        .unwrap()
        .value(0);
    assert_eq!(
        upstream
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "ice.db.upstream"
    );
    assert_eq!(
        b.column(9)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "00000000-0000-0000-0000-000000000101"
    );
    assert_eq!(
        b.column(10)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "SERVABLE"
    );
    assert_eq!(*source.calls.lock().unwrap(), ["inventory", "dependencies"]);
    let projected = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "runtime",
        "materialized_view_states",
        vec![5, 6, 9, 10],
        SystemTableKeyConstraint::default(),
        1,
    )
    .await
    .unwrap();
    let cropped = &projected.batches[0];
    assert_eq!(cropped.num_columns(), 4);
    for (dest, original) in [5, 6, 9, 10].into_iter().enumerate() {
        assert_eq!(cropped.column(dest).to_data(), b.column(original).to_data());
    }
    assert_eq!(
        *source.calls.lock().unwrap(),
        ["inventory", "dependencies", "inventory"]
    );
}
#[tokio::test]
async fn state_manageability_preserves_reasons_and_missing_publication_without_dependency_io() {
    use novarocks_mv::management::MvListedManageability as R;
    for (readiness, expected, reason) in [
        (R::Manageable, "MANAGEABLE", None),
        (
            R::ReadOnly("foreign owner".into()),
            "READ_ONLY",
            Some("foreign owner"),
        ),
        (
            R::Unavailable("catalog read failed".into()),
            "UNAVAILABLE",
            Some("catalog read failed"),
        ),
    ] {
        let mut source = Source::new();
        source.mvs = vec![state_mv(readiness, false).await];
        source.upstream = Err(ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "unrequested dependencies",
        ));
        let source = Arc::new(source);
        let result = snapshot(
            source.clone(),
            SystemTableBinding::System,
            "runtime",
            "materialized_view_states",
            vec![3, 4, 5, 6],
            SystemTableKeyConstraint::default(),
            2,
        )
        .await
        .unwrap();
        let b = &result.batches[0];
        assert!(b.column(0).is_null(0));
        assert!(b.column(1).is_null(0));
        assert_eq!(
            b.column(2)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            expected
        );
        let reasons = b
            .column(3)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(reasons.iter().next().unwrap(), reason);
        assert_eq!(*source.calls.lock().unwrap(), ["inventory"]);
    }
}
#[tokio::test]
async fn state_dependencies_use_the_binding_even_before_publication_in_every_management_state() {
    use novarocks_mv::management::MvListedManageability as R;
    let original = ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "original dependency read failed",
    );
    for readiness in [
        R::Manageable,
        R::ReadOnly("foreign owner".into()),
        R::Unavailable("catalog read failed".into()),
    ] {
        for upstream in [
            Ok(vec!["ice.db.upstream".to_owned()]),
            Ok(vec![]),
            Err(original.clone()),
        ] {
            let mut source = Source::new();
            source.mvs = vec![state_mv(readiness.clone(), false).await];
            source.upstream = upstream.clone();
            let source = Arc::new(source);
            let result = snapshot(
                source.clone(),
                SystemTableBinding::System,
                "runtime",
                "materialized_view_states",
                vec![8],
                SystemTableKeyConstraint::default(),
                2,
            )
            .await;
            assert_eq!(*source.calls.lock().unwrap(), ["inventory", "dependencies"]);
            match upstream {
                Err(error) => assert_eq!(result.unwrap_err(), SystemTableError::Connector(error)),
                Ok(names) => {
                    let result = result.unwrap();
                    let list = result.batches[0]
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::ListArray>()
                        .unwrap();
                    assert_eq!(list.len(), 1);
                    assert!(!list.is_null(0));
                    let row = list.value(0);
                    let actual = row.as_any().downcast_ref::<StringViewArray>().unwrap();
                    assert_eq!(
                        actual.iter().collect::<Vec<_>>(),
                        names.iter().map(|n| Some(n.as_str())).collect::<Vec<_>>()
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn state_without_binding_retains_the_public_row_with_null_dependencies() {
    let mut facts = mv(false);
    facts.unavailable = true;
    facts.manageability = Some(
        novarocks_mv::management::MvListedManageability::Unavailable(
            "incompatible public definition".into(),
        ),
    );
    let mut source = Source::new();
    source.mvs = vec![facts];
    source.upstream = Err(ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "unrequested dependencies",
    ));
    let source = Arc::new(source);
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "runtime",
        "materialized_view_states",
        vec![8],
        SystemTableKeyConstraint::default(),
        2,
    )
    .await
    .unwrap();
    assert_eq!(result.batches[0].num_rows(), 1);
    assert!(result.batches[0].column(0).is_null(0));
    assert_eq!(*source.calls.lock().unwrap(), ["inventory"]);
}

#[tokio::test]
async fn discovery_filters_each_scope_before_an_exact_probe_including_zero_column_reads() {
    use novarocks_access_control::{AccessError, TableName};
    use novarocks_access_control_testkit::Call;
    for (binding, schema) in [
        (SystemTableBinding::System, "jdbc"),
        (
            SystemTableBinding::Catalog("ice".into()),
            "information_schema",
        ),
    ] {
        for hidden in ["catalog", "schema", "table"] {
            let source = Arc::new(Source::new());
            match hidden {
                "catalog" => source.policy.hide_catalog("ice"),
                "schema" => source.policy.hide_schema("ice", "db"),
                _ => source
                    .policy
                    .hide_table("ice", TableName::new("db", "t_ok")),
            }
            let result = snapshot(
                source.clone(),
                binding.clone(),
                schema,
                "columns",
                vec![],
                keys(&[(0, &["ice"]), (1, &["db"]), (2, &["t_ok"])]),
                2,
            )
            .await
            .unwrap();
            assert!(result.batches.is_empty());
            assert!(
                !source
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s.starts_with("discover:"))
            );
            let calls = source.policy.calls();
            assert!(matches!(calls[0].1, Call::Catalogs(_)));
            assert_eq!(
                calls.len(),
                match hidden {
                    "catalog" => 1,
                    "schema" => 2,
                    _ => 3,
                }
            );
        }
        let source = Arc::new(Source::new());
        source.policy.decide(|_, call| match call {
            Call::Columns(_, _) => Err(AccessError::SourceUnavailable("policy offline".into())),
            _ => Ok(()),
        });
        assert_eq!(
            snapshot(
                source,
                binding,
                schema,
                "columns",
                vec![],
                keys(&[(0, &["ice"]), (1, &["db"]), (2, &["t_ok"])]),
                2
            )
            .await
            .unwrap_err(),
            SystemTableError::Access(AccessError::SourceUnavailable("policy offline".into()))
        );
    }
}

#[tokio::test]
async fn a_listed_view_keeps_original_sql_without_show_create_or_source_access() {
    use novarocks_access_control::{AccessError, TableName};
    use novarocks_access_control_testkit::Call;
    let source = Arc::new(Source {
        views: Ok(vec!["view_sql".into(), "hidden".into()]),
        ..Source::new()
    });
    source
        .policy
        .hide_table("ice", TableName::new("db", "hidden"));
    source
        .policy
        .hide_table("ice", TableName::new("db", "hidden_base"));
    source.policy.decide(|_, call| match call {
        Call::Catalog(_, _) => Err(AccessError::Denied("no direct access".into())),
        _ => Ok(()),
    });
    let result = snapshot(
        source.clone(),
        SystemTableBinding::Catalog("ice".into()),
        "information_schema",
        "views",
        vec![2, 3],
        keys(&[(1, &["db"])]),
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&result),
        [vec![
            Some("view_sql".into()),
            Some("SELECT /* original */ x FROM hidden_base".into())
        ]]
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        ["exists:db", "views:db", "discover:view_sql:Some(View)"]
    );
}

fn runtime_metadata(
    queries: novarocks_query::session_control::QueryControlService,
) -> CoordinatorRuntimeMetadata {
    use novarocks_coordination::topology::CoordinatorNodeManager;
    use novarocks_query::worker_snapshot::CoordinatorNodeIdentity;
    CoordinatorRuntimeMetadata::new(
        Arc::new(CoordinatorNodeIdentity::new(
            "coordinator".into(),
            "01800000-0000-7000-8000-000000000001".parse().unwrap(),
        )),
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        novarocks_query::serving_admission::CoordinatorServingAdmission::new(),
        Arc::new(CoordinatorNodeManager::new_transient_for_test(1)),
        queries,
    )
}

#[tokio::test]
async fn optimizer_rule_stats_lists_every_rule_before_its_first_execution() {
    use arrow::array::{Float64Array, Int64Array, MapArray};
    use novarocks_query::{
        query_control::QueryApplicationControl, session_control::QueryControlService,
    };
    let (_control, _root, capacity, _window) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let queries = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let source = Arc::new(Source {
        runtime: Some((runtime_metadata(queries), capacity)),
        ..Source::new()
    });
    let read = |columns, keys| {
        snapshot(
            source.clone(),
            SystemTableBinding::System,
            "runtime",
            "optimizer_rule_stats",
            columns,
            keys,
            1024,
        )
    };
    let all = read((0..6).collect(), SystemTableKeyConstraint::default())
        .await
        .unwrap();
    let [batch] = &all.batches[..] else {
        panic!("one batch");
    };
    let columns: Vec<_> = (batch.schema().fields().iter())
        .map(|field| {
            let value = novarocks_scalar_types::FunctionValueType::new(
                field.data_type().clone(),
                field.is_nullable(),
            );
            let name = novarocks_query::system_tables::MetadataTypeName(value.value_type());
            (field.name().clone(), name.to_string())
        })
        .collect();
    assert_eq!(
        columns,
        [
            ("rule_name", "varchar"),
            ("invocations", "bigint"),
            ("matches", "bigint"),
            ("failures", "bigint"),
            ("average_time", "double"),
            ("time_distribution_percentiles", "map(double, double)"),
        ]
        .map(|(name, ty)| (name.to_owned(), ty.to_owned()))
    );
    let names = batch.column(0).as_any().downcast_ref::<StringViewArray>();
    let names: std::collections::BTreeSet<_> = names.unwrap().iter().flatten().collect();
    let rules = novarocks_sql::compiler::optimizer_rule_names();
    assert_eq!(names, rules.iter().map(String::as_str).collect());
    assert_eq!(batch.num_rows(), names.len());
    assert!(!names.contains("CostBasedSearch"));
    for column in 1..4 {
        let counts = batch.column(column).as_any().downcast_ref::<Int64Array>();
        assert!(counts.unwrap().iter().all(|count| count == Some(0)));
    }
    let nan = |values: &dyn Array| {
        let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
        values.iter().all(|value| value.is_some_and(f64::is_nan))
    };
    assert!(nan(batch.column(4)));
    let times = batch.column(5).as_any().downcast_ref::<MapArray>().unwrap();
    assert!((0..times.len()).all(|row| times.value_length(row) == 100));
    assert!(nan(times.values()));

    let one = read(vec![0], keys(&[(0, &["ReorderJoins"])]))
        .await
        .unwrap();
    assert_eq!(rows(&one), [vec![Some("ReorderJoins".to_owned())]]);
}

#[tokio::test]
async fn runtime_queries_checks_distinct_foreign_owners_for_id_filters_and_iteration() {
    use novarocks_access_control::AccessError;
    use novarocks_access_control_testkit::Call;
    use novarocks_query::{
        identity::StatementIdentity,
        query_control::{ClientQueryTime, QueryApplicationControl},
        session_control::QueryControlService,
    };
    let (_control, _root, capacity, _window) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let control = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let registrations = ["boss", "boss", "guest", "test-user"].map(|owner| {
        control
            .register_client_query(
                control.mint_client_query_id(),
                StatementIdentity::declared(owner).unwrap(),
                Default::default(),
                None,
                ClientQueryTime::now(),
            )
            .unwrap()
    });
    let metadata = runtime_metadata(control.clone());
    let source = Arc::new(Source {
        runtime: Some((metadata, capacity)),
        ..Source::new()
    });
    source.policy.hide_query_owner("boss");
    let ids = registrations
        .each_ref()
        .map(|registration| registration.id().as_str());
    for filter in [SystemTableKeyConstraint::default(), keys(&[(0, &ids)])] {
        let result = snapshot(
            source.clone(),
            SystemTableBinding::System,
            "runtime",
            "queries",
            vec![0, 2],
            filter,
            8,
        )
        .await
        .unwrap();
        let mut visible = rows(&result);
        visible.sort();
        let mut expected = [
            vec![Some(ids[2].into()), Some("guest".into())],
            vec![Some(ids[3].into()), Some("test-user".into())],
        ];
        expected.sort();
        assert_eq!(visible, expected);
    }
    let calls = source.policy.calls();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|(_, call)| *call == Call::Owners(["boss".into(), "guest".into()].into()))
    );
    source
        .policy
        .decide(|_, _| Err(AccessError::SourceUnavailable("VIEW unavailable".into())));
    let result = snapshot(
        source.clone(),
        SystemTableBinding::System,
        "runtime",
        "queries",
        vec![],
        keys(&[(0, &[ids[0]])]),
        2,
    )
    .await;
    assert_eq!(
        result.unwrap_err(),
        SystemTableError::Access(AccessError::SourceUnavailable("VIEW unavailable".into()))
    );
    for registration in registrations {
        assert!(control.withdraw_client_query(&registration));
    }
}
