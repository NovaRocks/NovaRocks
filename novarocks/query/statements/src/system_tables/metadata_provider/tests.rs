// SPDX-License-Identifier: Apache-2.0

//! Observe a single private discovery turn before the output window is closed.
//! A second point lookup or early column read cannot be inferred from final rows.
use super::*;
use crate::system_tables::{
    MetadataNames, RowStage, StatementSystemTableSource, SystemTableLookup, SystemTableRegistry,
    SystemTableSnapshot,
};
use crate::view::LocalViewSnapshot;
use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorTablePreparation};
use novarocks_connector_types::{
    CatalogName, ConnectorTableIdentity, OperationIdentity, testkit::statement_operation_identity,
};
use novarocks_resource_api::stop::StopSource;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use novarocks_sql::system_table::{SystemTableDeclaration, SystemTableKeyConstraint};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Source {
    calls: Mutex<Vec<String>>,
    rows: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl StatementSystemTableSource for Source {
    fn access(&self) -> Result<novarocks_access_control::StatementAccess, SystemTableError> {
        let OperationIdentity::Statement(subject) = statement_operation_identity() else {
            unreachable!()
        };
        let policy = Arc::new(novarocks_access_control_testkit::TestPolicy::default());
        policy.hide_schema("ice", "hidden");
        policy.hide_table("ice", TableName::new("a", "restricted"));
        policy.hide_column("ice", TableName::new("a", "orders"), "secret");
        Ok(novarocks_access_control::StatementAccess { subject, policy })
    }
    fn catalog_names(&self) -> Result<MetadataNames, SystemTableError> {
        Ok(MetadataNames::fixture(vec!["ice".into()]))
    }
    fn supports_discovery(&self, _: &str) -> Result<bool, SystemTableError> {
        Ok(true)
    }
    fn can_probe_discovery_name(&self, _: &str, _: &str) -> Result<bool, SystemTableError> {
        Ok(true)
    }
    async fn schema_exists(
        &self,
        _: &str,
        schema: &str,
        _: &ConnectorRequestContext,
    ) -> Result<bool, SystemTableError> {
        assert!(matches!(schema, "a" | "b"));
        Ok(true)
    }
    async fn list_relations(
        &self,
        catalog: &str,
        schemas: &[String],
        listing: novarocks_connector_api::connector::RelationListing,
    ) -> Result<Option<Vec<ListedRelation>>, SystemTableError> {
        assert_eq!(catalog, "ice");
        assert_eq!(schemas, ["a", "b"]);
        let columns = listing == RelationListing::Columns;
        self.calls
            .lock()
            .unwrap()
            .push(format!("list columns={columns}"));
        use ListedRelationKind::*;
        let entries = [
            ("a", "orders", Table),
            ("a", "restricted", Table),
            ("a", "__novarocks_mv_storage_private", Table),
            ("b", "external", ForeignTable),
            ("b", "view", View),
            ("b", "materialized", MaterializedView),
        ]
        .into_iter()
        .map(|(schema, name, kind)| {
            let catalog_name = CatalogName::try_from_canonical(catalog).unwrap();
            ListedRelation {
                columns: (columns && kind == Table)
                    .then(|| ConnectorTablePreparation::new(catalog_name.clone(), 42_u32)),
                identity: ConnectorTableIdentity {
                    catalog_name,
                    namespace: schema.into(),
                    table: name.into(),
                },
                kind,
                retention: ValueTypeStorageLifetime::pure(),
            }
        })
        .collect();
        Ok(Some(entries))
    }
    async fn discover_listed_relation(
        &self,
        entry: ListedRelation,
        projection: DiscoveryProjection,
    ) -> Result<Option<DiscoveredRelation>, SystemTableError> {
        let identity = entry.identity;
        let marker = entry
            .columns
            .unwrap()
            .into_facts::<u32>(&identity.catalog_name)?;
        assert_eq!(marker, 42);
        assert!(projection.columns.is_some());
        self.calls
            .lock()
            .unwrap()
            .push(format!("columns {}.{}", identity.namespace, identity.table));
        let columns = ["id", "secret"]
            .into_iter()
            .map(|name| DiscoveredColumn {
                extra_info: None,
                name: name.into(),
                data_type: None,
                nullable: false,
                comment: None,
                default_expression: None,
            })
            .collect();
        Ok(Some(DiscoveredRelation {
            connector_column_source: None,
            identity,
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version: None,
            retention: entry.retention,
        }))
    }
    fn stage_row(&self, values: &[V<'_>]) -> Result<RowStage, SystemTableError> {
        if let [V::Utf8(schema), V::Utf8(name)] = values {
            self.rows.lock().unwrap().push(format!("{schema}.{name}"));
            return Ok(RowStage::Staged);
        }
        let [_, V::Utf8(schema), V::Utf8(name), V::Utf8(value), ..] = values else {
            panic!("missing discovery columns")
        };
        self.rows
            .lock()
            .unwrap()
            .push(format!("{schema}.{name} {value}"));
        Ok(RowStage::Staged)
    }
    async fn discover_relation(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: Option<DiscoveryRelationKind>,
        _: DiscoveryProjection,
    ) -> Result<Option<DiscoveredRelation>, SystemTableError> {
        panic!("point lookup bypassed original listing")
    }
    async fn schema_names(
        &self,
        _: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        unreachable!()
    }
    async fn table_names(
        &self,
        _: &str,
        _: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        unreachable!()
    }
    async fn view_names(
        &self,
        _: &str,
        _: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        unreachable!()
    }
    fn local_view_snapshot(&self) -> &LocalViewSnapshot {
        unreachable!()
    }
    async fn project_product_rows(
        &self,
        _: &SystemTableRequest<'_>,
        _: &mut Batches<'_>,
    ) -> Result<(), SystemTableError> {
        unreachable!()
    }
    fn begin_snapshot(
        &self,
        _: Arc<SystemTableDeclaration>,
        _: &[usize],
    ) -> Result<(), SystemTableError> {
        unreachable!()
    }
    async fn materialize_batch(&self) -> Result<(), SystemTableError> {
        unreachable!()
    }
    async fn finish_snapshot(&self) -> Result<SystemTableSnapshot, SystemTableError> {
        unreachable!()
    }
}

async fn discover(jdbc: bool, table: &str, columns: Vec<usize>) -> Arc<Source> {
    let registry = Arc::new(SystemTableRegistry::try_new([]).unwrap());
    let (binding, schema) = if jdbc {
        (SystemTableBinding::System, "jdbc")
    } else {
        (
            SystemTableBinding::Catalog("ice".into()),
            "information_schema",
        )
    };
    let native = table == "iceberg_tables";
    let lookup = if native {
        registry.iceberg_tables("ice")
    } else {
        registry.declare(&binding, schema, table)
    };
    let SystemTableLookup::Declared(declaration) = lookup else {
        panic!("missing discovery declaration")
    };
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        statement_operation_identity(),
    )
    .unwrap();
    let mut keys = SystemTableKeyConstraint::default();
    keys.set_values(
        usize::from(!native),
        SystemTableKeyValues::Values(["a".into(), "b".into(), "hidden".into()].into()),
    );
    let request = SystemTableRequest::try_new(declaration, columns, keys, &context, 100).unwrap();
    let source = Arc::new(Source::default());
    let provider = CoordinatorSystemTableProvider::new(registry, source.clone());
    let mut batches = Batches::new(&provider, &request).unwrap();
    provider
        .discovery_snapshot(&mut batches, &request)
        .await
        .unwrap();
    source
}

#[tokio::test]
async fn batched_names_preserve_kinds_without_column_loads() {
    for jdbc in [false, true] {
        let source = discover(jdbc, "tables", vec![2, 3]).await;
        let table = if jdbc { "TABLE" } else { "BASE TABLE" };
        assert_eq!(*source.calls.lock().unwrap(), ["list columns=false"]);
        assert_eq!(
            *source.rows.lock().unwrap(),
            [
                format!("a.orders {table}"),
                format!("b.external {table}"),
                "b.view VIEW".to_owned(),
                format!("b.materialized {table}"),
            ]
        );
    }
}

#[tokio::test]
async fn batched_columns_consume_only_visible_table_observations_even_for_count() {
    for jdbc in [false, true] {
        for projection in [vec![], vec![2, 3]] {
            let source = discover(jdbc, "columns", projection).await;
            assert_eq!(
                *source.calls.lock().unwrap(),
                ["list columns=true", "columns a.orders"]
            );
            assert_eq!(*source.rows.lock().unwrap(), ["a.orders id"]);
        }
    }
}

#[tokio::test]
async fn native_listing_excludes_foreign_private_and_unauthorized_tables_without_opening_them() {
    let source = discover(false, "iceberg_tables", vec![0, 1]).await;
    assert_eq!(*source.calls.lock().unwrap(), ["list columns=false"]);
    assert_eq!(*source.rows.lock().unwrap(), ["a.orders"]);
}
