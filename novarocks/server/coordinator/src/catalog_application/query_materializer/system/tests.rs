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

//! Declaration lookup must never issue connector listing or construct data.
use super::*;
use novarocks_query::system_tables::SystemTableRegistry;
use novarocks_query::view::{QueryViewService, ViewService};
use novarocks_sql::compiler::{
    CatalogRelationOutcome, SqlCapturedCatalogPreparation, SqlCompileControl,
};
use std::sync::atomic::{AtomicUsize, Ordering};
struct NoTableLoader;
impl QueryTableBindingLoader for NoTableLoader {
    fn load_strict_base_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("an installed definition system relation does not load a connector table")
    }
    fn load_metadata_table(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: novarocks_sql::planning::catalog::MetadataTableKind,
        _: SqlTableBindingId,
    ) -> CatalogResolutionResult<QueryTableBinding> {
        panic!("system relations are not connector metadata aliases")
    }
}

fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    query.clone()
}
fn preparation(sql: &str) -> SqlCapturedCatalogPreparation {
    SqlCapturedCatalogPreparation::try_new_definition(
        query(sql),
        "default_catalog",
        "db",
        None,
        SqlCompileControl::unbounded(),
    )
    .unwrap()
}
fn materializer(service: &QueryCatalogService) -> CatalogServiceMaterializer<'_> {
    CatalogServiceMaterializer::new(
        Some("default_catalog"),
        service,
        Arc::new(QueryTableBindingStore::try_new().unwrap()),
        Box::new(NoTableLoader),
    )
    .with_local_views(QueryViewService::new().catalog_snapshot().unwrap())
    .with_system_relations(Arc::new(SystemTableRegistry::try_new([]).unwrap()))
}
#[test]
fn definition_and_current_system_needs_share_declaration_only_lookup() {
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let connector = materializer(&service);
    for preparation in [
        preparation("SELECT * FROM information_schema.schemata"),
        SqlCapturedCatalogPreparation::try_new(
            query("SELECT * FROM information_schema.schemata"),
            Some("default_catalog"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap(),
    ] {
        let [need] = preparation.needs() else {
            panic!("one declaration need");
        };
        let fact = connector.resolve_relation_fact(need).unwrap();
        let CatalogRelationOutcome::SystemTable(Ok(declaration)) = fact.outcome() else {
            panic!("pure system declaration");
        };
        assert_eq!(declaration.binding.catalog_name(), "default_catalog");
        assert_eq!(declaration.schema, "information_schema");
        assert_eq!(declaration.table, "schemata");
        assert_eq!(
            declaration
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["catalog_name", "schema_name"]
        );
        assert_eq!(fact.id(), need.id());
    }
}
#[test]
fn system_lookup_preserves_schema_and_table_absence_categories() {
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let connector = materializer(&service);
    for (sql, expected) in [
        (
            "SELECT * FROM system.absent.schemata",
            SystemTableLookupError::SchemaNotFound,
        ),
        (
            "SELECT * FROM system.metadata.absent",
            SystemTableLookupError::TableNotFound,
        ),
        (
            "SELECT * FROM information_schema.materialized_views",
            SystemTableLookupError::TableNotFound,
        ),
    ] {
        let preparation = preparation(sql);
        let fact = connector
            .resolve_relation_fact(&preparation.needs()[0])
            .unwrap();
        assert!(
            matches!(fact.outcome(), CatalogRelationOutcome::SystemTable(Err(actual)) if *actual == expected)
        );
    }
}
struct AbsentCatalogAdmission {
    calls: AtomicUsize,
}
impl novarocks_catalog::CatalogApplicationPort for AbsentCatalogAdmission {
    fn create_catalog(
        &self,
        _: novarocks_catalog::CatalogCreateCommand,
    ) -> Result<
        novarocks_catalog::CatalogRuntimeObservation,
        novarocks_catalog::CatalogApplicationError,
    > {
        unreachable!("definition lookup must not create a catalog")
    }
    fn drop_catalog(
        &self,
        _: novarocks_catalog::CatalogDropCommand,
    ) -> Result<(), novarocks_catalog::CatalogApplicationError> {
        unreachable!("definition lookup must not drop a catalog")
    }
    fn admit_catalog(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> novarocks_catalog::CatalogAdmission {
        assert_eq!(
            catalog_name,
            &novarocks_connector_types::CatalogName::parse("catalog").unwrap()
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        novarocks_catalog::CatalogAdmission::Absent
    }
}

#[test]
fn absent_external_system_catalog_answers_exact_need_without_listing() {
    use crate::catalog_application::statement::external_listing_tests::{
        FailurePoint, ListingFixture,
    };
    use novarocks_connector_types::ConnectorErrorKind;
    let fixture = ListingFixture::new(FailurePoint::Namespaces, ConnectorErrorKind::Unavailable);
    let application = AbsentCatalogAdmission {
        calls: AtomicUsize::new(0),
    };
    let connector =
        materializer(fixture.catalog_service.as_ref()).with_catalog_application(Some(&application));
    let preparation = preparation("SELECT * FROM catalog.information_schema.schemata");
    let fact = connector
        .resolve_relation_fact(&preparation.needs()[0])
        .unwrap();
    assert!(matches!(
        fact.outcome(),
        CatalogRelationOutcome::SystemTable(Err(SystemTableLookupError::CatalogNotFound))
    ));
    assert_eq!(application.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn system_description_checks_original_columns_before_any_snapshot_or_listing() {
    use crate::fixtures::functions::{Aggregate, Value, installed};
    use novarocks_access_control::{
        AccessError, AccessSubject, CatalogAction, StatementAccess, TableName,
    };
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_sql::compiler::{SqlCompileError, SqlPreparedParameters, SqlSessionContext};
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let connector = materializer(&service);
    let sealed = installed(&[&Aggregate, &Value]);
    let session = SqlSessionContext {
        current_catalog: Some("default_catalog".into()),
        current_database: "db".into(),
        sql_semantics: Default::default(),
        optimizer_settings: Default::default(),
    };
    for (sql, catalog, schema, table, columns) in [
        (
            "SELECT count(*) FROM system.runtime.queries",
            "system",
            "runtime",
            "queries",
            vec![],
        ),
        (
            "SELECT table_name FROM information_schema.columns WHERE column_name = 'id'",
            "default_catalog",
            "information_schema",
            "columns",
            vec!["table_name", "column_name"],
        ),
        (
            "SELECT name FROM system.metadata.materialized_views WHERE definition IS NOT NULL",
            "system",
            "metadata",
            "materialized_views",
            vec!["name", "definition"],
        ),
    ] {
        let query = query(sql);
        let parameters = SqlPreparedParameters::describe_query(&query);
        let mut preparation = SqlCapturedCatalogPreparation::try_new_description(
            query,
            &parameters,
            &session,
            SqlCompileControl::unbounded(),
            Default::default(),
        )
        .unwrap();
        while !preparation.needs().is_empty() {
            let facts = preparation
                .needs()
                .iter()
                .map(|need| connector.resolve_relation_fact(need).unwrap())
                .collect();
            preparation = preparation.continue_catalog(facts).unwrap();
        }
        let description = preparation
            .describe(
                &parameters,
                &session,
                sealed.metadata(),
                crate::application::test_constant_policy(),
                None,
                None,
            )
            .unwrap();
        let [read] = description.relation_access.as_slice() else {
            panic!("one declaration access")
        };
        let policy = Arc::new(TestPolicy::default());
        policy.decide(|_, _| Err(AccessError::Denied("no inventory access".into())));
        let access = StatementAccess {
            subject: AccessSubject::new("reader", vec![]).unwrap(),
            policy: policy.clone(),
        };
        let stop = novarocks_resource_api::stop::StopSource::new();
        let result = crate::query_execution::completion_facts::check_access_record(
            &stop.view(),
            &access,
            read,
        )
        .await;
        assert!(
            matches!(result,Err(SqlCompileError::Analyze(error)) if error.kind() == novarocks_sql::analyze_error::AnalyzeErrorKind::PermissionDenied && error.span() == Some(read.span))
        );
        assert_eq!(
            policy.calls(),
            [(
                access.subject,
                Call::Catalog(
                    catalog.into(),
                    CatalogAction::SelectFromColumns {
                        table: TableName::new(schema, table),
                        branch: None,
                        columns: columns.into_iter().map(str::to_owned).collect(),
                    }
                )
            )]
        );
    }
}
