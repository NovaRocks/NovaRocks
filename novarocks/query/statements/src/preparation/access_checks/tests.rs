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
use std::sync::Arc;

use novarocks_access_control::{AccessError, AccessSubject, CatalogAction, StatementAccess};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_resource_api::stop::StopSource;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{
    CatalogRelationFact, RootDistributionRequirement, SessionOptimizerSettings, SqlCompileControl,
    SqlCompileError, SqlDmlAnalysisProgress, SqlDmlCatalogPreparation, SqlSessionContext,
    SqlStatementInput,
};

use super::check_access_record;

fn orders(needs: &[novarocks_sql::compiler::CatalogRelationNeed]) -> Box<[CatalogRelationFact]> {
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_connector_types::{ConnectorReadSelector, ConnectorTablePlanningFacts};
    use novarocks_sql::planning::catalog::{
        ConnectorReadTableFacts, materialize_connector_read_table,
    };
    let columns = ["id", "secret"];
    let mut bindings = novarocks_sql::binding::SqlTableBindingAllocator::new_unique().unwrap();
    needs
        .iter()
        .map(|need| {
            let relation = need.relation();
            let table = materialize_connector_read_table(ConnectorReadTableFacts {
                catalog: relation.catalog.clone(),
                namespace: relation.namespace.clone(),
                table: relation.table.clone(),
                columns: columns
                    .map(|name| ColumnDef {
                        name: name.into(),
                        data_type: DataType::Int32,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    })
                    .to_vec(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                schema: Arc::new(Schema::new(
                    columns
                        .map(|name| Field::new(name, DataType::Int32, true))
                        .to_vec(),
                )),
                binding: bindings.allocate().unwrap(),
                selector: ConnectorReadSelector::Current,
                planning_facts: ConnectorTablePlanningFacts::empty(),
            })
            .unwrap();
            CatalogRelationFact::resolved(need, table.into_resolved_table()).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn a_column_read_only_by_a_skipped_order_is_still_denied() {
    for skip in [true, false] {
        let query = novarocks_sql_parser::parser::parse_query(
            "SELECT id FROM (SELECT id FROM ice.db.orders ORDER BY secret) t",
        )
        .unwrap();
        let preparation = SqlDmlCatalogPreparation::try_new(
            SqlStatementInput::parsed_query(Box::new(query)),
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: Some("ice".into()),
                current_database: "db".into(),
                optimizer_settings: SessionOptimizerSettings {
                    skip_redundant_sort: Some(skip),
                    ..Default::default()
                },
            },
            SqlCompileControl::unbounded(),
            RootDistributionRequirement::Any,
        )
        .unwrap();
        let facts = orders(preparation.needs());
        let preparation = preparation.continue_catalog(facts).unwrap();
        assert!(preparation.needs().is_empty());
        let functions = crate::completed_plan_fixture::identity_only();
        let progress = preparation
            .begin_analysis(
                functions.metadata(),
                Arc::clone(&functions),
                crate::preparation::testing::test_constant_policy(),
            )
            .unwrap();
        let SqlDmlAnalysisProgress::Ready(mut bound) = progress else {
            panic!("a table scan has no table arguments");
        };
        let records = bound.take_relation_access();
        let [record] = records.as_slice() else {
            panic!("expected one relation, got {records:?}");
        };
        let policy = Arc::new(TestPolicy::default());
        policy.decide(|_, call| match call {
            Call::Catalog(_, CatalogAction::SelectFromColumns { columns, .. })
                if columns.contains("secret") =>
            {
                Err(AccessError::Denied("secret is hidden".into()))
            }
            _ => Ok(()),
        });
        let access = StatementAccess {
            subject: AccessSubject::new("reader", vec![]).unwrap(),
            policy: policy.clone(),
        };
        let stop = StopSource::new().view();
        let Err(SqlCompileError::Analyze(error)) =
            check_access_record(&stop, &access, record).await
        else {
            panic!("the order reads a hidden column, skip {skip}");
        };
        assert_eq!(error.kind(), AnalyzeErrorKind::PermissionDenied);
    }
}
