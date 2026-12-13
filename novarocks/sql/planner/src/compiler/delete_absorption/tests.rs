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

// Inspect the private provider request before negotiation can alter its disposition.

use super::*;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, RootDistributionRequirement, SqlDmlCatalogPreparation, SqlSessionContext,
    SqlStatementInput, test_query,
};
use crate::planner::table::{
    SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn probe(predicate: &str) -> DeleteAbsorption {
    let control = SqlCompileControl::unbounded();
    let request = SqlDmlCatalogPreparation::try_new(
        SqlStatementInput::parsed_query(test_query(&format!(
            "SELECT 1 FROM ice.db.t WHERE {predicate}"
        ))),
        SqlSessionContext {
            current_catalog: Some("ice".into()),
            current_database: "db".into(),
            optimizer_settings: Default::default(),
            sql_semantics: Default::default(),
        },
        control.clone(),
        RootDistributionRequirement::Any,
    )
    .unwrap();
    let need = &request.needs()[0];
    let table = TableDef {
        name: "t".into(),
        columns: vec![
            ColumnDef::from_value_type(
                "id".into(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
                None,
            )
            .unwrap(),
            ColumnDef::from_value_type(
                "dt".into(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Date32, true),
                None,
            )
            .unwrap(),
        ],
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            crate::binding::SqlTableBindingId::new_for_test(1),
            SqlTableIdentity::try_new("ice".into(), "db".into(), "t".into()).unwrap(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        )),
    };
    let fact = CatalogRelationFact::resolved(
        need,
        ResolvedAnalyzerTable::from_planner(Some("ice"), "db", table),
    )
    .unwrap();
    let analysis = request
        .analyze(
            &[fact],
            crate::functions::builtin_sql_function_catalog(),
            novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
            crate::constant::test_constant_policy(),
        )
        .unwrap();
    analysis.probe_delete_absorption(&control).unwrap()
}

#[test]
fn empty_and_constant_selections_do_not_need_an_iceberg_scan() {
    assert!(matches!(probe("FALSE"), DeleteAbsorption::Empty));
    assert!(matches!(probe("1 = 2"), DeleteAbsorption::Empty));
    assert!(matches!(
        probe("id = 1 AND id = 2"),
        DeleteAbsorption::Empty
    ));
    assert!(matches!(probe("TRUE"), DeleteAbsorption::AllRows));
    assert!(matches!(probe("1 = 1"), DeleteAbsorption::AllRows));
    assert!(!matches!(
        probe("id IS NOT NULL"),
        DeleteAbsorption::AllRows
    ));
}

#[test]
fn metadata_delete_requires_complete_exact_coverage() {
    assert!(matches!(
        probe("id BETWEEN 1 AND 3"),
        DeleteAbsorption::Filter(_)
    ));
    assert!(matches!(
        probe("id = 1 AND id = 2 AND id % 2 = 0"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("(id=1 AND dt=DATE '2024-01-01') OR (id=2 AND dt=DATE '2024-01-02')"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("12 / id > 3 AND FALSE"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("FALSE AND 12 / id > 3"),
        DeleteAbsorption::Empty
    ));
}

#[test]
fn filter_offer_keeps_each_original_date_bound_and_refuses_a_residual() {
    let DeleteAbsorption::Filter(need) =
        probe("dt >= DATE '1969-12-31' AND dt < DATE '1970-01-01'")
    else {
        panic!("expected the exact original Date range");
    };
    assert_eq!(need.predicates().len(), 2);
    assert!(matches!(
        probe("id = 1 AND id % 2 = 0"),
        DeleteAbsorption::RowLevel
    ));
}
