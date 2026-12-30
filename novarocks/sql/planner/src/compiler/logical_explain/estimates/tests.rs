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

//! Exercise the actual policy closure, logical plan and final column identities.
use super::*;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, ExplainLevel, RelationPolicyFacts, SelectedPolicy, SqlCompileControl,
    SqlLogicalExplainCatalog, SqlPlanningEnvironment, SqlSessionContext,
};
use crate::planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef};
use arrow::datatypes::DataType;
use novarocks_connector_types::StatisticsSummaryColumn;

fn binding() -> SqlTableBindingId {
    SqlTableBindingId::new_for_test(1)
}

fn summary() -> TableStatisticsSummary {
    let column = |name: &str, lo, hi| StatisticsSummaryColumn {
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        column_type: Kind::Integer,
        null_count: Some(0),
        column_size: None,
        lower_bound: Some(lo),
        upper_bound: Some(hi),
        ndv: Some(4),
    };
    TableStatisticsSummary {
        row_count: 4,
        columns: vec![column("id", 1., 4.), column("amount", 100., 400.)],
    }
}

fn bind(filter: Option<&str>, mask: Option<&str>) -> SqlBoundQuery {
    let installation = installation![Identity, Value, Numeric, Collection];
    let mut logical = SqlLogicalExplainCatalog::try_new(
        novarocks_sql_parser::parser::parse_query("SELECT * FROM ice.db.orders").unwrap(),
        SqlSessionContext {
            current_catalog: Some("ice".into()),
            current_database: "db".into(),
            optimizer_settings: Default::default(),
            sql_semantics: Default::default(),
        },
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let table = TableDef {
        name: "orders".into(),
        columns: ["id", "amount"]
            .into_iter()
            .map(|name| novarocks_catalog_types::schema::ColumnDef {
                name: name.into(),
                data_type: DataType::Int64,
                nullable: true,
                logical_type: None,
                write_default: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            binding(),
            SqlTableIdentity::try_new("ice".into(), "db".into(), "orders".into()).unwrap(),
            SqlScanKind::ConnectorRead,
        )),
    };
    let mut fact = CatalogRelationFact::resolved(
        &logical.needs()[0],
        ResolvedAnalyzerTable::from_planner(Some("ice"), "db", table),
    )
    .unwrap();
    fact.request_read_policies(
        novarocks_access_control::AccessSubject::new("alice", vec![]).unwrap(),
    );
    logical = logical.continue_catalog(Box::from([fact])).unwrap();
    let policy = |sql: &str| SelectedPolicy {
        sql: sql.into(),
        subject: None,
    };
    let response = CatalogRelationFact::policies(
        &logical.needs()[0],
        RelationPolicyFacts {
            filters: filter.into_iter().map(policy).collect(),
            masks: mask
                .into_iter()
                .map(|sql| ("amount".into(), policy(sql)))
                .collect(),
            ..Default::default()
        },
    );
    logical = logical.continue_catalog(Box::from([response])).unwrap();
    let bound = logical
        .bind_with_table_arguments(
            &[],
            installation.metadata(),
            installation.clone(),
            crate::constant::test_constant_policy(),
            SqlPlanningEnvironment::Distributed,
            |_| unreachable!(),
        )
        .unwrap();
    assert_eq!(bound.policy_applied(), filter.is_some() || mask.is_some());
    bound
}

#[test]
fn filter_uses_grounded_selectivity_and_masks_only_use_their_outputs() {
    let stats = bind(Some("id = 2"), Some("7"))
        .output_estimates(binding(), &SqlEstimateInput::Stored(summary()))
        .unwrap();
    assert_eq!(stats.row_count, Some(1.));
    assert_eq!(stats.columns[0].bounds, Some((2., 2.)));
    assert_eq!(&*stats.columns[1].name, "amount");
    assert_eq!(stats.columns[1].bounds, None);
    assert_eq!(stats.columns[1].ndv, None);

    let filtered = bind(Some("id = 2"), None)
        .output_estimates(binding(), &SqlEstimateInput::Stored(summary()))
        .unwrap();
    assert_eq!(filtered.columns[1].bounds, None);

    let swapped = bind(None, Some("id"))
        .output_estimates(binding(), &SqlEstimateInput::Stored(summary()))
        .unwrap();
    assert_eq!(swapped.row_count, Some(4.));
    assert_eq!(swapped.columns[1].bounds, Some((1., 4.)));
}

#[test]
fn true_empty_and_fractional_outputs_have_no_costing_floor() {
    let estimate = |filter, summary: &TableStatisticsSummary| {
        bind(Some(filter), None)
            .output_estimates(binding(), &SqlEstimateInput::Stored(summary.clone()))
            .unwrap()
            .row_count
    };
    let mut source = summary();
    assert_eq!(estimate("true", &source), Some(4.));
    assert_eq!(estimate("false", &source), Some(0.));
    assert_eq!(estimate("id = 7", &source), Some(0.));
    source.columns[0].null_count = Some(1);
    assert_eq!(estimate("id = 2", &source), Some(0.75));
    source.row_count = 0;
    assert_eq!(estimate("true", &source), Some(0.));
}

#[test]
fn missing_selectivity_does_not_expose_unfiltered_evidence() {
    let mut source = summary();
    source.columns[0].ndv = None;
    source.columns[0].upper_bound = None;
    let output = bind(Some("id = 2"), None)
        .output_estimates(binding(), &SqlEstimateInput::Stored(source.clone()))
        .unwrap();
    assert_eq!(output.row_count, None);
    assert!(
        output
            .columns
            .iter()
            .all(|c| c.bounds.is_none() && c.ndv.is_none())
    );
}

#[test]
fn logical_explain_shows_the_same_bound_filter_and_mask() {
    let lines = bind(Some("id = 2"), Some("789"))
        .explain(ExplainLevel::Normal)
        .unwrap();
    assert!(
        lines
            .iter()
            .any(|line| line.contains("predicate") && line.contains('2')),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("PROJECT") && line.contains("789")),
        "{lines:?}"
    );
    let plain = bind(None, None).explain(ExplainLevel::Normal).unwrap();
    assert!(plain.iter().all(|line| !line.contains("predicate")));
}

#[test]
fn mysql_live_row_estimate_cannot_prove_an_empty_scan() {
    use novarocks_connector_types::{StatementColumnEstimate, StatementEstimate};
    let estimate = |rows, filter| {
        bind(Some(filter), None)
            .output_estimates(
                binding(),
                &SqlEstimateInput::Live {
                    names: vec!["id".into(), "amount".into()],
                    estimate: Arc::new(StatementEstimate {
                        rows,
                        columns: [(
                            "amount".to_string(),
                            StatementColumnEstimate::new(Some(2), Some(0.33)),
                        )]
                        .into(),
                        ..Default::default()
                    }),
                },
            )
            .unwrap()
            .row_count
    };
    assert_eq!(estimate(Some(0), "true"), None);
    assert_eq!(estimate(Some(6), "false"), Some(0.));
    assert_eq!(estimate(Some(6), "true"), Some(6.));
}
