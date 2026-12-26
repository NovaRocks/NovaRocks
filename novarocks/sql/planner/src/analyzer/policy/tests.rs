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

use crate::analysis::ResolvedQuery;
use crate::analyze_error::AnalyzeErrorKind;
use crate::analyzer::{analyze, tests::TestCatalog};
use crate::catalog::PlannerTableProvider;
use crate::compiler::{
    AccessRecord, CatalogRelationFact, CheckSubject, RelationPolicyFacts, SelectedPolicy,
    SqlCapturedCatalogPreparation, SqlCompileControl, SqlCompileError,
};
use novarocks_access_control::{AccessSubject, Names};

fn inspect(
    sql: &str,
    filters: &[&str],
    masks: &[(&str, &str)],
) -> Result<(ResolvedQuery, Vec<AccessRecord>), SqlCompileError> {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let mut step = SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        Some("test_catalog"),
        "db",
        SqlCompileControl::unbounded(),
    )?;
    let caller = AccessSubject::new("alice", vec![]).unwrap();
    let reader = AccessSubject::new("policy_reader", vec![]).unwrap();
    while !step.needs().is_empty() {
        let mut answers = Vec::new();
        for need in step.needs() {
            if let Some(request) = need.policy_request() {
                let mut answer = RelationPolicyFacts::default();
                if request.relation.table == "t1" {
                    let selected = |text: &str| SelectedPolicy {
                        sql: text.to_owned(),
                        subject: Some(reader.clone()),
                    };
                    answer.filters = filters.iter().map(|s| selected(s)).collect();
                    answer.masks = masks
                        .iter()
                        .map(|(name, s)| (name.to_string(), selected(s)))
                        .collect();
                }
                answers.push(CatalogRelationFact::policies(need, answer));
            } else {
                let table = TestCatalog
                    .resolve_table_for_analysis(Some("test_catalog"), "db", &need.relation().table)
                    .unwrap();
                let mut fact = CatalogRelationFact::resolved(need, table).unwrap();
                fact.request_read_policies(caller.clone());
                answers.push(fact);
            }
        }
        step = step.continue_catalog(answers.into_boxed_slice())?;
    }
    let catalog = step.capture(&[])?;
    let (query, _, mut factory) = analyze(
        sql_catalog![Identity, Value, Aggregate, Numeric, Collection],
        &query,
        catalog.provider(),
        "db",
    )?;
    assert!(factory.access.policy_applied());
    Ok((query, factory.access.take()))
}

#[test]
fn user_and_expression_raw_reads_remain_separate_after_aliasing() {
    let (query, reads) = inspect(
        "SELECT a.x FROM t1 a(x,y,z)",
        &["k2 > 1", "true"],
        &[("k1", "NULL")],
    )
    .unwrap();
    assert!(query.output_columns[0].value_type.nullable());
    assert_eq!(
        query.output_columns[0].value_type.data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[0].context.subject, CheckSubject::Statement);
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into()])
    );
    assert_eq!(
        reads[1].relation().unwrap().columns,
        Names::from(["k2".into()])
    );
    assert!(
        matches!(&reads[1].context.subject,CheckSubject::Explicit(s) if s.user().as_ref()=="policy_reader")
    );
}

#[test]
fn masks_are_siblings_and_unprojected_expressions_are_analyzed() {
    let (_, reads) = inspect(
        "SELECT count(*) FROM t1",
        &[],
        &[("k1", "k2"), ("k2", "k1")],
    )
    .unwrap();
    assert_eq!(reads.len(), 3);
    assert!(reads[0].relation().unwrap().columns.is_empty());
    assert_eq!(
        reads[1].relation().unwrap().columns,
        Names::from(["k2".into()])
    );
    assert_eq!(
        reads[2].relation().unwrap().columns,
        Names::from(["k1".into()])
    );
}

#[test]
fn policy_subquery_captures_raw_input_but_not_the_callers_cte() {
    let (_, reads) = inspect(
        "WITH t2 AS (SELECT 9 AS dummy) SELECT k1 FROM t1 x",
        &["EXISTS (SELECT 1 FROM t2 WHERE t2.k1 = t1.k2)"],
        &[],
    )
    .unwrap();
    assert!(
        reads
            .iter()
            .any(|r| r.relation().unwrap().relation.table == "t2"
                && matches!(r.context.subject, CheckSubject::Explicit(_)))
    );
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into()])
    );
}

#[test]
fn invalid_policy_or_type_fails_before_pruning() {
    use AnalyzeErrorKind::*;
    for (filter, expected) in [
        ("sum(k1) > 0", ExpressionNotScalar),
        ("grouping(k1) = 1", ExpressionNotScalar),
        ("row_number() OVER () > 0", ExpressionNotScalar),
        ("k2", TypeMismatch),
        ("x.k1 > 0", UnknownColumn),
        ("k1 >", InvalidRowFilter),
        ("exists (select 1 from t1)", InvalidRowFilter),
    ] {
        let Err(SqlCompileError::Analyze(error)) = inspect("SELECT 1 FROM t1 x", &[filter], &[])
        else {
            panic!("expected analysis error for {filter}")
        };
        assert_eq!(error.kind(), expected, "{filter}: {error:?}");
    }
    let Err(SqlCompileError::Analyze(error)) = inspect("SELECT k2 FROM t1", &[], &[("k1", "v1")])
    else {
        panic!("unread mask still has to type-check")
    };
    assert_eq!(error.kind(), TypeMismatch);
}
