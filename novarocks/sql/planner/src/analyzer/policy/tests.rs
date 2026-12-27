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
    inspect_with_reader(sql, filters, masks, true)
}

fn inspect_with_reader(
    sql: &str,
    filters: &[&str],
    masks: &[(&str, &str)],
    also_protect_reader: bool,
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
                if request.relation.table == "t1"
                    && (also_protect_reader || request.context.subject == CheckSubject::Statement)
                {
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

#[test]
fn a_policy_reader_can_revisit_the_table_without_entering_the_callers_filter() {
    let (_, reads) = inspect_with_reader(
        "SELECT k1 FROM t1",
        &["EXISTS (SELECT 1 FROM t1 other WHERE other.k2 = t1.k1)"],
        &[],
        false,
    )
    .unwrap();
    assert_eq!(reads.len(), 3);
    assert_eq!(reads[0].context.subject, CheckSubject::Statement);
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into()])
    );
    for (record, column) in reads[1..].iter().zip(["k1", "k2"]) {
        assert!(matches!(
            &record.context.subject,
            CheckSubject::Explicit(reader) if reader.user().as_ref() == "policy_reader"
        ));
        assert_eq!(
            record.relation().unwrap().columns,
            Names::from([column.into()])
        );
    }
}

#[test]
fn independent_references_do_not_share_the_filters_raw_access() {
    let (_, reads) = inspect(
        "SELECT a.k1, b.v1 FROM t1 a JOIN t1 b ON a.k1 = b.k1",
        &["k2 IS NOT NULL"],
        &[],
    )
    .unwrap();
    let columns = |i: usize| reads[i].relation().unwrap().columns.clone();
    assert_eq!(reads.len(), 4);
    assert_eq!(columns(0), Names::from(["k1".into()]));
    assert_eq!(columns(1), Names::from(["k2".into()]));
    assert_eq!(columns(2), Names::from(["k1".into(), "v1".into()]));
    assert_eq!(columns(3), Names::from(["k2".into()]));
}

#[test]
fn each_deferred_mask_resumes_its_own_relation_path_after_filtering() {
    let (_, reads) = inspect(
        "SELECT k1, k2 FROM t1",
        &["EXISTS (SELECT 1 FROM t2 WHERE t2.k1 = t1.k2)"],
        &[("k1", "(SELECT k1 FROM t2)"), ("k2", "(SELECT k2 FROM t3)")],
    )
    .unwrap();
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into(), "k2".into()])
    );
    for (table, column) in [("t1", "k2"), ("t2", "k1"), ("t3", "k2")] {
        assert!(reads.iter().skip(1).any(|record| {
            matches!(&record.context.subject, CheckSubject::Explicit(subject) if subject.user().as_ref() == "policy_reader")
                && record.relation().is_some_and(|r| r.relation.table == table && r.columns.contains(column))
        }), "{table}.{column}");
    }
}

#[test]
fn exclude_columns_records_required_input_before_outer_pruning() {
    let (_, reads) = inspect(
        "SELECT count(*) FROM TABLE(exclude_columns(TABLE(t1) t(x,y,z), DESCRIPTOR(y,z)))",
        &["k2 > 1"],
        &[("k1", "NULL")],
    )
    .unwrap();
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into()])
    );
    assert_eq!(
        reads[1].relation().unwrap().columns,
        Names::from(["k2".into()])
    );
    let (_, reads) = inspect(
        "SELECT count(*) FROM TABLE(exclude_columns(TABLE(SELECT k1,k2 FROM t1), DESCRIPTOR(k2)))",
        &["true"],
        &[],
    )
    .unwrap();
    assert_eq!(
        reads[0].relation().unwrap().columns,
        Names::from(["k1".into(), "k2".into()])
    );
}
