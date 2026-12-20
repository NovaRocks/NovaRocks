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

//! Follow a real read from the SQL request through the public plan and renderers.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition as Answer;
use novarocks_connector_types::{
    ConnectorEncodedPayload, ConnectorReadRelationPayload, ConnectorReadSelector,
    ConnectorTablePlanningFacts,
};
use novarocks_physical_plan::{NodeKind, PredicateGuaranteeKind};
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::{
    CatalogRelationFact, ConnectorReadFact, ConnectorReadNeed, ConnectorReadPredicateFact,
    ExplainLevel, ExplainRenderBudget, SessionOptimizerSettings, SqlCompileControl,
    SqlCompileIntent, SqlCompileProgress, SqlCompiler, SqlCompletedExplainProfile,
    SqlCompletedPlan, SqlExplainNodeKey, SqlExplainObservation, SqlExplainUnavailableReason,
    SqlFactBatch, SqlNeedBatch, SqlStatementInput, StatisticsFact, render_completed_plan_tree,
    render_completed_plan_tree_with_display,
};
use novarocks_sql::planning::catalog::{ConnectorReadTableFacts, materialize_connector_read_table};
use novarocks_sql::planning::dml::DmlStatisticsEvidence;
use novarocks_sql_testkit::{connector_contract, parse_query};

fn compile(
    sql: &str,
    intent: SqlCompileIntent,
    mut answer: impl FnMut(&ConnectorReadNeed) -> Option<Answer>,
) -> SqlCompletedPlan {
    let control = SqlCompileControl::unbounded();
    let mut session = crate::fixtures::session(Default::default(), true);
    session.current_catalog = Some("lakehouse".into());
    let request = crate::fixtures::plan_request(
        installed![Value],
        SqlStatementInput::parsed_query(parse_query(sql)),
        intent,
        session,
        &control,
    );
    let mut progress =
        SqlCompiler::start(request.try_into_completion().unwrap(), &control).unwrap();
    let mut bindings = SqlTableBindingAllocator::new_unique().unwrap();
    loop {
        let compilation = match progress {
            SqlCompileProgress::Complete(completed) => return completed,
            SqlCompileProgress::Incomplete(compilation) => compilation,
        };
        let facts = match compilation.needs() {
            SqlNeedBatch::CatalogRelations(needs) => SqlFactBatch::CatalogRelations(
                needs
                    .iter()
                    .map(|need| {
                        let relation = need.relation();
                        let fields =
                            ["k", "qty"].map(|name| Field::new(name, DataType::Int32, true));
                        let table = materialize_connector_read_table(ConnectorReadTableFacts {
                            catalog: relation.catalog.clone(),
                            namespace: relation.namespace.clone(),
                            table: relation.table.clone(),
                            columns: fields
                                .iter()
                                .map(|field| ColumnDef {
                                    name: field.name().clone(),
                                    data_type: field.data_type().clone(),
                                    nullable: field.is_nullable(),
                                    write_default: None,
                                    logical_type: None,
                                })
                                .collect(),
                            iceberg_row_lineage_metadata_columns: Vec::new(),
                            schema: Arc::new(Schema::new(fields.to_vec())),
                            binding: bindings.allocate().unwrap(),
                            selector: ConnectorReadSelector::Current,
                            planning_facts: ConnectorTablePlanningFacts::empty(),
                        })
                        .unwrap();
                        CatalogRelationFact::resolved(need, table.into_resolved_table()).unwrap()
                    })
                    .collect(),
            ),
            SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(
                needs
                    .iter()
                    .map(|need| {
                        StatisticsFact::try_new(
                            need,
                            need.metrics().to_vec(),
                            DmlStatisticsEvidence::Missing {
                                binding: need.binding(),
                                label: "fixture".into(),
                                reason: "fixture has no statistics".into(),
                            },
                        )
                        .unwrap()
                    })
                    .collect(),
            ),
            SqlNeedBatch::ConnectorReads(needs) => SqlFactBatch::ConnectorReads(
                needs
                    .iter()
                    .rev()
                    .map(|need| {
                        let disposition = answer(need);
                        let exact = disposition == Some(Answer::Exact)
                            && need
                                .predicates()
                                .iter()
                                .all(|predicate| predicate.exact_eligible());
                        let mut contract = connector_contract(need);
                        let relation = &contract.read.relation;
                        contract.read.relation = ConnectorReadRelationPayload::new(
                            relation.kind(),
                            ConnectorEncodedPayload::new(
                                relation.table().header().clone(),
                                "connector-private-sentinel".into(),
                            ),
                            relation.view().clone(),
                        );
                        contract.predicates = need
                            .predicates()
                            .iter()
                            .rev()
                            .map(|predicate| {
                                ConnectorReadPredicateFact::new(
                                    predicate.occurrence(),
                                    if exact {
                                        PredicateGuaranteeKind::Exact
                                    } else {
                                        PredicateGuaranteeKind::PruningOnly
                                    },
                                )
                            })
                            .collect();
                        ConnectorReadFact::negotiated_with_filter_disposition(
                            need,
                            contract,
                            disposition,
                        )
                        .unwrap()
                    })
                    .collect(),
            ),
            other => panic!("unexpected compilation request: {other:?}"),
        };
        progress = SqlCompiler::finish(compilation, facts, &control).unwrap();
    }
}

fn explain(level: ExplainLevel) -> SqlCompileIntent {
    SqlCompileIntent::Explain {
        level,
        analyze: level == ExplainLevel::Analyze,
    }
}

fn tree(completed: &SqlCompletedPlan, level: ExplainLevel) -> Vec<String> {
    render_completed_plan_tree_with_display(
        completed.plan(),
        completed.display_annotations(),
        level,
        ExplainRenderBudget::default(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
}

#[test]
fn explain_uses_the_answer_and_original_projection_of_each_self_join_scan() {
    let mut expected = Vec::new();
    let plan = compile(
        "SELECT a.k, b.qty FROM orders a CROSS JOIN orders b WHERE a.k < 11 AND b.qty > 29",
        explain(ExplainLevel::Contract),
        |need| {
            let [predicate] = need.predicates() else {
                panic!("one predicate per scan")
            };
            let column = *predicate.constraint().summary().columns().next().unwrap();
            let (answer, disposition, values) = match need.columns()[column as usize].name() {
                "k" => (
                    Answer::Unsupported,
                    "unsupported",
                    "column=k ordinal=0 values=(-inf,11)",
                ),
                "qty" => (
                    Answer::PruningOnly,
                    "pruning-only",
                    "column=qty ordinal=0 values=(29,+inf)",
                ),
                name => panic!("unexpected projected column {name}"),
            };
            expected.push((need.occurrence().get(), disposition, values));
            Some(answer)
        },
    );
    assert_eq!(expected.len(), 2);
    assert!(expected.iter().any(|(scan, _, _)| *scan != 0));
    assert_ne!(expected[0].2, expected[1].2);
    let contract = plan.render_explain_lines().unwrap();
    assert!(
        !contract
            .iter()
            .any(|line| line.contains("DISPLAY ANNOTATIONS"))
    );
    for (scan, _, _) in &expected {
        assert!(
            contract
                .iter()
                .any(|line| line.contains(&format!("occurrence=cr{scan}, relation="))),
            "{contract:?}"
        );
    }
    for lines in [
        tree(&plan, ExplainLevel::Normal),
        tree(&plan, ExplainLevel::Verbose),
        tree(&plan, ExplainLevel::Costs),
        contract,
    ] {
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("connector-private-sentinel"))
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("connector-filter "))
                .count(),
            2
        );
        for (scan, disposition, values) in &expected {
            let header = format!("connector-filter scan=cr{scan} disposition={disposition}");
            let position = lines.iter().position(|line| line.trim() == header).unwrap();
            let constraint = &lines[position + 1];
            assert!(
                constraint.contains("connector-constraint occurrence=0"),
                "{lines:?}"
            );
            assert!(constraint.contains(values), "{lines:?}");
            assert!(
                constraint
                    .contains("null_allowed=false exact_eligible=true sql_guarantee=pruning-only"),
                "{lines:?}"
            );
        }
    }
}

#[test]
fn explain_separates_raw_filter_answers_engine_guarantees_and_absent_offers() {
    let sql = "SELECT k FROM orders WHERE k >= 7";
    for (answer, label, guarantee) in [
        (None, "unavailable", "pruning-only"),
        (Some(Answer::Unsupported), "unsupported", "pruning-only"),
        (Some(Answer::PruningOnly), "pruning-only", "pruning-only"),
        (Some(Answer::Exact), "exact", "exact"),
    ] {
        let plan = compile(sql, explain(ExplainLevel::Contract), |_| answer);
        let text = plan.render_explain_lines().unwrap().join("\n");
        assert!(
            text.contains(&format!("connector-filter scan=cr0 disposition={label}")),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "values=[7,+inf) null_allowed=false exact_eligible=true sql_guarantee={guarantee}"
            )),
            "{text}"
        );
        assert_eq!(text.contains("residual root="), guarantee != "exact");
        assert!(text.contains("connector-guarantee root="));
        assert!(
            !plan
                .plan()
                .annotations()
                .iter()
                .any(|a| a.key.contains("connector-filter"))
        );
    }
    let unfiltered = compile(
        "SELECT k FROM orders",
        explain(ExplainLevel::Normal),
        |need| {
            assert!(need.predicates().is_empty());
            assert!(
                ConnectorReadFact::negotiated_with_filter_disposition(
                    need,
                    connector_contract(need),
                    Some(Answer::Unsupported)
                )
                .is_err()
            );
            None
        },
    );
    let lines = tree(&unfiltered, ExplainLevel::Normal).join("\n");
    assert!(lines.contains("connector-filter scan=cr0 disposition=not-offered"));
    assert!(!lines.contains("connector-constraint"));
    let execute = compile(sql, SqlCompileIntent::Query, |_| Some(Answer::Exact));
    assert!(execute.display_annotations().is_empty());
    let bare = render_completed_plan_tree(
        execute.plan(),
        ExplainLevel::Normal,
        &SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(!bare.iter().any(|line| line.contains("connector-filter")));
}

#[test]
fn explain_analyze_retains_the_original_offer_after_the_profile_is_bound() {
    let completed = compile(
        "SELECT k FROM orders WHERE k IS NULL",
        explain(ExplainLevel::Analyze),
        |_| Some(Answer::PruningOnly),
    );
    let plan = completed.plan();
    let profile = SqlCompletedExplainProfile::try_new(
        plan.version(),
        plan.fragments()
            .iter()
            .flat_map(|(fragment, definition)| {
                definition.nodes().keys().map(move |node| {
                    (
                        SqlExplainNodeKey::new(*fragment, *node),
                        SqlExplainObservation::Unavailable(
                            SqlExplainUnavailableReason::RuntimeDidNotReport,
                        ),
                    )
                })
            })
            .collect(),
        plan.fragments()
            .keys()
            .map(|fragment| {
                (
                    *fragment,
                    SqlExplainObservation::Unavailable(
                        SqlExplainUnavailableReason::RuntimeDidNotReport,
                    ),
                )
            })
            .collect(),
    )
    .unwrap();
    let lines = completed
        .render_explain_analyze_lines(&profile)
        .unwrap()
        .join("\n");
    assert_eq!(
        lines
            .matches("connector-filter scan=cr0 disposition=pruning-only")
            .count(),
        1
    );
    assert!(
        lines.contains("column=k ordinal=0 values=none null_allowed=true"),
        "{lines}"
    );
}

#[test]
fn explain_long_in_uses_the_existing_tree_and_contract_budgets() {
    let values = (1..=256)
        .rev()
        .map(|v| (2 * v).to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let completed = compile(
        &format!("SELECT k FROM orders WHERE k IN ({values})"),
        explain(ExplainLevel::Contract),
        |_| Some(Answer::PruningOnly),
    );
    let lines = tree(&completed, ExplainLevel::Normal);
    let constraint = lines
        .iter()
        .find(|line| line.contains("connector-constraint"))
        .expect("IN offer");
    assert!(constraint.contains("values=[2,2] U [4,4]"), "{constraint}");
    assert!(constraint.contains("[512,512] null_allowed=false"));
    let small = ExplainRenderBudget::try_new(1024, constraint.len() - 1).unwrap();
    let error = render_completed_plan_tree_with_display(
        completed.plan(),
        completed.display_annotations(),
        ExplainLevel::Normal,
        small,
        &SqlCompileControl::unbounded(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("EXPLAIN render exceeds budget"));
    assert!(
        completed
            .render_explain_lines_with_budget(small)
            .unwrap_err()
            .to_string()
            .contains("EXPLAIN render exceeds budget")
    );
    assert!(completed.plan().fragments().values().flat_map(|fragment| fragment.nodes().values()).any(|node|
        matches!(&node.kind, NodeKind::Scan { residuals, .. } if residuals.len() == 1)));
}

#[test]
fn between_and_expansion_offer_the_same_two_domains_with_distinct_executable_roots() {
    let mut summaries = Vec::new();
    for (predicate, roots) in [
        ("k BETWEEN 1 AND 3 AND qty < 25", 2),
        ("k >= 1 AND k <= 3 AND qty < 25", 3),
    ] {
        let plan = compile(
            &format!("SELECT k, qty FROM orders WHERE {predicate}"),
            explain(ExplainLevel::Contract),
            |need| {
                let columns = need.filter().summary();
                assert_eq!(columns.columns().count(), 2);
                summaries.push(columns.clone());
                assert_eq!(need.predicates().len(), roots);
                assert_eq!(need.predicates()[0].exact_eligible(), roots == 3);
                Some(Answer::PruningOnly)
            },
        );
        let text = plan.render_explain_lines().unwrap().join("\n");
        assert!(
            text.contains("column=qty") && text.contains("25)"),
            "{text}"
        );
        assert!(plan.plan().fragments().values().flat_map(|fragment| fragment.nodes().values())
            .any(|node| matches!(&node.kind, NodeKind::Scan { residuals, .. } if residuals.len() == roots)), "{text}");
    }
    assert_eq!(summaries.len(), 2);
    assert_eq!(summaries[0], summaries[1]);
}

#[test]
fn exact_connector_answer_cannot_eliminate_a_cross_column_or() {
    let completed = compile(
        "SELECT k, qty FROM orders WHERE (k = 1 AND qty = 2) OR (k = 3 AND qty = 4)",
        explain(ExplainLevel::Contract),
        |need| {
            assert_eq!(need.predicates().len(), 1);
            assert!(!need.predicates()[0].exact_eligible());
            assert_eq!(need.filter().summary().columns().count(), 2);
            Some(Answer::Exact)
        },
    );
    let text = completed.render_explain_lines().unwrap().join("\n");
    assert!(text.contains("disposition=exact"), "{text}");
    assert!(
        text.contains("exact_eligible=false sql_guarantee=pruning-only"),
        "{text}"
    );
    assert!(text.contains("residual root="), "{text}");
    assert!(!text.contains("connector-guarantee root="), "{text}");
}

#[test]
#[expect(
    clippy::field_reassign_with_default,
    reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
)]
fn connector_static_predicate_pushdown_defaults_enabled_and_honors_override() {
    let settings = SessionOptimizerSettings::default();
    assert!(settings.connector_static_predicate_pushdown_enabled());

    let mut off = SessionOptimizerSettings::default();
    off.enable_connector_static_predicate_pushdown = Some(false);
    assert!(!off.connector_static_predicate_pushdown_enabled());

    let mut on = SessionOptimizerSettings::default();
    on.enable_connector_static_predicate_pushdown = Some(true);
    assert!(on.connector_static_predicate_pushdown_enabled());
}
