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
use novarocks_catalog_types::schema::{ColumnDef, SqlType};
use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition as Answer;
use novarocks_connector_types::{
    Bound, ConnectorEncodedPayload, ConnectorReadRelationPayload, ConnectorReadSelector,
    ConnectorTablePlanningFacts, ConnectorValue, ConnectorValueType, Domain,
    MAX_CONNECTOR_VALUE_BYTES, MAX_VALUE_SET_RANGES, Range, ValueSet,
};
use novarocks_physical_plan::NodeKind;
use novarocks_sql::binding::SqlTableBindingAllocator;
use novarocks_sql::compiler::ScanFilterDecision;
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
    answer: impl FnMut(&ConnectorReadNeed) -> Option<Answer>,
) -> SqlCompletedPlan {
    compile_with(
        sql,
        intent,
        &["k", "qty"].map(|name| column(name, DataType::Int32)),
        installed![Value],
        true,
        false,
        answer,
    )
}

fn column(name: &str, data_type: DataType) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type,
        nullable: true,
        write_default: None,
        logical_type: None,
    }
}

fn compile_with(
    sql: &str,
    intent: SqlCompileIntent,
    fields: &[ColumnDef],
    authors: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    fold: bool,
    disable_calendar: bool,
    mut answer: impl FnMut(&ConnectorReadNeed) -> Option<Answer>,
) -> SqlCompletedPlan {
    let control = SqlCompileControl::unbounded();
    let mut session = crate::fixtures::session(Default::default(), fold);
    if disable_calendar {
        session
            .optimizer_settings
            .disabled_rules
            .push("RewriteCalendarPreimage".into());
    }
    session.current_catalog = Some("lakehouse".into());
    let request = crate::fixtures::plan_request(
        authors,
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
                        let table = materialize_connector_read_table(ConnectorReadTableFacts {
                            catalog: relation.catalog.clone(),
                            namespace: relation.namespace.clone(),
                            table: relation.table.clone(),
                            columns: fields.to_vec(),
                            iceberg_row_lineage_metadata_columns: Vec::new(),
                            schema: Arc::new(Schema::new(
                                fields
                                    .iter()
                                    .map(|c| Field::new(&c.name, c.data_type.clone(), c.nullable))
                                    .collect::<Vec<_>>(),
                            )),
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
                                        ScanFilterDecision::Exact
                                    } else {
                                        ScanFilterDecision::PruningOnly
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
        analyze: matches!(level, ExplainLevel::Analyze { .. }),
    }
}

fn tree(completed: &SqlCompletedPlan, level: ExplainLevel) -> Vec<String> {
    render_completed_plan_tree_with_display(
        completed.plan(),
        false,
        completed.display_annotations(),
        level,
        ExplainRenderBudget::default(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
}

/// The samples of every read, in order of size.
fn split_samples(sql: &str) -> Vec<Vec<f64>> {
    let mut reads = Vec::new();
    compile_with(
        sql,
        SqlCompileIntent::Query,
        &["k", "qty"].map(|name| column(name, DataType::Int32)),
        installed![Aggregate, Numeric, Value, Window],
        true,
        false,
        |need| {
            assert_eq!(need.limit(), None);
            reads.push(need.split_samples().to_vec());
            None
        },
    );
    reads.sort_by(|a, b| a.partial_cmp(b).unwrap());
    reads
}

#[test]
fn a_system_sample_belongs_to_the_read_of_its_own_table() {
    for (sql, expected) in [
        (
            "SELECT k FROM orders TABLESAMPLE SYSTEM (50) LIMIT 1",
            vec![vec![0.5]],
        ),
        // Each clause chooses among the splits that the inner one kept.
        (
            "SELECT k FROM (orders TABLESAMPLE SYSTEM (50)) TABLESAMPLE SYSTEM (25)",
            vec![vec![0.5, 0.25]],
        ),
        (
            "SELECT k FROM (SELECT k + 1 AS k FROM orders WHERE qty > 1) TABLESAMPLE SYSTEM (50)",
            vec![vec![0.5]],
        ),
        (
            "SELECT k FROM (orders TABLESAMPLE BERNOULLI (50)) TABLESAMPLE SYSTEM (25)",
            vec![vec![0.25]],
        ),
        (
            "SELECT a.k, b.qty FROM orders a TABLESAMPLE SYSTEM (50) JOIN orders b ON a.k = b.k",
            vec![vec![], vec![0.5]],
        ),
        // Both references read the splits that the definition kept.
        (
            "WITH s AS (SELECT k, qty FROM orders TABLESAMPLE SYSTEM (50))
             SELECT a.k, b.qty FROM s a JOIN s b ON a.k = b.k",
            vec![vec![0.5]],
        ),
        // These percentages choose no split.
        (
            "SELECT k FROM (SELECT DISTINCT k FROM orders) TABLESAMPLE SYSTEM (100)",
            vec![vec![]],
        ),
    ] {
        assert_eq!(split_samples(sql), expected, "{sql}");
    }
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
fn exact_answer_removes_only_the_offered_roots() {
    let completed = compile(
        "SELECT qty FROM orders WHERE k = 7 AND qty > k",
        explain(ExplainLevel::Contract),
        |need| {
            assert_eq!(need.predicates().len(), 1);
            Some(Answer::Exact)
        },
    );
    let text = completed.render_explain_lines().unwrap().join("\n");
    assert!(text.contains("sql_guarantee=exact"), "{text}");
    assert_eq!(text.matches("residual root=").count(), 1, "{text}");
    for fragment in completed.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan { residuals, .. } = &node.kind {
                assert_eq!(residuals.len(), 1);
                let unit = fragment.unit(node.id).unwrap();
                assert_eq!(unit.roots().len(), 1);
                assert!(unit.root(residuals[0]).is_some());
            }
        }
    }
}

#[test]
fn explain_analyze_retains_the_original_offer_after_the_profile_is_bound() {
    let completed = compile(
        "SELECT k FROM orders WHERE k IS NULL",
        explain(ExplainLevel::Analyze { verbose: false }),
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
        false,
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
            let summary = need.filter().summary();
            assert_eq!(summary.columns().count(), 2);
            // The per-column domains admit both matches and the mismatched
            // pair (1, 4). Only the original OR can tell these apart.
            for (name, values) in [("k", [1, 3]), ("qty", [2, 4])] {
                let column = need.columns().iter().find(|c| c.name() == name).unwrap();
                assert_eq!(
                    summary.domain_for(&column.ordinal()),
                    Some(&points(
                        ConnectorValueType::Integer,
                        values.map(ConnectorValue::Integer)
                    ))
                );
            }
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

fn points<const N: usize>(ty: ConnectorValueType, values: [ConnectorValue; N]) -> Domain {
    Domain::new(ValueSet::of_values(ty, values.into()).unwrap(), false)
}

fn interval(ty: ConnectorValueType, low: Bound, high: Bound) -> Domain {
    let range = Range::try_new(ty, low, high).unwrap();
    Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), false)
}

#[test]
fn varchar_partition_key_retains_points_only_through_lossless_casts() {
    use novarocks_scalar_types::{CharacterKind, CharacterType};
    let fields = [
        column("k", DataType::Int32),
        ColumnDef {
            logical_type: Some(SqlType::BoundedCharacter(
                CharacterType::new(CharacterKind::Varchar, 10).unwrap(),
            )),
            ..column("ds", DataType::Utf8View)
        },
        ColumnDef {
            logical_type: Some(SqlType::BoundedCharacter(
                CharacterType::new(CharacterKind::Char, 10).unwrap(),
            )),
            ..column("padded", DataType::Utf8View)
        },
    ];
    for (predicate, exact) in [
        ("ds='2026-01-02'", true),
        ("CAST(ds AS VARCHAR(20))='2026-01-02'", true),
        ("CAST(ds AS VARCHAR(4))='2026'", false),
        ("padded=CAST('x' AS CHAR(10))", false),
    ] {
        let mut observed = false;
        compile_with(
            &format!("SELECT k FROM orders WHERE {predicate}"),
            explain(ExplainLevel::Contract),
            &fields,
            installed![Value, Conversion, Temporal, Text, Numeric],
            true,
            false,
            |need| {
                observed = true;
                let summary = need.filter().summary();
                if !exact {
                    assert!(summary.is_all(), "{predicate}: {summary:?}");
                    return None;
                }
                let ds = need.columns().iter().find(|c| c.name() == "ds").unwrap();
                assert_eq!(
                    summary.domain_for(&ds.ordinal()),
                    Some(
                        &Domain::single_value(ConnectorValue::Varchar("2026-01-02".into()))
                            .unwrap()
                    ),
                    "{predicate}"
                );
                Some(Answer::PruningOnly)
            },
        );
        assert!(observed, "{predicate}");
    }
}

// Observe the full offered domain, including the intersection of separate
// comparisons. Rendering lists the original occurrences independently.
fn check_offer(predicate: &str, fold: bool, name: &str, expected: &Domain) -> String {
    let fields = [
        ("k", DataType::Int32),
        ("qty", DataType::Int32),
        ("d", DataType::Date32),
        ("b", DataType::Boolean),
        ("v", DataType::BinaryView),
        ("s", DataType::Utf8View),
    ]
    .map(|(name, ty)| column(name, ty));
    let plan = compile_with(
        &format!("SELECT k FROM orders WHERE {predicate}"),
        explain(ExplainLevel::Contract),
        &fields,
        installed![Value, Conversion, Temporal, Text, Numeric],
        fold,
        false,
        |need| {
            let summary = need.filter().summary();
            let column = need.columns().iter().find(|c| c.name() == name).unwrap();
            assert_eq!(summary.columns().count(), 1, "{predicate}");
            assert_eq!(
                summary.domain_for(&column.ordinal()),
                Some(expected),
                "{predicate}"
            );
            Some(Answer::PruningOnly)
        },
    );
    let text = plan.render_explain_lines().unwrap().join("\n");
    assert!(
        text.contains("connector-filter scan=cr0 disposition=pruning-only"),
        "{predicate}: {text}"
    );
    assert!(
        text.contains(&format!("column={name} ordinal=")),
        "{predicate}: {text}"
    );
    text
}

#[test]
fn literals_and_folded_values_offer_the_same_typed_points() {
    use ConnectorValue::{Boolean, Date, Integer, Varbinary, Varchar};
    for (column, value, display, literal, folded, nullable) in [
        (
            "k",
            Integer(7),
            "7",
            "7",
            Some("abs(-7)"),
            "TRY_CAST('7' AS INTEGER)",
        ),
        (
            "d",
            Date(9131),
            "1995-01-01",
            "DATE '1995-01-01'",
            Some("CAST('1995-01-01' AS DATE)"),
            "TRY_CAST('1995-01-01' AS DATE)",
        ),
        (
            "s",
            Varchar("abc".into()),
            "\"abc\"",
            "'abc'",
            Some("lower('ABC')"),
            "rpad('abc', 3, 'x')",
        ),
        (
            "b",
            Boolean(false),
            "false",
            "FALSE",
            Some("CAST('false' AS BOOLEAN)"),
            "TRY_CAST('false' AS BOOLEAN)",
        ),
        (
            "v",
            Varbinary(Arc::from([255, 0])),
            "0xff00",
            "X'FF00'",
            None,
            "rpad(X'FF', 2, X'00')",
        ),
        (
            "v",
            Varbinary(Arc::from([])),
            "0x",
            "X''",
            None,
            "rpad(X'FF', 0, X'00')",
        ),
    ] {
        let expected = Domain::single_value(value).unwrap();
        for expression in [Some(literal), folded, Some(nullable)]
            .into_iter()
            .flatten()
        {
            let predicate = format!("{column} = {expression}");
            let text = check_offer(&predicate, true, column, &expected);
            assert!(
                text.contains(&format!("values=[{display},{display}] null_allowed=false")),
                "{predicate}: {text}"
            );
            let eligible = expression != nullable;
            assert!(
                text.contains(&format!(
                    "exact_eligible={eligible} sql_guarantee=pruning-only"
                )),
                "{predicate}: {text}"
            );
            assert!(text.contains("residual root="), "{predicate}: {text}");
        }
    }
}

#[test]
fn date_ranges_keep_their_orientation_and_days_before_the_epoch() {
    use ConnectorValue::Date;
    let year = interval(
        ConnectorValueType::Date,
        Bound::Inclusive(Date(9131)),
        Bound::Exclusive(Date(9496)),
    );
    for predicate in [
        "d >= DATE '1995-01-01' AND d < DATE '1996-01-01'",
        "d >= CAST('1995-01-01' AS DATE) AND d < date_add('year', 1, DATE '1995-01-01')",
        "CAST('1995-01-01' AS DATE) <= d AND date_add('year', 1, DATE '1995-01-01') > d",
    ] {
        let text = check_offer(predicate, true, "d", &year);
        assert!(
            text.contains("values=[1995-01-01,+inf)") && text.contains("values=(-inf,1996-01-01)"),
            "{text}"
        );
    }
    for predicate in ["d = DATE '1969-12-31'", "d = CAST('1969-12-31' AS DATE)"] {
        let text = check_offer(
            predicate,
            true,
            "d",
            &Domain::single_value(Date(-1)).unwrap(),
        );
        assert!(text.contains("values=[1969-12-31,1969-12-31]"), "{text}");
    }
}

#[test]
fn mixed_members_keep_all_points_and_boolean_inequality_uses_the_opposite_value() {
    use ConnectorValue::{Boolean, Date};
    let dates = points(
        ConnectorValueType::Date,
        [Date(9131), Date(9496), Date(9862)],
    );
    for predicate in [
        "d IN (DATE '1995-01-01', DATE '1996-01-01', DATE '1997-01-01')",
        "d IN (DATE '1995-01-01', CAST('1996-01-01' AS DATE), TRY_CAST('1997-01-01' AS DATE))",
    ] {
        check_offer(predicate, true, "d", &dates);
    }
    for predicate in ["b <> FALSE", "b <> CAST('false' AS BOOLEAN)"] {
        check_offer(
            predicate,
            true,
            "b",
            &Domain::single_value(Boolean(true)).unwrap(),
        );
    }
    check_offer(
        "b IN (CAST('false' AS BOOLEAN), TRUE)",
        true,
        "b",
        &points(ConnectorValueType::Boolean, [Boolean(false), Boolean(true)]),
    );
}

#[test]
fn unusable_endpoints_leave_an_independent_conjunct_available() {
    let less_than = interval(
        ConnectorValueType::Integer,
        Bound::Unbounded,
        Bound::Exclusive(ConnectorValue::Integer(11)),
    );
    let members = (0..=MAX_VALUE_SET_RANGES)
        .map(|n| (2 * n).to_string())
        .collect::<Vec<_>>()
        .join(",");
    let oversized = format!("s = rpad('a', {}, 'x')", MAX_CONNECTOR_VALUE_BYTES + 1);
    for (predicate, fold) in [
        ("d = CAST(NULL AS DATE)", true),
        ("d = TRY_CAST('bad' AS DATE)", true),
        ("d = CAST('bad' AS DATE)", true),
        ("d = CAST('1995-01-01' AS DATE)", false),
        ("d IN (DATE '1995-01-01', NULL)", true),
        ("d NOT IN (DATE '1995-01-01', NULL)", true),
        ("b < CAST('true' AS BOOLEAN)", true),
        (&oversized, true),
        (&format!("qty IN ({members})"), true),
    ] {
        let text = check_offer(&format!("{predicate} AND k < 11"), fold, "k", &less_than);
        assert_eq!(
            text.matches("connector-constraint ").count(),
            1,
            "{predicate}"
        );
        assert!(text.contains("values=(-inf,11)"), "{predicate}");
    }
}

fn calendar_offer(predicate: &str, mut inspect: impl FnMut(&ConnectorReadNeed)) -> String {
    use novarocks_scalar_types::{TemporalPrecision, TemporalType};
    let ts = TemporalType::Timestamp(TemporalPrecision::MICROSECONDS);
    let fields = [
        column("k", DataType::Int32),
        column("d", DataType::Date32),
        ColumnDef {
            logical_type: Some(SqlType::Temporal(ts)),
            ..column("ts", ts.carrier())
        },
    ];
    let mut observed = false;
    let plan = compile_with(
        &format!("SELECT k FROM orders WHERE {predicate}"),
        explain(ExplainLevel::Contract),
        &fields,
        installed![Value, Conversion, Temporal, Text, Numeric],
        true,
        true,
        |need| {
            observed = true;
            inspect(need);
            (!need.predicates().is_empty()).then_some(Answer::Exact)
        },
    );
    assert!(observed, "{predicate}");
    plan.render_explain_lines().unwrap().join("\n")
}

#[test]
fn scan_derives_calendar_ranges_without_expression_rewrite() {
    use ConnectorValue::Date;
    for (predicate, years, eligible) in [
        ("year(d) = 1995", [false, true, false, false], true),
        ("1995 = year(d)", [false, true, false, false], true),
        ("year(d) <> 1995", [true, false, true, true], true),
        ("year(d) IN (1995,1997)", [false, true, false, true], true),
        (
            "year(d) NOT IN (1995,1997)",
            [true, false, true, false],
            false,
        ),
        (
            "year(d) < 1995 OR year(d) > 1995",
            [true, false, true, true],
            false,
        ),
    ] {
        let text = calendar_offer(predicate, |need| {
            let [atom] = need.predicates() else {
                panic!("{predicate}: {:?}", need.predicates())
            };
            assert!(atom.extraction_exact(), "{predicate}");
            assert_eq!(atom.exact_eligible(), eligible, "{predicate}");
            let domain = need.filter().summary().domain_for(&1).unwrap();
            assert!(!domain.null_allowed());
            for (matches, (first, last)) in
                years
                    .into_iter()
                    .zip([(8766, 9130), (9131, 9495), (9496, 9861), (9862, 10226)])
            {
                for day in [first, last] {
                    assert_eq!(
                        domain.values().contains_value(&Date(day)).unwrap(),
                        matches,
                        "{predicate} at {day}"
                    );
                }
            }
        });
        assert_eq!(text.contains("residual root="), !eligible, "{text}");
    }
}

#[test]
fn scan_distinguishes_precise_null_tests_from_correlated_disjunctions() {
    for (predicate, precise) in [
        ("year(d) IS NULL", true),
        ("(k=1 AND year(d)=1995) OR (k=2 AND year(d)=1997)", false),
    ] {
        let text = calendar_offer(predicate, |need| {
            let [atom] = need.predicates() else {
                panic!("{predicate}: {:?}", need.predicates())
            };
            assert_eq!(atom.extraction_exact(), precise, "{predicate}");
            assert!(!atom.exact_eligible());
            let domain = need.filter().summary().domain_for(&1).unwrap();
            assert_eq!(domain.null_allowed(), precise);
            if precise {
                assert_eq!(*domain, Domain::only_null(ConnectorValueType::Date));
            } else {
                assert_eq!(need.filter().summary().columns().count(), 2);
            }
        });
        assert!(text.contains("residual root="), "{text}");
    }
}

#[test]
fn scan_rounds_to_source_steps_before_promoting_temporal_bounds() {
    use novarocks_scalar_types::{TemporalMicros, TemporalPrecision, TemporalType, TemporalValue};
    let data_type = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    let point = |picos| ConnectorValue::Temporal {
        data_type,
        value: TemporalValue::Timestamp(TemporalMicros::from_picos(picos).unwrap()),
    };
    for (predicate, lower, upper) in [
        (
            "ts >= TIMESTAMP '1970-01-01 00:00:00.000001' AND CAST(ts AS timestamp(9)) < TIMESTAMP '1970-01-01 00:00:00.000001001'",
            Bound::Inclusive(point(1_000_000)),
            2_000_000,
        ),
        (
            "CAST(date_trunc('month', ts) AS timestamp(7)) < TIMESTAMP '1970-01-01 00:00:00.0000001'",
            Bound::Unbounded,
            31 * 86400 * 1_000_000_000_000i128,
        ),
    ] {
        calendar_offer(predicate, |need| {
            assert!(!need.predicates().is_empty(), "{predicate}");
            assert!(
                need.predicates()
                    .iter()
                    .all(|atom| atom.extraction_exact() && atom.exact_eligible())
            );
            let expected = interval(
                ConnectorValueType::Temporal(data_type),
                lower.clone(),
                Bound::Exclusive(point(upper)),
            );
            let ts = need.columns().iter().find(|c| c.name() == "ts").unwrap();
            assert_eq!(
                need.filter().summary().domain_for(&ts.ordinal()),
                Some(&expected),
                "{predicate}"
            );
        });
    }
}

#[test]
fn scan_keeps_unsupported_calendar_roots_and_still_offers_independent_atoms() {
    let candidates = (0..=MAX_VALUE_SET_RANGES)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for predicate in [
        "year(d) NOT IN (1995, NULL)",
        "year(d) IN (1995, NULL)",
        "CAST(ts AS timestamp(3)) < TIMESTAMP '1970-01-01 00:00:00.001'",
        "TRY_CAST(ts AS timestamp(9)) < TIMESTAMP '1970-01-01 00:00:00.000000001'",
        "TRY(year(d)=1995)",
        &format!("year(d) IN ({candidates})"),
    ] {
        let text = calendar_offer(&format!("k=7 AND ({predicate})"), |need| {
            assert_eq!(need.predicates().len(), 1, "{predicate}");
            assert_eq!(
                need.filter().summary().domain_for(&0),
                Some(&Domain::single_value(ConnectorValue::Integer(7)).unwrap())
            );
        });
        assert!(text.contains("residual root="), "{text}");
    }
}
