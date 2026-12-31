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

//! Match display lines against the public completion result and its plan.

use novarocks_physical_plan::{FragmentSink, NodeKind};
use novarocks_sql::compiler::{
    ExplainLevel, ExplainRenderBudget, SqlCompileControl, SqlCompileError, SqlCompileIntent,
    SqlCompileProgress, SqlCompileProgressError, SqlCompiler, SqlCompletedPlan,
    SqlExplainFragmentMetrics, SqlExplainObservation, SqlExplainOperatorMetrics,
    SqlExplainUnavailableReason, SqlFinalPlanCompileRequest,
};
use novarocks_sql::testkit::completion::{display_request, exact_profile};
use std::sync::{Arc, LazyLock};

fn request(sql: &str, intent: SqlCompileIntent, version_byte: u8) -> SqlFinalPlanCompileRequest {
    static INSTALLATION: LazyLock<Arc<novarocks_functions::PureEngineFunctionCatalog>> =
        LazyLock::new(|| installed![Numeric, Value, Aggregate]);
    display_request(
        Arc::clone(&INSTALLATION),
        sql,
        intent,
        version_byte,
        SqlCompileControl::unbounded(),
    )
}

fn completed(intent: SqlCompileIntent, version_byte: u8) -> SqlCompletedPlan {
    completed_sql("select 1", intent, version_byte)
}

pub(crate) fn completed_sql(
    sql: &str,
    intent: SqlCompileIntent,
    version_byte: u8,
) -> SqlCompletedPlan {
    let SqlCompileProgress::Complete(completed) =
        complete_sql_progress(sql, intent, version_byte).expect("completed values plan")
    else {
        panic!("VALUES must not require external facts");
    };
    completed
}

pub(crate) fn complete_sql_progress(
    sql: &str,
    intent: SqlCompileIntent,
    version_byte: u8,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let request = request(sql, intent, version_byte)
        .try_into_completion()
        .map_err(SqlCompileProgressError::Compile)?;
    SqlCompiler::start(request, &SqlCompileControl::unbounded())
}

#[test]
fn relation_explain_publishes_completion_needs_before_rendering() {
    let request = request(
        "select order_key from orders",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Normal,
            analyze: false,
        },
        30,
    )
    .try_into_completion()
    .expect("completion request");

    assert!(matches!(
        SqlCompiler::start(
            request,
            &novarocks_sql::compiler::SqlCompileControl::unbounded()
        )
        .expect("catalog need"),
        SqlCompileProgress::Incomplete(_)
    ));
}

#[test]
fn ordinary_explain_renders_only_after_completion() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        31,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("complete EXPLAIN")
        .join("\n");

    assert!(rendered.contains("RESULT PORT"), "{rendered}");
    assert_eq!(
        rendered.lines().next().unwrap(),
        format!("PHYSICAL PLAN version={}", "1f".repeat(16))
    );
    assert!(rendered.contains("type=Int32, NOT NULL"), "{rendered}");
    assert!(rendered.contains("VALUE DEFINITIONS"), "{rendered}");
    assert!(rendered.contains("origin="), "{rendered}");
    assert!(rendered.contains("required-input["), "{rendered}");
    assert!(rendered.contains("multiplicity="), "{rendered}");
    assert!(rendered.contains("ordering=["), "{rendered}");
    assert!(rendered.contains("VALUES"), "{rendered}");
    assert!(rendered.contains("Estimates: {rows: "), "{rendered}");
}

#[test]
fn completed_renderer_uses_final_node_contract_semantics() {
    let completed = completed_sql(
        "select sum(x) as total from (values (1), (2)) t(x) where x > 0 order by total limit 1",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        37,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(rendered.contains("EXPRESSION DEFINITIONS"), "{rendered}");
    let (filter, predicate) = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            novarocks_physical_plan::NodeKind::Filter { predicates } => {
                Some((node.id, predicates[0]))
            }
            _ => None,
        })
        .expect("actual Filter root");
    assert!(
        rendered.contains(&format!(
            "predicates[0]: n{}:r{}",
            filter.get(),
            predicate.get()
        )),
        "{rendered}"
    );
    assert!(rendered.contains("HASH AGGREGATE"), "{rendered}");
    assert!(rendered.contains("builtin.aggregate/sum/v1"), "{rendered}");
    let (sort, key) = completed
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            novarocks_physical_plan::NodeKind::Sort { order_by, .. }
            | novarocks_physical_plan::NodeKind::TopN { order_by, .. }
                if !order_by.is_empty() =>
            {
                Some((node.id, order_by[0].expr))
            }
            _ => None,
        })
        .expect("actual ordering root");
    assert!(
        rendered.contains(&format!("order-by=[n{}:r{}", sort.get(), key.get())),
        "{rendered}"
    );
    assert!(rendered.contains("limit=1"), "{rendered}");
}

#[test]
fn completed_renderer_preserves_hash_join_shape_tokens() {
    let completed = completed_sql(
        "select l.k from (values (1), (2)) l(k) join (values (1), (3)) r(k) on l.k = r.k",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        39,
    );

    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(rendered.contains("HASH JOIN ("), "{rendered}");
    assert!(rendered.contains("kind=INNER"), "{rendered}");
    assert!(rendered.contains("keys=["), "{rendered}");
    assert!(rendered.contains(" = "), "{rendered}");
    assert!(rendered.contains("Estimates: {rows: "), "{rendered}");

    assert!(!completed.plan().edges().is_empty(), "{rendered}");
    assert!(rendered.contains("EDGE GRAPH"), "{rendered}");
    assert!(rendered.contains("source={fragment=f"), "{rendered}");
    assert!(rendered.contains("mapping=["), "{rendered}");
    assert!(rendered.contains("CUT ATTACHMENTS"), "{rendered}");
    assert!(rendered.contains("change-stream-writer=none"), "{rendered}");
    assert!(rendered.contains("writer-result=none"), "{rendered}");
    assert!(rendered.contains("SINK stream edge=edge"), "{rendered}");
    // Neither side reads a table, so no scan could take a filter.
    assert!(completed.plan().runtime_filters().is_empty(), "{rendered}");
}

#[test]
fn a_filter_shows_its_channel_and_both_ends() {
    let compiled =
        compile_table_source("SELECT t.x FROM t JOIN TABLE(sequence(1, 10)) AS u(y) ON t.x = u.y");
    let plan = compiled.plan();
    let control = SqlCompileControl::unbounded();
    let rendered = novarocks_sql::compiler::render_completed_plan(
        plan,
        &[],
        ExplainLevel::Verbose,
        None,
        ExplainRenderBudget::default(),
        &control,
    )
    .expect("completed explain")
    .join("\n");
    assert_eq!(plan.runtime_filters().len(), 1, "{rendered}");
    for text in [
        "RUNTIME FILTER GRAPH",
        "producer binding fragment=",
        "consumer binding fragment=",
    ] {
        assert!(rendered.contains(text), "{rendered}");
    }

    let tree =
        novarocks_sql::compiler::render_completed_plan_tree(plan, ExplainLevel::Verbose, &control)
            .expect("operator tree");
    for filter in plan.runtime_filters().values() {
        let id = filter.id.get();
        for start in [
            format!("  dynamic filter channel {id}"),
            format!("    producer binding {id},"),
            format!("    consumer binding {id},"),
        ] {
            assert!(
                tree.iter().any(|line| line.starts_with(&start)),
                "{start}: {tree:?}"
            );
        }
    }
}

#[test]
fn result_aliases_are_bound_only_to_result_port_occurrences() {
    let completed = completed_sql(
        "select x as left_alias, x as right_alias from (values (1), (2)) t(x)",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        41,
    );
    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"left_alias\""))
            .count(),
        1,
        "{rendered}"
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"right_alias\""))
            .count(),
        1,
        "{rendered}"
    );
    // An alias names a result field, not the value behind it: one value
    // read twice under two aliases is still one value with one name.
    assert!(!rendered.contains("{left_alias}"), "{rendered}");
    assert!(!rendered.contains("{right_alias}"), "{rendered}");
    assert!(rendered.contains("value=v"), "{rendered}");
    assert!(rendered.contains("EXPRESSION DEFINITIONS"), "{rendered}");
}

#[test]
fn result_alias_does_not_hide_internal_value_rendering_with_the_same_name() {
    let completed = completed_sql(
        "select y as x from (values (1, 2), (3, 4)) t(x, y) where x > 0",
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        45,
    );
    // The value the result field aliases `x`: the alias belongs to the
    // field, and the value keeps whatever the statement calls it.
    let aliased = completed
        .plan()
        .result_port()
        .and_then(|port| port.fields.first())
        .map(|field| field.value)
        .expect("a result field");
    let rendered = completed
        .render_explain_lines()
        .expect("completed explain")
        .join("\n");

    assert!(
        rendered.contains(&format!("v{}{{", aliased.get())),
        "the aliased value keeps a display name of its own: {rendered}"
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("alias=\"x\""))
            .count(),
        1,
        "{rendered}"
    );
}

#[test]
fn completed_renderer_enforces_checked_line_and_byte_budgets() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        42,
    );
    assert!(matches!(
        ExplainRenderBudget::try_new(0, 1),
        Err(SqlCompileError::InvalidRequest(_))
    ));
    assert!(matches!(
        completed.render_explain_lines_with_budget(
            ExplainRenderBudget::try_new(1, 1024).expect("line budget")
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("exceeds budget")
    ));
    assert!(matches!(
        completed.render_explain_lines_with_budget(
            ExplainRenderBudget::try_new(1024, 8).expect("byte budget")
        ),
        Err(SqlCompileError::InvalidRequest(message))
            if message.contains("exceeds budget")
    ));
}

#[test]
fn cyclic_cte_has_the_same_delivery_in_query_and_explain() {
    use novarocks_physical_plan::CteDeliveryMode;

    let sql = "with c(x) as (values (1), (2)) select a.x from c a join c b on a.x = b.x";
    let mut modes_from_query = None;
    for intent in [
        SqlCompileIntent::Query,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Contract,
            analyze: false,
        },
    ] {
        let is_explain = matches!(&intent, SqlCompileIntent::Explain { .. });
        let completed = completed_sql(sql, intent, 49);
        let modes: Vec<_> = completed
            .plan()
            .edges()
            .values()
            .filter_map(|edge| edge.kind.cte_delivery_mode().map(|mode| (edge.id, mode)))
            .collect();
        if is_explain {
            assert_eq!(modes_from_query.as_ref(), Some(&modes));
            let rendered = completed.render_explain_lines().unwrap().join("\n");
            for mode in ["coupled", "retained"] {
                assert!(rendered.contains(&format!("kind=cte-multicast delivery={mode}")));
            }
        } else {
            assert_eq!(modes.len(), 2);
            assert!(
                modes
                    .iter()
                    .any(|(_, mode)| *mode == CteDeliveryMode::Retained)
            );
            assert!(
                modes
                    .iter()
                    .any(|(_, mode)| *mode == CteDeliveryMode::Coupled)
            );
            modes_from_query = Some(modes);
        }
    }
}

#[test]
fn cte_outer_join_and_set_operation_publish_distinct_complete_structures() {
    let cases = [
        (
            // UNION ALL drains both shared branches without a build gate.
            "with c(x) as (values (1), (2)) select a.x from c a union all select b.x from c b",
            "cte-multicast",
        ),
        (
            "select l.x from (values (1)) l(x) left join (values (2)) r(x) on l.x = r.x",
            "kind=LEFT OUTER",
        ),
        ("select 1 union all select 2", "kind=union-all"),
    ];
    let mut outputs = Vec::new();
    for (ordinal, (sql, token)) in cases.into_iter().enumerate() {
        let completed = completed_sql(
            sql,
            SqlCompileIntent::Explain {
                level: ExplainLevel::Verbose,
                analyze: false,
            },
            50 + ordinal as u8,
        );
        if ordinal == 0 {
            let plan = completed.plan();
            let cte_edges = plan
                .edges()
                .values()
                .filter(|edge| edge.kind.cte_delivery_mode().is_some())
                .collect::<Vec<_>>();
            assert_eq!(
                cte_edges.len(),
                2,
                "both CTE occurrences must remain shared"
            );
            assert_eq!(cte_edges[0].source.fragment, cte_edges[1].source.fragment);
            let producer = &plan.fragments()[&cte_edges[0].source.fragment];
            let FragmentSink::Multicast { edges } = producer.sink() else {
                panic!("the shared CTE must retain its multicast producer");
            };
            assert_eq!(edges.len(), 2);
            assert!(plan.fragments().values().any(|fragment| {
                fragment.nodes().values().any(|node| {
                    matches!(
                        &node.kind,
                        NodeKind::SetOp {
                            kind: novarocks_physical_plan::SetOperationKind::UnionAll,
                            ..
                        }
                    )
                })
            }));
        }
        let rendered = completed
            .render_explain_lines()
            .expect("completed structural explain")
            .join("\n");
        assert!(rendered.contains(token), "missing {token}: {rendered}");
        outputs.push(rendered);
    }
    assert_ne!(outputs[0], outputs[1]);
    assert_ne!(outputs[1], outputs[2]);
    assert_ne!(outputs[0], outputs[2]);
}

#[test]
fn execute_intent_cannot_enter_the_explain_renderer() {
    let completed = completed(SqlCompileIntent::Query, 32);

    assert!(matches!(
        completed.render_explain_lines(),
        Err(SqlCompileError::InvalidRequest(_))
    ));
}

#[test]
fn every_level_shows_estimates_and_only_analyze_verbose_the_reorder_cost() {
    let sql = "SELECT a.x FROM TABLE(sequence(1, 10)) AS a(x) \
               JOIN TABLE(sequence(1, 20)) AS b(y) ON a.x = b.y";
    let mut plans = Vec::new();
    for level in [
        ExplainLevel::Normal,
        ExplainLevel::Verbose,
        ExplainLevel::Contract,
        ExplainLevel::Analyze { verbose: false },
        ExplainLevel::Analyze { verbose: true },
    ] {
        let analyze = matches!(level, ExplainLevel::Analyze { .. });
        let completed = completed_sql(sql, SqlCompileIntent::Explain { level, analyze }, 35);
        let lines = if analyze {
            completed.render_explain_analyze_lines(&exact_profile(
                &completed,
                SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::NotScheduled),
                SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::NotScheduled),
            ))
        } else if level == ExplainLevel::Contract {
            completed.render_explain_lines()
        } else {
            novarocks_sql::compiler::render_completed_plan_tree(
                completed.plan(),
                level,
                &SqlCompileControl::unbounded(),
            )
        }
        .unwrap();
        // One line directly below the join, and the reorder cost above it.
        let join = lines
            .iter()
            .position(|line| line.contains("HASH JOIN ("))
            .unwrap();
        let reorder_cost = level == ExplainLevel::Analyze { verbose: true };
        assert_eq!(
            lines[join + 1]
                .trim_start()
                .starts_with("Reorder joins cost : {rows: 10 ("),
            reorder_cost,
            "{lines:?}"
        );
        assert!(
            lines[join + 1 + usize::from(reorder_cost)]
                .trim_start()
                .starts_with("Estimates: {rows: 10 ("),
            "{lines:?}"
        );
        let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
        assert_eq!(
            count("Reorder joins cost"),
            usize::from(reorder_cost),
            "{lines:?}"
        );
        let nodes: usize = completed
            .plan()
            .fragments()
            .values()
            .map(|fragment| fragment.nodes().len())
            .sum();
        assert!(count("Estimates: ") <= nodes, "{lines:?}");
        assert_eq!(count("optimizer."), 0, "{lines:?}");
        plans.push(
            novarocks_sql::compiler::render_completed_plan(
                completed.plan(),
                completed.display_annotations(),
                ExplainLevel::Contract,
                None,
                ExplainRenderBudget::default(),
                &SqlCompileControl::unbounded(),
            )
            .unwrap(),
        );
    }
    // The level changes the text, never the plan.
    assert!(plans.iter().all(|plan| plan == &plans[0]));
}

#[test]
fn analyze_profile_preserves_unavailable_and_legacy_metric_dimensions() {
    let completed = completed(
        SqlCompileIntent::Explain {
            level: ExplainLevel::Analyze { verbose: false },
            analyze: true,
        },
        44,
    );
    let unavailable = exact_profile(
        &completed,
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::RuntimeDidNotReport),
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::NotScheduled),
    );
    let rendered = completed
        .render_explain_analyze_lines(&unavailable)
        .expect("typed unavailable profile")
        .join("\n");
    assert!(
        rendered.contains("act={unavailable=runtime-did-not-report}"),
        "{rendered}"
    );
    assert!(
        rendered.contains("Profile: unavailable=not-scheduled"),
        "{rendered}"
    );

    for (peak, expected) in [(Some(0), "peak-mem=0B,"), (None, "peak-mem=unavailable,")] {
        let profile = exact_profile(
            &completed,
            SqlExplainOperatorMetrics::new(Some(11), 12, peak).into(),
            SqlExplainFragmentMetrics::new(27, 28).into(),
        );
        let rendered = completed
            .render_explain_analyze_lines(&profile)
            .unwrap()
            .join("\n");
        assert!(rendered.contains(expected), "{rendered}");
    }

    let metrics = SqlExplainOperatorMetrics::new(Some(11), 12, Some(13))
        .with_cpu_time(6)
        .with_time_range(14, 15)
        .with_hash_join_times(16, 17, 18, 19)
        .with_dictionary_counts(20, 21, 22, 23, 24, 25, 26);
    let fragment_metrics = SqlExplainFragmentMetrics::new(27, 28)
        .with_cpu_time(9)
        .with_wait_times(29, 30, 31, 32);
    let available = exact_profile(&completed, metrics.into(), fragment_metrics.into());
    let rendered = completed
        .render_explain_analyze_lines(&available)
        .expect("full metrics profile")
        .join("\n");
    assert!(
        rendered.contains("rows=11, time=12ns, cpu=6ns, min=14ns, max=15ns, peak-mem=13B"),
        "{rendered}"
    );
    assert!(
        rendered.contains("build-ht=16ns, search=17ns, out-build=18ns, out-probe=19ns"),
        "{rendered}"
    );
    assert!(rendered.contains("in_rows=20, kept_rows=22, hydrated_rows=24, in_cols=21, kept_cols=23, hydrated_cols=25, unsupported_cols=26"), "{rendered}");
    assert!(rendered.contains("active=27ns, cpu=9ns, blocked=28ns, dependency-wait=29ns, exchange-wait=30ns, network=31ns, scan-io=32ns"), "{rendered}");
}

#[test]
fn verbose_explain_distinguishes_multibyte_aliases_with_a_shared_prefix() {
    let prefix = "名".repeat(6000);
    let left = format!("{prefix}甲");
    let right = format!("{prefix}乙");
    let sql =
        format!(r#"select x + 1 as "{left}", x + 2 as "{right}" from (values (1), (2)) t(x)"#);
    let completed = completed_sql(
        &sql,
        SqlCompileIntent::Explain {
            level: ExplainLevel::Verbose,
            analyze: false,
        },
        43,
    );
    let rendered = completed.render_explain_lines().unwrap().join("\n");
    for name in [left, right] {
        assert!(rendered.contains(&format!("{{{name}}}")));
    }
    assert!(matches!(
        completed.render_explain_lines_with_budget(ExplainRenderBudget::try_new(4096, prefix.len()).unwrap()),
        Err(SqlCompileError::InvalidRequest(message)) if message.contains("exceeds budget")
    ));
}

fn compile_table_source(sql: &str) -> novarocks_sql::compiler::SqlAuthoredPhysicalPlan {
    novarocks_sql_testkit::try_sql_source_with_optimizer_in(
        installed![Numeric, Value, Aggregate],
        sql,
        &[arrow::datatypes::Field::new(
            "x",
            arrow::datatypes::DataType::Int64,
            false,
        )],
        Default::default(),
        novarocks_sql::compiler::SessionOptimizerSettings {
            enable_materialized_view_rewrite: Some(false),
            cost_estimation_worker_count: Some(3),
            ..Default::default()
        },
    )
    .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
}

#[test]
fn scan_bytes_are_scoped_to_verbose_analyze_scan_nodes() {
    use novarocks_sql::compiler::{
        SqlCompletedExplainProfile, SqlExplainNodeKey, render_completed_plan,
    };

    let compiled = compile_table_source("SELECT x FROM t LIMIT 5");
    let plan = compiled.plan();
    let render = |verbose, metrics: SqlExplainObservation<SqlExplainOperatorMetrics>| {
        let mut operators = Vec::new();
        let mut fragments = Vec::new();
        for (id, fragment) in plan.fragments() {
            fragments.push((*id, SqlExplainFragmentMetrics::new(1, 2).into()));
            for node in fragment.nodes().keys() {
                operators.push((SqlExplainNodeKey::new(*id, *node), metrics.clone()));
            }
        }
        let profile = SqlCompletedExplainProfile::try_new(plan.version(), operators, fragments)
            .expect("exact profile");
        render_completed_plan(
            plan,
            &[],
            ExplainLevel::Analyze { verbose },
            Some(&profile),
            ExplainRenderBudget::default(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap()
        .join("\n")
    };
    let metrics =
        SqlExplainOperatorMetrics::new(Some(11), 12, None).with_scan_bytes(Some(0), Some(4096));
    let ordinary = render(false, metrics.clone().into());
    assert!(!ordinary.contains("bytesRead"), "{ordinary}");
    let verbose = render(true, metrics.into());
    assert_eq!(
        verbose.matches("bytesReadFromCache").count(),
        1,
        "{verbose}"
    );
    assert!(verbose.contains("bytesReadFromCache=0B, bytesReadExternally=4096B"));
    let partial = SqlExplainOperatorMetrics::new(Some(1), 2, None).with_scan_bytes(None, Some(7));
    let partial = render(true, partial.into());
    assert!(partial.contains("bytesReadFromCache=unavailable, bytesReadExternally=7B"));
    let missing = render(
        true,
        SqlExplainObservation::Unavailable(SqlExplainUnavailableReason::RuntimeDidNotReport),
    );
    assert!(missing.contains("bytesReadFromCache=unavailable, bytesReadExternally=unavailable"));
}

#[test]
fn a_scan_shows_what_held_its_splits_back_even_without_worker_statistics() {
    use novarocks_sql::compiler::{
        SqlCompletedExplainProfile, SqlExplainFilterApplication, SqlExplainNodeKey,
        SqlExplainScanFilter, SqlExplainScanSupply, SqlExplainScanWait, render_completed_plan,
    };
    use std::time::Duration;

    let compiled = compile_table_source("SELECT x FROM t LIMIT 5");
    let plan = compiled.plan();
    let missing = SqlExplainUnavailableReason::RuntimeDidNotReport;
    let mut operators = Vec::new();
    let mut fragments = Vec::new();
    let mut scans = Vec::new();
    let wait = |state, millis| SqlExplainScanWait {
        state,
        duration: Some(Duration::from_millis(millis)),
    };
    let filter = |id, applied| SqlExplainScanFilter {
        id,
        usage: "awaited",
        wait: wait("timed out", 1_000),
        at_first_wait: "pending",
        latest: "exact",
        applied,
    };
    for (id, fragment) in plan.fragments() {
        fragments.push((*id, SqlExplainObservation::Unavailable(missing)));
        for (node, physical) in fragment.nodes() {
            let key = SqlExplainNodeKey::new(*id, *node);
            operators.push((key, SqlExplainObservation::Unavailable(missing)));
            if matches!(physical.kind, NodeKind::Scan { .. }) {
                let applied = SqlExplainFilterApplication {
                    tasks: 4,
                    applied_tasks: 3,
                    input_rows: 100,
                    output_rows: 10,
                };
                let supply = SqlExplainScanSupply {
                    build_wait: wait("finished", 600),
                    filter_wait: wait("timed out", 1_000),
                    filters: vec![filter(3, Some(applied)), filter(4, None)],
                };
                scans.push((key, supply));
            }
        }
    }
    let profile = SqlCompletedExplainProfile::try_new(plan.version(), operators, fragments)
        .expect("exact profile")
        .with_scan_supply(scans);
    for verbose in [false, true] {
        let text = render_completed_plan(
            plan,
            &[],
            ExplainLevel::Analyze { verbose },
            Some(&profile),
            ExplainRenderBudget::default(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap()
        .join("\n");
        for expected in [
            "splitWait={builds=600.000ms (finished), dynamicFilters=1000.000ms (timed out)}",
            "dynamicFilter 3: awaited, wait=1000.000ms (timed out), atFirstWait=pending, final=exact, appliedTasks=3/4, rows=100->10",
            "dynamicFilter 4: awaited, wait=1000.000ms (timed out), atFirstWait=pending, final=exact, applied=unavailable",
        ] {
            assert_eq!(text.matches(expected).count(), 1, "{text}");
        }
    }
}

/// Every node's kind and frozen `Estimates` text, inputs before the nodes that
/// read them. The table `t` reports no row count, a sequence always has one.
fn node_estimates(sql: &str) -> Vec<(&'static str, String)> {
    use novarocks_physical_plan::AnnotationSubject;
    let compiled = compile_table_source(sql);
    let plan = compiled.plan();
    let mut nodes = Vec::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let name = match &node.kind {
                NodeKind::Scan { .. } => "scan",
                NodeKind::Filter { .. } => "filter",
                NodeKind::Aggregate { .. } => "aggregate",
                NodeKind::Limit { .. } => "limit",
                NodeKind::HashJoin { .. } => "join",
                NodeKind::ExchangeSource { .. } => "exchange",
                NodeKind::GenerateSeries { .. } => "sequence",
                NodeKind::Project { .. } => "project",
                _ => "other",
            };
            let subject = AnnotationSubject::Node(fragment.id(), node.id);
            let text = plan
                .annotations()
                .iter()
                .find(|annotation| {
                    annotation.subject == subject
                        && annotation.key.as_ref() == "optimizer.estimates"
                })
                .map_or("none".to_owned(), |annotation| annotation.value.to_string());
            nodes.push((name, text));
        }
    }
    nodes
}

#[test]
fn estimates_say_which_values_rest_on_a_missing_row_count() {
    let unknown = "{rows: ? (?), cpu: ?, memory: 0B, network: 0B}";
    for (sql, expected) in [
        // The filter runs in the scan.
        ("SELECT x FROM t WHERE x > 1", ("scan", unknown)),
        (
            "SELECT count(*) FROM t",
            (
                "aggregate",
                "{rows: 1 (9B), cpu: ?, memory: 9B, network: 0B}",
            ),
        ),
        (
            "SELECT x FROM t LIMIT 5",
            ("limit", "{rows: 5 (45B), cpu: 0, memory: 0B, network: 0B}"),
        ),
        // The small sequence is the build side.
        (
            "SELECT t.x FROM t JOIN TABLE(sequence(1, 10)) AS u(y) ON t.x = u.y",
            ("join", "{rows: ? (?), cpu: ?, memory: 840B, network: 0B}"),
        ),
        // An outer join can also build its small preserved side.
        (
            "SELECT t.x FROM TABLE(sequence(1, 10)) AS u(y) LEFT JOIN t ON t.x = u.y",
            ("join", "{rows: ? (?), cpu: ?, memory: 280B, network: 0B}"),
        ),
        // Neither input of this join has a known size.
        (
            "SELECT t.x FROM t JOIN t AS s ON t.x = s.x",
            ("join", "{rows: ? (?), cpu: ?, memory: ?, network: 0B}"),
        ),
    ] {
        let nodes = node_estimates(sql);
        let found = |name, text| {
            nodes
                .iter()
                .any(|(kind, estimates)| *kind == name && estimates == text)
        };
        assert!(found("scan", unknown), "{sql}: {nodes:?}");
        assert!(found(expected.0, expected.1), "{sql}: {nodes:?}");
    }
}
