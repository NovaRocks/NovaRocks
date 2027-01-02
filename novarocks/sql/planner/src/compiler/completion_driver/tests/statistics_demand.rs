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

//! Compare data-dependent choices to the original full-evidence inputs.

use super::*;
use crate::compiler::SqlCompletedPlan;
use crate::planning::catalog::SqlTimeTravelSelection;
use crate::planning::statistics_bounds::statistics_metrics;
use novarocks_physical_plan::{FragmentSink, PhysicalPlan};

fn catalog_step(request: SqlFinalPlanCompileRequest) -> SqlCompilation {
    incomplete(
        SqlCompiler::start(
            request.try_into_completion().unwrap(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap(),
    )
}

fn binding(n: u32) -> SqlTableBindingId {
    SqlTableBindingId::new_for_test(n)
}

fn bind_tables(request: SqlFinalPlanCompileRequest) -> SqlCompilation {
    bind_capable(request, Default::default())
}

fn bind_capable(
    request: SqlFinalPlanCompileRequest,
    mode: novarocks_connector_types::RelationPushdown,
) -> SqlCompilation {
    let control = SqlCompileControl::unbounded();
    let catalog = catalog_step(request.require_relation_access());
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        panic!("expected tables");
    };
    let facts = needs
        .iter()
        .map(|need| {
            let mut table = resolved_table(need).planner;
            let ScanSource::Sql(source) = &mut table.source;
            let relation = need.relation();
            source.pushdown = mode;

            source.binding = match relation.table.as_str() {
                "orders" => binding(41),
                "items" => binding(42),
                "unrelated" => binding(43),
                other => panic!("unexpected table {other}"),
            };
            if let Some(SqlTimeTravelSelection::SnapshotId(snapshot)) = need.selection_key() {
                source.binding = binding((*snapshot).try_into().unwrap());
                source.kind = SqlScanKind::Data {
                    version: SqlTableVersionSelector::Snapshot(*snapshot),
                };
            }
            let table = ResolvedAnalyzerTable::from_planner(
                Some(&relation.catalog),
                &relation.namespace,
                table,
            );
            if need.selection_key().is_some() {
                CatalogRelationFact::resolved_captured_snapshot(need, table).unwrap()
            } else {
                CatalogRelationFact::resolved(need, table).unwrap()
            }
        })
        .collect();
    let access = incomplete(
        SqlCompiler::finish(catalog, SqlFactBatch::CatalogRelations(facts), &control).unwrap(),
    );
    let SqlNeedBatch::RelationAccess { id, .. } = access.needs() else {
        panic!("authorization must precede statistics")
    };
    let allowed = SqlFactBatch::RelationAccess(*id);
    let workers = OptimizerWorkerCount::new(std::num::NonZeroU32::new(3));
    incomplete(
        SqlCompiler::finish(
            access.with_worker_count(workers).unwrap(),
            allowed,
            &control,
        )
        .unwrap(),
    )
}

fn finish(step: SqlCompilation, expected: &[u32]) -> (SqlCompletedPlan, Vec<String>) {
    let connector = if expected.is_empty() {
        step
    } else {
        let SqlNeedBatch::Statistics(needs) = step.needs() else {
            panic!(
                "expected statistics for {expected:?}, got {:?}",
                step.needs()
            );
        };
        assert_eq!(
            needs
                .iter()
                .map(StatisticsNeed::binding)
                .collect::<Vec<_>>(),
            expected.iter().copied().map(binding).collect::<Vec<_>>()
        );
        let mut facts = Vec::new();
        for (index, need) in needs.iter().enumerate() {
            assert_eq!(need.id().get(), needs[0].id().get() + index as u32);
            let rows = if need.binding() == binding(41) {
                30_000_000
            } else {
                10
            };
            let mut evidence = available_statistics_evidence(rows);
            let DmlStatisticsEvidence::Available {
                binding: token,
                label,
                columns,
                ..
            } = &mut evidence
            else {
                unreachable!()
            };
            *token = need.binding();
            *label = format!("fixture.{}", expected[index]);
            assert_eq!(need.metrics(), statistics_metrics(columns).as_ref());
            facts.push(frozen_statistics_fact(need, evidence));
        }
        incomplete(
            SqlCompiler::finish(
                step,
                SqlFactBatch::Statistics(facts.into_boxed_slice()),
                &SqlCompileControl::unbounded(),
            )
            .unwrap(),
        )
    };
    let SqlNeedBatch::ConnectorReads(needs) = connector.needs() else {
        panic!("expected connector reads, got {:?}", connector.needs());
    };
    let names = needs
        .iter()
        .map(|read| (read.occurrence(), read.relation().relation().fqn()))
        .collect::<BTreeMap<_, _>>();
    let completed = answer_connector(connector).into_complete().unwrap();
    let shape = plan_shape(completed.plan(), &names);
    (completed, shape)
}

// Follow input order across exchanges, comparing relation names and placement
// rather than transient fragment, node, filter or value identities.
fn plan_shape(
    plan: &PhysicalPlan,
    names: &BTreeMap<ConnectorReadOccurrenceId, String>,
) -> Vec<String> {
    let root = plan
        .fragments()
        .values()
        .find(|f| matches!(f.sink(), FragmentSink::Result | FragmentSink::RootResult(_)))
        .unwrap();
    let mut pending = vec![(root, root.root())];
    let mut result = Vec::new();
    while let Some((fragment, id)) = pending.pop() {
        let node = &fragment.nodes()[&id];
        let mut step = match &node.kind {
            NodeKind::Scan { occurrence, .. } => names[occurrence].clone(),
            NodeKind::HashJoin {
                kind,
                build_side,
                distribution,
                ..
            } => format!("join {kind:?} {build_side:?} {distribution:?}"),
            NodeKind::NestLoopJoin {
                kind, distribution, ..
            } => format!("nested {kind:?} {distribution:?}"),
            NodeKind::TopN {
                phase, reduction, ..
            } => format!("topn {phase:?} {:?}", std::mem::discriminant(reduction)),
            NodeKind::Aggregate {
                grouping,
                group_by,
                calls,
                ..
            } => format!("aggregate {grouping:?} {} {}", group_by.len(), calls.len()),
            NodeKind::ExchangeSource { edge, .. } => {
                let edge = &plan.edges()[edge];
                let source = &plan.fragments()[&edge.source.fragment];
                pending.push((source, source.root()));
                let fanout = match source.sink() {
                    FragmentSink::Multicast { edges } => edges.len(),
                    _ => 1,
                };
                format!(
                    "exchange {:?} {fanout}",
                    std::mem::discriminant(&edge.partitioning.destination)
                )
            }
            other => format!("{:?}", std::mem::discriminant(other)),
        };
        for filter in plan.runtime_filters().values() {
            for consumer in filter.consumers.iter() {
                if consumer.endpoint.fragment == fragment.id() && consumer.endpoint.node == id {
                    step.push_str(&format!(" {:?}", consumer.apply_point));
                }
            }
        }
        result.push(step);
        pending.extend(node.inputs.iter().rev().map(|child| (fragment, *child)));
    }
    result
}

fn query(sql: &str) -> SqlFinalPlanCompileRequest {
    request(
        installed![Aggregate, Text, Value, Window],
        sql,
        SqlCompileIntent::Query,
    )
}

#[test]
fn only_the_inputs_of_a_choice_request_statistics() {
    for (sql, wanted, all) in [
        ("select order_key from orders", &[][..], &[41][..]),
        (
            "select o.order_key as k from orders o where o.order_key > 0 limit 30",
            &[],
            &[41],
        ),
        (
            "select order_key from orders group by order_key",
            &[],
            &[41],
        ),
        ("select count(distinct order_key) from orders", &[41], &[41]),
        ("select sum(order_key) from orders", &[41], &[41]),
        (
            "select order_key from orders order by order_key limit 5",
            &[41],
            &[41],
        ),
        (
            "select o.order_key from orders o join orders i on i.order_key = o.order_key",
            &[41],
            &[41],
        ),
        (
            "select o.order_key from orders o join items i on i.order_key = o.order_key union all select order_key from unrelated",
            &[41, 42],
            &[41, 42, 43],
        ),
        (
            "select o.order_key from orders o where exists (select 1 from items i where i.order_key = o.order_key)",
            &[41, 42],
            &[41, 42],
        ),
        (
            "with t as (select order_key as k from orders) select k from t",
            &[],
            &[41],
        ),
        (
            "with t as (select order_key as k from orders) select k from t union all select k from t",
            &[41],
            &[41],
        ),
        (
            "with t as (select order_key as k from orders) select sum(k) from t union all select order_key from unrelated",
            &[41],
            &[41, 43],
        ),
    ] {
        let (_, actual) = finish(bind_tables(query(sql)), wanted);
        // SHOW retains the complete reference input on the same query intent.
        let (_, reference) = finish(bind_tables(query(sql).for_show()), all);
        assert_eq!(actual, reference, "{sql}");
    }
}

#[test]
fn disabled_choices_are_not_statistics_consumers() {
    for (sql, disabled) in [
        (
            "select sum(order_key) from orders",
            &["SplitAggregateRule"][..],
        ),
        (
            "select count(distinct order_key) from orders",
            &["SplitDistinctAgg", "SingleDistinctAggregationToGroupBy"],
        ),
        (
            "select count(distinct order_key) from orders",
            &["SplitDistinctAgg", "SplitAggregateRule"],
        ),
        (
            "select order_key from orders order by order_key limit 7",
            &["PushTopNThroughProject"],
        ),
        (
            "select order_key from orders order by order_key offset 2 limit 7",
            &["PushTopNThroughProject"],
        ),
        (
            "select order_key from orders order by order_key limit 7",
            &["SortLimitToTopN"],
        ),
        (
            "select order_key from orders order by order_key limit 7",
            &["TopNToPhysical"],
        ),
        (
            "select o.order_key from orders o join items i on i.order_key = o.order_key",
            &["JoinCommutativity", "RuntimeFilterPushDown"],
        ),
    ] {
        let mut seed = query(sql);
        let settings = &mut seed.session.optimizer_settings;
        settings
            .disabled_rules
            .extend(disabled.iter().map(|rule| rule.to_string()));
        settings.join_distribution_type = Some(crate::compiler::JoinDistributionType::Partitioned);
        let _ = finish(bind_tables(seed), &[]);
    }
}

#[test]
fn ordinary_stages_after_distinct_grouping_observe_their_input() {
    // Isolate the upper aggregate's staging choice from the older DISTINCT
    // implementation. Pure grouping on the lower keys needs no evidence.
    for (sql, wanted) in [
        ("select count(distinct order_key) from orders", &[41][..]),
        ("select sum(distinct order_key) from orders", &[41]),
        ("select avg(distinct order_key) from orders", &[41]),
        ("select count(distinct 1) from orders", &[41]),
        (
            "select regr_slope(distinct cast(order_key as double), double '1') from orders",
            &[41],
        ),
        (
            "select approx_distinct(distinct order_key, double '0.023') from orders",
            &[],
        ),
        (
            "select count(distinct order_key) filter (where order_key > 0) from orders",
            &[],
        ),
        (
            "select count(distinct json_parse(cast(order_key as varchar))) from orders",
            &[],
        ),
        (
            "select count(distinct order_key) from orders group by json_parse(cast(order_key as varchar))",
            &[],
        ),
    ] {
        let seed = || {
            let mut seed = request(
                installed![
                    Aggregate, Collection, Conversion, Json, Numeric, Text, Value
                ],
                sql,
                SqlCompileIntent::Query,
            );
            seed.session
                .optimizer_settings
                .disabled_rules
                .push("SplitDistinctAgg".into());
            seed
        };
        let (_, actual) = finish(bind_tables(seed()), wanted);
        let (_, reference) = finish(bind_tables(seed().for_show()), &[41]);
        assert_eq!(actual, reference, "{sql}");
    }
}

#[test]
fn automatic_connector_join_is_an_independent_statistics_consumer() {
    use novarocks_connector_types::RelationPushdown::*;
    for (mode, enabled, other, wants) in [
        (Automatic, true, false, true),
        (Eager, true, false, false),
        (Automatic, false, false, false),
        (Automatic, true, true, false),
    ] {
        let items = if other { "another.db.items" } else { "items" };
        let mut seed = query(&format!(
            "with a as (select order_key from orders) select a.order_key from a join {items} i on a.order_key=i.order_key"
        ));
        let settings = &mut seed.session.optimizer_settings;
        settings.allow_pushdown_into_connectors = Some(enabled);
        settings.join_distribution_type = Some(crate::compiler::JoinDistributionType::Partitioned);
        settings
            .disabled_rules
            .extend(["JoinCommutativity".into(), "RuntimeFilterPushDown".into()]);
        let step = bind_capable(seed, mode);
        if let SqlNeedBatch::Statistics(needs) = step.needs() {
            assert!(wants);
            assert_eq!(
                needs
                    .iter()
                    .map(StatisticsNeed::binding)
                    .collect::<Vec<_>>(),
                [binding(41), binding(42)]
            );
            assert!(needs.iter().all(StatisticsNeed::needs_join_estimate));
        } else {
            assert!(!wants);
        }
    }
}

#[test]
fn inlined_ctes_expose_joins_to_reordering_and_aggregate_pushdown() {
    let seed = |sql: &str| {
        let mut seed = query(sql);
        let settings = &mut seed.session.optimizer_settings;
        settings.join_distribution_type = Some(crate::compiler::JoinDistributionType::Partitioned);
        settings.disabled_rules.extend([
            "JoinCommutativity".into(),
            "RuntimeFilterPushDown".into(),
            "SplitAggregateRule".into(),
        ]);
        seed
    };
    for (sql, wanted, all) in [
        (
            "with ab as (select a.order_key as k from orders a join items b on a.order_key = b.order_key)
             select ab.k from ab join unrelated c on ab.k = c.order_key",
            &[41, 42, 43][..],
            &[41, 42, 43][..],
        ),
        (
            "with ab as (select a.order_key as k from orders a join items b on a.order_key = b.order_key),
                  alias_ab as (select k as x from ab)
             select x from alias_ab join unrelated c on x = c.order_key",
            &[41, 42, 43],
            &[41, 42, 43],
        ),
        (
            "with ab as (select a.order_key as k from orders a join items b on a.order_key = b.order_key)
             select k, sum(k) from ab group by k",
            &[41, 42],
            &[41, 42],
        ),
        (
            "with a as (select order_key as k from orders)
             select a.k from a join items b on a.k = b.order_key",
            &[],
            &[41, 42],
        ),
        (
            "with ab as (select a.order_key as k from orders a join items b on a.order_key = b.order_key)
             select ab.k from ab join unrelated c on ab.k = c.order_key union all select k from ab",
            &[41, 42],
            &[41, 42, 43],
        ),
    ] {
        let (_, actual) = finish(bind_tables(seed(sql)), wanted);
        let (_, reference) = finish(bind_tables(seed(sql).for_show()), all);
        assert_eq!(actual, reference, "{sql}");
    }
}

#[test]
fn pruned_ordered_aggregates_do_not_block_staging_of_retained_calls() {
    for (call, disabled) in [
        ("sum(order_key)", "SplitDistinctAgg"),
        ("count(distinct order_key)", "SplitDistinctAgg"),
        (
            "count(distinct order_key)",
            "SingleDistinctAggregationToGroupBy",
        ),
    ] {
        let sql = format!(
            "select n from (select {call} as n,
                array_agg(order_key order by order_key) as unused_values from orders) q"
        );
        let seed = || {
            let mut seed = query(&sql);
            seed.session
                .optimizer_settings
                .disabled_rules
                .push(disabled.into());
            seed
        };
        let (_, actual) = finish(bind_tables(seed()), &[41]);
        let (_, reference) = finish(bind_tables(seed().for_show()), &[41]);
        assert_eq!(actual, reference, "{sql}");
    }
    let sql = "select array_agg(order_key order by order_key) from orders";
    let _ = finish(bind_tables(query(sql)), &[]);
}

#[test]
fn runtime_filter_alone_observes_both_inputs_and_keeps_the_same_placement() {
    let sql = "select o.order_key from orders o join items i on i.order_key = o.order_key";
    let seed = || {
        let mut seed = query(sql);
        let settings = &mut seed.session.optimizer_settings;
        settings.disabled_rules.push("JoinCommutativity".to_owned());
        settings.join_distribution_type = Some(crate::compiler::JoinDistributionType::Partitioned);
        settings.rf_build_min_bytes = Some(0);
        settings.rf_probe_min_bytes = Some(0);
        seed
    };
    let (_, actual) = finish(bind_tables(seed()), &[41, 42]);
    let (_, reference) = finish(bind_tables(seed().for_show()), &[41, 42]);
    assert_eq!(actual, reference);
}

#[test]
fn the_build_side_of_a_preserving_join_consumes_both_inputs() {
    use crate::compiler::JoinDistributionType::{Broadcast, Partitioned};
    let outer = "select o.order_key, i.order_key from orders o left join items i on i.order_key = o.order_key";
    let anti = "select order_key from orders o where not exists (select 1 from items i where i.order_key = o.order_key)";
    let both = &[41, 42][..];
    // The default side of neither join can filter its probe, so runtime
    // filters read statistics only when the other side is offered too.
    for (sql, policy, disabled, wanted) in [
        (outer, Partitioned, &["RuntimeFilterPushDown"][..], both),
        (outer, Partitioned, &["ChooseHashJoinBuildSide"], &[]),
        (outer, Broadcast, &[], &[]),
        (anti, Partitioned, &["RuntimeFilterPushDown"], both),
    ] {
        let seed = || {
            let mut seed = query(sql);
            let settings = &mut seed.session.optimizer_settings;
            settings.disabled_rules.push("JoinCommutativity".to_owned());
            settings
                .disabled_rules
                .extend(disabled.iter().map(|rule| rule.to_string()));
            settings.join_distribution_type = Some(policy);
            seed
        };
        let (_, actual) = finish(bind_tables(seed()), wanted);
        if !wanted.is_empty() {
            let (_, reference) = finish(bind_tables(seed().for_show()), both);
            assert_eq!(actual, reference, "{sql}");
        }
    }
}

#[test]
fn two_snapshots_of_the_same_table_keep_distinct_bindings() {
    let sql = "select a.order_key from orders for version as of 7 a join orders for version as of 9 b on a.order_key = b.order_key";
    let step = bind_tables(query(sql));
    let SqlNeedBatch::Statistics(needs) = step.needs() else {
        panic!("two snapshot inputs")
    };
    assert_eq!(
        needs
            .iter()
            .map(StatisticsNeed::binding)
            .collect::<Vec<_>>(),
        [binding(7), binding(9)]
    );
}

#[test]
fn unrequested_observation_missing_fact_and_missing_binding_are_distinct() {
    use crate::optimizer::stats_input::{SqlStatisticsFatalError, StatValue, StatsMissingReason};
    let snapshot = DmlStatisticsSnapshot::from_completion(
        [DmlStatisticsEvidence::Missing {
            binding: binding(42),
            label: "iceberg.db.items".into(),
            reason: "no metrics".into(),
        }],
        vec![(binding(41), "iceberg.db.orders".into())],
    );
    let base = snapshot.0.get(binding(41)).unwrap();
    assert_eq!(base.label, "iceberg.db.orders");
    assert_eq!(
        base.statistics.row_count,
        StatValue::missing(StatsMissingReason::NotRequested)
    );
    assert!(matches!(
        snapshot.0.get(binding(42)).unwrap().statistics.row_count,
        StatValue::Missing {
            reason: StatsMissingReason::CatalogLoadError(_)
        }
    ));
    assert_eq!(
        snapshot.0.get(binding(43)),
        Err(SqlStatisticsFatalError::BindingMissing)
    );
}

#[test]
fn explain_analyze_still_observes_projection_statistics() {
    let seed = request(
        installed![Identity],
        "select order_key from orders",
        SqlCompileIntent::Explain {
            level: crate::explain::ExplainLevel::Analyze { verbose: false },
            analyze: true,
        },
    );
    let _ = finish(bind_tables(seed), &[41]);
}

#[test]
fn ordered_limit_consumes_one_candidate_transfer_and_the_original_row_estimate() {
    use novarocks_physical_plan::{LimitPhase, TopNPhase};
    for (rows, m, k, candidates, result) in
        [(30, 2, 2, 12, 2), (1, 2, 2, 1, 0), (100, 90, 20, 100, 10)]
    {
        let sql = format!("select order_key from orders order by order_key offset {m} limit {k}");
        for convert in [true, false] {
            let mut request = query(&sql).for_show();
            if !convert {
                request
                    .session
                    .optimizer_settings
                    .disabled_rules
                    .push("TopNToPhysical".into());
            }
            let step = bind_tables(request);
            let reads = incomplete(answer_exact_statistics(step, rows));
            let owner = answer_connector(reads).into_complete().unwrap();
            let plan = owner.plan();
            let final_phase = if convert {
                LimitPhase::OrderedFinal
            } else {
                LimitPhase::Single
            };
            let final_estimates = node_estimates(
                plan,
                |op| matches!(op,NodeKind::Limit { phase, .. } if *phase == final_phase),
            );
            let [estimate] = final_estimates.as_slice() else {
                panic!("expected one final limit: {final_estimates:?}");
            };
            assert!(
                estimate.starts_with(&format!("{{rows: {result} (")),
                "{estimate}"
            );
            let senders = node_estimates(plan, |op| {
                matches!(
                    op,
                    NodeKind::TopN {
                        phase: TopNPhase::Partial,
                        ..
                    }
                )
            });
            if convert {
                let [sender] = senders.as_slice() else {
                    panic!("expected one priced sender: {senders:?}");
                };
                assert!(
                    sender.starts_with(&format!("{{rows: {candidates} (")),
                    "{sender}"
                );
                assert!(sender.contains("network: 0B"), "{sender}");
                assert!(
                    estimate.contains(&format!("network: {}B", candidates * 9)),
                    "{estimate}"
                );
            } else {
                assert!(senders.is_empty());
            }
        }
    }
}

#[test]
fn limit_displays_its_own_bound_and_respects_known_small_inputs() {
    for limit in [100, 200_000] {
        let sql =
            format!("select order_key as k from orders where order_key > 0 offset 7 limit {limit}");
        let (plan, _) = finish(bind_tables(query(&sql)), &[]);
        let estimates = node_estimates(plan.plan(), |op| matches!(op, NodeKind::Limit { .. }));
        assert!(
            estimates
                .iter()
                .any(|text| text.starts_with(&format!("{{rows: {limit} ("))),
            "{estimates:?}"
        );
        assert!(estimates.iter().all(|text| !text.contains("rows: 100000 ")));
        assert!(
            scan_estimates(plan.plan())
                .iter()
                .all(|text| text.contains("rows: ? (?)"))
        );
    }
    let (small, _) = finish(
        bind_tables(query("select order_key from items limit 200000").for_show()),
        &[42],
    );
    assert!(
        node_estimates(small.plan(), |op| matches!(op, NodeKind::Limit { .. }))
            .iter()
            .any(|text| text.contains("rows: 10 (90B)"))
    );
}

fn mv_definition(grouped: bool) -> SqlMvRewriteDefinitionFacts {
    use crate::compiler::mv_rewrite::{
        SqlMvDefinitionResolutionContext, SqlMvRelationOccurrenceId, SqlMvRewriteBaseTableFacts,
        SqlMvRewriteSelectionFacts, SqlMvRewriteSourceOccurrenceFacts,
    };
    use novarocks_catalog_types::naming::TableIdentity;
    let base = TableIdentity::new("iceberg", "db", "orders");
    let target = TableIdentity::new("iceberg", "db", "fast_orders");
    let selection = SqlMvRewriteSelectionFacts::try_new_for_target(
        [7; 16],
        [9; 32],
        vec![base.fqn()],
        target.fqn(),
    )
    .unwrap();
    let input = selection.publication_inputs()[0]
        .relation()
        .revision()
        .clone();
    let output = selection.publication_target().revision().clone();
    let source = SqlMvRewriteSourceOccurrenceFacts::try_new(
        SqlMvRelationOccurrenceId::new(0),
        base,
        "orders".into(),
        Some(input.clone()),
        SqlMvRewriteBaseTableFacts::resolved(input),
    )
    .unwrap();
    let key = novarocks_catalog_types::schema::ColumnDef {
        name: "order_key".into(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: None,
    };
    let mut columns = vec![key.clone()];
    let sql = if grouped {
        columns.push(novarocks_catalog_types::schema::ColumnDef {
            name: "n".into(),
            ..key
        });
        "select order_key, count(*) as n from iceberg.db.orders group by order_key"
    } else {
        "select order_key from iceberg.db.orders"
    };
    let table = ResolvedAnalyzerTable::from_planner(
        Some("iceberg"),
        "db",
        TableDef {
            name: target.table.clone(),
            columns,
            iceberg_row_lineage_metadata_columns: vec![],
            source: ScanSource::Sql(SqlScanSource::new(
                binding(44),
                SqlTableIdentity::try_new(
                    target.catalog.clone(),
                    target.namespace.clone(),
                    target.table.clone(),
                )
                .unwrap(),
                SqlScanKind::FrozenInputSet {
                    version: SqlTableVersionSelector::Snapshot(201),
                },
            )),
        },
    );
    SqlMvRewriteDefinitionFacts::try_new(
        crate::compiler::MvIdentity::new(
            novarocks_connector_types::CatalogName::parse("iceberg").unwrap(),
            [1; 16],
        ),
        [11; 32],
        novarocks_sql_parser::parser::parse_query(sql).unwrap(),
        SqlMvDefinitionResolutionContext::try_new("iceberg".into(), "db".into()).unwrap(),
        "iceberg".into(),
        Some(target),
        vec![source],
    )
    .unwrap()
    .with_selection_facts(selection)
    .unwrap()
    .with_frozen_target(table, &output)
    .unwrap()
}

fn offer_mv(mut seed: SqlFinalPlanCompileRequest, grouped: bool) -> SqlCompilation {
    seed.session
        .optimizer_settings
        .enable_materialized_view_rewrite = Some(true);
    let step = bind_tables(seed);
    let SqlNeedBatch::MaterializedViews(needs) = step.needs() else {
        panic!("expected MV discovery");
    };
    let fact = MaterializedViewFact::observed(&needs[0], Box::from([mv_definition(grouped)]));
    incomplete(
        SqlCompiler::finish(
            step,
            SqlFactBatch::MaterializedViews(Box::from([fact])),
            &SqlCompileControl::unbounded(),
        )
        .unwrap(),
    )
}

#[test]
fn detail_scans_only_compete_with_eligible_detail_views() {
    let sql = "select order_key from iceberg.db.orders";
    // The grouped view must actually be analyzable to exercise the negative case.
    let grouped = offer_mv(
        query("select order_key, count(*) as n from iceberg.db.orders group by order_key"),
        true,
    );
    let SqlNeedBatch::Statistics(needs) = grouped.needs() else {
        panic!("grouped MV competition")
    };
    assert_eq!(
        needs
            .iter()
            .map(StatisticsNeed::binding)
            .collect::<Vec<_>>(),
        [binding(41), binding(44)]
    );
    let (_, base) = finish(offer_mv(query(sql), true), &[]);
    assert!(base.iter().any(|entry| entry == "iceberg.db.orders"));
    let mut disabled = query(sql);
    disabled
        .session
        .optimizer_settings
        .disabled_rules
        .push("MvRewrite".into());
    let (_, disabled) = finish(offer_mv(disabled, false), &[]);
    assert_eq!(disabled, base);
    let (_, detail) = finish(offer_mv(query(sql), false), &[41, 44]);
    let (_, reference) = finish(offer_mv(query(sql).for_show(), false), &[41, 44]);
    assert_eq!(detail, reference);
    assert!(
        detail.iter().any(|entry| entry == "iceberg.db.fast_orders"),
        "{detail:?}"
    );
}

#[test]
fn an_unordered_limit_blocks_only_the_outer_grouped_mv_match() {
    let input = "(select order_key from iceberg.db.orders limit 7) x";
    let grouped = format!("select order_key from {input} group by order_key");
    let _ = finish(offer_mv(query(&grouped), true), &[]);
    // A detail rewrite can still replace the scan under the limit.
    let _ = finish(offer_mv(query(&grouped), false), &[41, 44]);
    // Staging a real aggregate still needs the input scan.
    let sum = format!("select sum(order_key) from {input}");
    let _ = finish(offer_mv(query(&sum), true), &[41]);
}

#[test]
fn a_fatal_observation_for_the_only_requested_input_is_not_hidden_by_a_skipped_binding() {
    use crate::planning::dml::DmlStatisticsFailure;
    let sql = "select sum(order_key) from orders union all select order_key from unrelated";
    let step = bind_tables(query(sql));
    let SqlNeedBatch::Statistics(needs) = step.needs() else {
        panic!("expected statistics");
    };
    assert_eq!(needs.len(), 1);
    let need = &needs[0];
    let fact = StatisticsFact::try_new(
        need,
        need.metrics().to_vec(),
        DmlStatisticsEvidence::Fatal {
            binding: binding(41),
            label: "iceberg.db.orders".into(),
            failure: DmlStatisticsFailure::BindingMissing,
        },
    )
    .unwrap();
    let Err(error) = SqlCompiler::finish(
        step,
        SqlFactBatch::Statistics(Box::from([fact])),
        &SqlCompileControl::unbounded(),
    ) else {
        panic!("missing original binding must remain fatal");
    };
    assert!(
        error
            .to_string()
            .contains("SQL statistics binding is missing"),
        "{error}"
    );
}

#[test]
fn unknown_variable_width_remains_unknown_in_the_limit_annotation() {
    let catalog = catalog_step(query("select order_key from orders limit 200000"));
    let facts = catalog_facts_with(&catalog, |need| {
        let mut columns = resolved_table(need).planner.columns;
        columns[0].data_type = DataType::Utf8;
        resolved_with_columns(need, columns)
    });
    let reads =
        incomplete(SqlCompiler::finish(catalog, facts, &SqlCompileControl::unbounded()).unwrap());
    let (plan, _) = finish(reads, &[]);
    let estimates = node_estimates(plan.plan(), |op| matches!(op, NodeKind::Limit { .. }));
    assert!(
        estimates
            .iter()
            .any(|text| text.contains("rows: 200000 (?)")),
        "{estimates:?}"
    );
}

#[test]
fn unnest_keeps_missing_rows_and_only_the_outer_limit_supplies_a_bound() {
    for suffix in ["", " limit 500000"] {
        let sql = format!("select x from orders t cross join unnest(t.arr) as u(x){suffix}");
        let catalog = catalog_step(request(
            installed![Collection],
            &sql,
            SqlCompileIntent::Query,
        ));
        let facts = catalog_facts_with(&catalog, |need| {
            let mut columns = resolved_table(need).planner.columns;
            columns[0].name = "arr".into();
            columns[0].data_type = DataType::List(std::sync::Arc::new(
                arrow::datatypes::Field::new("item", DataType::Utf8, true),
            ));
            resolved_with_columns(need, columns)
        });
        let reads = incomplete(
            SqlCompiler::finish(catalog, facts, &SqlCompileControl::unbounded()).unwrap(),
        );
        let (plan, _) = finish(reads, &[]);
        let unnest = node_estimates(plan.plan(), |op| {
            matches!(op, NodeKind::TableFunction { .. })
        });
        assert!(
            !unnest.is_empty() && unnest.iter().all(|s| s.contains("rows: ? (?)")),
            "{unnest:?}"
        );
        let limits = node_estimates(plan.plan(), |op| matches!(op, NodeKind::Limit { .. }));
        if suffix.is_empty() {
            assert!(limits.is_empty());
        } else {
            assert!(
                !limits.is_empty() && limits.iter().all(|s| s.contains("rows: 500000 (?)")),
                "{limits:?}"
            );
        }
    }
}

mod pushdown;

#[test]
fn a_decorrelated_match_uses_the_same_binding_demands_as_the_original_choices() {
    let sql = "select o.order_key from orders o join items i on i.order_key = o.order_key
               where exists (select 1 from unrelated u where u.order_key = o.order_key)";
    use crate::compiler::JoinDistributionType::{Broadcast, Partitioned};
    for (distribution, disabled, wanted) in [
        (None, &[][..], &[41, 42, 43][..]),
        (Some(Partitioned), &["RuntimeFilterPushDown"], &[41, 42, 43]),
        (Some(Broadcast), &["ChooseHashJoinBuildSide"], &[41, 42, 43]),
        (
            Some(Partitioned),
            &[
                "RuntimeFilterPushDown",
                "JoinCommutativity",
                "ChooseHashJoinBuildSide",
            ],
            &[],
        ),
    ] {
        for disable_matches in [false, true] {
            let mut seed = query(sql);
            let settings = &mut seed.session.optimizer_settings;
            settings.join_distribution_type = distribution;
            settings
                .disabled_rules
                .extend(disabled.iter().map(|name| name.to_string()));
            if disable_matches {
                settings.disabled_rules.push("ReorderSemiAntiJoins".into());
            }
            let _ = finish(bind_tables(seed), wanted);
        }
    }
}

mod metadata_queries;
