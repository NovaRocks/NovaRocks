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

use super::*;
use crate::compiler::{ConnectorRelationFact, RelationRequest};
use novarocks_connector_types::{RelationPushdown, relation::*};

type Run = (Vec<RelationOperation>, Vec<ConnectorReadNeed>, Vec<String>);
fn drive(sql: &str, enabled: bool, accept: impl Fn(&RelationOperation) -> bool) -> Run {
    let mut seed = query(sql);
    seed.session
        .optimizer_settings
        .allow_pushdown_into_connectors = Some(enabled);
    complete(bind_capable(seed, RelationPushdown::Automatic), accept)
}

fn complete(mut step: SqlCompilation, accept: impl Fn(&RelationOperation) -> bool) -> Run {
    let mut requested = Vec::new();
    let mut blocked = std::collections::BTreeSet::new();
    loop {
        let facts = match step.needs() {
            SqlNeedBatch::Statistics(needs) => SqlFactBatch::Statistics(
                needs
                    .iter()
                    .map(|need| {
                        let mut evidence = available_statistics_evidence(200);
                        let DmlStatisticsEvidence::Available { binding, .. } = &mut evidence else {
                            unreachable!()
                        };
                        *binding = need.binding();
                        frozen_statistics_fact(need, evidence)
                    })
                    .collect(),
            ),
            SqlNeedBatch::ConnectorRelations(needs) => SqlFactBatch::ConnectorRelations(
                needs
                    .iter()
                    .map(|need| {
                        let guarantee = match &need.request {
                            RelationRequest::Base { .. } => Some(RelationGuarantee::Exact),
                            RelationRequest::Apply { inputs, proposal } => {
                                let op = &proposal.operation;
                                if inputs.iter().any(|i| blocked.contains(i)) {
                                    None
                                } else {
                                    requested.push(op.clone());
                                    accept(op).then(|| match op {
                                        RelationOperation::Filter(parts) => {
                                            RelationGuarantee::Filter(vec![
                                                RelationPredicate::Exact;
                                                parts.len()
                                            ])
                                        }
                                        RelationOperation::Limit(_) => {
                                            RelationGuarantee::Limit { guaranteed: true }
                                        }
                                        RelationOperation::TopN { .. } => RelationGuarantee::TopN {
                                            membership: true,
                                            ordered: false,
                                        },
                                        _ => RelationGuarantee::Exact,
                                    })
                                }
                            }
                        };
                        if guarantee.is_none() {
                            blocked.insert(need.id);
                        }
                        ConnectorRelationFact {
                            statistics: Default::default(),
                            discrete_predicates: None,
                            id: need.id,
                            guarantee,
                            estimate: Default::default(),
                        }
                    })
                    .collect(),
            ),
            SqlNeedBatch::ConnectorReads(needs) => {
                let reads = needs.to_vec();
                let names = reads
                    .iter()
                    .map(|r| (r.occurrence(), r.relation().relation().fqn()))
                    .collect();
                let result = answer_connector(step).into_complete().unwrap();
                return (requested, reads, plan_shape(result.plan(), &names));
            }
            other => panic!("unexpected request {other:?}"),
        };
        step =
            incomplete(SqlCompiler::finish(step, facts, &SqlCompileControl::unbounded()).unwrap());
    }
}

fn proposals(sql: &str) -> SqlCompilation {
    let mut current = bind_capable(query(sql), RelationPushdown::Automatic);
    if matches!(current.needs(), SqlNeedBatch::Statistics(_)) {
        current = incomplete(answer_statistics(current));
    }
    current
}

#[test]
fn invalid_reply_and_cancelled_resume_cannot_publish_a_read() {
    for cancel in [false, true] {
        let step = proposals("select order_key from orders limit 3");
        let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
            panic!("expected proposals")
        };
        let facts = SqlFactBatch::ConnectorRelations(
            needs
                .iter()
                .map(|n| ConnectorRelationFact {
                    statistics: Default::default(),
                    discrete_predicates: None,
                    id: n.id,
                    guarantee: (!cancel).then_some(RelationGuarantee::Exact),
                    estimate: Default::default(),
                })
                .collect(),
        );
        let control = if cancel {
            SqlCompileControl::new(
                None,
                Arc::new(CancelOnSecondObservation(AtomicUsize::new(1))),
            )
        } else {
            SqlCompileControl::unbounded()
        };
        let result = SqlCompiler::finish(step, facts, &control);
        if cancel {
            assert!(matches!(
                result,
                Err(SqlCompileProgressError::Compile(SqlCompileError::Cancelled))
            ));
        } else {
            assert!(result.is_err());
        }
    }
}

#[test]
fn pruning_does_not_authorize_the_parent_limit() {
    let step = proposals("select order_key from orders where order_key > 7 limit 3");
    let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
        panic!("expected relation batch {:?}", step.needs())
    };
    let mut cut = false;
    let facts = needs
        .iter()
        .map(|need| {
            let guarantee = if cut {
                None
            } else {
                match &need.request {
                    RelationRequest::Apply {
                        proposal:
                            RelationProposal {
                                operation: RelationOperation::Filter(parts),
                                ..
                            },
                        ..
                    } => {
                        cut = true;
                        Some(RelationGuarantee::Filter(vec![
                            RelationPredicate::Pruning;
                            parts.len()
                        ]))
                    }
                    _ => Some(RelationGuarantee::Exact),
                }
            };
            ConnectorRelationFact {
                statistics: Default::default(),
                discrete_predicates: None,
                id: need.id,
                guarantee,
                estimate: Default::default(),
            }
        })
        .collect();
    assert!(cut);
    let read = incomplete(
        SqlCompiler::finish(
            step,
            SqlFactBatch::ConnectorRelations(facts),
            &SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    let SqlNeedBatch::ConnectorReads(reads) = read.needs() else {
        panic!("expected reads")
    };
    assert!(reads[0].selected_relation().is_some());
    assert!(reads[0].predicates().is_empty());
    let completed = answer_connector(read).into_complete().unwrap();
    assert!(completed.plan().fragments().values().any(|fragment| {
        fragment.nodes().values().any(
            |node| matches!(&node.kind, NodeKind::Scan { residuals, .. } if residuals.len() == 1),
        )
    }));
}

fn protected_orders(sql: &str, mask: Option<&str>, filter: bool) -> SqlCompilation {
    use crate::compiler::{RelationPolicyFacts, SelectedPolicy};
    let control = SqlCompileControl::unbounded();
    let mut seed = query(sql);
    // This fixture normally disables constant folding. Use production
    // folding for the typed literals in both policy expressions.
    seed.session
        .optimizer_settings
        .disabled_rules
        .retain(|rule| rule != "FoldConstant");
    let catalog = catalog_step(seed.require_relation_access());
    let SqlNeedBatch::CatalogRelations(needs) = catalog.needs() else {
        unreachable!()
    };
    let columns = ["customer_id", "status_id", "order_key"]
        .into_iter()
        .map(|name| novarocks_catalog_types::schema::ColumnDef {
            name: name.into(),
            data_type: DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        })
        .collect();
    let mut table = resolved_with_columns(&needs[0], columns);
    let ScanSource::Sql(source) = &mut table.planner.source;
    source.pushdown = RelationPushdown::Eager;
    let mut fact = CatalogRelationFact::resolved(&needs[0], table).unwrap();
    fact.request_read_policies(
        novarocks_access_control::AccessSubject::new("reader", vec![]).unwrap(),
    );
    let policies = incomplete(
        SqlCompiler::finish(
            catalog,
            SqlFactBatch::CatalogRelations(Box::new([fact])),
            &control,
        )
        .unwrap(),
    );
    let SqlNeedBatch::CatalogRelations(needs) = policies.needs() else {
        panic!("expected policies")
    };
    let mut facts = RelationPolicyFacts::default();
    if let Some(expression) = mask {
        facts.matched_masks.insert("customer_id".into());
        facts.masks.insert(
            "customer_id".into(),
            SelectedPolicy {
                sql: expression.into(),
                subject: None,
            },
        );
    }
    if filter {
        facts.filters.push(SelectedPolicy {
            sql: "status_id = BIGINT '1'".into(),
            subject: None,
        });
    }
    let answers = needs
        .iter()
        .map(|need| CatalogRelationFact::policies(need, facts.clone()))
        .collect();
    let access = incomplete(
        SqlCompiler::finish(policies, SqlFactBatch::CatalogRelations(answers), &control).unwrap(),
    );
    let SqlNeedBatch::RelationAccess { id, .. } = access.needs() else {
        panic!("expected authorization")
    };
    let allowed = SqlFactBatch::RelationAccess(*id);
    let mut step = incomplete(SqlCompiler::finish(access, allowed, &control).unwrap());
    if matches!(step.needs(), SqlNeedBatch::Statistics(_)) {
        step = incomplete(answer_statistics(step));
    }
    step
}

#[test]
fn self_join_masks_both_inputs_before_using_their_outputs() {
    let sql = "select a.customer_id, b.customer_id from orders a left join orders b on a.order_key=b.order_key";
    // The policy replaces customer_id with a different column of the
    // same public type. Neither alias may read the raw customer_id.
    for accept_filters in [false, true] {
        let step = protected_orders(sql, Some("status_id"), true);
        let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
            panic!("expected both protected inputs")
        };
        let inputs = needs
            .iter()
            .filter_map(|need| match &need.request {
                RelationRequest::Base { read, .. } => Some(read),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(inputs.len(), 2);
        assert_ne!(inputs[0].occurrence(), inputs[1].occurrence());
        for input in inputs {
            let names = input.columns().iter().map(|c| c.name()).collect::<Vec<_>>();
            assert!(
                names.contains(&"status_id") && names.contains(&"order_key"),
                "{names:?}"
            );
            assert!(!names.contains(&"customer_id"), "{names:?}");
        }
        let (ops, reads, _) = complete(step, |op| {
            accept_filters || !matches!(op, RelationOperation::Filter(_))
        });
        let filters = ops
            .iter()
            .filter(|op| matches!(op, RelationOperation::Filter(_)))
            .count();
        let joined = ops
            .iter()
            .any(|op| matches!(op, RelationOperation::Join { .. }));
        assert_eq!(filters, 2, "{ops:?}");
        assert_eq!(joined, accept_filters, "{ops:?}");
        assert_eq!(reads.len(), if accept_filters { 1 } else { 2 });
    }
}

#[test]
fn policy_facts_bind_before_a_group_is_offered() {
    for (mask, filter, expected) in [
        (false, false, vec![(7, 2), (9, 2), (11, 1)]),
        (true, false, vec![(7, 5)]),
        (true, true, vec![(7, 4)]),
    ] {
        let step = protected_orders(
            "select customer_id,count(*) from orders group by customer_id",
            mask.then_some("BIGINT '7'"),
            filter,
        );
        let (ops, _, _) = complete(step, |_| true);
        let mut masked = false;
        let mut filtered = false;
        for op in &ops {
            match op {
                RelationOperation::Filter(_) => {
                    assert!(!masked);
                    filtered = true;
                }
                RelationOperation::Project(items) => {
                    masked |= items.iter().any(|e| {
                        matches!(
                            &e.expression,
                            RelationScalar::Literal(RelationValue::Integer(7))
                        )
                    })
                }
                RelationOperation::Aggregate { keys, .. } => {
                    masked |= keys.iter().any(|e| {
                        matches!(
                            &e.expression,
                            RelationScalar::Literal(RelationValue::Integer(7))
                        )
                    });
                    assert_eq!((masked, filtered), (mask, filter), "{ops:?}");
                }
                _ => {}
            }
        }
        let mut groups = BTreeMap::new();
        for (customer, status) in [(7, 1), (7, 1), (9, 1), (9, 0), (11, 1)] {
            if !filtered || status == 1 {
                *groups.entry(if masked { 7 } else { customer }).or_insert(0) += 1;
            }
        }
        assert_eq!(groups.into_iter().collect::<Vec<_>>(), expected, "{ops:?}");
    }
}

#[test]
fn grouped_projection_is_bound_by_position_and_switch_is_per_statement() {
    let sql = "select order_key, count(*) as n from orders group by order_key";
    for enabled in [true, false, true] {
        let (ops, reads, _) = drive(sql, enabled, |_| true);
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].allows_dynamic_filters(), enabled);
        assert_eq!(
            ops.iter()
                .any(|op| matches!(op, RelationOperation::Aggregate { .. })),
            enabled,
            "{ops:?}"
        );
        assert_eq!(reads[0].selected_relation().is_some(), enabled);
        if enabled {
            assert_eq!(
                reads[0]
                    .columns()
                    .iter()
                    .map(|c| c.relation_column_index())
                    .collect::<Vec<_>>(),
                [Some(0), Some(1)]
            );
        }
    }
}

#[test]
fn selected_left_join_preserves_nulls_and_the_complete_aggregate() {
    let sql = "select o.order_key, avg(i.order_key) as mean from orders o left join orders i on o.order_key=i.order_key group by o.order_key";
    let (ops, reads, shape) = drive(sql, true, |_| true);
    assert_eq!(reads.len(), 1, "{ops:?} {shape:?}");
    assert!(ops.iter().any(|o|matches!(o,RelationOperation::Join{kind:RelationJoin::Left,outputs,..} if outputs.iter().any(|v|v.value_type.nullable()))),"{ops:?}");
    assert!(
        ops.iter()
            .any(|o| matches!(o, RelationOperation::Aggregate { .. })),
        "{ops:?} {shape:?}"
    );
    assert!(
        reads[0].columns().iter().any(
            |c| c.engine_type().data_type() == &DataType::Float64 && c.engine_type().nullable()
        )
    );
    let (_, reads, shape) = drive(sql, true, |_| false);
    assert_eq!(reads.len(), 2);
    assert!(shape.iter().any(|s| s.starts_with("join")));
}

#[test]
fn duplicate_output_positions_do_not_collapse_by_column_id() {
    let (_, reads, _) = drive(
        "select order_key,order_key as alias_key from orders",
        true,
        |_| true,
    );
    assert_eq!(reads.len(), 1);
    let positions = reads[0]
        .columns()
        .iter()
        .map(|c| c.relation_column_index())
        .collect::<Vec<_>>();
    assert_eq!(positions, [Some(0), Some(1)]);
}

#[test]
fn selected_three_table_join_is_replaced_as_a_chain() {
    let (ops, reads, shape) = drive(
        "select a.order_key from orders a join items b on a.order_key=b.order_key join unrelated c on b.order_key=c.order_key",
        true,
        |_| true,
    );
    assert_eq!(
        ops.iter()
            .filter(|o| matches!(o, RelationOperation::Join { .. }))
            .count(),
        2,
        "{ops:?} {shape:?}"
    );
    assert_eq!(reads.len(), 1);
    assert!(shape.iter().all(|s| !s.starts_with("join")));
}

#[test]
fn top_n_keeps_a_local_ordering_and_declined_filters_block_limits() {
    let (ops, reads, shape) = drive(
        "select order_key from orders order by order_key desc nulls last limit 2",
        true,
        |_| true,
    );
    assert!(ops.iter().any(|op|matches!(op,RelationOperation::TopN{limit:2,ordering} if !ordering[0].ascending&&!ordering[0].nulls_first)),"{ops:?}");
    assert!(reads[0].selected_relation().is_some());
    assert!(shape.iter().any(|s| s.starts_with("topn")), "{shape:?}");
    let (ops, _, _) = drive(
        "select order_key from orders where order_key>3 limit 1",
        true,
        |op| !matches!(op, RelationOperation::Filter(_)),
    );
    assert!(
        ops.iter()
            .any(|o| matches!(o, RelationOperation::Filter(_))),
        "{ops:?}"
    );
    assert!(!ops.iter().any(|o| matches!(o, RelationOperation::Limit(_))));
}

#[test]
fn limit_and_filter_are_offered_in_input_order() {
    for (sql, first_limit) in [
        (
            "select order_key from (select order_key from orders limit 2) t where order_key > 1",
            true,
        ),
        (
            "select order_key from orders where order_key > 1 limit 2",
            false,
        ),
    ] {
        let (operations, reads, _) = drive(sql, true, |_| true);
        assert!(reads[0].selected_relation().is_some(), "{operations:?}");
        // Starting from 1, 2, 3, selecting two before filtering produces
        // only 2. Reversing those operations also produces 3.
        let mut rows = vec![1, 2, 3];
        for op in &operations {
            match op {
                RelationOperation::Filter(_) => rows.retain(|v| *v > 1),
                RelationOperation::Limit(2) => rows.truncate(2),
                _ => {}
            }
        }
        let expected = if first_limit { vec![2] } else { vec![2, 3] };
        assert_eq!(rows, expected, "{operations:?}");
        assert!(
            operations
                .iter()
                .any(|op| matches!(op, RelationOperation::Limit(2))),
            "{operations:?}"
        );
    }
}

#[test]
fn accepting_just_the_join_keeps_aggregation_in_the_engine() {
    let (ops, reads, shape) = drive(
        "select o.order_key, count(i.order_key) from orders o left join items i on o.order_key=i.order_key group by o.order_key",
        true,
        |op| !matches!(op, RelationOperation::Aggregate { .. }),
    );
    assert_eq!(reads.len(), 1, "{ops:?} {shape:?}");
    assert!(
        shape.iter().any(|s| s.starts_with("aggregate")),
        "{shape:?}"
    );
    assert!(!shape.iter().any(|s| s.starts_with("join")), "{shape:?}");
}

fn mapped_step(sql: &str) -> SqlCompilation {
    let mut seed = query(sql);
    seed.session
        .optimizer_settings
        .disabled_rules
        .retain(|rule| rule != "FoldConstant");
    let catalog = catalog_step(seed);
    let answers = catalog_facts_with(&catalog, |need| {
        let columns = [
            ("exact_amount", DataType::Decimal128(18, 0)),
            ("rounded_amount", DataType::Decimal128(18, 0)),
            ("converted_date", DataType::Date32),
            ("region", DataType::Utf8),
        ]
        .into_iter()
        .map(
            |(name, data_type)| novarocks_catalog_types::schema::ColumnDef {
                name: name.into(),
                data_type,
                nullable: true,
                write_default: None,
                logical_type: None,
            },
        )
        .collect();
        let mut table = resolved_with_columns(need, columns);
        let ScanSource::Sql(source) = &mut table.planner.source;
        source.pushdown = RelationPushdown::Unary;
        table
    });
    incomplete(SqlCompiler::finish(catalog, answers, &SqlCompileControl::unbounded()).unwrap())
}

#[test]
fn equal_public_types_do_not_force_the_same_filter_decision() {
    // The connector can make different decisions for two equal public
    // types. The second conjunct must survive in the local scan.
    let step = mapped_step(
        "select exact_amount as a, rounded_amount as b from orders where exact_amount is not null and rounded_amount is not null limit 2",
    );
    let SqlNeedBatch::ConnectorRelations(needs) = step.needs() else {
        panic!("expected relation batch {:?}", step.needs())
    };
    let mut checked = false;
    let answers = needs
        .iter()
        .map(|need| {
            let guarantee = match &need.request {
                RelationRequest::Base { read, .. } => {
                    assert_eq!(read.columns()[0].name(), "exact_amount");
                    assert_eq!(read.columns()[1].name(), "rounded_amount");
                    assert_eq!(
                        read.columns()[0].engine_type(),
                        read.columns()[1].engine_type()
                    );
                    Some(RelationGuarantee::Exact)
                }
                RelationRequest::Apply { proposal, .. } => match &proposal.operation {
                    RelationOperation::Filter(items) => {
                        assert_eq!(items.len(), 2);
                        checked = true;
                        let decisions = items
                            .iter()
                            .map(|item| {
                                let RelationScalar::IsNull {
                                    value,
                                    negated: true,
                                } = &item.expression
                                else {
                                    panic!("{item:?}")
                                };
                                match value.expression {
                                    RelationScalar::Input {
                                        side: 0,
                                        position: 0,
                                    } => RelationPredicate::Exact,
                                    RelationScalar::Input {
                                        side: 0,
                                        position: 1,
                                    } => RelationPredicate::Declined,
                                    _ => panic!("unexpected field"),
                                }
                            })
                            .collect();
                        Some(RelationGuarantee::Filter(decisions))
                    }
                    _ => None,
                },
            };
            ConnectorRelationFact {
                statistics: Default::default(),
                discrete_predicates: None,
                id: need.id,
                guarantee,
                estimate: Default::default(),
            }
        })
        .collect();
    assert!(checked);
    let reads = incomplete(
        SqlCompiler::finish(
            step,
            SqlFactBatch::ConnectorRelations(answers),
            &SqlCompileControl::unbounded(),
        )
        .unwrap(),
    );
    let completed = answer_connector(reads).into_complete().unwrap();
    assert!(completed.plan().fragments().values().any(|fragment| {
        fragment.nodes().values().any(
            |node| matches!(&node.kind, NodeKind::Scan { residuals, .. } if residuals.len() == 1),
        )
    }));
}

#[test]
fn rounding_sensitive_equality_blocks_the_whole_disjunction() {
    // The raw pair (12.00, 12.01) becomes (12, 12) after conversion.
    // A remote equality, or pushing just the IS NULL branch, loses it.
    let step = mapped_step(
        "select a,b from (select exact_amount as a, rounded_amount as b from orders) t where a is null or a=b limit 2",
    );
    let (ops, reads, _) = complete(step, |op| !matches!(op, RelationOperation::Filter(_)));
    let mut filters = ops.iter().filter_map(|op| match op {
        RelationOperation::Filter(items) => Some(items.as_slice()),
        _ => None,
    });
    let Some([item]) = filters.next() else {
        panic!("{ops:?}")
    };
    assert!(filters.next().is_none());
    let RelationScalar::Or(left, right) = &item.expression else {
        panic!("{item:?}")
    };
    let arguments = match (&left.expression, &right.expression) {
        (RelationScalar::IsNull { .. }, RelationScalar::Call { arguments, .. })
        | (RelationScalar::Call { arguments, .. }, RelationScalar::IsNull { .. }) => arguments,
        _ => panic!("{item:?}"),
    };
    assert_eq!(arguments.len(), 2);
    assert_eq!(arguments[0].value_type, arguments[1].value_type);
    let mut positions = arguments
        .iter()
        .map(|arg| match arg.expression {
            RelationScalar::Input { side: 0, position } => position,
            _ => panic!("expected an input column"),
        })
        .collect::<Vec<_>>();
    positions.sort_unstable();
    assert_eq!(positions, [0, 1]);
    assert!(
        !ops.iter()
            .any(|op| matches!(op, RelationOperation::Limit(_)))
    );
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].columns().len(), 2);
}

#[test]
fn count_stays_local_when_a_converted_date_can_turn_into_null() {
    let (ops, reads, shape) = complete(
        mapped_step("select count(converted_date) from orders"),
        |op| !matches!(op, RelationOperation::Aggregate { .. }),
    );
    assert!(
        ops.iter()
            .any(|op| matches!(op, RelationOperation::Aggregate { .. })),
        "{ops:?}"
    );
    assert_eq!(reads.len(), 1);
    assert!(reads[0].columns()[0].engine_type().nullable());
    assert!(
        shape.iter().any(|s| s.starts_with("aggregate")),
        "{shape:?}"
    );
}

#[test]
fn mysql_constants_reach_the_dialect_with_their_bound_types() {
    for (predicate, expected) in [
        (
            "converted_date = DATE '2024-02-29'",
            RelationValue::Date(19782),
        ),
        (
            "exact_amount = DECIMAL '12'",
            RelationValue::Decimal("12".into()),
        ),
        ("region = 'West'", RelationValue::Text("West".into())),
    ] {
        let step = mapped_step(&format!("select region from orders where {predicate}"));
        let (ops, _, _) = complete(step, |_| true);
        assert!(
            ops.iter().any(|op| {
                let RelationOperation::Filter(parts) = op else {
                    return false;
                };
                parts.iter().any(|part| match &part.expression {
                    RelationScalar::Call { arguments, .. } => arguments
                        .iter()
                        .any(|e| e.expression == RelationScalar::Literal(expected.clone())),
                    RelationScalar::Equal(l, r) => [l, r]
                        .iter()
                        .any(|e| e.expression == RelationScalar::Literal(expected.clone())),
                    _ => false,
                })
            }),
            "{predicate}: {ops:?}"
        );
    }
}
