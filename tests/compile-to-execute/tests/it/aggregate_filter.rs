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

//! SQL-authored aggregate channels through the frozen package and LocalCompiler.
use crate::programs::{programs_with_catalogue, programs_with_checked_catalogue};
use arrow::datatypes::DataType;
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_expression::StaticExprKind;
use novarocks_expression_types::{RootOrdinal, RootScope};
use novarocks_local_program::{
    DiagnosticSourceNodeId, LocalProgram, ProgramNode, ProgramNodeKind, ProgramRootRef,
};
use novarocks_physical_plan::{
    AggregateCall, AggregatePhase, Distribution, Fragment, FragmentId, NodeKind, PhysicalNode,
    PhysicalPlan, ValueId, ValueOrigin,
};
use novarocks_scalar_types::EvaluationDemand;
use novarocks_sql_testkit::sql_source_in;

fn aggregates(
    plan: &PhysicalPlan,
) -> impl Iterator<Item = (&Fragment, &PhysicalNode, &[AggregateCall])> {
    plan.fragments().values().flat_map(|fragment| {
        fragment.nodes().values().filter_map(move |node| {
            let NodeKind::Aggregate { calls, .. } = &node.kind else {
                return None;
            };
            Some((fragment, node, calls.as_ref()))
        })
    })
}

fn input_value(fragment: &Fragment, node: &PhysicalNode, root: RootOrdinal) -> ValueId {
    let expression = fragment.root_expression(node.id, root).unwrap();
    let Some(value) = expression.kind.input_value() else {
        panic!("expected the root to read the existing input directly");
    };
    value
}

fn source_value(
    plan: &PhysicalPlan,
    mut fragment: FragmentId,
    mut value: ValueId,
) -> (FragmentId, ValueId) {
    while let ValueOrigin::ExchangeImport { edge, source_value } =
        &plan.fragments()[&fragment].values()[&value].origin
    {
        fragment = plan.edges()[edge].source.fragment;
        value = *source_value;
    }
    (fragment, value)
}

fn local_aggregate<'a>(program: &'a LocalProgram, source: &PhysicalNode) -> &'a ProgramNode {
    program
        .graph()
        .nodes()
        .iter()
        .find(|node| {
            node.physical_sources() == [DiagnosticSourceNodeId::new(source.id.get())]
                && matches!(node.kind(), ProgramNodeKind::Aggregate { .. })
        })
        .expect("the original Aggregate lowers to a local Aggregate")
}

fn assert_local_read(
    program: &LocalProgram,
    site: ProgramRootRef,
    demand: EvaluationDemand,
    expected_ordinal: usize,
    expected_type: &DataType,
) {
    let unit = program.unit(site.unit).unwrap();
    let root = unit.root(site.root).unwrap();
    let definition = unit.definitions().node(root.definition).unwrap();
    assert!(matches!(definition.kind(), StaticExprKind::Input));
    assert_eq!(definition.value_type().unwrap().data_type(), expected_type);
    assert_eq!(root.scope, RootScope::Port(0));
    assert_eq!(
        unit.input(root.use_id).unwrap().ordinal,
        u32::try_from(expected_ordinal).unwrap()
    );
    assert_eq!(
        unit.control_flow().uses()[&root.use_id].context.demand,
        demand
    );
}

#[test]
fn grouping_sets_carry_the_three_aggregate_inputs_from_before_repeat() {
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT k, array_agg(k + 1 ORDER BY k + 2 DESC NULLS LAST) FILTER (WHERE k > 0) \
         FROM fixture.source GROUP BY GROUPING SETS ((k), ())",
        DataType::Int64,
    );
    let plan = source.plan();
    let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
    let (fragment, node, call) = aggregates(plan)
        .flat_map(|(fragment, node, calls)| calls.iter().map(move |call| (fragment, node, call)))
        .find(|(_, _, call)| call.binding.phase.consumes_logical_arguments())
        .expect("the ordered aggregate has an update phase");
    let [argument] = call.arguments.as_ref() else {
        panic!("the FILTER is separate from the value argument");
    };
    let [order] = call.order_by.as_ref() else {
        panic!("the ordered call has its original order key");
    };
    let roots = [
        *argument,
        order.expr,
        call.filter_root.expect("the update reads its FILTER"),
    ];
    let values = roots.map(|root| input_value(fragment, node, root));
    assert!(values[0] != values[1] && values[0] != values[2] && values[1] != values[2]);

    let program = &programs[&fragment.id()];
    let ProgramNodeKind::Aggregate {
        input, functions, ..
    } = local_aggregate(program, node).kind()
    else {
        unreachable!();
    };
    let [local] = functions.as_slice() else {
        panic!("one ordered update call");
    };
    let [argument, order] = local.inputs.as_slice() else {
        panic!("the value and ordering channels remain independent of FILTER");
    };
    assert_eq!(local.order.is_asc_order, [false]);
    assert_eq!(local.order.nulls_first, [false]);
    let filter = local.filter_root.expect("the local call has a FILTER site");
    let input_layout = program.graph().nodes()[input.index()].output_layout();
    let input_values = &fragment.nodes()[&node.inputs[0]].output.columns;

    for ((physical_value, local_site), (data_type, demand)) in
        values.into_iter().zip([*argument, *order, filter]).zip([
            (DataType::Int64, EvaluationDemand::Value),
            (DataType::Int64, EvaluationDemand::Value),
            (DataType::Boolean, EvaluationDemand::TruthOnly),
        ])
    {
        let ordinal = input_values
            .iter()
            .position(|value| *value == physical_value)
            .unwrap();
        assert_eq!(input_layout.schema().field(ordinal).data_type(), &data_type);
        assert_local_read(program, local_site, demand, ordinal, &data_type);
        let (producer_fragment, value) = source_value(plan, fragment.id(), physical_value);
        let producer_fragment = &plan.fragments()[&producer_fragment];
        let ValueOrigin::Expr {
            node: producer,
            root,
        } = producer_fragment.values()[&value].origin
        else {
            panic!("the original row expression must already have been evaluated by Project");
        };
        let producer = &producer_fragment.nodes()[&producer];
        let NodeKind::Project { expressions } = &producer.kind else {
            panic!("the original row input is projected");
        };
        assert!(expressions.contains(&(root, value)));
        let repeat = producer_fragment
            .nodes()
            .values()
            .find(|node| matches!(node.kind, NodeKind::Repeat { .. }))
            .expect("the original projection precedes the Repeat in its source fragment");
        let NodeKind::Repeat {
            grouping_values, ..
        } = &repeat.kind
        else {
            unreachable!();
        };
        let repeat_input = &producer_fragment.nodes()[&repeat.inputs[0]];
        assert!(repeat_input.output.columns.contains(&value));
        assert!(repeat.output.columns.contains(&value));
        assert!(!grouping_values.iter().any(|&(key, _)| key == value));
    }
}

#[test]
fn volatile_filters_keep_independent_inputs_and_order_by_uses_the_selected_alias() {
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT k, count(*) FILTER (WHERE random() < 0.5) AS a, \
         count(*) FILTER (WHERE random() < 0.5) AS b \
         FROM fixture.source GROUP BY k ORDER BY a DESC",
        DataType::Int64,
    );
    let plan = source.plan();
    let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
    let mut selected_alias = None;
    let mut updates = 0;
    for (fragment, node, calls) in aggregates(plan) {
        let [first, second] = calls else {
            panic!("two authored volatile occurrences must keep two result values");
        };
        assert_ne!(first.output, second.output);
        if first.binding.phase.produces_final_result() {
            assert!(
                selected_alias
                    .replace((fragment.id(), first.output))
                    .is_none()
            );
        }
        if first.binding.phase.consumes_logical_arguments() {
            updates += 1;
            for call in calls {
                assert!(call.arguments.is_empty());
                assert_eq!(call.binding.logical_argument_count, 0);
            }
            let first = input_value(fragment, node, first.filter_root.unwrap());
            let second = input_value(fragment, node, second.filter_root.unwrap());
            assert_ne!(first, second);
            let program = &programs[&fragment.id()];
            let ProgramNodeKind::Aggregate { functions, .. } =
                local_aggregate(program, node).kind()
            else {
                unreachable!();
            };
            let [first, second] = functions.as_slice() else {
                panic!("two local calls");
            };
            assert_ne!(first.filter_root.unwrap(), second.filter_root.unwrap());
        }
    }
    assert_eq!(updates, 1);
    let alias = selected_alias.expect("the first call produces the output bound by alias a");
    let output = plan.result_port().unwrap();
    assert_eq!(
        source_value(plan, output.fragment, output.fields[1].value),
        alias
    );
    let sort_reads_alias = plan.fragments().values().any(|fragment| {
        fragment.nodes().values().any(|node| {
            let NodeKind::Sort { order_by, .. } = &node.kind else {
                return false;
            };
            order_by.first().is_some_and(|key| {
                source_value(plan, fragment.id(), input_value(fragment, node, key.expr)) == alias
            })
        })
    });
    assert!(sort_reads_alias);
}

#[test]
fn partial_calls_filter_original_rows_and_final_merges_the_matching_states() {
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT count(*) FILTER (WHERE k > 0), sum(k) FILTER (WHERE k <= 0) FROM fixture.source",
        DataType::Int64,
    );
    let plan = source.plan();
    let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
    let [
        (partial_fragment, partial_node, partial),
        (final_fragment, final_node, final_calls),
    ] = {
        let mut phases = aggregates(plan).collect::<Vec<_>>();
        phases.sort_by_key(|(_, _, calls)| calls[0].binding.phase.produces_final_result());
        phases
            .try_into()
            .expect("one Partial and one Final aggregate")
    };
    assert_eq!(partial.len(), 2);
    assert_eq!(final_calls.len(), 2);
    assert_ne!(partial_fragment.id(), final_fragment.id());
    let partial_program = &programs[&partial_fragment.id()];
    let final_program = &programs[&final_fragment.id()];
    let ProgramNodeKind::Aggregate {
        functions: local_partial,
        ..
    } = local_aggregate(partial_program, partial_node).kind()
    else {
        unreachable!();
    };
    let ProgramNodeKind::Aggregate {
        functions: local_final,
        ..
    } = local_aggregate(final_program, final_node).kind()
    else {
        unreachable!();
    };
    for ((update, merge), (local_update, local_merge)) in partial
        .iter()
        .zip(final_calls)
        .zip(local_partial.iter().zip(local_final))
    {
        let AggregatePhase::Partial = update.binding.phase else {
            panic!("the producer consumes original rows");
        };
        assert_eq!(merge.binding.phase, AggregatePhase::Final);
        assert!(update.filter_root.is_some());
        assert!(local_update.filter_root.is_some());
        assert!(merge.filter_root.is_none());
        assert!(local_merge.filter_root.is_none());
        assert!(!local_update.input_is_intermediate);
        assert!(local_merge.input_is_intermediate);
        let [state] = merge.arguments.as_ref() else {
            panic!("the merge consumes one already filtered state");
        };
        let imported = input_value(final_fragment, final_node, *state);
        assert_eq!(
            source_value(plan, final_fragment.id(), imported),
            (partial_fragment.id(), update.output)
        );
    }
    assert_ne!(partial[0].output, partial[1].output);
}

#[test]
fn filtered_distinct_and_its_sibling_update_after_a_single_gather() {
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT k % 2, count(DISTINCT k) FILTER (WHERE k > 0), sum(k) \
         FROM fixture.source GROUP BY k % 2",
        DataType::Int64,
    );
    let plan = source.plan();
    let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
    let nodes = aggregates(plan).collect::<Vec<_>>();
    let [(fragment, node, [distinct, sibling])] = nodes.as_slice() else {
        panic!("the filtered DISTINCT and its sibling share one Single aggregate");
    };
    assert_eq!(distinct.binding.phase, AggregatePhase::Single);
    assert_eq!(sibling.binding.phase, AggregatePhase::Single);
    assert!(distinct.distinct);
    assert!(distinct.filter_root.is_some());
    assert!(sibling.filter_root.is_none());
    assert_eq!(
        node.required_inputs[0].distribution,
        Distribution::Singleton
    );
    let mut input = &fragment.nodes()[&node.inputs[0]];
    while matches!(input.kind, NodeKind::Project { .. }) {
        let [child] = input.inputs.as_ref() else {
            panic!("the aggregate's input Project is unary");
        };
        input = &fragment.nodes()[child];
    }
    let NodeKind::ExchangeSource { edge, .. } = &input.kind else {
        panic!("the Single aggregate receives a gathered distributed input");
    };
    let edge = &plan.edges()[edge];
    assert_eq!(edge.partitioning.destination, Distribution::Singleton);
    let producer = &plan.fragments()[&edge.source.fragment];
    assert_eq!(
        producer.nodes()[&producer.root()]
            .output_properties
            .distribution,
        Distribution::Unconstrained,
    );
    let ProgramNodeKind::Aggregate { functions, .. } =
        local_aggregate(&programs[&fragment.id()], node).kind()
    else {
        unreachable!();
    };
    assert!(functions[0].filter_root.is_some());
    assert!(functions[0].order.is_distinct);
    assert!(functions[1].filter_root.is_none());
}

#[test]
fn single_only_aggregate_keeps_original_update_channels_with_a_mergeable_peer() {
    use novarocks_local_program::{ProgramCallSite, ProgramStateTemplate};

    let source = sql_source_in(
        crate::fixtures::product_functions(),
        r#"SELECT approx_distinct(k),
                "listagg"(DISTINCT CAST(k AS VARCHAR), '|', true, '...', false ORDER BY '|'),
                approx_percentile(k, DOUBLE '0.5'), max(k, BIGINT '2') FROM fixture.source"#,
        DataType::Int64,
    );
    let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
    let nodes = aggregates(source.plan()).collect::<Vec<_>>();
    let [(fragment, node, calls)] = nodes.as_slice() else {
        panic!("expected one Single aggregate");
    };
    let program = &programs[&fragment.id()];
    let local = local_aggregate(program, node);
    assert_eq!(calls.len(), 4);
    for (call, physical) in calls.iter().enumerate() {
        assert_eq!(physical.binding.phase, AggregatePhase::Single);
        let site = ProgramCallSite::Aggregate {
            node: local.local_id(),
            call: u32::try_from(call).unwrap(),
        };
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
        else {
            panic!("missing prepared aggregate");
        };
        assert_eq!(
            kernel.local_stages().is_some(),
            physical.binding.function.function_id.as_str()
                == "builtin.aggregate/approx_distinct/v1",
        );
    }
}

#[test]
fn bitwise_and_checksum_preserve_the_installed_overload_across_filtered_stages() {
    check_filtered_stages(
        "SELECT bitwise_and_agg(k), bitwise_or_agg(k ORDER BY k DESC),
                bitwise_xor_agg(k), checksum(k) FILTER (WHERE k > 0)
         FROM fixture.source",
        4,
        "builtin.aggregate/checksum/v1",
    );
}

#[test]
fn numeric_histogram_keeps_all_four_installed_overloads_across_filtered_stages() {
    check_filtered_stages(
        "SELECT numeric_histogram(2, CAST(k AS REAL)) FILTER (WHERE k > 0),
                numeric_histogram(2, CAST(k AS REAL), 0.5e0) FILTER (WHERE k > 0),
                numeric_histogram(2, CAST(k AS DOUBLE)) FILTER (WHERE k > 0),
                numeric_histogram(2, CAST(k AS DOUBLE), 0.5e0 ORDER BY k DESC) FILTER (WHERE k > 0)
         FROM fixture.source",
        4,
        "builtin.aggregate/numeric_histogram/v1",
    );
}

#[test]
fn statistical_aggregates_preserve_eleven_keys_across_filtered_stages() {
    check_filtered_stages(
        "SELECT geometric_mean(k ORDER BY k DESC), geometric_mean(r), geometric_mean(d),
            skewness(k), skewness(d), kurtosis(k), kurtosis(d),
            regr_slope(r,r) FILTER (WHERE k > 0), regr_slope(d,d) FILTER (WHERE k > 0),
            regr_intercept(r,r), regr_intercept(d,d)
         FROM (SELECT k, CAST(k AS REAL) AS r, CAST(k AS DOUBLE) AS d FROM fixture.source) t",
        11,
        "builtin.aggregate/regr_slope/v1",
    );
}

#[test]
fn map_aggregates_keep_checked_stages_only_for_unordered_calls() {
    check_filtered_stages(
        "SELECT histogram(k ORDER BY k DESC), map_union(MAP(ARRAY[k],ARRAY[k]) ORDER BY k),
            multimap_agg(k,k) FILTER (WHERE k > 0) FROM fixture.source",
        3,
        "builtin.aggregate/multimap_agg/v1",
    );
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT count(DISTINCT k), multimap_agg(k,k ORDER BY k) FROM fixture.source",
        DataType::Int64,
    );
    let programs = programs_with_checked_catalogue(&source, &installed_builtin_owner_catalogue());
    let nodes = aggregates(source.plan()).collect::<Vec<_>>();
    let [(fragment, node, [_, multi])] = nodes.as_slice() else {
        panic!("ordered multimap cannot concatenate independently sorted partials");
    };
    assert_eq!(multi.binding.phase, AggregatePhase::Single);
    assert!(matches!(
        local_aggregate(&programs[&fragment.id()], node).kind(),
        ProgramNodeKind::Aggregate { .. }
    ));
}

#[test]
fn reduce_agg_preserves_both_bodies_and_state_across_filtered_stages() {
    check_filtered_stages(
        "SELECT reduce_agg(k, BIGINT '0', (s,v)->s+v*v, (a,b)->a+b ORDER BY k DESC)
         FILTER (WHERE k>0) FROM fixture.source",
        1,
        "builtin.aggregate/reduce_agg/v1",
    );
}

#[test]
fn reduce_agg_window_and_distinct_peer_keep_both_bodies() {
    for sql in [
        "SELECT count(DISTINCT k), reduce_agg(k,BIGINT '0',(s,v)->s+v,(a,b)->a+b) FROM fixture.source",
        "SELECT reduce_agg(k,BIGINT '0',(s,v)->s+v,(a,b)->a+b ORDER BY k DESC) OVER(ORDER BY k) FROM fixture.source",
        "SELECT reduce_agg(k,CAST('' AS VARCHAR),(s,v)->CAST(v AS VARCHAR),(a,b)->a) OVER() FROM fixture.source",
    ] {
        let source = sql_source_in(crate::fixtures::product_functions(), sql, DataType::Int64);
        let programs =
            programs_with_checked_catalogue(&source, &installed_builtin_owner_catalogue());
        assert!(!programs.is_empty());
    }
}

fn check_filtered_stages(sql: &str, expected: usize, filtered: &str) {
    use novarocks_functions::AggregateKernelPhase;
    use novarocks_local_program::{ProgramCallSite, ProgramStateTemplate};

    let catalogue = installed_builtin_owner_catalogue();
    let source = sql_source_in(crate::fixtures::product_functions(), sql, DataType::Int64);
    let programs = programs_with_checked_catalogue(&source, &catalogue);
    let mut phases = aggregates(source.plan()).collect::<Vec<_>>();
    phases.sort_by_key(|(_, _, calls)| calls[0].binding.phase.produces_final_result());
    let [(producer, _, partial), (consumer, _, merge)] = phases.as_slice() else {
        panic!("expected Partial and Final stages after removing argument ordering");
    };
    assert_ne!(producer.id(), consumer.id());
    assert_eq!(partial.len(), expected);
    assert_eq!(merge.len(), expected);
    let identities = partial
        .iter()
        .map(|call| {
            (
                &call.binding.function.function_id,
                &call.binding.function.overload,
            )
        })
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(identities.len(), expected);
    for (fragment, node, calls) in &phases {
        let program = &programs[&fragment.id()];
        let local = local_aggregate(program, node);
        for (ordinal, call) in calls.iter().enumerate() {
            let binding = &call.binding.function;
            let installed = catalogue
                .installed_overload_observed(
                    &binding.function_id,
                    binding.kind,
                    &binding.overload,
                    &novarocks_sql::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            let installation = installed.checked_installation().unwrap().identity();
            let site = ProgramCallSite::Aggregate {
                node: local.local_id(),
                call: u32::try_from(ordinal).unwrap(),
            };
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
            else {
                panic!("missing checked aggregate preparation")
            };
            let contract = kernel.contract();
            assert_eq!(
                contract.call().selected().overload,
                installation.implementation.overload
            );
            assert_eq!(
                Some(contract.state_format()),
                installation.aggregate_state_format.as_ref()
            );
            assert_eq!(
                contract.state_format(),
                &call.binding.merge_state.as_ref().unwrap().state_format
            );
            assert!(contract.order_keys().is_empty());
            if binding.function_id.as_str() == "builtin.aggregate/reduce_agg/v1" {
                assert_eq!(contract.logical_argument_types().len(), 2);
                assert_eq!(contract.call().logical_argument_count(), 4);
                let ProgramNodeKind::Aggregate { functions, .. } = local.kind() else {
                    unreachable!()
                };
                let physical = &functions[ordinal];
                assert_eq!(physical.callbacks.len(), 2);
                assert_eq!(
                    physical.inputs.len(),
                    if fragment.id() == producer.id() { 2 } else { 1 }
                );
                for (i, site) in physical.callbacks.iter().enumerate() {
                    assert_eq!(
                        program
                            .unit(site.unit)
                            .unwrap()
                            .root(site.root)
                            .unwrap()
                            .scope,
                        novarocks_expression_types::RootScope::AggregateCallback(2 + i as u32)
                    );
                }
            }
            if fragment.id() == producer.id() {
                assert_eq!(contract.phase(), AggregateKernelPhase::Partial);
                assert_eq!(
                    call.filter_root.is_some(),
                    binding.function_id.as_str() == filtered
                );
            } else {
                assert_eq!(contract.phase(), AggregateKernelPhase::Final);
                assert!(call.filter_root.is_none());
                let state = input_value(fragment, node, call.arguments[0]);
                let origin = source_value(source.plan(), fragment.id(), state);
                let update = partial
                    .iter()
                    .find(|p| (producer.id(), p.output) == origin)
                    .unwrap();
                assert_eq!(update.binding.function.overload, binding.overload);
                assert_eq!(update.binding.function.function_id, binding.function_id);
            }
        }
    }
}

#[test]
fn approx_distinct_final_consumes_multiple_nonempty_filtered_partial_states() {
    assert_approx_distinct_multiple_filtered_partials(false);
}

#[test]
fn approx_distinct_fixed_accuracy_consumes_multiple_nonempty_filtered_partial_states() {
    assert_approx_distinct_multiple_filtered_partials(true);
}

fn assert_approx_distinct_multiple_filtered_partials(explicit_accuracy: bool) {
    use arrow::array::{Array, ArrayRef, BinaryArray, Float64Array, Int64Array};
    use novarocks_functions::{
        AggregateKernelPhase, AggregateStateColumn, EvaluatedArgument, KernelEvaluationControl,
        KernelFailure, SelectedAggregateMergeInput, SelectedAggregateUpdateInput, Selection,
        UnaccountedAggregateStateAllocator,
    };
    use novarocks_local_program::{ProgramCallSite, ProgramStateTemplate};
    use std::{num::NonZeroUsize, sync::Arc, time::Duration};

    struct Control;
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("aggregate state transfer never waits");
        }
    }

    let arguments = if explicit_accuracy { "k, 2.3E-2" } else { "k" };
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        &format!("SELECT approx_distinct({arguments}) FILTER (WHERE k > 0) FROM fixture.source"),
        DataType::Int64,
    );
    let plan = source.plan();
    let functions = installed_builtin_owner_catalogue();
    let programs = programs_with_checked_catalogue(&source, &functions);
    let mut nodes = aggregates(plan).collect::<Vec<_>>();
    nodes.sort_by_key(|(_, _, calls)| calls[0].binding.phase.produces_final_result());
    let [
        (producer, update, [partial]),
        (consumer, merge, [final_call]),
    ] = nodes.as_slice()
    else {
        panic!("one Partial and one Final HLL call");
    };
    assert!(matches!(partial.binding.phase, AggregatePhase::Partial));
    assert!(matches!(final_call.binding.phase, AggregatePhase::Final));
    let partial_state = partial.binding.merge_state.as_ref().unwrap();
    let final_state = final_call.binding.merge_state.as_ref().unwrap();
    assert_eq!(
        partial_state.state_format.as_str(),
        "novarocks/approx_distinct/hll-xxhash64-parameterized-v2"
    );
    assert_eq!(final_state.state_format, partial_state.state_format);
    let entry = functions
        .installed_overload_observed(
            &partial.binding.function.function_id,
            partial.binding.function.kind,
            &partial.binding.function.overload,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    let installed = entry.checked_installation().unwrap().identity();
    assert_eq!(
        installed.aggregate_state_format.as_ref().unwrap(),
        &partial_state.state_format
    );
    assert!(partial.filter_root.is_some());
    assert!(final_call.filter_root.is_none());
    let imported = input_value(consumer, merge, final_call.arguments[0]);
    assert_eq!(
        source_value(plan, consumer.id(), imported),
        (producer.id(), partial.output)
    );

    let handle = |program: &LocalProgram, node: &PhysicalNode| {
        let node = local_aggregate(program, node).local_id();
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) =
            program.state_template(ProgramCallSite::Aggregate { node, call: 0 })
        else {
            panic!("compiled approximate aggregate handle");
        };
        kernel.clone()
    };
    let update = handle(&programs[&producer.id()], update);
    let merge = handle(&programs[&consumer.id()], merge);
    assert_eq!(update.contract().phase(), AggregateKernelPhase::Partial);
    assert_eq!(merge.contract().phase(), AggregateKernelPhase::Final);
    for handle in [&update, &merge] {
        assert_eq!(
            handle.contract().state_format(),
            &partial_state.state_format
        );
        assert_eq!(
            handle.contract().call().selected().overload,
            installed.implementation.overload
        );
    }
    let mut payloads = Vec::new();
    for values in [[1, -100, 2], [3, -200, 4]] {
        let mut states = AggregateStateColumn::try_new(
            update.clone(),
            Arc::new(UnaccountedAggregateStateAllocator),
            NonZeroUsize::MIN,
        )
        .unwrap();
        states.push(&Control).unwrap();
        let values: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let accuracy: ArrayRef = Arc::new(Float64Array::from(vec![0.023; 3]));
        let sources = [
            EvaluatedArgument::Column(&values),
            EvaluatedArgument::Column(&accuracy),
        ];
        let arguments = &sources[..1 + usize::from(explicit_accuracy)];
        let selected = Selection::try_sparse(3, &[0, 2]).unwrap();
        let input = SelectedAggregateUpdateInput::try_new(
            update.contract(),
            selected,
            arguments,
            &[],
            &Control,
        )
        .unwrap();
        states
            .prepare_update_batch(&[0, 0], input, &Control)
            .unwrap()
            .run(&Control)
            .unwrap();
        let state = states.emit(&[0], 1, &Control).unwrap();
        assert!(!state.is_null(0));
        payloads.push(
            state
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0)
                .to_vec(),
        );
    }
    assert_ne!(payloads[0], payloads[1]);
    let states: ArrayRef = Arc::new(BinaryArray::from_iter_values(payloads.iter()));
    let mut final_states = AggregateStateColumn::try_new(
        merge.clone(),
        Arc::new(UnaccountedAggregateStateAllocator),
        NonZeroUsize::MIN,
    )
    .unwrap();
    final_states.push(&Control).unwrap();
    let input = SelectedAggregateMergeInput::try_new(
        merge.contract(),
        Selection::all(2),
        EvaluatedArgument::Column(&states),
        &Control,
    )
    .unwrap();
    final_states
        .prepare_merge_batch(&[0, 0], input, &Control)
        .unwrap()
        .run(&Control)
        .unwrap();
    let result = final_states.emit(&[0], 1, &Control).unwrap();
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        4
    );
}

#[test]
fn approx_distinct_explicit_precision_requires_the_original_fixed_value_for_both_splits() {
    use novarocks_local_program::{ProgramCallSite, ProgramStateTemplate};

    for (expression, distributed) in [
        ("2.3E-2", true),
        ("DOUBLE '0.023'", false),
        ("CAST(k AS DOUBLE)", false),
        ("DOUBLE '-1'", false),
        ("CAST(NULL AS DOUBLE)", false),
    ] {
        let sql = format!(
            "SELECT approx_distinct(k, {expression}) FILTER (WHERE k > 0) FROM fixture.source"
        );
        let source = sql_source_in(crate::fixtures::product_functions(), &sql, DataType::Int64);
        let programs =
            programs_with_checked_catalogue(&source, &installed_builtin_owner_catalogue());
        let nodes = aggregates(source.plan()).collect::<Vec<_>>();
        if distributed {
            assert_eq!(nodes.len(), 2, "{sql}");
            assert!(
                nodes.iter().any(|(_, _, calls)| {
                    matches!(calls[0].binding.phase, AggregatePhase::Partial)
                }),
                "{sql}"
            );
            assert!(
                nodes.iter().any(|(_, _, calls)| {
                    matches!(calls[0].binding.phase, AggregatePhase::Final)
                }),
                "{sql}"
            );
        } else {
            let [(fragment, node, [call])] = nodes.as_slice() else {
                panic!("expected one Single aggregate for {sql}");
            };
            assert_eq!(call.binding.phase, AggregatePhase::Single, "{sql}");
            let program = &programs[&fragment.id()];
            let node = local_aggregate(program, node).local_id();
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) =
                program.state_template(ProgramCallSite::Aggregate { node, call: 0 })
            else {
                panic!("expected prepared Single aggregate for {sql}");
            };
            assert_eq!(
                kernel.contract().phase(),
                novarocks_functions::AggregateKernelPhase::Single
            );
            assert!(kernel.local_stages().is_none(), "{sql}");
        }
    }
}

#[test]
fn dynamic_approx_distinct_keeps_a_distinct_peer_in_single_execution() {
    for (group_column, group_by) in [("", ""), ("k % 2, ", " GROUP BY k % 2")] {
        let sql = format!(
            "SELECT {group_column}count(DISTINCT k), approx_distinct(k, CAST(k AS DOUBLE)) FROM fixture.source{group_by}"
        );
        let source = sql_source_in(crate::fixtures::product_functions(), &sql, DataType::Int64);
        let programs = programs_with_catalogue(&source, &installed_builtin_owner_catalogue());
        let nodes = aggregates(source.plan()).collect::<Vec<_>>();
        let [(fragment, node, [_, approximate])] = nodes.as_slice() else {
            panic!("expected one Single aggregate with two calls for {sql}");
        };
        assert_eq!(approximate.binding.phase, AggregatePhase::Single, "{sql}");
        assert!(matches!(
            local_aggregate(&programs[&fragment.id()], node).kind(),
            ProgramNodeKind::Aggregate { .. }
        ));
    }
}

#[test]
fn aggregate_package_preserves_long_overload_and_original_zip_binding() {
    use arrow::datatypes::Field;
    use novarocks_plan_codec::{
        physical_package_v2::{
            decode_fragment_package, encode_fragment_package, testkit::decode_limits,
        },
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    use novarocks_sql_testkit::packages::source_packages_with_declared_read_fields;
    use prost::Message;
    let control = novarocks_functions::binding_test_control();
    let model = FragmentDecodeResourceModel::try_new(control).unwrap();
    let fields = [Field::new("k", DataType::Int64, false)];
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT count(k) FROM fixture.source",
        DataType::Int64,
    );
    let long = novarocks_functions::aggregate_overload_id(
        "count",
        &format!("({})->i64", "x".repeat(1025)),
    )
    .unwrap();
    let mut seen = false;
    for package in source_packages_with_declared_read_fields(&source, &fields).into_values() {
        let mut wire = encode_fragment_package(&package, control).unwrap();
        let Some(entry) = wire
            .function_bindings
            .iter_mut()
            .find(|def| def.function_id == "builtin.aggregate/count/v1")
        else {
            continue;
        };
        // A well-formed but uninstalled identity only exercises the neutral carrier.
        entry.overload_id = long.as_str().to_owned();
        let decoded =
            decode_fragment_package(&wire.encode_to_vec(), &model, &decode_limits(), control)
                .unwrap();
        for node in decoded.fragment().nodes().values() {
            if let NodeKind::Aggregate { calls, .. } = &node.kind {
                for call in calls.iter() {
                    assert_eq!(&call.binding.function.overload, &long);
                    seen = true;
                }
            }
        }
        assert_eq!(
            encode_fragment_package(&decoded, control)
                .unwrap()
                .encode_to_vec(),
            wire.encode_to_vec()
        );
    }
    assert!(seen);
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT zip(ARRAY[k],ARRAY[k],ARRAY[k],ARRAY[k],ARRAY[k]) FROM fixture.source",
        DataType::Int64,
    );
    let mut seen = false;
    crate::fixtures::compile_sql_package_roundtrip(&source, &fields, |decoded| {
        let wire = encode_fragment_package(decoded, control).unwrap();
        for entry in wire
            .function_bindings
            .iter()
            .filter(|def| def.function_id == "builtin.scalar/zip/v1")
        {
            assert_eq!(
                entry.overload_id,
                "builtin.scalar/zip/(list<any<T1>>,list<any<T2>>,list<any<T3>>,list<any<T4>>,list<any<T5>>)->list<row<any<T1>,any<T2>,any<T3>,any<T4>,any<T5>>>"
            );
            seen = true;
        }
    });
    assert!(seen);
}
