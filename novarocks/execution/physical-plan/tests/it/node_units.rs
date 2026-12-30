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

use arrow_schema::DataType;
use novarocks_expression_types::{ExprKind, ExprPort, RootScope};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _phase: CompilePhase, _units: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn boolean(nullable: bool) -> ValueType {
    ValueType::new(DataType::Boolean, nullable)
}
fn finish(builder: FragmentBuilder, node: NodeId) -> Result<Fragment, ValidationErrors> {
    builder.finish_definition(
        node,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        StagePlacementPolicy::Singleton,
    )
}
fn source(builder: &mut FragmentBuilder, node: NodeId, types: &[ValueType]) -> Vec<ValueId> {
    let values = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    // This contract fixture is an empty relation with its actual typed output.
    builder
        .add_values(node, Box::default(), values.clone().into_boxed_slice())
        .unwrap();
    values
}
fn install(builder: &mut FragmentBuilder, node: NodeId, ports: Vec<ExprPort>) {
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let sealed = draft.seal(ports, &mut work).unwrap();
    let unit = sealed.finish(BTreeMap::new(), &mut work).unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
}
fn filter(demand: EvaluationDemand, scope: RootScope) -> (FragmentBuilder, NodeId, ValueId) {
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let source_node = builder.reserve_node_id().unwrap();
    let value = source(&mut builder, source_node, &[boolean(false)])[0];
    let node = builder.reserve_node_id().unwrap();
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::input(value))
        .unwrap();
    let root = draft.root(definition, demand, scope).unwrap();
    builder
        .add_filter(node, source_node, Box::new([root]))
        .unwrap();
    (builder, node, value)
}
fn rejects_with(builder: FragmentBuilder, node: NodeId, message: &str) {
    let errors = finish(builder, node).unwrap_err();
    assert!(
        errors
            .errors()
            .iter()
            .any(|error| error.message().contains(message)),
        "{errors}"
    );
}
#[test]
fn filter_unit_keeps_exact_input_root_and_full_type() {
    let (mut builder, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    let fragment = finish(builder, node).unwrap();
    let unit = fragment.unit(node).unwrap();
    assert_eq!(unit.roots().len(), 1);
    assert_eq!(unit.root_use_ids().len(), 1);
    assert_eq!(unit.ports()[0].values[0].1, boolean(false));
}
#[test]
fn fragment_rejects_value_demand_for_filter_truth_field() {
    let (mut builder, node, _) = filter(EvaluationDemand::Value, RootScope::Port(0));
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    rejects_with(builder, node, "demand or scope");
}
#[test]
fn fragment_rejects_all_ports_for_one_input_filter_field() {
    let (mut builder, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::AllPorts);
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    rejects_with(builder, node, "demand or scope");
}
#[test]
fn fragment_rejects_valid_unit_with_extra_input_port() {
    let (mut builder, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let mut ports = builder.node_ports(node).unwrap();
    ports.push(ExprPort {
        values: Box::default(),
    });
    install(&mut builder, node, ports);
    rejects_with(builder, node, "inputs of the node's expressions");
}
#[test]
fn fragment_rejects_valid_unit_reading_a_different_input_value() {
    let (mut builder, node, value) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    // Construct a different valid unit, whose own declaration and definition
    // agree. Only the fragment can reject its disagreement with the real child.
    drop(builder.take_unit_builder(node).unwrap());
    let foreign = ValueId::new(value.get() + 100);
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::input(foreign))
        .unwrap();
    draft
        .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    install(
        &mut builder,
        node,
        vec![ExprPort {
            values: Box::new([(foreign, boolean(false))]),
        }],
    );
    rejects_with(builder, node, "exact ordered input value/type");
}
#[test]
fn fragment_rejects_root_not_referenced_by_any_node_field() {
    let (mut builder, node, value) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::input(value))
        .unwrap();
    draft
        .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    rejects_with(builder, node, "exactly cover");
}
#[test]
fn finishing_cannot_discard_an_unsealed_draft() {
    let (builder, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    rejects_with(builder, node, "has not been sealed and installed");
}
#[test]
fn fragment_rejects_missing_unit_after_draft_is_taken() {
    let (mut builder, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    drop(builder.take_unit_builder(node).unwrap());
    rejects_with(builder, node, "requires an installed unit");
}
#[test]
fn units_in_different_nodes_keep_independent_dense_definition_ids() {
    let (mut builder, first, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let ports = builder.node_ports(first).unwrap();
    install(&mut builder, first, ports);
    let second = builder.reserve_node_id().unwrap();
    let input_value = builder.construction_node(first).unwrap().output.columns[0];
    let draft = builder.unit(second).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::input(input_value))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    builder.add_filter(second, first, Box::new([root])).unwrap();
    let ports = builder.node_ports(second).unwrap();
    install(&mut builder, second, ports);
    let fragment = finish(builder, second).unwrap();
    let a = fragment.unit(first).unwrap();
    let b = fragment.unit(second).unwrap();
    assert_eq!(a.definitions()[0].id, b.definitions()[0].id);
    assert!(!std::ptr::eq(a, b));
    assert_eq!(
        fragment.root_expression(first, root).unwrap().ty,
        boolean(false)
    );
    assert_eq!(
        fragment.root_expression(second, root).unwrap().ty,
        boolean(false)
    );
}

fn window_fragment(count: u32) -> Fragment {
    use novarocks_expression_types::BoundFunction;
    use novarocks_scalar_types::{FunctionId, FunctionOverloadId, TypedFactSlice};
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let input = builder.reserve_node_id().unwrap();
    source(&mut builder, input, &[]);
    let node = builder.reserve_node_id().unwrap();
    let result = ValueType::new(DataType::Int64, false);
    let binding = BoundFunction::from_exact_signature(
        FunctionId::try_new("fixture/window/row-number").unwrap(),
        FunctionOverloadId::try_new("fixture/window/exact").unwrap(),
        FunctionKind::Window,
        TypedFactSlice::from_pure_boxed(Box::default()),
        result.clone(),
    );
    let calls = (0..count)
        .map(|ordinal| {
            let output = builder
                .add_value(
                    result.clone(),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal,
                    },
                )
                .unwrap();
            WindowCallSpec {
                binding: binding.clone(),
                distinct: false,
                arguments: Box::default(),
                order_by: Box::default(),
                frame: None,
                ignore_nulls: false,
                aggregate_binding: None,
                output,
            }
        })
        .collect::<Vec<_>>();
    let properties = builder.node_output_properties(input).unwrap().clone();
    let output = calls.iter().map(|call| call.output).collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: node,
            inputs: Box::new([input]),
            required_inputs: Box::new([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: output,
            },
            kind: NodeKind::Window(WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: calls.into_boxed_slice(),
            }),
            expressions: None,
        })
        .unwrap();
    // This is the explicit unpublished stage. Relation claims are installed
    // afterwards; complete fragment/package publication must recheck them.
    builder
        .finish_structure(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            &Control,
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
}
fn window_claim(site: PhysicalCallSite, identity: u32) -> FrozenPhysicalCall {
    use novarocks_scalar_types::{
        ArgumentControl, CallEffects, CallProofScope, FunctionFailureBehavior,
        FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior, FunctionVolatility,
        ObservableEffects, RelationCallId, RelationEffectContext,
    };
    let context = RelationEffectContext::call(RelationCallId::new(identity));
    FrozenPhysicalCall {
        site,
        context,
        materialized_writer_input: None,
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        effects: CallEffects {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::Window,
            instance_state: FunctionInstanceState::WindowPartition,
            observable_effects: ObservableEffects::NONE,
            environment: Box::default(),
            proof_scope: CallProofScope::Relation(context.identity),
        },
    }
}
#[test]
fn zero_argument_window_is_a_real_relation_site_without_a_scalar_unit() {
    let fragment = window_fragment(1);
    assert!(fragment.unit(fragment.root()).is_none());
    let site = PhysicalCallSite::Window {
        node: fragment.root(),
        call: 0,
    };
    let claim = window_claim(site, 0);
    let fragment = fragment.with_calls_observed(vec![claim], &Control).unwrap();
    let binding = fragment.calls().binding(&fragment, site).unwrap();
    assert_eq!(binding.kind(), FunctionKind::Window);
    fragment
        .calls()
        .validate_fragment(&fragment, &Control)
        .unwrap();
}
#[test]
fn window_claim_must_name_its_actual_ordered_call_site() {
    let fragment = window_fragment(1);
    let correct = PhysicalCallSite::Window {
        node: fragment.root(),
        call: 0,
    };
    let claim = window_claim(
        PhysicalCallSite::Window {
            node: fragment.root(),
            call: 1,
        },
        0,
    );
    assert!(
        matches!(fragment.with_calls_observed(vec![claim],&Control),Err(FrozenCallError::MissingSite(site)) if site==correct)
    );
}
#[test]
fn real_window_call_cannot_use_a_materialized_input_role() {
    use novarocks_scalar_types::RelationEffectContext;
    let fragment = window_fragment(1);
    let mut claim = window_claim(
        PhysicalCallSite::Window {
            node: fragment.root(),
            call: 0,
        },
        0,
    );
    claim.context = RelationEffectContext::materialized_input(claim.context.identity.call);
    assert!(matches!(
        fragment.with_calls_observed(vec![claim], &Control),
        Err(FrozenCallError::WrongContext)
    ));
}
#[test]
fn two_real_window_calls_cannot_share_a_relational_identity() {
    let fragment = window_fragment(2);
    let claims = (0..2)
        .map(|call| {
            window_claim(
                PhysicalCallSite::Window {
                    node: fragment.root(),
                    call,
                },
                0,
            )
        })
        .collect();
    assert!(matches!(
        fragment.with_calls_observed(claims, &Control),
        Err(FrozenCallError::DuplicateIdentity)
    ));
}

fn fixture_policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 16_777_216,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 67_108_864,
        max_library_validation_bytes: 67_108_864,
    }
}
fn complete_pure_plan(builder: FragmentBuilder, node: NodeId) -> PhysicalPlan {
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    plan.finish().unwrap()
}
#[test]
fn adjacent_filter_units_bind_their_own_definitions() {
    let (mut builder, first, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let ports = builder.node_ports(first).unwrap();
    install(&mut builder, first, ports);
    let value = builder.construction_node(first).unwrap().output.columns[0];
    let second = builder.reserve_node_id().unwrap();
    let draft = builder.unit(second).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::input(value))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    builder.add_filter(second, first, Box::new([root])).unwrap();
    let ports = builder.node_ports(second).unwrap();
    install(&mut builder, second, ports);
    let plan = complete_pure_plan(builder, second);
    let fragment = &plan.fragments()[&FragmentId::new(0)];
    assert_eq!(fragment.unit(first).unwrap().definitions().len(), 1);
    assert_eq!(fragment.unit(second).unwrap().definitions().len(), 1);
    validate_plan(&plan).unwrap();
    validate_plan_observed(&plan, &Control).unwrap();
}

#[test]
fn local_definition_finish_keeps_the_original_values_placement_proof_gate() {
    let source = novarocks_constant_types::ConstantValue::from_boolean(
        Arc::new(arrow_schema::Field::new("source", DataType::Boolean, false)),
        boolean(false),
        true,
        fixture_policy(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let reference = ConstantReference {
        pool: ConstantPoolId::new(4),
        ordinal: source.ordinal(),
    };
    let mut pools = ConstantPools::empty();
    pools.insert(reference.pool, source.pool().clone()).unwrap();
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let node = builder.reserve_node_id().unwrap();
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(None, boolean(false), ExprKind::Constant(reference))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
        .unwrap();
    let value = builder
        .add_value(
            boolean(false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: Distribution::Unconstrained,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::new([value]),
            },
            kind: NodeKind::Values {
                rows: Box::new([Box::new([root])]),
            },
            expressions: None,
        })
        .unwrap();
    install(&mut builder, node, vec![]);
    rejects_with(
        builder,
        node,
        "VALUES distribution and row multiplicity lack an exact placement proof",
    );
    drop(pools);
}

#[test]
fn window_request_keeps_logical_arguments_separate_from_function_order_channels() {
    use novarocks_expression_types::{BoundFunction, PhysicalCallRequest};
    use novarocks_scalar_types::TypedFactSlice;
    let mut builder = FragmentBuilder::new(FragmentId::new(991));
    let input = builder.reserve_node_id().unwrap();
    let ty = ValueType::new(DataType::Int64, false);
    let inputs = source(&mut builder, input, &[ty.clone(), ty.clone()]);
    let node = builder.reserve_node_id().unwrap();
    let draft = builder.unit(node).unwrap();
    let roots = inputs
        .iter()
        .map(|value| {
            let definition = draft
                .add(None, ty.clone(), ExprKind::input(*value))
                .unwrap();
            draft
                .root(definition, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap()
        })
        .collect::<Vec<_>>();
    let output = builder
        .add_value(
            ty.clone(),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    let binding = BoundFunction::from_exact_signature(
        FunctionId::try_new("fixture/window/ordered-aggregate").unwrap(),
        FunctionOverloadId::try_new("fixture/window/one-logical-one-order").unwrap(),
        FunctionKind::Aggregate,
        TypedFactSlice::from_pure_boxed(Box::new([
            FunctionArgumentType::Value(ty.clone()),
            FunctionArgumentType::Value(ty.clone()),
        ])),
        ty.clone(),
    );
    let aggregate = AggregateBinding {
        function: binding.clone(),
        phase: AggregatePhase::Single,
        logical_argument_count: 1,
        merge_state: None,
    };
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: node,
            inputs: Box::new([input]),
            required_inputs: Box::new([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::new([inputs[0], inputs[1], output]),
            },
            expressions: None,
            kind: NodeKind::Window(WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: Box::new([WindowCallSpec {
                    binding,
                    arguments: Box::new([roots[0]]),
                    order_by: Box::new([SortExpr {
                        expr: roots[1],
                        direction: SortDirection::Ascending,
                        null_ordering: NullOrdering::Last,
                    }]),
                    distinct: false,
                    frame: None,
                    ignore_nulls: false,
                    aggregate_binding: Some(Box::new(aggregate)),
                    output,
                }]),
            }),
        })
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    let fragment = builder
        .finish_structure(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            &Control,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let site = PhysicalCallSite::Window { node, call: 0 };
    let mut claim = window_claim(site, 0);
    claim.effects.argument_control = novarocks_scalar_types::ArgumentControl::Aggregate;
    claim.effects.instance_state = novarocks_scalar_types::FunctionInstanceState::AggregateInstance;
    let fragment = fragment.with_calls_observed(vec![claim], &Control).unwrap();
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();
    let original = PhysicalCallRequest {
        json_path: None,
        arguments: Box::new([
            StaticFunctionArgument::Value {
                value_type: ty.clone(),
                constant: None,
            },
            StaticFunctionArgument::Value {
                value_type: ty,
                constant: None,
            },
        ]),
        logical_argument_count: 1,
        expected_result_type: None,
    };
    fragment
        .clone()
        .with_call_requests_observed(vec![(site, original.clone())], &Control)
        .unwrap();
    for logical_argument_count in [0, 2] {
        let wrong = PhysicalCallRequest {
            json_path: None,
            logical_argument_count,
            ..original.clone()
        };
        assert_eq!(
            fragment
                .clone()
                .with_call_requests_observed(vec![(site, wrong)], &Control)
                .unwrap_err(),
            CallRequestError::InvalidArgumentCount(site)
        );
    }
}

#[test]
fn window_offset_only_pool_is_in_the_complete_plan_constant_closure() {
    let policy = fixture_policy();
    let ty = ValueType::new(DataType::Int64, false);
    let offset = novarocks_constant_types::ConstantValue::from_i64(
        Arc::new(ty.try_to_field("original.window.offset").unwrap()),
        ty,
        1,
        policy,
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let reference = ConstantReference {
        pool: ConstantPoolId::new(u32::MAX),
        ordinal: offset.ordinal(),
    };
    let mut pools = ConstantPools::empty();
    pools.insert(reference.pool, offset.pool().clone()).unwrap();
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let input = builder.reserve_node_id().unwrap();
    source(&mut builder, input, &[]);
    let node = builder.reserve_node_id().unwrap();
    let result = ValueType::new(DataType::Int64, false);
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(None, result.clone(), ExprKind::Constant(reference))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let output = builder
        .add_value(
            result.clone(),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let binding = novarocks_expression_types::BoundFunction::from_exact_signature(
        novarocks_scalar_types::FunctionId::try_new("fixture/window/row-number").unwrap(),
        novarocks_scalar_types::FunctionOverloadId::try_new("fixture/window/exact").unwrap(),
        FunctionKind::Window,
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result,
    );
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([output]),
            },
            kind: NodeKind::Window(WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: Box::from([WindowCallSpec {
                    binding,
                    distinct: false,
                    arguments: Box::default(),
                    order_by: Box::default(),
                    frame: Some(WindowFrame {
                        units: WindowFrameUnits::Rows,
                        start: WindowBound::Preceding(WindowFrameOffset::Count(root)),
                        end: WindowBound::CurrentRow,
                        exclusion: WindowFrameExclusion::NoOthers,
                    }),
                    ignore_nulls: false,
                    aggregate_binding: None,
                    output,
                }]),
            }),
        })
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    let source_fragment = builder
        .finish_structure(
            node,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            &Control,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let site = PhysicalCallSite::Window { node, call: 0 };
    let fragment = source_fragment
        .with_calls_observed(vec![window_claim(site, 0)], &Control)
        .unwrap()
        .with_call_requests_observed(
            vec![(
                site,
                novarocks_expression_types::PhysicalCallRequest {
                    json_path: None,
                    arguments: Box::default(),
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
            )],
            &Control,
        )
        .unwrap();
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();
    assert!(
        matches!(fragment.root_expression(node, root).unwrap().kind, ExprKind::Constant(id) if id == reference)
    );
    assert!(fragment.nodes()[&input].expressions.is_none());
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let local = project_fragment_constants_observed(&pools, &fragment, &mut work).unwrap();
    work.finish().unwrap();
    assert_eq!(
        local.entries().keys().copied().collect::<Vec<_>>(),
        vec![reference.pool]
    );
    assert_eq!(
        local.entries()[&reference.pool].backing_identity(),
        offset.pool().backing_identity()
    );
    let mut plan =
        PlanBuilder::new(PlanVersionId::try_new([19; 16]).unwrap()).with_constant_pools(pools);
    plan.add_fragment(fragment.clone()).unwrap();
    // The distance root is the sole consumer of the original sparse pool.
    let plan = plan.finish_observed(&Control).unwrap();
    let admissions = novarocks_physical_plan::testkit::package::package_admissions(&plan);
    let packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &admissions,
        &Control,
    )
    .unwrap();
    assert_eq!(
        packages[&fragment.id()]
            .constants()
            .entries()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![reference.pool]
    );
    assert_eq!(
        packages[&fragment.id()].constants().entries()[&reference.pool].backing_identity(),
        offset.pool().backing_identity()
    );
}

#[test]
fn definition_source_observes_each_unitless_node_on_the_original_caller_scope() {
    use std::sync::Mutex;
    struct Caller {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        stop: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Caller {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Decode);
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            if let Some((at, _)) = self.stop {
                assert!(trace.len() <= at, "callback after original refusal");
            }
            let at = trace.len();
            trace.push((phase, units));
            match &self.stop {
                Some((stop, cause)) if *stop == at => Err(cause.clone()),
                _ => Ok(()),
            }
        }
    }
    let mut builder = FragmentBuilder::new(FragmentId::new(888));
    let mut root = builder.reserve_node_id().unwrap();
    source(&mut builder, root, &[]);
    for _ in 1..320 {
        let node = builder.reserve_node_id().unwrap();
        builder
            .add_limit(
                node,
                root,
                Some(1),
                0,
                novarocks_physical_plan::LimitPhase::Single,
            )
            .unwrap();
        root = node;
    }
    let fragment = builder
        .finish_definition(
            root,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    assert_eq!(fragment.nodes().len(), 320);
    assert!(fragment.values().is_empty());
    assert!(
        fragment
            .nodes()
            .values()
            .all(|node| node.expressions.is_none())
    );
    let run = |control: &Caller| -> Result<(), CompileControlError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
        let mut captures = 0;
        visit_fragment_definitions_observed::<CompileControlError>(
            &fragment,
            &mut work,
            |_, _| {
                captures += 1;
                Ok(())
            },
        )?;
        assert_eq!(captures, 0);
        // The source owns 320 actual node-presence checks; no emitted
        // definition/callback can fund or observe this otherwise hidden walk.
        work.finish()
    };
    let baseline = Caller {
        trace: Mutex::default(),
        stop: None,
    };
    run(&baseline).unwrap();
    let trace = baseline.trace.into_inner().unwrap();
    assert_eq!(
        trace,
        vec![
            (CompilePhase::Decode, 0),
            (CompilePhase::Decode, 256),
            (CompilePhase::Decode, 64)
        ]
    );
    for at in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let caller = Caller {
                trace: Mutex::default(),
                stop: Some((at, cause.clone())),
            };
            assert_eq!(run(&caller), Err(cause));
            assert_eq!(*caller.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn completed_relation_table_moves_without_copy_and_rechecks_actual_source_and_control() {
    let original = window_fragment(1);
    let site = PhysicalCallSite::Window {
        node: original.root(),
        call: 0,
    };
    let table =
        FrozenFragmentCalls::try_new(&original, vec![window_claim(site, 0)], &Control).unwrap();
    let retained = table.clone();
    let installed = original
        .clone()
        .with_frozen_calls_observed(table, &Control)
        .unwrap();
    assert!(std::ptr::eq(
        installed.calls().entries(),
        retained.entries()
    ));
    assert_eq!(installed.calls().entries().len(), 1);
    let wider = window_fragment(2);
    assert!(matches!(
        wider.with_frozen_calls_observed(retained.clone(), &Control),
        Err(FrozenCallError::MissingSite(PhysicalCallSite::Window {
            call: 1,
            ..
        }))
    ));
    let mut other = FragmentBuilder::new(FragmentId::new(37));
    let root = other.reserve_node_id().unwrap();
    source(&mut other, root, &[]);
    let other = finish(other, root).unwrap();
    assert!(matches!(
        other.with_frozen_calls_observed(retained.clone(), &Control),
        Err(FrozenCallError::WrongFragment)
    ));
    struct Stop(CompileControlError, std::sync::atomic::AtomicUsize);
    impl PureCompileControl for Stop {
        fn checkpoint(&self, _phase: CompilePhase, _units: u32) -> Result<(), CompileControlError> {
            let next = self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            assert_eq!(next, 1, "callback after the original refusal");
            Err(self.0.clone())
        }
    }
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Stop(cause.clone(), std::sync::atomic::AtomicUsize::new(0));
        assert!(
            matches!(original.clone().with_frozen_calls_observed(retained.clone(), &control), Err(FrozenCallError::Control(actual)) if actual == cause)
        );
        assert_eq!(control.1.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
    assert_eq!(retained.entries().len(), 1);
}

#[derive(Clone, Copy)]
enum AggregateFilterDefinition {
    BooleanInput,
    ComputedBoolean,
    IntegerInput,
    WrongScope,
}

fn aggregate_filter(
    phase: AggregatePhase,
    predicate: AggregateFilterDefinition,
) -> Result<Fragment, FragmentStructureError> {
    use novarocks_expression_types::BoundFunction;
    use novarocks_scalar_types::{AggregateStateArgumentContract, TypedFactSlice};

    let mut builder = FragmentBuilder::new(FragmentId::new(773));
    let input = builder.reserve_node_id().unwrap();
    let value_type = ValueType::new(DataType::Int64, false);
    let state_type = ValueType::new(DataType::Binary, false);
    let argument_type = if phase.consumes_logical_arguments() {
        value_type.clone()
    } else {
        state_type.clone()
    };
    let filter_type = match predicate {
        AggregateFilterDefinition::IntegerInput => value_type.clone(),
        _ => boolean(true),
    };
    let input_values = source(
        &mut builder,
        input,
        &[filter_type.clone(), argument_type.clone()],
    );
    let node = builder.reserve_node_id().unwrap();
    let draft = builder.unit(node).unwrap();
    let filter_input = draft
        .add(None, filter_type.clone(), ExprKind::input(input_values[0]))
        .unwrap();
    let filter_definition = match predicate {
        AggregateFilterDefinition::ComputedBoolean => draft
            .add(
                None,
                boolean(false),
                ExprKind::IsNull {
                    negated: true,
                    expr: filter_input,
                },
            )
            .unwrap(),
        _ => filter_input,
    };
    let filter_demand = match predicate {
        // The unit itself rejects non-Boolean TruthOnly roots. Seal a valid
        // Value root here so the aggregate field checks the wrong source.
        AggregateFilterDefinition::IntegerInput => EvaluationDemand::Value,
        _ => EvaluationDemand::TruthOnly,
    };
    let filter_scope = match predicate {
        AggregateFilterDefinition::WrongScope => RootScope::AllPorts,
        _ => RootScope::Port(0),
    };
    let filter_root = draft
        .root(filter_definition, filter_demand, filter_scope)
        .unwrap();
    let argument = draft
        .add(None, argument_type, ExprKind::input(input_values[1]))
        .unwrap();
    let argument_root = draft
        .root(argument, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let call = AggregateCallId::new(0);
    let (output_type, origin, grouping) = if phase.produces_final_result() {
        (
            value_type.clone(),
            ValueOrigin::AggregateResult { call },
            AggregateGrouping::Complete,
        )
    } else {
        (
            state_type.clone(),
            ValueOrigin::AggregateState { call, phase },
            AggregateGrouping::Partial,
        )
    };
    let output = builder.add_value(output_type, origin).unwrap();
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: node,
            inputs: Box::new([input]),
            required_inputs: Box::new([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::new([output]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::default(),
                calls: Box::new([AggregateCall {
                    id: call,
                    binding: AggregateBinding {
                        function: BoundFunction::from_exact_signature(
                            FunctionId::try_new("fixture/aggregate/count").unwrap(),
                            FunctionOverloadId::try_new("fixture/aggregate/count/i64").unwrap(),
                            FunctionKind::Aggregate,
                            TypedFactSlice::from_pure_boxed(Box::new([
                                FunctionArgumentType::Value(value_type.clone()),
                            ])),
                            value_type,
                        ),
                        phase,
                        logical_argument_count: 1,
                        merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
                            intermediate_type: state_type,
                            state_format: AggregateStateFormatId::try_new(
                                "fixture/aggregate/state",
                            )
                            .unwrap(),
                            state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                            state_interpretation: None,
                        }),
                    },
                    arguments: Box::new([argument_root]),
                    distinct: false,
                    order_by: Box::default(),
                    filter_root: Some(filter_root),
                    output,
                }]),
                grouping,
                empty_groups: Box::new([]),
            },
            expressions: None,
        })
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    install(&mut builder, node, ports);
    builder.finish_structure(
        node,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        &Control,
        StagePlacementPolicy::Singleton,
    )
}

#[test]
fn aggregate_filter_root_reads_the_original_boolean_input_only_on_update() {
    for phase in [AggregatePhase::Single, AggregatePhase::Partial] {
        let fragment = aggregate_filter(phase, AggregateFilterDefinition::BooleanInput).unwrap();
        let node = &fragment.nodes()[&fragment.root()];
        let NodeKind::Aggregate { calls, .. } = &node.kind else {
            panic!("expected aggregate update");
        };
        let root = calls[0].filter_root.unwrap();
        assert_eq!(root.get(), 0);
        let expression = fragment.root_expression(node.id, root).unwrap();
        let filter_value = fragment.nodes()[&node.inputs[0]].output.columns[0];
        assert_eq!(expression.kind.input_value(), Some(filter_value));
        assert_eq!(expression.ty, boolean(true));
    }
    for phase in [AggregatePhase::Intermediate, AggregatePhase::Final] {
        let error = aggregate_filter(phase, AggregateFilterDefinition::BooleanInput).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("state-consuming aggregate phase cannot apply FILTER")
        );
    }
}

#[test]
fn aggregate_filter_field_rejects_computed_nonboolean_and_out_of_scope_roots() {
    for (predicate, diagnostic) in [
        (
            AggregateFilterDefinition::ComputedBoolean,
            "aggregate FILTER must directly reference a BOOLEAN input value",
        ),
        (
            AggregateFilterDefinition::IntegerInput,
            "aggregate FILTER must directly reference a BOOLEAN input value",
        ),
        (
            AggregateFilterDefinition::WrongScope,
            "unit root demand or scope differs from its node field",
        ),
    ] {
        let error = aggregate_filter(AggregatePhase::Single, predicate).unwrap_err();
        assert!(error.to_string().contains(diagnostic), "{error}");
    }
}

#[test]
fn installed_unit_keeps_the_exact_source_arc_and_original_hold_after_fragment_drop() {
    use novarocks_scalar_types::{ValueTypeStorageHold, ValueTypeStorageLifetime};
    struct Hold;
    impl ValueTypeStorageHold for Hold {}
    let hold = Arc::new(Hold);
    let weak = Arc::downgrade(&hold);
    let (mut b, node, _) = filter(EvaluationDemand::TruthOnly, RootScope::Port(0));
    let ports = b.node_ports(node).unwrap();
    let draft = b
        .take_unit_builder(node)
        .unwrap()
        .with_storage_lifetime(ValueTypeStorageLifetime::held(hold.clone()))
        .unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = Arc::new(
        draft
            .seal(ports, &mut work)
            .unwrap()
            .finish(BTreeMap::new(), &mut work)
            .unwrap(),
    );
    work.finish().unwrap();
    let original = Arc::clone(&unit);
    b.install_unit(node, unit).unwrap();
    let fragment = finish(b, node).unwrap();
    assert!(Arc::ptr_eq(
        &original,
        fragment.nodes()[&node].expressions.as_ref().unwrap()
    ));
    let late = Arc::clone(fragment.nodes()[&node].expressions.as_ref().unwrap());
    drop(original);
    drop(fragment);
    drop(hold);
    assert!(weak.upgrade().is_some());
    assert_eq!(late.root_use_ids().len(), 1);
    drop(late);
    assert!(weak.upgrade().is_none());
}
