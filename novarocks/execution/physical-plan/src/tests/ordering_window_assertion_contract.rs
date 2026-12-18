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

//! Inspect private window constant validation and local table-function definitions before publication.

use crate::testkit::ordering::{
    SourceDistribution, append_exchange_source, contains_error, distribution, ordering, sort_expr,
};
use crate::testkit::plan::{dop, ty};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::{BoundFunction, ExprKind};

fn window_function() -> BoundFunction {
    BoundFunction {
        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            semantic_parameters: Box::default(),
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
        }),
        function_id: FunctionId::try_new("builtin/row_number/v1").unwrap(),
        overload: FunctionOverloadId::try_new("row-number-empty").unwrap(),
        kind: FunctionKind::Window,
        argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type: ty(DataType::Int64, false),
    }
}

#[derive(Clone, Copy)]
enum WindowFixtureLayout {
    Exact,
    MissingOrdering,
    StrongerOrdering,
    HashKeySubset,
    Singleton,
}

fn finish_window(
    build_frame: impl FnOnce(&mut crate::testkit::constant_fixture::ConstantFixture) -> WindowFrame,
    layout: WindowFixtureLayout,
) -> Result<(Fragment, ConstantPools), ValidationErrors> {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(403));
    let distribution_kind = match layout {
        WindowFixtureLayout::Singleton => SourceDistribution::Singleton,
        WindowFixtureLayout::Exact
        | WindowFixtureLayout::MissingOrdering
        | WindowFixtureLayout::StrongerOrdering
        | WindowFixtureLayout::HashKeySubset => SourceDistribution::Hash(73),
    };
    // Complete the real pending-call construction from a valid ordered
    // source; inject only MissingOrdering's original fault at the full gate.
    let child_is_ordered = true;
    let (source, key, order, _) =
        append_exchange_source(&mut builder, 403, distribution_kind, child_is_ordered);
    let node = builder.reserve_node_id().unwrap();
    let partition_expression = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(key))
        .unwrap();
    let partition_expression = builder.root_definition(
        node,
        partition_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let order_expression = (!matches!(layout, WindowFixtureLayout::StrongerOrdering)).then(|| {
        let definition = builder
            .define(node, ty(DataType::Int64, false), ExprKind::input(order))
            .unwrap();
        builder.root_definition(
            node,
            definition,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        )
    });
    let frame = build_frame(&mut fixture_constants);
    let output = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    let output_columns = vec![key, order, output];
    let calls = Box::from([crate::WindowCallSpec {
        binding: window_function(),
        distinct: false,
        arguments: Box::default(),
        order_by: Box::default(),
        frame: Some(frame),
        ignore_nulls: false,
        aggregate_binding: None,
        output,
    }]);
    let partition_by = if matches!(layout, WindowFixtureLayout::HashKeySubset) {
        Box::from([
            sort_expr(partition_expression, NullOrdering::First),
            sort_expr(order_expression.unwrap(), NullOrdering::Last),
        ])
    } else {
        Box::from([sort_expr(partition_expression, NullOrdering::First)])
    };
    let order_by = if matches!(
        layout,
        WindowFixtureLayout::StrongerOrdering | WindowFixtureLayout::HashKeySubset
    ) {
        Box::default()
    } else {
        Box::from([sort_expr(order_expression.unwrap(), NullOrdering::Last)])
    };
    let input_properties = PhysicalProperties {
        distribution: distribution(distribution_kind, key),
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: if child_is_ordered {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        } else {
            Box::default()
        },
    };
    let required_properties = PhysicalProperties {
        distribution: input_properties.distribution.clone(),
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: if matches!(layout, WindowFixtureLayout::StrongerOrdering) {
            Box::from([ordering(key, NullOrdering::First)])
        } else {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        },
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([required_properties]),
            output_properties: input_properties,
            output: OutputPort {
                node,
                columns: output_columns.into_boxed_slice(),
            },
            kind: NodeKind::Window(WindowSpec {
                partition_by,
                order_by,
                calls,
            }),
        })
        .unwrap();
    crate::testkit::unit_fixture::seal_pure_unit(&mut builder, node);
    let fragment = builder
        .finish_structure(
            node,
            FragmentSink::Noop,
            dop(),
            PlanLimits::FROZEN,
            &WindowConstantControl,
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| match error {
            crate::FragmentStructureError::Structure(errors) => errors,
            other => panic!("fixed window structure fixture failed: {other}"),
        })?;
    let fragment = crate::tests::original_call_requests::with_original_relational_requests(
        fragment,
        &WindowConstantControl,
    );
    use novarocks_scalar_types::{
        ArgumentControl, CallEffects, CallProofScope, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, RelationCallId, RelationEffectContext,
    };
    let context = RelationEffectContext::call(RelationCallId::new(0));
    let mut fragment = fragment
        .with_calls_observed(
            vec![crate::FrozenPhysicalCall {
                site: crate::PhysicalCallSite::Window { node, call: 0 },
                context,
                materialized_writer_input: None,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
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
            }],
            &WindowConstantControl,
        )
        .expect("fixture authored its exact Window relation claim");
    if matches!(layout, WindowFixtureLayout::MissingOrdering) {
        let mut parts = fragment.into_parts();
        parts
            .nodes
            .get_mut(&source)
            .unwrap()
            .output_properties
            .ordering = Box::default();
        parts
            .nodes
            .get_mut(&node)
            .unwrap()
            .output_properties
            .ordering = Box::default();
        fragment = parts.into();
    }
    crate::validate_fragment_definition(&fragment)?;
    let pools = fixture_constants.into_pools();
    if let Err(error) = crate::constants::validate_fragment_constants_observed(
        &fragment,
        &pools,
        true,
        PlanLimits::FROZEN,
        &WindowConstantControl,
    ) {
        let mut errors = crate::validation::ValidationContext::new();
        errors.push(ValidationError::new("window.constants", error.to_string()));
        return Err(ValidationErrors::from_collector(errors));
    }
    Ok((fragment, pools))
}
struct WindowConstantControl;
impl novarocks_scalar_types::PureCompileControl for WindowConstantControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}

#[test]
fn window_owns_one_partition_order_and_preserves_frame_exclusion() {
    let frame = WindowFrame {
        units: WindowFrameUnits::Groups,
        start: WindowBound::CurrentRow,
        end: WindowBound::UnboundedFollowing,
        exclusion: WindowFrameExclusion::Ties,
    };
    let (fragment, _pools) = finish_window(|_| frame, WindowFixtureLayout::Exact).unwrap();
    let NodeKind::Window(spec) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected window root");
    };
    let frame = spec.calls[0].frame.as_ref().expect("window frame");
    assert_eq!(frame.exclusion, WindowFrameExclusion::Ties);

    assert!(contains_error(
        finish_window(
            |_| WindowFrame {
                units: WindowFrameUnits::Rows,
                start: WindowBound::CurrentRow,
                end: WindowBound::UnboundedFollowing,
                exclusion: WindowFrameExclusion::NoOthers,
            },
            WindowFixtureLayout::MissingOrdering,
        ),
        "window child and output properties differ from its exact partition ordering"
    ));
    assert!(contains_error(
        finish_window(
            |_| WindowFrame {
                units: WindowFrameUnits::Range,
                start: WindowBound::UnboundedFollowing,
                end: WindowBound::UnboundedFollowing,
                exclusion: WindowFrameExclusion::Group,
            },
            WindowFixtureLayout::Exact,
        ),
        "window frame start follows its end"
    ));

    for (start_offset, end_offset, preceding) in [(5, 10, true), (10, 5, false)] {
        let result = finish_window(
            |fixture_constants| {
                let ExprKind::Constant(start) =
                    fixture_constants.u64(start_offset, &ty(DataType::UInt64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                let ExprKind::Constant(end) =
                    fixture_constants.u64(end_offset, &ty(DataType::UInt64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                if preceding {
                    WindowFrame {
                        units: WindowFrameUnits::Rows,
                        start: WindowBound::Preceding(start),
                        end: WindowBound::Preceding(end),
                        exclusion: WindowFrameExclusion::NoOthers,
                    }
                } else {
                    WindowFrame {
                        units: WindowFrameUnits::Rows,
                        start: WindowBound::Following(start),
                        end: WindowBound::Following(end),
                        exclusion: WindowFrameExclusion::NoOthers,
                    }
                }
            },
            WindowFixtureLayout::Exact,
        );
        assert!(contains_error(
            result,
            "window frame start follows its end after comparing exact constant offsets"
        ));
    }

    assert!(contains_error(
        finish_window(
            |fixture_constants| {
                let ExprKind::Constant(offset) =
                    fixture_constants.i64(1, &ty(DataType::Int64, false))
                else {
                    unreachable!("checked constant fixture returns its exact reference")
                };
                WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowBound::Preceding(offset),
                    end: WindowBound::CurrentRow,
                    exclusion: WindowFrameExclusion::NoOthers,
                }
            },
            WindowFixtureLayout::Exact,
        ),
        "RANGE window offsets require typed order-key arithmetic not represented by contract revision 1"
    ));
}

#[test]
fn window_accepts_singleton_coarser_hash_and_stronger_ordering() {
    let frame = |_: &mut crate::testkit::constant_fixture::ConstantFixture| WindowFrame {
        units: WindowFrameUnits::Rows,
        start: WindowBound::UnboundedPreceding,
        end: WindowBound::CurrentRow,
        exclusion: WindowFrameExclusion::NoOthers,
    };
    finish_window(frame, WindowFixtureLayout::Singleton).unwrap();
    finish_window(frame, WindowFixtureLayout::HashKeySubset).unwrap();
    finish_window(frame, WindowFixtureLayout::StrongerOrdering).unwrap();
}

#[test]
fn table_function_preserves_ordering_prefix_and_drops_volatile_broadcast() {
    let fragment = finish_table_function(SourceDistribution::Hash(76), false, false);
    let node = fragment.root();
    let key = fragment.nodes()[&node].output.columns[0];
    assert_eq!(
        fragment.nodes()[&node].output_properties.ordering.as_ref(),
        &[ordering(key, NullOrdering::First)]
    );

    let fragment = finish_table_function(SourceDistribution::Broadcast, false, true);
    assert_eq!(
        fragment.nodes()[&fragment.root()].output_properties,
        PhysicalProperties {
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::Replicated,
            ordering: Box::default(),
        }
    );

    let error = finish_table_function_with_sink(
        SourceDistribution::Broadcast,
        false,
        true,
        FragmentSink::Result,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("result sink requires single-copy row ownership"));
}

fn finish_table_function(
    distribution_kind: SourceDistribution,
    passthrough_order: bool,
    volatile: bool,
) -> Fragment {
    finish_table_function_with_sink(
        distribution_kind,
        passthrough_order,
        volatile,
        FragmentSink::Noop,
    )
    .unwrap()
}

fn finish_table_function_with_sink(
    distribution_kind: SourceDistribution,
    passthrough_order: bool,
    volatile: bool,
    sink: FragmentSink,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(405));
    let source_ordered = matches!(distribution_kind, SourceDistribution::Hash(_));
    let (source, key, order, properties) =
        append_exchange_source(&mut builder, 405, distribution_kind, source_ordered);
    let node = builder.reserve_node_id().unwrap();
    let output_ordinal = if passthrough_order { 2 } else { 1 };
    let result = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal,
            },
        )
        .unwrap();
    let outputs: Box<[TableFunctionOutput]> = if passthrough_order {
        Box::from([
            TableFunctionOutput::PassThrough(key),
            TableFunctionOutput::PassThrough(order),
            TableFunctionOutput::FunctionResult {
                result_ordinal: 0,
                value: result,
            },
        ])
    } else {
        Box::from([
            TableFunctionOutput::PassThrough(key),
            TableFunctionOutput::FunctionResult {
                result_ordinal: 0,
                value: result,
            },
        ])
    };
    let output_properties = match distribution_kind {
        SourceDistribution::Hash(_) => PhysicalProperties {
            distribution: properties.distribution.clone(),
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::from([ordering(key, NullOrdering::First)]),
        },
        SourceDistribution::Broadcast if volatile => PhysicalProperties {
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::Replicated,
            ordering: Box::default(),
        },
        SourceDistribution::Broadcast | SourceDistribution::Singleton => properties.clone(),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([properties]),
            output_properties,
            output: OutputPort {
                node,
                columns: outputs.iter().map(|output| output.value()).collect(),
            },
            kind: NodeKind::TableFunction {
                function: BoundTableFunction {
                    legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
                        semantic_parameters: Box::default(),
                        volatility: if volatile {
                            FunctionVolatility::Volatile
                        } else {
                            FunctionVolatility::Immutable
                        },
                        argument_evaluation: FunctionArgumentEvaluation::Eager,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        intrinsic_row_error:
                            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError,
                    }),
                    function_id: FunctionId::try_new("builtin/generate_one/v1").unwrap(),
                    overload: FunctionOverloadId::try_new("empty-to-i64").unwrap(),
                    argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                        Box::default(),
                    ),
                    result_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                        Box::from([ty(DataType::Int64, false)]),
                    ),
                },
                arguments: Box::default(),
                outputs,
                left_outer: false,
            },
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        node,
        sink,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment = crate::tests::original_call_requests::with_original_relational_requests(
        fragment,
        &WindowConstantControl,
    );
    use novarocks_scalar_types::{
        ArgumentControl, CallEffects, CallProofScope, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, RelationCallId, RelationEffectContext,
    };
    let context = RelationEffectContext::call(RelationCallId::new(0));
    // The fixed fixture's input, not binding metadata inspection, authors FX.
    let effects = CallEffects {
        value_stability: if volatile {
            FunctionVolatility::Volatile
        } else {
            FunctionVolatility::Immutable
        },
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Table,
        instance_state: FunctionInstanceState::TableInstance,
        observable_effects: ObservableEffects::NONE,
        environment: Box::default(),
        proof_scope: CallProofScope::Relation(context.identity),
    };
    let fragment = fragment
        .with_calls_observed(
            vec![crate::FrozenPhysicalCall {
                site: crate::PhysicalCallSite::Table { node },
                context,
                materialized_writer_input: None,
                effects,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            }],
            &WindowConstantControl,
        )
        .expect("fixture authored its exact Table relation claim");
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}
