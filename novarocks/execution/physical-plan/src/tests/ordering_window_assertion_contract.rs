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

//! Inspect window root validation and local table-function definitions before publication.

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

enum FrameInput {
    Key,
    Distance(i64),
    NullableDistance,
    Unsigned,
    Boolean,
}

fn finish_window(
    build_frame: impl FnOnce(&mut dyn FnMut(FrameInput) -> RootOrdinal) -> WindowFrame,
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
    let frame = build_frame(&mut |input| {
        let nullable = matches!(input, FrameInput::NullableDistance);
        let (data_type, kind) = match input {
            FrameInput::NullableDistance => (
                DataType::Int64,
                fixture_constants.i64(1, &ty(DataType::Int64, true)),
            ),
            FrameInput::Key => (DataType::Int64, ExprKind::input(order)),
            FrameInput::Distance(value) => (
                DataType::Int64,
                fixture_constants.i64(value, &ty(DataType::Int64, false)),
            ),
            FrameInput::Unsigned => (
                DataType::UInt64,
                fixture_constants.u64(1, &ty(DataType::UInt64, false)),
            ),
            FrameInput::Boolean => (
                DataType::Boolean,
                fixture_constants.boolean(true, &ty(DataType::Boolean, false)),
            ),
        };
        let definition = builder.define(node, ty(data_type, nullable), kind).unwrap();
        builder.root_definition(
            node,
            definition,
            novarocks_scalar_types::EvaluationDemand::Value,
            RootScope::Port(0),
        )
    });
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
        local: crate::LocalLayout::Unknown,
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
        local: crate::LocalLayout::Unknown,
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
            &WindowControl,
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| match error {
            crate::FragmentStructureError::Structure(errors) => errors,
            other => panic!("fixed window structure fixture failed: {other}"),
        })?;
    let fragment = crate::tests::original_call_requests::with_original_relational_requests(
        fragment,
        &WindowControl,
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
            &WindowControl,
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
        &WindowControl,
    ) {
        let mut errors = crate::validation::ValidationContext::new();
        errors.push(ValidationError::new("window.constants", error.to_string()));
        return Err(ValidationErrors::from_collector(errors));
    }
    Ok((fragment, pools))
}
struct WindowControl;
impl novarocks_scalar_types::PureCompileControl for WindowControl {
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
}

#[test]
fn window_count_roots_allow_zero_and_same_direction_empty_frames() {
    for (start, end, preceding) in [(5, 10, true), (10, 5, false), (0, 0, true), (7, 3, true)] {
        let bound = if preceding {
            WindowBound::Preceding
        } else {
            WindowBound::Following
        };
        let (fragment, pools) = finish_window(
            |root| WindowFrame {
                units: WindowFrameUnits::Rows,
                start: bound(WindowFrameOffset::Count(root(FrameInput::Distance(start)))),
                end: bound(WindowFrameOffset::Count(root(FrameInput::Distance(end)))),
                exclusion: WindowFrameExclusion::NoOthers,
            },
            WindowFixtureLayout::Exact,
        )
        .unwrap();
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            &WindowControl,
            novarocks_scalar_types::CompilePhase::Validate,
        )
        .unwrap();
        let projected = project_fragment_constants_observed(&pools, &fragment, &mut work).unwrap();
        work.finish().unwrap();
        assert_eq!(projected.entries().len(), pools.entries().len());
        assert!(!projected.entries().is_empty());
    }
}

fn range_frame(root: &mut dyn FnMut(FrameInput) -> RootOrdinal) -> WindowFrame {
    WindowFrame {
        units: WindowFrameUnits::Range,
        start: WindowBound::Preceding(WindowFrameOffset::Range {
            boundary: root(FrameInput::Distance(5)),
            comparison_key: root(FrameInput::Key),
        }),
        end: WindowBound::Following(WindowFrameOffset::Range {
            boundary: root(FrameInput::Unsigned),
            comparison_key: root(FrameInput::Unsigned),
        }),
        exclusion: WindowFrameExclusion::Group,
    }
}

#[test]
fn window_range_roots_have_independent_types_and_exact_occurrences() {
    let (fragment, _) = finish_window(range_frame, WindowFixtureLayout::Exact).unwrap();
    let node = &fragment.nodes()[&fragment.root()];
    let mut roots = vec![];
    node.kind.root_references(&mut roots);
    assert_eq!(roots, (0..6).map(RootOrdinal::new).collect::<Vec<_>>());
    for root in roots {
        let expr = node.expressions.as_ref().unwrap().root(root).unwrap();
        assert_eq!(expr.scope, RootScope::Port(0));
        assert_eq!(expr.demand, novarocks_scalar_types::EvaluationDemand::Value);
    }
    let id = node.id;
    let mut parts = fragment.into_parts();
    let NodeKind::Window(spec) = &mut parts.nodes.get_mut(&id).unwrap().kind else {
        unreachable!()
    };
    let frame = spec.calls[0].frame.as_mut().unwrap();
    frame.end = WindowBound::Following(WindowFrameOffset::Range {
        boundary: RootOrdinal::new(4),
        comparison_key: RootOrdinal::new(4),
    });
    assert!(contains_error(
        crate::validate_fragment_definition(&parts.into()),
        "two node fields share one root ordinal"
    ));
}

#[test]
fn window_offset_units_and_root_types_must_agree() {
    let count_frame = |root: &mut dyn FnMut(FrameInput) -> RootOrdinal, units, input| WindowFrame {
        units,
        start: WindowBound::Preceding(WindowFrameOffset::Count(root(input))),
        end: WindowBound::CurrentRow,
        exclusion: WindowFrameExclusion::NoOthers,
    };
    let exact = WindowFixtureLayout::Exact;
    let no_order = WindowFixtureLayout::StrongerOrdering;
    finish_window(
        |root| count_frame(root, WindowFrameUnits::Groups, FrameInput::Key),
        exact,
    )
    .unwrap();
    assert!(contains_error(
        finish_window(
            |root| count_frame(root, WindowFrameUnits::Groups, FrameInput::Key),
            no_order
        ),
        "GROUPS window frame with an offset requires an order key"
    ));
    assert!(contains_error(
        finish_window(range_frame, no_order),
        "RANGE window frame with an offset requires exactly one order key"
    ));
    for invalid in [FrameInput::Unsigned, FrameInput::NullableDistance] {
        assert!(contains_error(
            finish_window(
                |root| count_frame(root, WindowFrameUnits::Rows, invalid),
                exact
            ),
            "window frame distance requires a non-null BIGINT root"
        ));
    }
    assert!(contains_error(
        finish_window(
            |root| count_frame(root, WindowFrameUnits::Range, FrameInput::Key),
            exact
        ),
        "window frame offset does not match its unit"
    ));
    assert!(contains_error(
        finish_window(
            |root| WindowFrame {
                units: WindowFrameUnits::Groups,
                ..range_frame(root)
            },
            exact
        ),
        "window frame offset does not match its unit"
    ));
    for (value, key) in [
        (FrameInput::Unsigned, FrameInput::Key),
        (FrameInput::Boolean, FrameInput::Boolean),
    ] {
        assert!(contains_error(
            finish_window(
                |root| WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: WindowBound::CurrentRow,
                    end: WindowBound::Following(WindowFrameOffset::Range {
                        boundary: root(value),
                        comparison_key: root(key),
                    }),
                    exclusion: WindowFrameExclusion::Ties,
                },
                exact
            ),
            "RANGE boundary and comparison key require the same orderable type"
        ));
    }
}

#[test]
fn window_accepts_singleton_coarser_hash_and_stronger_ordering() {
    let frame = |_: &mut dyn FnMut(FrameInput) -> RootOrdinal| WindowFrame {
        units: WindowFrameUnits::Rows,
        start: WindowBound::UnboundedPreceding,
        end: WindowBound::CurrentRow,
        exclusion: WindowFrameExclusion::NoOthers,
    };
    let (singleton, _) = finish_window(frame, WindowFixtureLayout::Singleton).unwrap();
    let root = singleton.root();
    let mut parts = singleton.into_parts();
    // Placement alone cannot establish the missing suffix.
    let node = parts.nodes.get_mut(&root).unwrap();
    node.required_inputs[0].ordering = node.required_inputs[0].ordering[..1].into();
    assert!(contains_error(
        crate::validate_fragment_definition(&parts.into()),
        "window child and output properties differ from its exact partition ordering",
    ));
    let (hash, _) = finish_window(frame, WindowFixtureLayout::Exact).unwrap();
    let root = hash.root();
    let mut parts = hash.into_parts();
    let node = parts.nodes.get_mut(&root).unwrap();
    let other = node.required_inputs[0].ordering[1].value;
    let unrelated = distribution(SourceDistribution::Hash(73), other);
    node.required_inputs[0].distribution = unrelated.clone();
    node.output_properties.distribution = unrelated.clone();
    let input = node.inputs[0];
    parts
        .nodes
        .get_mut(&input)
        .unwrap()
        .output_properties
        .distribution = unrelated;
    assert!(contains_error(
        crate::validate_fragment_definition(&parts.into()),
        "window partition lacks its exact input and output distribution contract",
    ));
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
            local: crate::LocalLayout::Unknown,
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
            local: crate::LocalLayout::Unknown,
            distribution: properties.distribution.clone(),
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::from([ordering(key, NullOrdering::First)]),
        },
        SourceDistribution::Broadcast if volatile => PhysicalProperties {
            local: crate::LocalLayout::Unknown,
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
        &WindowControl,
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
            &WindowControl,
        )
        .expect("fixture authored its exact Table relation claim");
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}
