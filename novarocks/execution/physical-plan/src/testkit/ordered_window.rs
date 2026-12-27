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
    SourceDistribution, append_exchange_source_with_layout, distribution, ordering, sort_expr,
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
pub enum WindowFixtureLayout {
    Exact,
    MissingOrdering,
    StrongerOrdering,
    HashKeySubset,
    Singleton,
    MissingSuffix,
    Unrelated,
}

pub enum FrameInput {
    Key,
    Distance(i64),
    NullableDistance,
    Unsigned,
    Boolean,
}

pub fn finish_window(
    build_frame: impl FnOnce(&mut dyn FnMut(FrameInput) -> RootOrdinal) -> WindowFrame,
    layout: WindowFixtureLayout,
) -> Result<(Fragment, ConstantPools), ValidationErrors> {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(403));
    let distribution_kind = match layout {
        WindowFixtureLayout::Singleton | WindowFixtureLayout::MissingSuffix => {
            SourceDistribution::Singleton
        }
        WindowFixtureLayout::Unrelated
        | WindowFixtureLayout::Exact
        | WindowFixtureLayout::MissingOrdering
        | WindowFixtureLayout::StrongerOrdering
        | WindowFixtureLayout::HashKeySubset => SourceDistribution::Hash(73),
    };
    // Complete the real pending-call construction from a valid ordered
    // source; inject only MissingOrdering's original fault at the full gate.
    let child_is_ordered = true;
    let (source, key, order, _) = append_exchange_source_with_layout(
        &mut builder,
        403,
        distribution_kind,
        child_is_ordered,
        |key| crate::LocalLayout::Hash(Box::from([key])),
    );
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
        local: crate::LocalLayout::Hash(Box::from([key])),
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
        local: crate::LocalLayout::Hash(Box::from([key])),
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
            PipelineDopDomain { min: 2, ..dop() },
            &WindowControl,
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| match error {
            crate::FragmentStructureError::Structure(errors) => errors,
            other => panic!("fixed window structure fixture failed: {other}"),
        })?;
    let fragment = crate::testkit::original_call_requests::with_original_relational_requests(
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
    if matches!(
        layout,
        WindowFixtureLayout::MissingSuffix | WindowFixtureLayout::Unrelated
    ) {
        let mut parts = fragment.into_parts();
        let node = parts.nodes.get_mut(&node).unwrap();
        if matches!(layout, WindowFixtureLayout::MissingSuffix) {
            node.required_inputs[0].ordering = node.required_inputs[0].ordering[..1].into();
        } else {
            let other = node.required_inputs[0].ordering[1].value;
            let unrelated = distribution(SourceDistribution::Hash(73), other);
            node.required_inputs[0].distribution = unrelated.clone();
            node.output_properties.distribution = unrelated.clone();
            parts
                .nodes
                .get_mut(&source)
                .unwrap()
                .output_properties
                .distribution = unrelated;
        }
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
pub(crate) struct WindowControl;
impl novarocks_scalar_types::PureCompileControl for WindowControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}
