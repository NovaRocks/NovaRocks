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

//! Provide the same sealed function and structural control for both builder entry points.

use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::{BoundFunction, ExprKind, PhysicalCallRequest};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

#[derive(Default)]
pub struct Control {
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
    pub refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "callback after original control failure");
        }
        trace.push((phase, units));
        if let Some((stop, cause)) = self.refusal.clone()
            && at == stop
        {
            return Err(cause);
        }
        Ok(())
    }
}

pub fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}
pub fn properties() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn finish(
    builder: FragmentBuilder,
    root: u32,
    limits: PlanLimits,
    control: &Control,
) -> Result<Fragment, FragmentStructureError> {
    builder.finish_structure(
        NodeId::new(root),
        FragmentSink::Noop,
        dop(),
        limits,
        control,
        crate::StagePlacementPolicy::Singleton,
    )
}
pub fn source_function() -> BoundFunction {
    BoundFunction {
        function_id: FunctionId::try_new("fixture/structure/scalar").unwrap(),
        overload: FunctionOverloadId::try_new("fixture/structure/zero-to-i64").unwrap(),
        kind: FunctionKind::Scalar,
        argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type: ValueType::new(DataType::Int64, false),
        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: FunctionIntrinsicRowError::NoRowError,
            semantic_parameters: Box::default(),
        }),
    }
}
pub fn function_unit(
    function: BoundFunction,
) -> Result<novarocks_expression_types::BoundExprSet, novarocks_expression_types::UnitError> {
    use novarocks_expression_types::{
        BoundExprSetBuilder, DefinitionControl, RootScope, UnitLimits,
    };
    use novarocks_scalar_types::*;
    let mut draft = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: PlanLimits::FROZEN.expression_semantic_depth,
    });
    let call = draft.add(
        None,
        ValueType::new(DataType::Int64, false),
        ExprKind::FunctionCall {
            function,
            args: Box::default(),
        },
    )?;
    draft.root(call, EvaluationDemand::Value, RootScope::AllPorts)?;
    draft.request(
        call,
        PhysicalCallRequest {
            json_path: None,
            arguments: Box::default(),
            logical_argument_count: 0,
            expected_result_type: None,
        },
    )?;
    draft.definition_control(
        call,
        DefinitionControl {
            shape: ControlShape::Eager,
            temporal_sources: None,
        },
    )?;
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)?;
    let sealed = draft.seal(vec![], &mut work)?;
    let claims = sealed
        .uses()
        .iter()
        .map(|(&id, invocation)| {
            (
                id,
                novarocks_expression_types::ExpressionCallClaim {
                    context: invocation.context,
                    effects: CallEffects {
                        value_stability: FunctionVolatility::Immutable,
                        own_row_error: FunctionIntrinsicRowError::NoRowError,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        null_behavior: FunctionNullBehavior::CalledOnNull,
                        argument_control: ArgumentControl::Eager,
                        instance_state: FunctionInstanceState::None,
                        observable_effects: ObservableEffects::NONE,
                        environment: Box::default(),
                        proof_scope: CallProofScope::Region(invocation.context.region),
                    },
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            )
        })
        .collect();
    let result = sealed.finish(claims, &mut work);
    if matches!(
        result,
        Err(novarocks_expression_types::UnitError::Control(_))
    ) {
        return result;
    }
    work.finish()?;
    result
}
pub fn builder_with_unit(unit: novarocks_expression_types::BoundExprSet) -> FragmentBuilder {
    let mut builder = FragmentBuilder::new(FragmentId::new(0));
    let node = NodeId::new(0);
    let value = builder
        .add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    // This is the receiving seam for an independently checked source unit.
    // Draft-only typed constructors cannot resolve a not-yet-installed unit.
    builder
        .insert_node_unchecked(PhysicalNode {
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([novarocks_expression_types::RootOrdinal::new(0)])]),
            },
            expressions: None,
        })
        .unwrap();
    builder
        .install_unit(node, std::sync::Arc::new(unit))
        .unwrap();
    builder
}
pub fn function_builder() -> FragmentBuilder {
    builder_with_unit(function_unit(source_function()).unwrap())
}
