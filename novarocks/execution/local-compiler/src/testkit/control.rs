// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// These tests seal actual builtin owners only. They do not claim the Server
// catalogue or the Execution controller's guarded evaluation is complete.

use crate::{FragmentCompileError, compile_fragment, validate_fragment_connectors};
use arrow_schema::DataType;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{
    BoundFunction, DefinitionControl, ExprId, ExprKind, ExpressionCallClaim, RootScope, SealedUnit,
    UnitError,
};
use novarocks_functions::{
    CallEffectInput, FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType,
    PureCallPreparation, PureEngineFunctionCatalog, ScopedExpressionEffects,
};
use novarocks_physical_plan::{
    FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage, FragmentPackageInput, FragmentSink,
    FrozenFragmentPruning, NodeId, PipelineDopDomain, PlanVersionId, ResultField, ResultPort,
    ValueOrigin,
};
use novarocks_scalar_types::{
    ArgumentControl, CallProofScope, CompileControlError, CompilePhase, ControlShape,
    DecimalOverflowPolicy, EvaluationDemand, ExpressionUseId, FunctionNullBehavior,
    FunctionValueType, FunctionVolatility, PureCompileControl, SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn value_argument(ty: &FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: ty.clone(),
        constant: None,
    }
}
fn physical_call(bound: &novarocks_functions::ResolvedFunctionBinding) -> BoundFunction {
    let FunctionResultType::Scalar(result_type) = &bound.selected.result_type else {
        panic!("scalar result")
    };
    BoundFunction {
        function_id: bound.function_id.clone(),
        overload: bound.selected.overload.clone(),
        kind: bound.kind,
        argument_types: bound.selected.argument_types.clone(),
        result_type: result_type.clone(),
        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: bound.semantics.volatility,
            argument_evaluation: bound.semantics.argument_evaluation,
            failure_behavior: bound.semantics.failure_behavior,
            intrinsic_row_error: bound.semantics.intrinsic_row_error,
            semantic_parameters: Box::default(),
        }),
    }
}

#[derive(Clone, Copy)]
pub enum Claims {
    Accurate,
    WrongControl,
    WrongNullBehavior,
    WrongStability,
}

pub fn package(
    functions: &PureEngineFunctionCatalog,
    name: &str,
    claims: Claims,
) -> Result<Arc<FragmentPackage>, UnitError> {
    let ty = FunctionValueType::new(DataType::Float64, true);
    let boolean = FunctionValueType::new(DataType::Boolean, false);
    let rng_request = FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let rng = functions
        .metadata()
        .resolve_bound_user("rand", FunctionKind::Scalar, rng_request, &Control)
        .unwrap();
    let rng_selected = Arc::new(rng.selected.clone());
    let FunctionResultType::Scalar(rng_type) = &rng_selected.result_type else {
        panic!("scalar RAND")
    };
    let arguments = if name == "if" {
        vec![
            value_argument(&boolean),
            value_argument(rng_type),
            value_argument(&ty),
        ]
    } else {
        vec![value_argument(&ty), value_argument(rng_type)]
    };
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    };
    let bound = functions
        .metadata()
        .resolve_bound_user(name, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let selected = Arc::new(bound.selected.clone());
    let FunctionResultType::Scalar(result_type) = &selected.result_type else {
        panic!("scalar control")
    };
    let result_type = result_type.clone();
    let fragment_id = FragmentId::new(u32::MAX);
    let source_node = NodeId::new(41);
    let project_node = NodeId::new(0);
    let mut constants = novarocks_constant_types::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(fragment_id);
    builder
        .add_values(source_node, Box::from([Box::default()]), Box::default())
        .unwrap();
    let rng_expr = builder.unit(project_node).unwrap().add(
        None,
        rng_type.clone(),
        ExprKind::FunctionCall {
            function: physical_call(&rng),
            args: Box::default(),
        },
    )?;
    let literal_kind = if name == "if" {
        crate::testkit::constants::f64_bits(
            &mut constants,
            &ty,
            9.5f64.to_bits(),
            crate::testkit::options().constants,
        )
    } else {
        crate::testkit::constants::null(&mut constants, &ty, crate::testkit::options().constants)
    };
    let literal = builder
        .unit(project_node)
        .unwrap()
        .add(None, ty.clone(), literal_kind)?;
    let (args, shape) = if name == "if" {
        let kind = crate::testkit::constants::boolean(
            &mut constants,
            &boolean,
            false,
            crate::testkit::options().constants,
        );
        let condition = builder
            .unit(project_node)
            .unwrap()
            .add(None, boolean, kind)?;
        (vec![condition, rng_expr, literal], ControlShape::If)
    } else {
        (vec![literal, rng_expr], ControlShape::Coalesce)
    };
    let definition = builder.unit(project_node).unwrap().add(
        None,
        result_type.clone(),
        ExprKind::FunctionCall {
            function: physical_call(&bound),
            args: args.into_boxed_slice(),
        },
    )?;
    for (id, request, shape) in [
        (rng_expr, rng_request, ControlShape::OrderedNull),
        (definition, request, shape),
    ] {
        let arguments = request
            .arguments
            .iter()
            .map(|argument| match argument {
                FunctionArgument::Value {
                    value_type,
                    constant: None,
                } => novarocks_physical_plan::StaticFunctionArgument::Value {
                    value_type: value_type.clone(),
                    constant: None,
                },
                _ => panic!("original fixture declares nonconstant Value request channels"),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let draft = builder.unit(project_node).unwrap();
        draft.request(
            id,
            novarocks_expression_types::PhysicalCallRequest {
                json_path: None,
                arguments,
                logical_argument_count: request.logical_argument_count,
                expected_result_type: None,
            },
        )?;
        draft.definition_control(
            id,
            DefinitionControl {
                shape,
                temporal_sources: None,
            },
        )?;
    }
    let root = builder.unit(project_node).unwrap().root(
        definition,
        EvaluationDemand::Value,
        RootScope::Port(0),
    )?;
    let value = builder
        .add_value(
            result_type.clone(),
            ValueOrigin::Expr {
                node: project_node,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project_node,
            source_node,
            Box::from([(root, value)]),
            Box::from([value]),
        )
        .unwrap();
    let ports = builder.node_ports(project_node).unwrap();
    let mut work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::Validate)?;
    let sealed = builder
        .take_unit_builder(project_node)
        .unwrap()
        .seal(ports, &mut work)?;
    let parameters = SemanticParameters::try_new([]).unwrap();
    let owners = BTreeMap::from([
        (rng_expr, (rng_selected, rng_request)),
        (definition, (selected, request)),
    ]);
    fn summary<'a>(
        functions: &PureEngineFunctionCatalog,
        sealed: &SealedUnit,
        owners: &BTreeMap<
            ExprId,
            (
                Arc<novarocks_functions::FunctionBindingSelection>,
                FunctionBindingRequest<'a>,
            ),
        >,
        id: ExpressionUseId,
        parameters: &SemanticParameters,
        summaries: &mut BTreeMap<ExpressionUseId, ScopedExpressionEffects>,
        claims: &mut BTreeMap<ExpressionUseId, ExpressionCallClaim>,
    ) -> ScopedExpressionEffects {
        if let Some(value) = summaries.get(&id) {
            return *value;
        }
        let flow = sealed.control_flow();
        let invocation = &flow.uses()[&id];
        let mut children = ScopedExpressionEffects::pure_value(invocation.context);
        for (ordinal, &child) in invocation.arguments.iter().enumerate() {
            children = children
                .join_control_argument(
                    summary(
                        functions, sealed, owners, child, parameters, summaries, claims,
                    ),
                    flow,
                    ordinal,
                )
                .unwrap();
        }
        let result = if let Some((selected, request)) = owners.get(&invocation.definition) {
            let ExprKind::FunctionCall { function, .. } =
                &sealed.definition(invocation.definition).unwrap().kind
            else {
                unreachable!()
            };
            let uses = invocation
                .arguments
                .iter()
                .copied()
                .map(Some)
                .collect::<Vec<_>>();
            let options = if matches!(
                invocation.control,
                ControlShape::If | ControlShape::Coalesce
            ) {
                PureCallPreparation::ControlIntrinsic {
                    arguments: children,
                }
            } else {
                PureCallPreparation::Scalar {
                    arguments: children,
                }
            };
            let token = functions
                .prepare_fresh(
                    CallEffectInput {
                        context: invocation.context.into(),
                        argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(
                            &uses,
                        ),
                        function_id: &function.function_id,
                        kind: function.kind,
                        selected: selected.as_ref(),
                        request: *request,
                        environment: &[],
                        parameters,
                        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                        proof_scope: CallProofScope::Region(invocation.context.region),
                    },
                    selected.clone(),
                    options,
                    &Control,
                )
                .unwrap();
            claims.insert(
                id,
                ExpressionCallClaim {
                    context: invocation.context,
                    effects: token.call_contract().effects().clone(),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            );
            ScopedExpressionEffects::primitive(
                invocation.context,
                token.effects().for_use(invocation.context).unwrap(),
            )
        } else {
            children
        };
        summaries.insert(id, result);
        result
    }
    let mut summaries = BTreeMap::new();
    let mut authored = BTreeMap::new();
    let parent = sealed.root_use_ids()[0];
    summary(
        functions,
        &sealed,
        &owners,
        parent,
        &parameters,
        &mut summaries,
        &mut authored,
    );
    let parent_effects = &mut authored.get_mut(&parent).unwrap().effects;
    match claims {
        Claims::Accurate => {}
        Claims::WrongControl => parent_effects.argument_control = ArgumentControl::Eager,
        Claims::WrongNullBehavior => parent_effects.null_behavior = FunctionNullBehavior::Strict,
        Claims::WrongStability => parent_effects.value_stability = FunctionVolatility::Volatile,
    }
    let unit = sealed.finish(authored, &mut work)?;
    builder.install_unit(project_node, Arc::new(unit)).unwrap();
    let fragment = builder
        .finish_definition(
            project_node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let result = ResultPort {
        fragment: fragment_id,
        output: fragment.nodes()[&project_node].output.clone(),
        fields: Box::from([ResultField {
            domain: novarocks_physical_plan::ResultValueDomain::Plain,
            name: "controlled_sample".into(),
            alias: None,
            value,
            ty: result_type,
        }]),
    };
    Ok(Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([17; 16]).unwrap(),
                constants,
                fragment,

                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters,
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                pruning: FrozenFragmentPruning::try_new(fragment_id, vec![], &Control).unwrap(),
                layouts: Default::default(),
            },
            crate::testkit::ADMISSION,
            &Control,
        )
        .unwrap(),
    ))
}

pub fn compile(
    source: Arc<FragmentPackage>,
    functions: &PureEngineFunctionCatalog,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    compile_fragment(
        validate_fragment_connectors(source, &connectors, &Control).unwrap(),
        functions,
        crate::testkit::options(),
        &Control,
    )
}
