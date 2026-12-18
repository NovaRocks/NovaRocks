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

use crate::{LocalCompileOptions, ProviderValidatedFragment, validate_fragment_providers};
use arrow_schema::DataType;
use novarocks_connector_api::PureProviderProgramCatalog;
use novarocks_functions::{
    CallEffectInput, ConstantValue, FunctionBindingRequest, FunctionId, FunctionKind,
    FunctionResultType, KernelEvaluationControl, KernelFailure, PureCallPreparation,
    PureEngineFunctionCatalog, ScopedExpressionEffects,
};
use novarocks_physical_plan::{
    FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage, FragmentPackageInput, FragmentSink,
    FrozenFragmentPruning, NodeId, PipelineDopDomain, PlanVersionId, ResultField, ResultPort,
    ValueOrigin,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, ControlShape, DecimalOverflowPolicy, EvaluationDemand,
    FunctionValueType, PureCompileControl, SemanticParameters,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

pub struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn options(dop: usize) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(dop).unwrap(),
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        ..crate::testkit::options()
    }
}

pub fn package(functions: &PureEngineFunctionCatalog, projections: usize) -> Arc<FragmentPackage> {
    package_with_case(functions, projections, PackageCase::Ordinary)
}

#[derive(Clone, Copy)]
pub enum PackageCase {
    Ordinary,
    EmptyProject,
    NestedProject,
    PowerOfTwoDomain,
    DuplicateProducedValue,
    ForgedEffects,
    MissingFunction,
    TwoEmptyRows,
}

pub fn package_with_case(
    functions: &PureEngineFunctionCatalog,
    projections: usize,
    case: PackageCase,
) -> Arc<FragmentPackage> {
    use novarocks_expression_types::*;
    assert!(projections > 0 || matches!(case, PackageCase::EmptyProject));
    let request = FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let bound = functions
        .metadata()
        .resolve_bound_user("rand", FunctionKind::Scalar, request, &FixtureControl)
        .unwrap();
    let selected = Arc::new(bound.selected.clone());
    let FunctionResultType::Scalar(result_type) = &selected.result_type else {
        panic!("RAND result is scalar")
    };
    let parameters = SemanticParameters::try_new([]).unwrap();
    let fragment_id = FragmentId::new(27);
    let (values_node, filter_node, project_node, limit_node) = (
        NodeId::new(u32::MAX),
        NodeId::new(0),
        NodeId::new(41),
        NodeId::new(7),
    );
    let mut builder = FragmentBuilder::new(fragment_id);
    builder
        .add_values(
            values_node,
            if matches!(case, PackageCase::TwoEmptyRows) {
                vec![Box::default(), Box::default()].into_boxed_slice()
            } else {
                Box::from([Box::default()])
            },
            Box::default(),
        )
        .unwrap();
    let predicate_type = FunctionValueType::new(DataType::Boolean, false);
    let predicate_value = ConstantValue::from_boolean(
        Arc::new(predicate_type.try_to_field("predicate").unwrap()),
        predicate_type.clone(),
        true,
        options(1).constants,
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let pool = novarocks_constant_types::ConstantPoolId::new(0);
    let mut constants = novarocks_constant_types::ConstantPools::empty();
    constants
        .insert(pool, predicate_value.pool().clone())
        .unwrap();
    let predicate = builder
        .unit(filter_node)
        .unwrap()
        .add(
            None,
            predicate_type,
            ExprKind::Constant(novarocks_constant_types::ConstantReference {
                pool,
                ordinal: predicate_value.ordinal(),
            }),
        )
        .unwrap();
    let predicate = builder
        .unit(filter_node)
        .unwrap()
        .root(predicate, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    builder
        .add_filter(filter_node, values_node, Box::from([predicate]))
        .unwrap();
    let mut projected = Vec::new();
    let mut output = Vec::new();
    let mut definitions = Vec::new();
    for _ in 0..projections {
        let mut function = BoundFunction::from_exact_signature(
            if matches!(case, PackageCase::MissingFunction) {
                FunctionId::try_new("fixture.uninstalled.scalar/zero/v1").unwrap()
            } else {
                bound.function_id.clone()
            },
            selected.overload.clone(),
            bound.kind,
            selected.argument_types.clone(),
            result_type.clone(),
        );
        function.legacy_metadata = Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: bound.semantics.volatility,
            argument_evaluation: bound.semantics.argument_evaluation,
            failure_behavior: bound.semantics.failure_behavior,
            intrinsic_row_error: bound.semantics.intrinsic_row_error,
            semantic_parameters: Box::default(),
        });
        let definition = builder
            .unit(project_node)
            .unwrap()
            .add(
                None,
                result_type.clone(),
                ExprKind::FunctionCall {
                    function,
                    args: Box::default(),
                },
            )
            .unwrap();
        builder
            .unit(project_node)
            .unwrap()
            .request(
                definition,
                PhysicalCallRequest {
                    json_path: None,
                    arguments: Box::default(),
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
            )
            .unwrap();
        builder
            .unit(project_node)
            .unwrap()
            .definition_control(
                definition,
                DefinitionControl {
                    shape: ControlShape::OrderedNull,
                    temporal_sources: None,
                },
            )
            .unwrap();
        let root = builder
            .unit(project_node)
            .unwrap()
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let value = builder
            .add_value(
                result_type.clone(),
                ValueOrigin::Expr {
                    node: project_node,
                    root,
                },
            )
            .unwrap();
        definitions.push(definition);
        projected.push((root, value));
        output.push(value);
    }
    if matches!(case, PackageCase::DuplicateProducedValue) {
        let root = builder
            .unit(project_node)
            .unwrap()
            .root(definitions[0], EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        projected.push((root, output[0]));
        output.push(output[0]);
    }
    builder
        .add_project(
            project_node,
            filter_node,
            projected.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )
        .unwrap();
    let limit_input = if matches!(case, PackageCase::NestedProject) {
        let node = NodeId::new(42);
        let definition = builder
            .unit(node)
            .unwrap()
            .add(None, result_type.clone(), ExprKind::input(output[0]))
            .unwrap();
        let root = builder
            .unit(node)
            .unwrap()
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let value = builder
            .add_value(result_type.clone(), ValueOrigin::Expr { node, root })
            .unwrap();
        builder
            .add_project(
                node,
                project_node,
                Box::from([(root, value)]),
                Box::from([value]),
            )
            .unwrap();
        output = vec![value];
        node
    } else {
        project_node
    };
    builder
        .add_limit(
            limit_node,
            limit_input,
            Some(1),
            0,
            novarocks_physical_plan::LimitPhase::Single,
        )
        .unwrap();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &FixtureControl,
        CompilePhase::Validate,
    )
    .unwrap();
    for node in [
        Some(filter_node),
        (projections > 0).then_some(project_node),
        (limit_input != project_node).then_some(limit_input),
    ]
    .into_iter()
    .flatten()
    {
        let ports = builder.node_ports(node).unwrap();
        let draft = builder.take_unit_builder(node).unwrap();
        let sealed = draft.seal(ports, &mut work).unwrap();
        let mut claims = BTreeMap::new();
        for (&id, invocation) in sealed.uses() {
            if !matches!(
                sealed.definition(invocation.definition).unwrap().kind,
                ExprKind::FunctionCall { .. }
            ) {
                continue;
            }
            let context = invocation.context;
            let authored = functions
                .prepare_fresh(
                    CallEffectInput {
                        context: context.into(),
                        argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&[]),
                        function_id: &bound.function_id,
                        kind: bound.kind,
                        selected: &selected,
                        request,
                        environment: &[],
                        parameters: &parameters,
                        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                        proof_scope: novarocks_scalar_types::CallProofScope::Region(context.region),
                    },
                    selected.clone(),
                    PureCallPreparation::Scalar {
                        arguments: ScopedExpressionEffects::pure_value(context),
                    },
                    &FixtureControl,
                )
                .unwrap();
            let mut effects = authored.call_contract().effects().clone();
            if matches!(case, PackageCase::ForgedEffects) {
                effects.value_stability = novarocks_functions::FunctionVolatility::Immutable;
            }
            claims.insert(
                id,
                ExpressionCallClaim {
                    context,
                    effects,
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            );
        }
        let unit = sealed.finish(claims, &mut work).unwrap();
        builder.install_unit(node, Arc::new(unit)).unwrap();
    }
    let fragment = builder
        .finish_definition(
            limit_node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: if matches!(case, PackageCase::PowerOfTwoDomain) {
                    4
                } else {
                    1
                },
                requires_power_of_two: matches!(case, PackageCase::PowerOfTwoDomain),
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let result = ResultPort {
        fragment: fragment_id,
        output: fragment.nodes()[&limit_node].output.clone(),
        fields: output
            .into_iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("sample_{ordinal}").into_boxed_str(),
                alias: None,
                value,
                ty: fragment.values()[&value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([27; 16]).unwrap(),
                constants,
                fragment,

                pruning: FrozenFragmentPruning::try_new(fragment_id, vec![], &FixtureControl)
                    .unwrap(),
                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters,
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                layouts: Default::default(),
            },
            crate::testkit::ADMISSION,
            &FixtureControl,
        )
        .unwrap(),
    )
}

pub fn providers(package: Arc<FragmentPackage>) -> ProviderValidatedFragment {
    let catalog =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    validate_fragment_providers(package, &catalog, &FixtureControl).unwrap()
}

pub struct EvaluationControl;
impl KernelEvaluationControl for EvaluationControl {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("RAND must not wait")
    }
}

pub fn causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}
