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

//! Checked call declarations built from actual Functions preparation.
use super::register_constant;
use novarocks_constant_types::{ConstantPools, ConstantValidation};
use novarocks_expression_types::{
    BoundExprSet, BoundExprSetBuilder, BoundFunction, ExprId, ExprKind, LegacyBindingMetadata,
    PhysicalCallRequest, SealedUnit,
};
use novarocks_function_types::{FunctionArgument as StaticFunctionArgument, FunctionCandidate};
use novarocks_functions::{
    FunctionArgument, FunctionBindingRequest, FunctionBindingSelection, FunctionKind,
    FunctionResultType, PureEngineFunctionCatalog, ResolvedFunctionBinding,
};
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, ControlShape, DecimalOverflowPolicy, FunctionValueType,
    OperatorFunction, PureCompileControl, SemanticParameters,
};
use std::{collections::BTreeMap, sync::Arc};

/// The first resolver request and selected owner of a checked call definition.
pub struct ClaimAuthor {
    function: BoundFunction,
    #[expect(
        dead_code,
        reason = "the installed catalogue reconstructs this selection when authorship runs"
    )]
    selected: Arc<FunctionBindingSelection>,
    arguments: Vec<FunctionArgument>,
    decimal_policy: DecimalOverflowPolicy,
    expected_result_type: Option<FunctionValueType>,
    #[expect(
        dead_code,
        reason = "declared fixture shapes are not the control author; the installed catalogue is"
    )]
    shape: ControlShape,
}

impl ClaimAuthor {
    /// Preserve fixtures constructed through the legacy binding metadata path.
    pub fn with_legacy_binding(
        functions: &PureEngineFunctionCatalog,
        name: &str,
        arguments: Vec<FunctionArgument>,
        shape: ControlShape,
        expected_result_type: Option<FunctionValueType>,
        constant_policy: ConstantValidation,
        control: &dyn PureCompileControl,
    ) -> Self {
        let bound = resolve(
            functions,
            name,
            &arguments,
            expected_result_type.as_ref(),
            control,
        );
        Self::from_resolved_legacy_binding(
            bound,
            arguments,
            shape,
            expected_result_type,
            constant_policy,
        )
    }

    pub(super) fn from_resolved_legacy_binding(
        bound: ResolvedFunctionBinding,
        arguments: Vec<FunctionArgument>,
        shape: ControlShape,
        expected_result_type: Option<FunctionValueType>,
        _constant_policy: ConstantValidation,
    ) -> Self {
        let FunctionResultType::Scalar(result) = &bound.selected.result_type else {
            panic!("scalar owner")
        };
        let function = legacy_scalar_function(&bound, result);
        let selected = Arc::new(bound.selected);
        Self {
            function,
            selected,
            arguments,
            decimal_policy: DecimalOverflowPolicy::ReportError,
            expected_result_type,
            shape,
        }
    }

    /// Keep the exact signature and its installed ordinary argument protocol.
    pub fn with_exact_ordinary_binding(
        functions: &PureEngineFunctionCatalog,
        name: &str,
        arguments: Vec<FunctionArgument>,
        _constant_policy: ConstantValidation,
        control: &dyn PureCompileControl,
    ) -> Self {
        let bound = resolve(functions, name, &arguments, None, control);
        let selected = Arc::new(bound.selected);
        let FunctionResultType::Scalar(result) = &selected.result_type else {
            panic!("scalar owner")
        };
        let declaration = functions
            .metadata()
            .pure_overload_declaration_observed(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                control,
            )
            .unwrap();
        let shape = match declaration.effects().argument_control {
            ArgumentControl::Eager => ControlShape::Eager,
            ArgumentControl::OrderedNull => ControlShape::OrderedNull,
            other => panic!("the exact scalar owner must declare ordinary control, got {other:?}"),
        };
        let function = BoundFunction::from_exact_signature(
            bound.function_id,
            selected.overload.clone(),
            bound.kind,
            selected.argument_types.clone(),
            result.clone(),
        );
        Self {
            function,
            selected,
            arguments,
            decimal_policy: DecimalOverflowPolicy::ReportError,
            expected_result_type: None,
            shape,
        }
    }

    pub fn with_decimal_policy(mut self, policy: DecimalOverflowPolicy) -> Self {
        self.decimal_policy = policy;
        self
    }

    pub fn function(&self) -> &BoundFunction {
        &self.function
    }

    pub fn result(&self) -> FunctionValueType {
        self.function.result_type.clone()
    }

    fn request(&self) -> FunctionBindingRequest<'_> {
        FunctionBindingRequest {
            arguments: &self.arguments,
            logical_argument_count: self.arguments.len(),
            expected_result_type: self.expected_result_type.as_ref(),
        }
    }
}

pub(super) fn legacy_scalar_function(
    bound: &ResolvedFunctionBinding,
    result: &FunctionValueType,
) -> BoundFunction {
    BoundFunction {
        function_id: bound.function_id.clone(),
        overload: bound.selected.overload.clone(),
        kind: bound.kind,
        argument_types: bound.selected.argument_types.clone(),
        result_type: result.clone(),
        legacy_metadata: Some(LegacyBindingMetadata {
            volatility: bound.semantics.volatility,
            argument_evaluation: bound.semantics.argument_evaluation,
            failure_behavior: bound.semantics.failure_behavior,
            intrinsic_row_error: bound.semantics.intrinsic_row_error,
            semantic_parameters: Box::default(),
        }),
    }
}

fn resolve(
    functions: &PureEngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
    expected_result_type: Option<&FunctionValueType>,
    control: &dyn PureCompileControl,
) -> ResolvedFunctionBinding {
    let request = FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type,
    };
    let metadata = functions.metadata();
    if expected_result_type.is_some() {
        metadata.resolve_bound_trusted(name, FunctionKind::Scalar, request, control)
    } else {
        metadata.resolve_bound_user(name, FunctionKind::Scalar, request, control)
    }
    .unwrap()
}

pub fn add_call(
    draft: &mut BoundExprSetBuilder,
    authors: &mut BTreeMap<ExprId, ClaimAuthor>,
    owner: ClaimAuthor,
    arguments: Vec<ExprId>,
) -> ExprId {
    let id = draft
        .add(
            None,
            owner.result(),
            ExprKind::FunctionCall {
                function: owner.function.clone(),
                args: arguments.into_boxed_slice(),
            },
        )
        .unwrap();
    authors.insert(id, owner);
    id
}

/// Bind a test predicate through the installed owner and the actual input definitions.
pub fn add_catalogue_predicate(
    draft: &mut BoundExprSetBuilder,
    pools: &mut ConstantPools,
    operator: novarocks_scalar_types::OperatorFunction,
    sources: Vec<ExprId>,
) -> Result<ExprId, novarocks_functions::FunctionBindingError> {
    let (binding, arguments) = resolve_catalogue_operator(draft, pools, operator, &sources)?;
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("operator selects a scalar");
    };
    let function = legacy_scalar_function(&binding, result);
    let definition = draft
        .add(
            None,
            result.clone(),
            ExprKind::FunctionCall {
                function,
                args: sources.into_boxed_slice(),
            },
        )
        .unwrap();
    draft
        .request(definition, physical_call_request(&arguments, None, pools))
        .unwrap();
    Ok(definition)
}

pub fn add_catalogue_infix_with_policy(
    draft: &mut BoundExprSetBuilder,
    pools: &ConstantPools,
    authors: &mut BTreeMap<ExprId, ClaimAuthor>,
    operator: OperatorFunction,
    sources: [ExprId; 2],
    decimal_policy: DecimalOverflowPolicy,
) -> Result<ExprId, novarocks_functions::FunctionBindingError> {
    assert!(operator.is_infix());
    let (binding, arguments) = resolve_catalogue_operator(draft, pools, operator, &sources)?;
    let author = catalogue_operator_author(binding, arguments, decimal_policy);
    Ok(add_call(draft, authors, author, sources.to_vec()))
}

fn resolve_catalogue_operator(
    draft: &BoundExprSetBuilder,
    pools: &ConstantPools,
    operator: OperatorFunction,
    sources: &[ExprId],
) -> Result<
    (ResolvedFunctionBinding, Vec<FunctionArgument>),
    novarocks_functions::FunctionBindingError,
> {
    let functions =
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let control = &crate::testkit::HarnessControl;
    let mut work = CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )?;
    let mut arguments = Vec::new();
    let mut children = Vec::new();
    for &source in sources {
        let source = draft
            .definition(source)
            .expect("predicate source is present");
        let constant = match source.kind {
            ExprKind::Constant(reference) => Some(
                pools
                    .resolve_observed(reference, &source.ty, &mut work)
                    .unwrap(),
            ),
            _ => None,
        };
        arguments.push(FunctionArgument::Value {
            value_type: source.ty.clone(),
            constant: constant.clone(),
        });
        children.push(crate::typing::ChildTyping {
            value_type: source.ty.clone(),
            constant,
            form: crate::typing::ChildForm::Other,
        });
    }
    if operator == novarocks_scalar_types::OperatorFunction::InList {
        arguments = crate::typing::in_list_arguments(&children, &mut work)
            .expect("fixture has one nonempty ordered candidate group")
            .into();
    }
    work.finish()?;
    let binding = functions.metadata().resolve_bound_trusted_by_id(
        &operator.function_id(),
        FunctionKind::Scalar,
        FunctionBindingRequest {
            logical_argument_count: arguments.len(),
            arguments: &arguments,
            expected_result_type: None,
        },
        control,
    )?;
    Ok((binding, arguments))
}

fn catalogue_operator_author(
    binding: ResolvedFunctionBinding,
    arguments: Vec<FunctionArgument>,
    decimal_policy: DecimalOverflowPolicy,
) -> ClaimAuthor {
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("operator selects a scalar")
    };
    let function = BoundFunction::from_exact_signature(
        binding.function_id,
        binding.selected.overload.clone(),
        binding.kind,
        binding.selected.argument_types.clone(),
        result.clone(),
    );
    ClaimAuthor {
        function,
        selected: Arc::new(binding.selected),
        arguments,
        decimal_policy,
        expected_result_type: None,
        shape: ControlShape::OrderedNull,
    }
}

/// Freeze the original requests using the explicit constant table of the caller.
pub fn register_call_requests(
    draft: &mut BoundExprSetBuilder,
    authors: &BTreeMap<ExprId, ClaimAuthor>,
    constants: &mut ConstantPools,
) {
    for (&definition, owner) in authors {
        let original = owner.request();
        draft
            .request(
                definition,
                physical_call_request(original.arguments, original.expected_result_type, constants),
            )
            .unwrap();
    }
}

pub(super) fn physical_call_request(
    arguments: &[FunctionArgument],
    expected_result_type: Option<&FunctionValueType>,
    constants: &mut ConstantPools,
) -> PhysicalCallRequest {
    let logical_argument_count = arguments.len();
    let arguments = arguments
        .iter()
        .map(|argument| match argument {
            FunctionArgument::Value {
                value_type,
                constant,
            } => StaticFunctionArgument::Value {
                value_type: value_type.clone(),
                constant: constant
                    .as_ref()
                    .map(|value| register_constant(constants, value)),
            },
            FunctionArgument::CandidateGroup {
                element_type,
                members,
            } => StaticFunctionArgument::CandidateGroup {
                element_type: element_type.clone(),
                members: members
                    .iter()
                    .map(|member| FunctionCandidate {
                        value_type: member.value_type.clone(),
                        constant: member
                            .constant
                            .as_ref()
                            .map(|value| register_constant(constants, value)),
                    })
                    .collect(),
            },
            FunctionArgument::Lambda {
                parameter_types,
                result_type,
            } => StaticFunctionArgument::Lambda {
                parameter_types: parameter_types.clone(),
                result_type: result_type.clone(),
            },
        })
        .collect();
    PhysicalCallRequest {
        json_path: None,
        arguments,
        logical_argument_count,
        expected_result_type: expected_result_type.cloned(),
    }
}

pub fn declare_call_controls(
    draft: &mut BoundExprSetBuilder,
    functions: &PureEngineFunctionCatalog,
    constants: &ConstantPools,
    parameters: &SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) {
    let inputs = crate::CallAuthorInputs {
        environment: crate::EvaluationEnvironment {
            constants,
            parameters,
        },
        functions,
        decimal_overflow: &BTreeMap::new(),
    };
    for (definition, control) in crate::author_call_controls(draft, &inputs, work).unwrap() {
        draft.definition_control(definition, control).unwrap();
    }
}

pub fn seal_catalogue_fixture(
    mut draft: BoundExprSetBuilder,
    ports: Vec<novarocks_expression_types::ExprPort>,
    constants: &ConstantPools,
    parameters: &SemanticParameters,
    control: &dyn PureCompileControl,
) -> BoundExprSet {
    let catalogue =
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let mut work =
        CompileCheckpoints::try_new(control, novarocks_scalar_types::CompilePhase::Validate)
            .unwrap();
    declare_call_controls(&mut draft, &catalogue, constants, parameters, &mut work);
    let sealed = draft.seal(ports, &mut work).unwrap();
    let unit = finish_unit(
        &catalogue,
        sealed,
        &BTreeMap::new(),
        constants,
        parameters,
        &mut work,
    );
    work.finish().unwrap();
    unit
}

/// Complete the actual uses of a unit from its sealed control graph.
pub fn finish_unit(
    functions: &PureEngineFunctionCatalog,
    sealed: SealedUnit,
    authors: &BTreeMap<ExprId, ClaimAuthor>,
    constants: &ConstantPools,
    parameters: &SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> BoundExprSet {
    try_finish_unit(functions, sealed, authors, constants, parameters, work).expect("call author")
}

/// Same completion as [`finish_unit`], preserving a recipe refusal for the caller.
pub fn try_finish_unit(
    functions: &PureEngineFunctionCatalog,
    sealed: SealedUnit,
    authors: &BTreeMap<ExprId, ClaimAuthor>,
    constants: &ConstantPools,
    parameters: &SemanticParameters,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BoundExprSet, crate::CallAuthorError> {
    let mut decimal_overflow = authors
        .iter()
        .map(|(&definition, owner)| (definition, owner.decimal_policy))
        .collect::<BTreeMap<_, _>>();
    for definition in sealed.definitions() {
        if let ExprKind::FunctionCall { function, .. } = &definition.kind
            && OperatorFunction::from_function_id(&function.function_id).is_some()
        {
            decimal_overflow
                .entry(definition.id)
                .or_insert(DecimalOverflowPolicy::OutputNull);
        }
    }
    let inputs = crate::CallAuthorInputs {
        environment: crate::EvaluationEnvironment {
            constants,
            parameters,
        },
        functions,
        decimal_overflow: &decimal_overflow,
    };
    let authored = crate::author_unit_calls(&sealed, &inputs, work)?;
    Ok(sealed.finish(authored.claims, work).unwrap())
}
