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
//! Exact selected SQL binding and immutable execution admission.
//! Full source/environment refinement and preparation remain separate gates.
use super::SqlFunctionCatalog;
use novarocks_constant_types::ConstantBackingIdentity;
use novarocks_functions::{
    FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
    FunctionKind, FunctionSpecializationFailure, HigherOrderBindingCandidate,
    PureEngineFunctionCatalog, ResolvedFunctionBinding,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Arc;

#[derive(Clone, Debug)]
struct ScalarPresenceCatalog {
    original: Arc<dyn SqlFunctionCatalog>,
    installed: Option<Arc<PureEngineFunctionCatalog>>,
    description_parameters: Arc<[ConstantBackingIdentity]>,
}

pub(super) fn scope(original: Arc<dyn SqlFunctionCatalog>) -> Arc<dyn SqlFunctionCatalog> {
    Arc::new(ScalarPresenceCatalog {
        original,
        installed: None,
        description_parameters: Arc::from([]),
    })
}
pub(super) fn scope_execution(
    original: Arc<dyn SqlFunctionCatalog>,
    installed: Arc<PureEngineFunctionCatalog>,
) -> Arc<dyn SqlFunctionCatalog> {
    Arc::new(ScalarPresenceCatalog {
        original,
        installed: Some(installed),
        description_parameters: Arc::from([]),
    })
}

pub(super) fn scope_description(
    original: Arc<dyn SqlFunctionCatalog>,
    description_parameters: Arc<[ConstantBackingIdentity]>,
) -> Arc<dyn SqlFunctionCatalog> {
    Arc::new(ScalarPresenceCatalog {
        original,
        installed: None,
        description_parameters,
    })
}

fn admission_error(error: FunctionSpecializationFailure) -> FunctionBindingError {
    match error {
        FunctionSpecializationFailure::Control(cause) => FunctionBindingError::Control(cause),
        FunctionSpecializationFailure::MissingPureImplementation(overload) => {
            FunctionBindingError::UnavailableImplementation(overload)
        }
        FunctionSpecializationFailure::Binding(error) => error,
        other => FunctionBindingError::InvalidBinding(other.to_string().into()),
    }
}

impl ScalarPresenceCatalog {
    fn admit_selection(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: FunctionKind,
        selected: &novarocks_functions::FunctionBindingSelection,
        logical_argument_count: usize,
        lifecycle: novarocks_functions::PureCallLifecycle,
        arguments: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<novarocks_functions::PureKernelAbi, FunctionBindingError> {
        let loan = self
            .pure_overload_declaration_observed(function, kind, &selected.overload, control)
            .map_err(admission_error)?;
        let is_unresolved = |ordinal| {
            self.unresolved_description_argument(
                arguments.get(ordinal),
                selected.argument_types.get(ordinal),
            )
        };
        if self.has_unresolved_description_argument(arguments.len(), &is_unresolved, control)? {
            loan.admit_selected_partial_lifecycle_observed(
                selected,
                logical_argument_count,
                lifecycle,
                &is_unresolved,
                control,
            )?;
        } else {
            loan.admit_selected_lifecycle_observed(
                selected,
                logical_argument_count,
                lifecycle,
                control,
            )?;
        }
        Ok(loan.implementation().abi)
    }
    fn unresolved_description_argument(
        &self,
        source: Option<&FunctionArgument>,
        selected: Option<&FunctionArgumentType>,
    ) -> bool {
        let (
            Some(FunctionArgument::Value {
                constant: Some(source),
                ..
            }),
            Some(FunctionArgumentType::Value(selected)),
        ) = (source, selected)
        else {
            return false;
        };
        selected.data_type() == &arrow::datatypes::DataType::Null
            && self
                .description_parameters
                .binary_search(&source.pool().backing_identity())
                .is_ok()
    }

    fn has_unresolved_description_argument(
        &self,
        argument_count: usize,
        is_unresolved: &dyn Fn(usize) -> bool,
        control: &dyn PureCompileControl,
    ) -> Result<bool, FunctionBindingError> {
        if self.description_parameters.is_empty() {
            return Ok(false);
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let mut partial = false;
        for ordinal in 0..argument_count {
            work.step()?;
            if is_unresolved(ordinal) {
                partial = true;
                break;
            }
        }
        work.finish()?;
        Ok(partial)
    }

    fn admit(
        &self,
        mut binding: ResolvedFunctionBinding,
        arguments: &[FunctionArgument],
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let actual_abi = self.admit_selection(
            &binding.function_id,
            binding.kind,
            &binding.selected,
            binding.logical_argument_count,
            novarocks_functions::PureCallLifecycle::from_kind(binding.kind),
            arguments,
            control,
        )?;
        binding.admitted_execution_abi = Some(actual_abi);
        Ok(binding)
    }
}
impl SqlFunctionCatalog for ScalarPresenceCatalog {
    fn name_diagnostic(&self, name: &str) -> Option<&novarocks_functions::NameDiagnostic> {
        match &self.installed {
            Some(installed) => installed.metadata().name_diagnostic(name),
            None => self.original.name_diagnostic(name),
        }
    }

    fn session_scalar(&self, name: &str) -> Option<&novarocks_functions::SessionScalar> {
        match &self.installed {
            Some(installed) => installed.metadata().session_scalar(name),
            None => self.original.session_scalar(name),
        }
    }

    fn scalar_time_dependencies(
        &self,
        binding: &ResolvedFunctionBinding,
    ) -> &[novarocks_scalar_types::SemanticParameterKey] {
        match &self.installed {
            Some(installed) => installed.metadata().scalar_time_dependencies(binding),
            None => self.original.scalar_time_dependencies(binding),
        }
    }

    fn admit_bound_lifecycle_observed(
        &self,
        binding: &ResolvedFunctionBinding,
        lifecycle: novarocks_functions::PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.admit_call_lifecycle_observed(binding, &[], lifecycle, control)
    }

    fn admit_call_lifecycle_observed(
        &self,
        binding: &ResolvedFunctionBinding,
        arguments: &[FunctionArgument],
        lifecycle: novarocks_functions::PureCallLifecycle,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.admit_selection(
            &binding.function_id,
            binding.kind,
            &binding.selected,
            binding.logical_argument_count,
            lifecycle,
            arguments,
            control,
        )
        .map(|_| ())
    }

    fn admit_bound_environment_observed(
        &self,
        binding: &ResolvedFunctionBinding,
        environment: &[novarocks_scalar_types::SemanticParameterRef],
        parameters: &novarocks_scalar_types::SemanticParameters,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let loan = self
            .pure_overload_declaration_observed(
                &binding.function_id,
                binding.kind,
                &binding.selected.overload,
                control,
            )
            .map_err(admission_error)?;
        loan.admit_frozen_environment_observed(&binding.selected, environment, parameters, control)
    }
    fn admit_authored_environment_observed(
        &self,
        binding: &crate::binding::SqlFunctionBinding,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        use novarocks_scalar_types::{
            CompileCheckpoints, CompilePhase, SemanticParameterProjectionError, SemanticParameters,
        };
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            let (references, entries): (Vec<_>, Vec<_>) = binding
                .statement_time_parameters()
                .map(|(reference, value)| (reference, (reference.id, value)))
                .unzip();
            if references.is_empty() {
                return self.admit_bound_environment_observed(
                    binding.resolved(),
                    &[],
                    &SemanticParameters::default(),
                    control,
                );
            }
            let parameters =
                SemanticParameters::try_new_observed(entries, &mut work).map_err(|error| {
                    match error {
                        SemanticParameterProjectionError::Control(cause) => {
                            FunctionBindingError::Control(cause)
                        }
                        SemanticParameterProjectionError::Parameter(_) => {
                            FunctionBindingError::UnavailableImplementation(
                                binding.selected.overload.clone(),
                            )
                        }
                    }
                })?;
            self.admit_bound_environment_observed(
                binding.resolved(),
                &references,
                &parameters,
                control,
            )
        })();
        if matches!(&result, Err(FunctionBindingError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }
    fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog> {
        Arc::new(self.clone())
    }
    fn select_exact_overload_observed(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<novarocks_functions::FunctionBindingSelection>,
        novarocks_functions::FunctionBindingError,
    > {
        self.select_exact_for_lifecycle_observed(
            function,
            kind,
            overload,
            request,
            novarocks_functions::PureCallLifecycle::from_kind(kind),
            control,
        )
    }

    fn select_exact_for_lifecycle_observed(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        lifecycle: novarocks_functions::PureCallLifecycle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<novarocks_functions::FunctionBindingSelection>,
        novarocks_functions::FunctionBindingError,
    > {
        let selected = self.original.select_exact_for_lifecycle_observed(
            function, kind, overload, request, lifecycle, control,
        )?;
        if selected.overload != *overload {
            return Err(FunctionBindingError::InvalidBinding(
                "binding owner selected a different exact overload".into(),
            ));
        }
        self.admit_selection(
            function,
            kind,
            &selected,
            request.logical_argument_count,
            lifecycle,
            request.arguments,
            control,
        )?;
        Ok(selected)
    }
    fn pure_overload_declaration_observed<'a>(
        &'a self,
        _function_id: &novarocks_functions::FunctionId,
        _kind: novarocks_functions::FunctionKind,
        _overload: &novarocks_functions::FunctionOverloadId,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureOverloadDeclaration<'a>,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        match &self.installed {
            Some(installed) => {
                installed.installed_overload_observed(_function_id, _kind, _overload, control)
            }
            None => self.original.pure_overload_declaration_observed(
                _function_id,
                _kind,
                _overload,
                control,
            ),
        }
    }
    fn prepare_fresh_selected(
        &self,
        _input: novarocks_functions::CallEffectInput<'_>,
        _selected: Arc<novarocks_functions::FunctionBindingSelection>,
        _options: novarocks_functions::PureCallPreparation,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureCallSpecialization,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        match &self.installed {
            Some(installed) => {
                installed.installed_overload_observed(
                    _input.function_id,
                    _input.kind,
                    &_selected.overload,
                    control,
                )?;
                installed.prepare_fresh(_input, _selected, _options, control)
            }
            None => self
                .original
                .prepare_fresh_selected(_input, _selected, _options, control),
        }
    }
    fn resolve_scalar_signature(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original
            .resolve_scalar_signature(name, arg_types, control)
    }
    fn recognizes_scalar_name(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn PureCompileControl,
    ) -> Result<bool, novarocks_functions::FunctionResolutionError> {
        self.original
            .recognizes_scalar_name(name, arg_types, control)
    }

    fn resolve_scalar_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_scalar_binding(_name, _arguments, control)?;
        self.admit(binding, _arguments, control)
    }

    fn begin_higher_order_binding(
        &self,
        name: &str,
        ordinary: &[FunctionArgument],
        lambda_ordinal: usize,
        lambda_arities: &[usize],
        control: &dyn PureCompileControl,
    ) -> Result<HigherOrderBindingCandidate, FunctionBindingError> {
        self.original.begin_higher_order_binding(
            name,
            ordinary,
            lambda_ordinal,
            lambda_arities,
            control,
        )
    }

    fn finish_higher_order_binding(
        &self,
        candidate: &HigherOrderBindingCandidate,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let binding = self
            .original
            .finish_higher_order_binding(candidate, request, control)?;
        self.admit(binding, request.arguments, control)
    }

    fn resolve_scalar_operator_binding(
        &self,
        operator: novarocks_scalar_types::OperatorFunction,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let binding = self
            .original
            .resolve_scalar_operator_binding(operator, request, control)?;
        self.admit(binding, request.arguments, control)
    }

    fn resolve_trusted_scalar_binding(
        &self,
        function: &novarocks_functions::FunctionId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let binding = self
            .original
            .resolve_trusted_scalar_binding(function, request, control)?;
        self.admit(binding, request.arguments, control)
    }

    fn finish_scalar_binding(
        &self,
        function: &novarocks_functions::FunctionId,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let binding = self
            .original
            .finish_scalar_binding(function, overload, request, control)?;
        self.admit(binding, request.arguments, control)
    }

    fn resolve_scalar_binding_with_expected_result(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        _expected: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_scalar_binding_with_expected_result(_name, _arguments, _expected, control)?;
        self.admit(binding, _arguments, control)
    }
    fn resolve_array_common_coercion_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        _target: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_array_common_coercion_binding(_argument, _target, control)?;
        self.admit(binding, std::slice::from_ref(_argument), control)
    }
    fn resolve_value_conversion_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        _target: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_value_conversion_binding(_argument, _target, control)?;
        self.admit(binding, std::slice::from_ref(_argument), control)
    }
    fn resolve_json_canonical_key_binding(
        &self,
        argument: &novarocks_functions::FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_json_canonical_key_binding(argument, control)?;
        self.admit(binding, std::slice::from_ref(argument), control)
    }
    fn resolve_json_canonical_key_view_binding(
        &self,
        argument: &novarocks_functions::FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_json_canonical_key_view_binding(argument, control)?;
        self.admit(binding, std::slice::from_ref(argument), control)
    }
    fn resolve_window_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_window_binding(_name, _arguments, control)?;
        self.admit(binding, _arguments, control)
    }
    fn finish_window_binding(
        &self,
        original: &novarocks_functions::ResolvedFunctionBinding,
        arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .finish_window_binding(original, arguments, control)?;
        self.admit(binding, arguments, control)
    }
    fn resolve_table_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_table_binding(_name, _arguments, control)?;
        self.admit(binding, _arguments, control)
    }
    fn contains_aggregate(&self, name: &str) -> bool {
        self.original.contains_aggregate(name)
    }
    fn contains_window(&self, name: &str) -> bool {
        self.original.contains_window(name)
    }
    fn resolve_distinct_aggregate(
        &self,
        name: &str,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self
            .original
            .resolve_distinct_aggregate(name, request, control)?;
        self.admit(binding, request.arguments, control)
    }
    fn resolve_aggregate_binding(
        &self,
        _name: &str,
        _logical_argument_count: usize,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self.original.resolve_aggregate_binding(
            _name,
            _logical_argument_count,
            _arguments,
            control,
        )?;
        self.admit(binding, _arguments, control)
    }
    fn select_window_aggregate(
        &self,
        name: &str,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let mut binding = self
            .original
            .select_window_aggregate(name, request, control)?;
        // Freeze the installed identity now. Only finish_sql_aggregate knows
        // the update channels and can admit the carrier for this invocation.
        let declaration = self
            .pure_overload_declaration_observed(
                &binding.function_id,
                binding.kind,
                &binding.selected.overload,
                control,
            )
            .map_err(admission_error)?;
        binding.admitted_execution_abi = Some(declaration.implementation().abi);
        Ok(binding)
    }

    fn resolve_aggregate_binding_trusted(
        &self,
        name: &str,
        logical_argument_count: usize,
        arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        let binding = self.original.resolve_aggregate_binding_trusted(
            name,
            logical_argument_count,
            arguments,
            control,
        )?;
        self.admit(binding, arguments, control)
    }
    fn resolve_aggregate_signature(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original
            .resolve_aggregate_signature(name, arg_types, control)
    }
    fn resolve_aggregate_update_signature(
        &self,
        name: &str,
        logical_arg_types: &[arrow::datatypes::DataType],
        update_arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original.resolve_aggregate_update_signature(
            name,
            logical_arg_types,
            update_arg_types,
            control,
        )
    }
    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        self.original
            .resolve_aggregate_trusted(name, arg_types, control)
    }
    fn volatility(&self, name: &str) -> novarocks_functions::FunctionVolatility {
        self.original.volatility(name)
    }
    fn execution_seal(&self) -> Option<&Arc<PureEngineFunctionCatalog>> {
        self.installed.as_ref()
    }

    fn snapshot_with_execution(
        &self,
        installed: Arc<PureEngineFunctionCatalog>,
    ) -> Arc<dyn SqlFunctionCatalog> {
        if self
            .installed
            .as_ref()
            .is_some_and(|original| Arc::ptr_eq(original, &installed))
        {
            return self.snapshot();
        }
        scope_execution(Arc::clone(&self.original), installed)
    }

    fn snapshot_for_description(
        &self,
        description_parameters: Arc<[ConstantBackingIdentity]>,
    ) -> Arc<dyn SqlFunctionCatalog> {
        let mut scoped = self.clone();
        scoped.description_parameters = description_parameters;
        Arc::new(scoped)
    }

    fn snapshot_for_scalar_presence(&self) -> Arc<dyn SqlFunctionCatalog> {
        Arc::new(self.clone())
    }
}
