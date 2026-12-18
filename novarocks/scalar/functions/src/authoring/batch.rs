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

//! Batch algorithms retain only immutable preparation facts. The adapter owns
//! the selected contract and creates state separately for every expression use.

use std::sync::Arc;

use super::{PureCompileControl, ScalarImplementation, registration::preparation_error};
use crate::{
    AggregateStateAllocator, FunctionArgument, FunctionBindingError, FunctionBindingRequest,
    FunctionId, FunctionKind, FunctionOverloadId, FunctionSpecializationFailure,
    InstalledPureKernel, KernelEvaluationControl, KernelFailure, PreparedScalarKernel,
    ResolvedFunctionBinding, ScalarCallContract, ScalarCallInput, ScalarKernelInstance,
    SelectedValues,
    kernel_control::{compile_failure, invalid},
};

/// A witness borrows only arguments from the original request, including constants.
pub type DependencyArguments =
    for<'a> fn(FunctionBindingRequest<'a>) -> Result<&'a [FunctionArgument], KernelFailure>;

#[derive(Clone, Debug)]
pub struct FunctionDependency {
    pub function: FunctionId,
    pub kind: FunctionKind,
    pub overload: Option<FunctionOverloadId>,
    pub arguments: DependencyArguments,
}

impl FunctionDependency {
    /// Resolve a complete target request, including physical channels, logical
    /// arity and expected result. Installation belongs to checked preparation.
    pub fn resolve_validated(
        &self,
        request: FunctionBindingRequest<'_>,
        catalog: &crate::EngineFunctionCatalog,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        let binding = match &self.overload {
            Some(key) => catalog.resolve_bound_trusted_at_overload(
                &self.function,
                self.kind,
                key,
                request,
                control,
            ),
            None => {
                catalog.resolve_bound_trusted_by_id(&self.function, self.kind, request, control)
            }
        }?;
        if request.expected_result_type.is_some() && self.overload.is_none() {
            use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
            let mut work =
                CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
            let result =
                crate::binding::validate_expected_result(&binding.selected, request, &mut work);
            work.finish_result(result, FunctionBindingError::Control)?;
        }
        catalog.validate_bound(&binding, request, control)?;
        Ok(binding)
    }
}

pub struct ResolvedDependency<'a> {
    pub binding: ResolvedFunctionBinding,
    pub installation: &'a InstalledPureKernel,
}

/// A positional view in declaration order. No resolver or catalogue escapes.
pub struct FunctionDependencies<'a>(Vec<ResolvedDependency<'a>>);

impl<'a> FunctionDependencies<'a> {
    pub fn get(&self, index: usize) -> Result<&ResolvedDependency<'a>, KernelFailure> {
        self.0
            .get(index)
            .ok_or_else(|| invalid("undeclared function dependency"))
    }

    pub(crate) fn resolve(
        dependencies: &[FunctionDependency],
        request: FunctionBindingRequest<'_>,
        catalog: Option<&'a crate::EngineFunctionCatalog>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, KernelFailure> {
        let mut resolved = Vec::with_capacity(dependencies.len());
        for spec in dependencies {
            let catalog =
                catalog.ok_or_else(|| invalid("function dependency requires a checked binding"))?;
            let arguments = (spec.arguments)(request)?;
            let witness = FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            };
            let binding = spec
                .resolve_validated(witness, catalog, control)
                .map_err(preparation_error)?;
            let declaration = catalog
                .pure_overload_declaration_observed(
                    &spec.function,
                    spec.kind,
                    &binding.selected.overload,
                    control,
                )
                .map_err(|error| match error {
                    FunctionSpecializationFailure::Control(error) => compile_failure(error),
                    FunctionSpecializationFailure::Binding(error) => preparation_error(error),
                    _ => invalid("function dependency has no installed implementation"),
                })?;
            let installation = declaration
                .checked_installation()
                .map(crate::CheckedPureInstallation::identity)
                .ok_or_else(|| invalid("function dependency requires a checked installation"))?;
            declaration
                .admit_selected_lifecycle_observed(
                    &binding.selected,
                    arguments.len(),
                    crate::PureCallLifecycle::from_kind(spec.kind),
                    control,
                )
                .map_err(preparation_error)?;
            resolved.push(ResolvedDependency {
                binding,
                installation,
            });
        }
        Ok(Self(resolved))
    }
}

/// State is inline and may borrow resources only through the execution host.
/// It must not retain unaccounted backing between evaluations.
pub trait BatchAlgorithm: Send + Sync + 'static {
    type State: Send + 'static;
    const BROADCAST: bool = false;
    const REUSE: bool = false;
    /// Some programs require opaque admission even with no mutable state.
    const REQUIRES_ALLOCATION_HOST: bool = false;

    fn supports_broadcast(&self, _ordinal: usize) -> bool {
        Self::BROADCAST
    }

    fn initialize(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::State, KernelFailure>;

    fn evaluate<'a>(
        &self,
        state: &mut Self::State,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure>;
}

type Prepare = dyn Fn(
        Arc<ScalarCallContract>,
        FunctionBindingRequest<'_>,
        &FunctionDependencies<'_>,
        &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure>
    + Send
    + Sync;

pub struct BatchKernelFactory(pub(super) Box<Prepare>);

pub fn batch<A: BatchAlgorithm>(
    prepare: impl Fn(
        &ScalarCallContract,
        FunctionBindingRequest<'_>,
        &FunctionDependencies<'_>,
        &dyn PureCompileControl,
    ) -> Result<A, KernelFailure>
    + Send
    + Sync
    + 'static,
) -> ScalarImplementation {
    ScalarImplementation::Batch(BatchKernelFactory(Box::new(
        move |contract, request, dependencies, control| {
            let body = prepare(&contract, request, dependencies, control)?;
            Ok(prepared(contract, body))
        },
    )))
}

pub(crate) fn prepared<A: BatchAlgorithm>(
    contract: Arc<ScalarCallContract>,
    body: A,
) -> Arc<dyn PreparedScalarKernel> {
    Arc::new(Prepared {
        contract,
        body: Arc::new(body),
    })
}

struct Prepared<A> {
    contract: Arc<ScalarCallContract>,
    body: Arc<A>,
}

impl<A> std::fmt::Debug for Prepared<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedBatch")
            .field("contract", &self.contract)
            .finish_non_exhaustive()
    }
}

impl<A: BatchAlgorithm> PreparedScalarKernel for Prepared<A> {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }
    fn permits_selected_row_reuse(&self) -> bool {
        A::REUSE
    }
    fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        ordinal < self.contract.value_argument_types().len()
            && self.body.supports_broadcast(ordinal)
    }
    fn instance_retained_upper_bound(&self) -> usize {
        size_of::<Instance<A>>()
    }
    fn instance_inline_allocation_bytes(&self) -> usize {
        // Fixed, hostless operations retain only the shared prepared data.
        // When an instance owns state or needs opaque storage, charge its
        // complete Box before invoking the algorithm's initializer.
        if A::REQUIRES_ALLOCATION_HOST || size_of::<A::State>() != 0 {
            size_of::<Instance<A>>()
        } else {
            0
        }
    }
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }
    fn create_instance_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        let state = self.body.initialize(allocator)?;
        Ok(Box::new(Instance {
            contract: self.contract.clone(),
            body: self.body.clone(),
            state,
        }))
    }
}

struct Instance<A: BatchAlgorithm> {
    contract: Arc<ScalarCallContract>,
    body: Arc<A>,
    state: A::State,
}

impl<A: BatchAlgorithm> ScalarKernelInstance for Instance<A> {
    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
    }
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if !std::ptr::eq(input.contract(), self.contract.as_ref()) {
            return Err(invalid("batch input belongs to a different call contract"));
        }
        self.body.evaluate(&mut self.state, input, control)
    }
}

/// Strict UNKNOWN leaves no active input. The framework emits the selected
/// target's empty array, without asking an algorithm to evaluate any value.
struct EmptyDomain;

impl ScalarImplementation {
    pub fn strict_null() -> Self {
        batch(|contract, _, _, control| {
            control
                .checkpoint(
                    novarocks_scalar_types::CompilePhase::FunctionSpecialization,
                    1,
                )
                .map_err(compile_failure)?;
            let [crate::FunctionArgumentType::Value(source)] =
                contract.selected().argument_types.as_ref()
            else {
                return Err(invalid("NULL lift requires a single input"));
            };
            if source.data_type() != &arrow_schema::DataType::Null
                || contract.effects().null_behavior != super::FunctionNullBehavior::Strict
                || !contract.result_type().nullable()
            {
                return Err(invalid(
                    "NULL lift requires a strict UNKNOWN input and a nullable result",
                ));
            }
            Ok(EmptyDomain)
        })
    }
}

impl BatchAlgorithm for EmptyDomain {
    type State = ();
    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        control.checkpoint(0)?;
        let [argument] = input.arguments() else {
            return Err(invalid("NULL lift requires a single input"));
        };
        crate::kernel_input::validate_argument_observed(
            *argument,
            input.selection(),
            input
                .contract()
                .value_argument_types()
                .next()
                .ok_or_else(|| invalid("NULL lift lost its input"))?,
            control,
        )?;
        if !input.selection().is_empty()
            || !argument.array().as_any().is::<arrow_array::NullArray>()
        {
            return Err(invalid("strict NULL lift requires an empty UNKNOWN domain"));
        }
        let target = input.contract().result_type().data_type();
        let output = arrow_array::new_empty_array(target);
        control.checkpoint(0)?;
        SelectedValues::try_new_observed::<KernelFailure>(
            input.selection(),
            target,
            output,
            Box::default(),
            || control.checkpoint(1),
        )
    }
}
