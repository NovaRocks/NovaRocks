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

//! Table expansion over dense, evaluated argument columns.

use crate::kernel_control::internal;
use crate::kernel_input::EvaluationCheckpoints;
use crate::{
    CallEffectInput, FunctionBindingError, FunctionBindingResolver, FunctionBindingSelection,
    FunctionCallContract, FunctionEffectOwner, FunctionSpecializationFailure,
    KernelEvaluationControl, KernelFailure, ScopedRelationalEffects, TableCallContract,
};
use arrow_array::ArrayRef;
use novarocks_scalar_types::{CallEffects, CompilePhase, PureCompileControl};
use std::{fmt, sync::Arc};

#[cfg(test)]
mod tests;

/// A contiguous range of children belonging to one parent row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpansionRange {
    pub parent: usize,
    pub start: usize,
    pub len: usize,
}

pub type CheckedTablePreparation<O> = for<'a, 'b> fn(
    &O,
    CallEffectInput<'a>,
    &crate::CheckedCallEffectInput<'b>,
    Arc<TableCallContract>,
    &dyn PureCompileControl,
) -> Result<
    Arc<dyn PreparedTableKernel>,
    crate::CheckedOwnerFailure<KernelFailure>,
>;

pub trait PreparedTableKernel: Send + Sync + fmt::Debug + 'static {
    fn contract(&self) -> &Arc<TableCallContract>;
    /// Return one expansion length per parent in input order.
    fn expansion_lengths(
        &self,
        arguments: &[ArrayRef],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Vec<usize>, KernelFailure>;
    /// Borrow the source of a variable-width output cell for page sizing.
    /// Padding and generated cells without a backing input have no source.
    fn expansion_source<'a>(
        &self,
        _arguments: &'a [ArrayRef],
        _result: usize,
        _parent: usize,
        _position: usize,
    ) -> Result<Option<(&'a ArrayRef, usize)>, KernelFailure> {
        Ok(None)
    }
    /// Produce all requested relation columns, padding short inputs with NULLs.
    fn expand(
        &self,
        arguments: &[ArrayRef],
        ranges: &[ExpansionRange],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure>;
}

pub trait PureTableImplementation:
    FunctionBindingResolver + FunctionEffectOwner<Error = FunctionBindingError>
{
    fn prepare_table(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<TableCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedTableKernel>, KernelFailure>;
    /// Registered production entry point for this exact overload.
    fn checked_table_preparation(
        &self,
        _overload: &crate::FunctionOverloadId,
    ) -> Option<crate::CheckedPureRoute<CheckedTablePreparation<Self>>>
    where
        Self: Sized,
    {
        None
    }

    fn prepare_table_checked(
        &self,
        _input: CallEffectInput<'_>,
        _checked: &crate::CheckedCallEffectInput<'_>,
        _contract: Arc<TableCallContract>,
        _control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedTableKernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        Err(crate::CheckedOwnerFailure::UnconvertedOwner)
    }
}
#[derive(Debug)]
pub struct TableSpecialization {
    prepared: Arc<dyn PreparedTableKernel>,
    effects: ScopedRelationalEffects,
}
impl TableSpecialization {
    pub fn prepared(&self) -> &Arc<dyn PreparedTableKernel> {
        &self.prepared
    }
    pub const fn effects(&self) -> ScopedRelationalEffects {
        self.effects
    }
    pub fn into_prepared(self) -> Arc<dyn PreparedTableKernel> {
        self.prepared
    }
}
pub fn specialize_table<O: PureTableImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    arguments: ScopedRelationalEffects,
    control: &dyn PureCompileControl,
) -> Result<TableSpecialization, FunctionSpecializationFailure> {
    specialize_table_once(owner, input, selected, None, arguments, control)
}
pub fn specialize_frozen_table<O: PureTableImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: &CallEffects,
    arguments: ScopedRelationalEffects,
    control: &dyn PureCompileControl,
) -> Result<TableSpecialization, FunctionSpecializationFailure> {
    specialize_table_once(owner, input, selected, Some(frozen), arguments, control)
}
fn specialize_table_once<O: PureTableImplementation + ?Sized>(
    owner: &O,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    arguments: ScopedRelationalEffects,
    control: &dyn PureCompileControl,
) -> Result<TableSpecialization, FunctionSpecializationFailure> {
    specialize_table_once_core(
        owner,
        input,
        selected,
        frozen,
        arguments,
        control,
        |arguments| {
            crate::specialization::refine_once_for_specialization(
                owner, input, frozen, arguments, control,
            )
        },
        |contract| {
            owner
                .prepare_table(input, contract, control)
                .map_err(FunctionSpecializationFailure::from)
        },
    )
}

pub(crate) fn specialize_table_once_checked<O: PureTableImplementation + ?Sized>(
    owner: &O,
    checked: &crate::CheckedCallEffectInput<'_>,
    input: CallEffectInput<'_>,
    selected: Arc<FunctionBindingSelection>,
    frozen: Option<&CallEffects>,
    arguments: ScopedRelationalEffects,
    control: &dyn PureCompileControl,
) -> Result<TableSpecialization, crate::CheckedOwnerFailure<FunctionSpecializationFailure>> {
    specialize_table_once_core(
        owner,
        input,
        selected,
        frozen,
        arguments,
        control,
        |arguments| {
            crate::specialization::refine_once_checked(
                owner, checked, input, frozen, arguments, control,
            )
        },
        |contract| {
            owner
                .prepare_table_checked(input, checked, contract, control)
                .map_err(|error| match error {
                    crate::CheckedOwnerFailure::Original(error) => {
                        crate::CheckedOwnerFailure::Original(FunctionSpecializationFailure::from(
                            error,
                        ))
                    }
                    crate::CheckedOwnerFailure::UnconvertedOwner => {
                        crate::CheckedOwnerFailure::UnconvertedOwner
                    }
                })
        },
    )
}

fn specialize_table_once_core<
    'a,
    O: PureTableImplementation + ?Sized,
    E: From<FunctionSpecializationFailure>,
>(
    _owner: &O,
    input: CallEffectInput<'a>,
    selected: Arc<FunctionBindingSelection>,
    _frozen: Option<&CallEffects>,
    arguments: ScopedRelationalEffects,
    control: &dyn PureCompileControl,
    refine: impl FnOnce(
        ScopedRelationalEffects,
    ) -> Result<(crate::RefinedCallEffects<'a>, ScopedRelationalEffects), E>,
    prepare: impl FnOnce(Arc<TableCallContract>) -> Result<Arc<dyn PreparedTableKernel>, E>,
) -> Result<TableSpecialization, E> {
    let (receipt, effects) = refine(arguments)?;
    let call = Arc::new(
        FunctionCallContract::from_refined(input, &receipt, selected, control)
            .map_err(FunctionSpecializationFailure::from)?,
    );
    let contract = Arc::new(
        TableCallContract::try_new(call, control).map_err(FunctionSpecializationFailure::from)?,
    );
    let prepared = prepare(contract.clone())?;
    if !Arc::ptr_eq(prepared.contract(), &contract) {
        return Err(FunctionSpecializationFailure::Kernel(internal(
            "table preparation replaced its exact immutable contract",
        ))
        .into());
    }
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 0)
        .map_err(FunctionSpecializationFailure::Control)?;
    Ok(TableSpecialization { prepared, effects })
}

/// One invocation. The host chooses ranges and retains its own progress.
#[derive(Debug)]
pub struct TableExpansion {
    kernel: Arc<dyn PreparedTableKernel>,
    arguments: Vec<ArrayRef>,
    lengths: Vec<usize>,
    failure: Option<KernelFailure>,
}

impl TableExpansion {
    pub fn begin(
        kernel: Arc<dyn PreparedTableKernel>,
        parents: usize,
        arguments: Vec<ArrayRef>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        crate::table_call::validate_arguments(kernel.contract(), parents, &arguments, control)?;
        let lengths = kernel.expansion_lengths(&arguments, control)?;
        if lengths.len() != parents {
            return Err(internal(
                "table expansion length count differs from parent count",
            ));
        }
        Ok(Self {
            kernel,
            arguments,
            lengths,
            failure: None,
        })
    }

    pub fn lengths(&self) -> &[usize] {
        &self.lengths
    }

    pub fn source(
        &self,
        result: usize,
        parent: usize,
        position: usize,
    ) -> Result<Option<(&ArrayRef, usize)>, KernelFailure> {
        self.kernel
            .expansion_source(&self.arguments, result, parent, position)
    }

    pub fn expand(
        &mut self,
        ranges: &[ExpansionRange],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        if let Some(cause) = &self.failure {
            return Err(cause.clone());
        }
        let result = self.expand_checked(ranges, control);
        if let Err(cause) = &result {
            self.failure = Some(cause.clone());
        }
        result
    }

    fn expand_checked(
        &self,
        ranges: &[ExpansionRange],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let mut rows = 0usize;
        for range in ranges {
            rows = rows
                .checked_add(range.len)
                .ok_or(KernelFailure::ResourceExhausted)?;
            work.step()?;
        }
        work.flush()?;
        let columns = self.kernel.expand(&self.arguments, ranges, control)?;
        let expected = self.kernel.contract().result_types();
        if columns.len() != expected.len() {
            return Err(internal("table expansion returned the wrong column count"));
        }
        for (column, value) in columns.iter().zip(expected) {
            if column.len() != rows {
                return Err(internal("table expansion returned the wrong row count"));
            }
            if !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
                column.data_type(),
                value.data_type(),
                || work.step(),
            )? {
                return Err(internal("table expansion returned the wrong column type"));
            }
            work.step()?;
        }
        work.finish()?;
        Ok(columns)
    }
}
