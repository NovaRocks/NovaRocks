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

//! Borrow whole values without copying payloads or exposing Arrow addresses.

use std::{alloc::Layout, marker::PhantomData};

use arrow_array::ArrayRef;
use novarocks_scalar_types::CompileCheckpoints;

use crate::{
    EvaluatedArgument, FunctionArgumentType, FunctionValueType, KernelFailure, RowDataError,
    ScalarCallInput,
    control_values::{AssemblyPlan, assemble_values},
    kernel_control::{compile_failure, invalid},
    kernel_input::logical_is_null,
    scalar_resources::RowInput,
    selected_copy::ByteViewOutputCharge,
};

use super::{
    RowInputs, RowOutput, RowWork, private,
    runtime::{
        Arguments, InputStorage, Inputs, Output, RowCall, fixed_result, next_argument,
        validate_input,
    },
};

/// Read one argument or return one of this row's arguments unchanged.
pub struct ValueRef;
/// Consume the remaining arguments as a nonempty homogeneous suffix.
pub struct Variadic<T>(PhantomData<T>);

#[derive(Clone, Copy)]
pub struct Value<'batch, 'row, 'control> {
    pub(super) arg: EvaluatedArgument<'batch>,
    pub(super) ty: &'batch FunctionValueType,
    pub(super) slot: usize,
    pub(super) position: usize,
    ordinal: usize,
    null: bool,
    pub(super) work: &'row RowWork<'control>,
}

impl Value<'_, '_, '_> {
    /// Compare borrowed arguments of the same invocation using its prepared ordering.
    pub fn compare_for_extrema(
        &self,
        other: &Self,
        order: &crate::ExtremaOrder,
        direction: crate::aggregate_scalar::ExtremaDirection,
    ) -> Result<std::cmp::Ordering, KernelFailure> {
        if !std::ptr::eq(self.work, other.work) || self.ordinal != other.ordinal {
            return Err(invalid("extrema arguments belong to different rows"));
        }
        order.compare(
            (self.arg.array().as_ref(), self.position),
            (other.arg.array().as_ref(), other.position),
            direction,
            &mut self.work.checkpoints.borrow_mut(),
        )
    }

    pub fn is_null(&self) -> bool {
        self.null
    }
    pub fn value_type(&self) -> &FunctionValueType {
        self.ty
    }
}

fn value<'batch, 'row, 'control>(
    args: Arguments<'batch>,
    slot: usize,
    ordinal: usize,
    row: usize,
    work: &'row RowWork<'control>,
) -> Result<Value<'batch, 'row, 'control>, KernelFailure> {
    work.charge(1)?;
    let (arg, ty) = args.at(slot)?;
    let position = arg.value_row(ordinal, row);
    let null = logical_is_null(
        arg.array().as_ref(),
        position,
        1,
        &mut work.checkpoints.borrow_mut(),
    )?;
    Ok(Value {
        arg,
        ty,
        slot,
        position,
        ordinal,
        null,
        work,
    })
}

impl private::Inputs for ValueRef {}
impl RowInputs for ValueRef {
    type Values<'batch, 'row, 'control: 'row> = Value<'batch, 'row, 'control>;
}
impl Inputs for ValueRef {
    type Bound<'batch> = Arguments<'batch>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |_| true)
    }
    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let bound = *args;
        next_argument(args)?;
        Ok(bound)
    }
    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<Value<'batch, 'row, 'control>, KernelFailure> {
        value(*bound, bound.slot, ordinal, row, work)
    }
}

pub struct VariadicValues<'batch, 'row, 'control> {
    args: Arguments<'batch>,
    ordinal: usize,
    row: usize,
    work: &'row RowWork<'control>,
}

impl<'batch, 'row, 'control> VariadicValues<'batch, 'row, 'control> {
    pub fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = Result<Value<'batch, 'row, 'control>, KernelFailure>> + '_
    {
        (self.args.slot..self.args.values.len())
            .map(|slot| value(self.args, slot, self.ordinal, self.row, self.work))
    }
}

impl private::Inputs for Variadic<ValueRef> {}
impl RowInputs for Variadic<ValueRef> {
    type Values<'batch, 'row, 'control: 'row> = VariadicValues<'batch, 'row, 'control>;
}

impl Inputs for Variadic<ValueRef> {
    type Bound<'batch> = Arguments<'batch>;
    const READER: RowInput = RowInput::Variadic;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        work.step().map_err(compile_failure)?;
        let first = types
            .next()
            .ok_or_else(|| invalid("variadic reader requires at least one argument"))?;
        for ty in types {
            work.step().map_err(compile_failure)?;
            if !ty.same_physical_binding_ignoring_root_nullability_observed(first, || {
                work.step().map_err(compile_failure)
            })? {
                return Err(invalid(
                    "variadic arguments differ from their common value domain",
                ));
            }
        }
        Ok(InputStorage::Inline)
    }
    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        _: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let bound = *args;
        next_argument(args)?;
        args.slot = args.values.len();
        Ok(bound)
    }
    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<VariadicValues<'batch, 'row, 'control>, KernelFailure> {
        Ok(VariadicValues {
            args: *bound,
            ordinal,
            row,
            work,
        })
    }
}

pub struct ValueWriter<'row, 'control> {
    work: &'row RowWork<'control>,
    ordinal: usize,
    choice: Option<(usize, usize)>,
}

impl<'row, 'control> ValueWriter<'row, 'control> {
    pub fn select(&mut self, value: Value<'_, 'row, 'control>) -> Result<(), KernelFailure> {
        self.work.charge(1)?;
        if !std::ptr::eq(value.work, self.work)
            || value.ordinal != self.ordinal
            || self.choice.is_some()
        {
            return Err(invalid(
                "a row writer may select just one value from its own row",
            ));
        }
        if value.null || value.position >= value.arg.array().len() {
            return Err(invalid(
                "a row writer requires a valid non-null argument or an explicit null result",
            ));
        }
        self.choice = Some((value.slot, value.position));
        Ok(())
    }
}

impl private::Output for ValueRef {}
impl RowOutput for ValueRef {
    type Value = ();
    type Writer<'row, 'control: 'row> = ValueWriter<'row, 'control>;
}

pub(super) fn scratch<T>(
    count: usize,
    charge: &ByteViewOutputCharge,
    work: &RowWork<'_>,
) -> Result<Vec<T>, KernelFailure> {
    let layout = Layout::array::<T>(count).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.checkpoints.borrow_mut().flush()?;
    charge.grow(layout)?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(count)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.checkpoints.borrow_mut().flush()?;
    Ok(result)
}

pub struct Choices {
    entries: Vec<Option<(usize, usize)>>,
    charge: ByteViewOutputCharge,
}

impl Output for ValueRef {
    type Buffer = Choices;

    fn validate(_: &FunctionValueType) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn validate_sources(
        inputs: &[FunctionArgumentType],
        result: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        for input in inputs {
            let FunctionArgumentType::Value(ty) = input else {
                return Err(invalid("selected source is not a value"));
            };
            work.step().map_err(compile_failure)?;
            if !ty.same_physical_binding_ignoring_root_nullability_observed(result, || {
                work.step().map_err(compile_failure)
            })? {
                return Err(invalid(
                    "selected source differs from the bound result domain",
                ));
            }
        }
        Ok(())
    }

    fn start(
        _: &FunctionValueType,
        rows: usize,
        _: Option<usize>,
        work: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        let charge = ByteViewOutputCharge::new(work.host)?;
        Ok(Choices {
            entries: scratch(rows, &charge, work)?,
            charge,
        })
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.entries.push(None);
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let mut writer = ValueWriter {
            work,
            ordinal,
            choice: None,
        };
        let (result, error) = fixed_result(run.invoke(work, &mut writer), ordinal, work)?;
        let committed = match result {
            Some(()) => Some(
                writer
                    .choice
                    .ok_or_else(|| invalid("whole value output lacks a selected argument"))?,
            ),
            None => None,
        };
        output.entries.push(committed);
        Ok(error)
    }

    fn finish(
        output: Self::Buffer,
        input: ScalarCallInput<'_, '_>,
        work: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut sources = scratch(input.arguments().len(), &output.charge, work)?;
        for arg in input.arguments() {
            work.charge(1)?;
            sources.push(Some(arg.array()));
        }
        work.checkpoints.borrow_mut().flush()?;
        let control = work.checkpoints.borrow().control();
        assemble_values(
            AssemblyPlan::Indexed {
                result_type: input.contract().result_type().data_type(),
                sources: &sources,
                choices: &output.entries,
            },
            control,
        )
        .map_err(crate::control_values::AssemblyFailure::into_kernel)
    }
}
