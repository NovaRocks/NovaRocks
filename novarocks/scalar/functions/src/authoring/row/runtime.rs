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

use std::{alloc::Layout, any::TypeId, cell::RefCell, fmt, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, PrimitiveArray,
    builder::{BooleanBuilder, PrimitiveBuilder},
    types::ArrowPrimitiveType,
};
use arrow_buffer::alloc::ALIGNMENT;
use arrow_schema::DataType;
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompilePhase, FunctionIntrinsicRowError,
    FunctionNullBehavior, PureCompileControl, ValueKind,
};
use novarocks_value_arrays::decode::PreparedTemporalArray;

use crate::{
    AggregateStateAllocator, EvaluatedArgument, EvaluationCheckpoints, FunctionArgumentType,
    FunctionBindingRequest, FunctionValueType, KernelEvaluationControl, KernelFailure,
    PreparedScalarKernel, RowDataError, ScalarCallContract, ScalarCallInput,
    ScalarInvocationResourceProfile, ScalarKernelInstance, SelectedValues,
    kernel_control::{compile_failure, internal, invalid},
    kernel_input::logical_is_null,
    scalar_resources::{PrimitiveBuilderOutput, RowInput},
    temporal_cast::Type as TemporalCastType,
    temporal_output::TemporalOutputBuilder,
};

use super::{
    ArrayPreflight, Boolean, Primitive, RowFailure, RowInputs, RowOutput, RowResult, RowWork,
    TemporalEndpoint, TextPreflight, body::Body,
};

/// Arguments and immutable declarations are borrowed for this call only.
#[derive(Clone, Copy)]
pub struct Arguments<'batch> {
    pub(super) values: &'batch [EvaluatedArgument<'batch>],
    pub(super) types: &'batch [FunctionArgumentType],
    pub(super) slot: usize,
    pub(super) comparison: Option<super::comparison::ComparisonBinding<'batch>>,
}

impl<'batch> Arguments<'batch> {
    pub(super) fn at(
        self,
        slot: usize,
    ) -> Result<(EvaluatedArgument<'batch>, &'batch FunctionValueType), KernelFailure> {
        match (self.values.get(slot), self.types.get(slot)) {
            (Some(value), Some(FunctionArgumentType::Value(ty))) => Ok((*value, ty)),
            _ => Err(invalid("row input missing from selected call")),
        }
    }
}

/// Only inline readers are covered by the fixed invocation profile.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum InputStorage {
    Inline,
    Scratch,
}

pub trait Inputs: RowInputs + Sized {
    type Bound<'batch>;
    const COMPARISON: bool = false;
    const JSON: bool = false;
    const BYTE_INPUT: bool = false;
    const PATTERN: bool = false;
    fn width_errors<'batch>(
        _: &Self::Bound<'batch>,
        _: crate::Selection<'_>,
        _: &RowWork<'_>,
    ) -> Result<Option<usize>, KernelFailure> {
        Ok(None)
    }
    const READER: RowInput = RowInput::Variable;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure>;

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure>;

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure>;
}

pub trait Output: RowOutput + Sized {
    type Buffer;
    const REQUIRES_HOST: bool = false;
    const BYTE_OUTPUT: bool = false;

    fn validate_sources(
        _: &[FunctionArgumentType],
        _: &FunctionValueType,
        _: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure>;

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        payload: Option<usize>,
        work: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure>;

    fn null(output: &mut Self::Buffer, work: &RowWork<'_>) -> Result<(), KernelFailure>;

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure>;

    fn finish(
        output: Self::Buffer,
        input: ScalarCallInput<'_, '_>,
        work: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure>;

    fn profile(_ty: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        None
    }
}

pub trait RowCall<O: RowOutput> {
    fn preflight(&self) -> TextPreflight;
    fn measured(&self) -> Option<usize>;
    fn invoke<'row, 'control: 'row>(
        self,
        work: &'row RowWork<'control>,
        writer: &mut O::Writer<'row, 'control>,
    ) -> Result<RowResult<O::Value>, RowFailure>
    where
        Self: 'row;
}

struct InvokeRow<'invocation, 'batch, F: Body> {
    body: &'invocation F,
    state: &'invocation F::State,
    instance: &'invocation mut F::Instance,
    measured: Option<usize>,
    bound: &'invocation <F::Inputs as Inputs>::Bound<'batch>,
    ordinal: usize,
    row: usize,
}

impl<F: Body> RowCall<F::Output> for InvokeRow<'_, '_, F> {
    fn preflight(&self) -> TextPreflight {
        F::PREFLIGHT
    }
    fn measured(&self) -> Option<usize> {
        self.measured
    }

    fn invoke<'row, 'control: 'row>(
        self,
        work: &'row RowWork<'control>,
        writer: &mut <F::Output as RowOutput>::Writer<'row, 'control>,
    ) -> Result<RowResult<<F::Output as RowOutput>::Value>, RowFailure>
    where
        Self: 'row,
    {
        let values = F::Inputs::read(self.bound, self.ordinal, self.row, work)?;
        self.body
            .evaluate(self.state, self.instance, values, writer, work)
    }
}

pub(super) fn validate_input(
    types: &mut dyn Iterator<Item = &FunctionValueType>,
    work: &mut CompileCheckpoints<'_>,
    accepts: impl FnOnce(&FunctionValueType) -> bool,
) -> Result<InputStorage, KernelFailure> {
    work.step().map_err(compile_failure)?;
    match types.next() {
        Some(ty) if accepts(ty) => Ok(InputStorage::Inline),
        _ => Err(invalid("row input differs from its selected value type")),
    }
}

pub(super) fn next_argument<'batch>(
    args: &mut Arguments<'batch>,
) -> Result<(EvaluatedArgument<'batch>, &'batch FunctionValueType), KernelFailure> {
    let next = args.at(args.slot)?;
    args.slot += 1;
    Ok(next)
}

pub(super) fn validate_layout<F: Body>(
    inputs: &[FunctionArgumentType],
    result: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<InputStorage, KernelFailure> {
    let mut types = inputs.iter().filter_map(|ty| match ty {
        FunctionArgumentType::Value(value) => Some(value),
        _ => None,
    });
    let storage = F::Inputs::validate(&mut types, work)?;
    if types.next().is_some() {
        return Err(invalid(
            "row function does not consume every exact argument",
        ));
    }
    F::Output::validate(result)?;
    F::Output::validate_sources(inputs, result, work)?;
    if F::PREFLIGHT != TextPreflight::None
        && (!F::Output::BYTE_OUTPUT
            || !matches!(
                result.data_type(),
                DataType::Utf8
                    | DataType::Utf8View
                    | DataType::Binary
                    | DataType::BinaryView
                    | DataType::LargeUtf8
                    | DataType::LargeBinary
            ))
    {
        return Err(invalid(
            "row byte preflight requires a text or binary writer",
        ));
    }
    if F::ARRAY_PREFLIGHT != ArrayPreflight::None
        && !matches!(result.data_type(), DataType::List(_))
    {
        return Err(invalid("array preflight requires a List result"));
    }
    Ok(storage)
}

pub(super) fn prepare<F: Body>(
    operations: &[(super::super::TypePath, super::super::NestedOperation)],
    body: Arc<F>,
    contract: Arc<ScalarCallContract>,
    request: FunctionBindingRequest<'_>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
    if contract.effects().null_behavior == FunctionNullBehavior::ControlDefined
        || !matches!(
            contract.effects().argument_control,
            ArgumentControl::Eager | ArgumentControl::OrderedNull | ArgumentControl::NoArguments
        )
        || contract.effects().instance_state != F::INSTANCE
        || contract.effects().observable_effects.controlled_wait
    {
        return Err(invalid(
            "row adapter differs from the selected control or instance contract",
        ));
    }
    if F::ARRAY_PREFLIGHT == ArrayPreflight::Arguments
        && contract.effects().null_behavior != FunctionNullBehavior::CalledOnNull
    {
        return Err(invalid("fixed array geometry requires every argument slot"));
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
        .map_err(compile_failure)?;
    let input_storage = validate_layout::<F>(
        &contract.selected().argument_types[..contract.value_argument_types().len()],
        contract.result_type(),
        &mut work,
    )?;
    work.flush().map_err(compile_failure)?;
    let operations = super::nested::PreparedOperations::prepare(operations, &contract, control)?;
    let state = body.prepare(&contract, request, control)?;
    if F::Inputs::COMPARISON != body.comparison(&state).is_some() {
        return Err(invalid("paired operands require their selected comparison"));
    }
    Ok(Arc::new(Prepared {
        operations,
        input_storage,
        contract,
        body,
        state: Arc::new(state),
    }))
}

struct Prepared<F: Body> {
    operations: Option<Arc<super::nested::PreparedOperations>>,
    input_storage: InputStorage,
    contract: Arc<ScalarCallContract>,
    body: Arc<F>,
    state: Arc<F::State>,
}

impl<F: Body> fmt::Debug for Prepared<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedRowFunction")
            .field("function", self.contract.function_id())
            .finish_non_exhaustive()
    }
}

impl<F: Body> Prepared<F> {
    fn independent(&self) -> bool {
        let effects = self.contract.effects();
        effects.instance_state == novarocks_scalar_types::FunctionInstanceState::None
            && effects.value_stability != crate::FunctionVolatility::Volatile
            && effects.observable_effects.is_empty()
            && self
                .operations
                .as_ref()
                .is_none_or(|operations| !operations.has_json_keys())
    }
}

impl<F: Body> PreparedScalarKernel for Prepared<F> {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn permits_selected_row_reuse(&self) -> bool {
        self.independent() && self.body.permits_reuse(&self.state)
    }

    fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        ordinal < self.contract.value_argument_types().len()
            && self.independent()
            && self.body.supports_broadcast(&self.state, ordinal)
    }

    fn invocation_resource_profile(&self) -> Option<ScalarInvocationResourceProfile> {
        let output = F::Output::profile(self.contract.result_type())?;
        let errors = self.contract.effects().own_row_error != FunctionIntrinsicRowError::NoRowError;
        if self.operations.is_some()
            || F::Inputs::JSON
            || self.input_storage == InputStorage::Scratch
            || F::Inputs::BYTE_INPUT
            || (errors && !F::Inputs::PATTERN && !F::Inputs::READER.fixed_diagnostics())
        {
            return None;
        }
        Some(ScalarInvocationResourceProfile::row_builder(
            output,
            errors,
            &F::Inputs::READER,
        ))
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Instance<F>>()
            + if F::Inputs::PATTERN {
                crate::aggregate_host_allocator::HostAggregateAllocator::metadata_allocation_bytes()
            } else {
                0
            }
            + if self.instance_inline_allocation_bytes() != 0 {
                crate::ComparisonAllocator::retained_bytes()
            } else {
                0
            }
    }

    fn instance_inline_allocation_bytes(&self) -> usize {
        if self
            .body
            .comparison(&self.state)
            .is_some_and(|operation| operation.requires_allocator())
        {
            std::mem::size_of::<Instance<F>>()
        } else {
            0
        }
    }

    fn requires_opaque_allocation_host(&self) -> bool {
        self.operations.is_some()
            || F::Inputs::JSON
            || F::REQUIRES_SCRATCH_HOST
            || F::Output::REQUIRES_HOST
            || self.instance_inline_allocation_bytes() != 0
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }

    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        if self.requires_opaque_allocation_host()
            && host
                .as_ref()
                .and_then(|host| host.opaque_allocation_host())
                .is_none()
        {
            return Err(invalid("row operation requires an opaque allocation host"));
        }
        let comparison_allocator = if self.instance_inline_allocation_bytes() != 0 {
            Some(crate::ComparisonAllocator::try_new(
                host.clone()
                    .ok_or_else(|| invalid("typed key comparison requires its allocation host"))?,
            )?)
        } else {
            None
        };
        let pattern = if F::Inputs::PATTERN {
            host.clone()
                .map(crate::like::LikePatternStorage::new)
                .map(RefCell::new)
        } else {
            None
        };
        Ok(Box::new(Instance {
            operations: self.operations.clone(),
            pattern,
            fund_output: self.invocation_resource_profile().is_none(),
            comparison_allocator,
            instance: F::Instance::default(),
            body: Arc::clone(&self.body),
            state: Arc::clone(&self.state),
            host,
        }))
    }
}

struct Instance<F: Body> {
    operations: Option<Arc<super::nested::PreparedOperations>>,
    pattern: Option<RefCell<crate::like::LikePatternStorage>>,
    fund_output: bool,
    comparison_allocator: Option<crate::ComparisonAllocator>,
    instance: F::Instance,
    body: Arc<F>,
    state: Arc<F::State>,
    host: Option<Arc<dyn AggregateStateAllocator>>,
}

impl<F: Body> ScalarKernelInstance for Instance<F> {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let observed = F::Inputs::COMPARISON.then(|| crate::KernelControlObservation::new(control));
        let control = observed
            .as_ref()
            .map_or(control, |observer| observer as &dyn KernelEvaluationControl);
        let host = self.host.as_ref().map(Arc::clone);
        let work = RowWork {
            operations: self.operations.as_deref(),
            pattern: self.pattern.as_ref(),
            host: host.as_ref(),
            checkpoints: RefCell::new(EvaluationCheckpoints::new(control)),
        };
        work.checkpoints.borrow_mut().flush()?;
        let result = Self::evaluate_observed(
            &self.body,
            &self.state,
            &mut self.instance,
            self.comparison_allocator.as_ref(),
            self.fund_output,
            input,
            &work,
        );
        let result = work.checkpoints.into_inner().finish_result(result);
        match observed {
            Some(observer) => observer.finish(result),
            None => result,
        }
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .pattern
                .as_ref()
                .map_or(0, |pattern| pattern.borrow().retained_bytes())
            + if self.comparison_allocator.is_some() {
                crate::ComparisonAllocator::retained_bytes()
            } else {
                0
            }
    }
}

// A byte or primitive argument has an ordinary validity bitmap. Encoded
// arguments still use the logical NULL visitor for the selected address.
#[derive(Clone, Copy)]
enum StrictInput<'a> {
    Bitmap(EvaluatedArgument<'a>, &'a arrow_buffer::NullBuffer),
    Encoded(EvaluatedArgument<'a>),
}

// Design: ADR-0331 (docs/adr/ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md)
struct StrictInputs<'a> {
    // Keep fixed-arity readers inline. Variadic calls spill only nullable
    // strict positions and have no additional arity limit.
    inline: [Option<StrictInput<'a>>; 3],
    more: Vec<StrictInput<'a>>,
    _charge: Option<crate::selected_copy::ByteViewOutputCharge>,
}

impl<'a> StrictInputs<'a> {
    fn bind(input: ScalarCallInput<'_, 'a>, work: &RowWork<'_>) -> Result<Self, KernelFailure> {
        let mut strict = Self {
            inline: [None; 3],
            more: Vec::new(),
            _charge: None,
        };
        let mut count = 0;
        for (slot, (arg, ty)) in input
            .arguments()
            .iter()
            .zip(input.contract().value_argument_types())
            .enumerate()
        {
            work.charge(1)?;
            if !ty.nullable()
                || !input
                    .contract()
                    .effects()
                    .null_behavior
                    .rejects_null_at(slot)
            {
                continue;
            }
            let entry = match ty.data_type() {
                DataType::Null
                | DataType::Dictionary(..)
                | DataType::RunEndEncoded(..)
                | DataType::Union(..) => StrictInput::Encoded(*arg),
                _ => {
                    let Some(nulls) = arg.array().nulls().filter(|nulls| nulls.null_count() != 0)
                    else {
                        continue;
                    };
                    StrictInput::Bitmap(*arg, nulls)
                }
            };
            if let Some(place) = strict.inline.get_mut(count) {
                *place = Some(entry)
            } else {
                if strict.more.is_empty() {
                    let charge = crate::selected_copy::ByteViewOutputCharge::new(work.host)?;
                    strict.more =
                        super::values::scratch(input.arguments().len() - slot, &charge, work)?;
                    strict._charge = Some(charge);
                }
                strict.more.push(entry);
            }
            count += 1;
        }
        Ok(strict)
    }
    fn is_null(
        &self,
        ordinal: usize,
        row: usize,
        work: &RowWork<'_>,
    ) -> Result<bool, KernelFailure> {
        for input in self.inline.iter().flatten().chain(self.more.iter()) {
            work.charge(1)?;
            let is_null = match input {
                StrictInput::Bitmap(arg, validity) => validity.is_null(arg.value_row(ordinal, row)),
                StrictInput::Encoded(arg) => logical_is_null(
                    arg.array().as_ref(),
                    arg.value_row(ordinal, row),
                    1,
                    &mut work.checkpoints.borrow_mut(),
                )?,
            };
            if is_null {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn record_error(
    errors: &mut Vec<RowDataError>,
    error: RowDataError,
    fixed: bool,
    rows: usize,
    journal: &mut Option<crate::opaque_memory::OpaqueRetainedCharge>,
    work: &RowWork<'_>,
) -> Result<(), KernelFailure> {
    if let Some(charge) = journal {
        if errors.len() == errors.capacity() {
            let next = errors
                .capacity()
                .checked_mul(2)
                .ok_or(KernelFailure::ResourceExhausted)?
                .max(1);
            let bytes = Layout::array::<RowDataError>(next)
                .map_err(|_| KernelFailure::ResourceExhausted)?
                .size();
            work.checkpoints.borrow_mut().flush()?;
            let mut grant = charge.reserve_operation(bytes)?;
            errors
                .try_reserve_exact(next - errors.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            charge.reconcile_under_reservation(bytes, &mut grant)?;
        }
    } else if fixed {
        if errors.is_empty() {
            errors
                .try_reserve_exact(rows)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
        }
    } else {
        errors
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
    }
    errors.push(error);
    Ok(())
}

impl<F: Body> Instance<F> {
    fn evaluate_observed<'a>(
        body: &F,
        state: &F::State,
        instance: &mut F::Instance,
        comparison_allocator: Option<&crate::ComparisonAllocator>,
        fund_output: bool,
        input: ScalarCallInput<'_, 'a>,
        work: &RowWork<'_>,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let contract = input.contract();
        let selection = input.selection();
        let result_type = contract.result_type();
        if F::ARRAY_PREFLIGHT == ArrayPreflight::Arguments {
            crate::selected_copy::checked_list_geometry(selection.len(), input.arguments().len())?;
        }
        let mut args = Arguments {
            values: input.arguments(),
            types: &contract.selected().argument_types,
            slot: 0,
            comparison: body.comparison(state).map(|prepared| {
                super::comparison::ComparisonBinding {
                    prepared,
                    allocator: comparison_allocator,
                    control: work.checkpoints.borrow().control(),
                }
            }),
        };
        let bound = F::Inputs::bind(&mut args, work)?;
        if args.slot != args.values.len() {
            return Err(invalid("row readers left unconsumed arguments"));
        }
        // JSON diagnostics are funded by RowWork::diagnostic or static.
        // Keep the old journal charged until its replacement is allocated.
        let mut journal = if F::Inputs::JSON
            || work
                .operations
                .as_ref()
                .is_some_and(|ops| ops.has_text_cast())
        {
            Some(work.json_charge()?)
        } else {
            None
        };
        let strict = StrictInputs::bind(input, work)?;
        let mut errors = Vec::new();
        let array_lengths = if F::ARRAY_PREFLIGHT == ArrayPreflight::Measure {
            let charge = crate::selected_copy::ByteViewOutputCharge::new(work.host)?;
            let mut lengths = super::values::scratch(selection.len(), &charge, work)?;
            let mut total = 0;
            for (ordinal, row) in selection.iter().enumerate() {
                work.charge(1)?;
                if strict.is_null(ordinal, row, work)? {
                    lengths.push(None);
                    continue;
                }
                let values = F::Inputs::read(&bound, ordinal, row, work)?;
                let (extent, failure) =
                    fixed_result(body.measure(state, values, work), ordinal, work)?;
                if let Some(error) = failure {
                    record_error(
                        &mut errors,
                        error,
                        false,
                        selection.len(),
                        &mut journal,
                        work,
                    )?;
                }
                if let Some(count) = extent {
                    total = crate::aggregate_scalar::checked_list_output_offset(total, count)?;
                }
                lengths.push(extent);
            }
            Some((lengths, charge))
        } else {
            None
        };
        let plan = if matches!(F::PREFLIGHT, TextPreflight::Batch | TextPreflight::Total)
            && let Some(layout) =
                novarocks_value_arrays::ByteLayout::from_data_type(result_type.data_type())
            && !layout.is_view()
        {
            let mut plan =
                super::bytes::PayloadPlan::new(layout, selection.len(), F::PREFLIGHT, work)?;
            for (ordinal, row) in selection.iter().enumerate() {
                work.charge(1)?;
                if strict.is_null(ordinal, row, work)? {
                    plan.push(ordinal, None, true)?;
                    continue;
                }
                let values = F::Inputs::read(&bound, ordinal, row, work)?;
                let (extent, failure) =
                    fixed_result(body.measure(state, values, work), ordinal, work)?;
                if let Some(error) = failure {
                    record_error(
                        &mut errors,
                        error,
                        false,
                        selection.len(),
                        &mut journal,
                        work,
                    )?;
                }
                plan.push(ordinal, extent, false)?;
            }
            plan.validate()?;
            Some(plan)
        } else {
            None
        };
        let layout = F::Output::profile(result_type);
        let bounded =
            layout.is_some() && (F::Inputs::PATTERN || F::Inputs::READER.fixed_diagnostics());
        let funding = if fund_output {
            super::fixed::Funding::prepare(layout, selection.len(), work)?
        } else {
            None
        };
        let expected_errors = F::Inputs::width_errors(&bound, selection, work)?;
        let _error_storage = if let Some(count) = expected_errors.filter(|count| *count != 0) {
            let charge = crate::selected_copy::ByteViewOutputCharge::new(work.host)?;
            errors = super::values::scratch(count, &charge, work)?;
            Some(charge)
        } else {
            None
        };
        let mut output = F::Output::start(
            result_type,
            selection.len(),
            plan.as_ref().map(|plan| plan.total),
            work,
        )?;
        let mut skipped = plan
            .iter()
            .flat_map(|plan| plan.skipped.iter())
            .copied()
            .peekable();
        for (ordinal, row) in selection.iter().enumerate() {
            work.charge(1)?;
            let measured = if F::ARRAY_PREFLIGHT == ArrayPreflight::Arguments {
                Some(input.arguments().len())
            } else if let Some(rows) = array_lengths
                .as_ref()
                .map(|(lengths, _)| lengths)
                .or_else(|| plan.as_ref().and_then(|plan| plan.rows.as_ref()))
            {
                let Some(bytes) = rows[ordinal] else {
                    F::Output::null(&mut output, work)?;
                    continue;
                };
                Some(bytes)
            } else {
                if skipped.next_if_eq(&ordinal).is_some() || strict.is_null(ordinal, row, work)? {
                    F::Output::null(&mut output, work)?;
                    continue;
                }
                None
            };
            let call = InvokeRow {
                body,
                state,
                instance,
                bound: &bound,
                measured,
                ordinal,
                row,
            };
            if let Some(error) = F::Output::write_row(&mut output, ordinal, work, call)? {
                record_error(
                    &mut errors,
                    error,
                    bounded,
                    selection.len(),
                    &mut journal,
                    work,
                )?;
            }
        }
        if expected_errors.is_some_and(|count| count != errors.len()) {
            return Err(invalid("fixed width decoder changed its error count"));
        }
        let mut array = F::Output::finish(output, input, work)?;
        if let Some(funding) = funding {
            array = funding.finish(array, work)?;
        }
        SelectedValues::try_new_observed(
            selection,
            result_type.data_type(),
            array,
            errors.into_boxed_slice(),
            || work.charge(1),
        )
    }
}

pub struct Located<'batch, T> {
    pub(super) arg: EvaluatedArgument<'batch>,
    pub(super) reader: T,
}

impl<T> Located<'_, T> {
    pub(super) fn at(&self, ordinal: usize, row: usize) -> usize {
        self.arg.value_row(ordinal, row)
    }
}

impl Inputs for () {
    const READER: RowInput = RowInput::Empty;
    type Bound<'batch> = ();

    fn validate(
        _: &mut dyn Iterator<Item = &FunctionValueType>,
        _: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        Ok(InputStorage::Inline)
    }

    fn bind<'batch>(_: &mut Arguments<'batch>, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn read<'batch, 'row, 'control: 'row>(
        _: &(),
        _: usize,
        _: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Ok(())
    }
}

impl<A: Inputs, B: Inputs> Inputs for (A, B) {
    const JSON: bool = A::JSON || B::JSON;
    const READER: RowInput = RowInput::Pair(&A::READER, &B::READER);
    const PATTERN: bool = A::PATTERN || B::PATTERN;
    type Bound<'batch> = (A::Bound<'batch>, B::Bound<'batch>);

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        Ok(A::validate(types, work)?.max(B::validate(types, work)?))
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        Ok((A::bind(args, work)?, B::bind(args, work)?))
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Ok((
            A::read(&bound.0, ordinal, row, work)?,
            B::read(&bound.1, ordinal, row, work)?,
        ))
    }
}

pub(super) fn physical_primitive<T: ArrowPrimitiveType>(
    ty: novarocks_scalar_types::BorrowedTypedValueBinding<'_>,
) -> bool {
    matches!(ty.value_type().kind(), ValueKind::Scalar(_))
        && (T::DATA_TYPE == *ty.data_type()
            || matches!(
                (&T::DATA_TYPE, ty.data_type()),
                (DataType::Decimal128(..), DataType::Decimal128(..))
                    | (DataType::Decimal256(..), DataType::Decimal256(..))
            ))
}

impl<T: super::fixed::ScalarPrimitive> Inputs for Primitive<T> {
    const READER: RowInput = RowInput::Exact(TypeId::of::<PrimitiveArray<T>>());
    type Bound<'batch> = Located<'batch, &'batch PrimitiveArray<T>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| {
            physical_primitive::<T>(ty.typed_binding().borrowed())
        })
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        let (arg, _) = next_argument(args)?;
        let reader = arg
            .array()
            .as_any()
            .downcast_ref::<PrimitiveArray<T>>()
            .ok_or_else(|| internal("primitive reader received a foreign selected carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        if bound.reader.is_null(row) {
            return Ok(None);
        }
        let value = bound.reader.value(row);
        T::check(value, bound.reader.data_type())?;
        Ok(Some(value))
    }
}

pub(super) fn fixed_result<T>(
    result: Result<RowResult<T>, RowFailure>,
    ordinal: usize,
    work: &RowWork<'_>,
) -> Result<(Option<T>, Option<RowDataError>), KernelFailure> {
    work.charge(0)?;
    match result {
        Ok(RowResult::Value(value)) => Ok((Some(value), None)),
        Ok(RowResult::Null) => Ok((None, None)),
        Err(RowFailure::Call(cause)) => Err(cause),
        Err(RowFailure::Data(cause)) => Ok((None, Some(cause.into_selected_ordinal(ordinal)))),
    }
}

pub(super) fn rounded_extent(rows: usize, width: usize) -> Result<usize, KernelFailure> {
    // Arrow rounds MutableBuffer capacity to 64 before applying the target layout.
    let required = (rows as u128 * width as u128).next_multiple_of(64);
    let overflow = || crate::selected_copy::CopyError::backing_bytes(required).into_kernel();
    let rounded = usize::try_from(required).map_err(|_| overflow())?;
    Layout::from_size_align(rounded, ALIGNMENT).map_err(|_| overflow())?;
    Ok(rounded)
}

pub(super) fn bitmap_extent(rows: usize) -> Result<(), KernelFailure> {
    rounded_extent(rows.div_ceil(8), 1).map(drop)
}

fn fixed_extent(rows: usize, width: usize) -> Result<(), KernelFailure> {
    rounded_extent(rows, width)?;
    bitmap_extent(rows)
}

impl<T: super::fixed::ScalarPrimitive> Output for Primitive<T> {
    type Buffer = (PrimitiveBuilder<T>, DataType);

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if physical_primitive::<T>(ty.typed_binding().borrowed()) {
            Ok(())
        } else {
            Err(invalid(
                "primitive writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        _: Option<usize>,
        _: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        fixed_extent(rows, std::mem::size_of::<T::Native>())?;
        Ok((
            PrimitiveBuilder::with_capacity(rows).with_data_type(ty.data_type().clone()),
            ty.data_type().clone(),
        ))
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.0.append_null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        if let Some(value) = value {
            T::check(value, &output.1)?;
        }
        output.0.append_option(value);
        Ok(error)
    }

    fn finish(
        mut output: Self::Buffer,
        _: ScalarCallInput<'_, '_>,
        _: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(Arc::new(output.0.finish()))
    }

    fn profile(ty: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        let output = match ty.data_type() {
            DataType::Date32 => PrimitiveBuilderOutput::Date32,
            DataType::Int8 => PrimitiveBuilderOutput::Int8,
            DataType::Int16 => PrimitiveBuilderOutput::Int16,
            DataType::Int32 => PrimitiveBuilderOutput::Int32,
            DataType::Int64 => PrimitiveBuilderOutput::Int64,
            DataType::Float32 => PrimitiveBuilderOutput::Real,
            DataType::Float64 => PrimitiveBuilderOutput::Double,
            DataType::Decimal128(..) => PrimitiveBuilderOutput::Decimal128,
            DataType::Decimal256(..) => PrimitiveBuilderOutput::Decimal256,
            _ => return None,
        };
        Some(output)
    }
}

pub(super) fn is_boolean(ty: novarocks_scalar_types::BorrowedTypedValueBinding<'_>) -> bool {
    matches!(ty.value_type().kind(), ValueKind::Scalar(_)) && ty.data_type() == &DataType::Boolean
}

impl Inputs for Boolean {
    const READER: RowInput = RowInput::Exact(TypeId::of::<BooleanArray>());
    type Bound<'batch> = Located<'batch, &'batch BooleanArray>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| is_boolean(ty.typed_binding().borrowed()))
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        let (arg, _) = next_argument(args)?;
        let reader = arg
            .array()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| internal("boolean reader received a foreign selected carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        Ok(bound.reader.is_valid(row).then(|| bound.reader.value(row)))
    }
}

impl Output for Boolean {
    type Buffer = BooleanBuilder;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if is_boolean(ty.typed_binding().borrowed()) {
            Ok(())
        } else {
            Err(invalid(
                "boolean writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        _: &FunctionValueType,
        rows: usize,
        _: Option<usize>,
        _: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        bitmap_extent(rows)?;
        Ok(BooleanBuilder::with_capacity(rows))
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.append_null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        output.append_option(value);
        Ok(error)
    }

    fn finish(
        mut output: Self::Buffer,
        _: ScalarCallInput<'_, '_>,
        _: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(Arc::new(output.finish()))
    }

    fn profile(_: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        Some(PrimitiveBuilderOutput::Boolean)
    }
}

pub(super) fn temporal_type(
    ty: novarocks_scalar_types::BorrowedTypedValueBinding<'_>,
) -> Option<novarocks_scalar_types::TemporalType> {
    let temporal = ty.value_type().temporal()?;
    (temporal.carrier() == *ty.data_type()).then_some(temporal)
}

fn endpoint<const LEGACY: bool>(ty: &FunctionValueType) -> Option<TemporalCastType> {
    if LEGACY {
        TemporalCastType::project(ty).filter(|ty| *ty == TemporalCastType::LegacyTimestamp)
    } else {
        temporal_type(ty.typed_binding().borrowed()).map(TemporalCastType::Temporal)
    }
}

impl<const LEGACY: bool> Inputs for TemporalEndpoint<LEGACY> {
    const READER: RowInput = RowInput::Declared;
    type Bound<'batch> = Located<'batch, PreparedTemporalArray<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| endpoint::<LEGACY>(ty).is_some())
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        let (arg, ty) = next_argument(args)?;
        let temporal = endpoint::<LEGACY>(ty)
            .and_then(TemporalCastType::temporal)
            .ok_or_else(|| invalid("row reader requires a temporal declaration"))?;
        let reader = PreparedTemporalArray::bind(temporal, arg.array().as_ref(), ty.nullable())
            .map_err(|_| invalid("row reader received a foreign temporal carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(|_| invalid("row reader rejected a frozen temporal value"))
    }
}

pub struct TemporalBuffer {
    ty: novarocks_scalar_types::TemporalType,
    values: TemporalOutputBuilder,
}

impl<const LEGACY: bool> Output for TemporalEndpoint<LEGACY> {
    fn profile(ty: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        Some(match ty.data_type() {
            DataType::Int32 => PrimitiveBuilderOutput::Int32,
            DataType::Int64 => PrimitiveBuilderOutput::Int64,
            DataType::Timestamp(..) => PrimitiveBuilderOutput::TimestampMicros,
            DataType::FixedSizeBinary(width) => {
                PrimitiveBuilderOutput::FixedSizeBinary(usize::try_from(*width).ok()?)
            }
            _ => return None,
        })
    }

    type Buffer = TemporalBuffer;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if endpoint::<LEGACY>(ty).is_some() {
            Ok(())
        } else {
            Err(invalid(
                "temporal writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        _: Option<usize>,
        _: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        let width = match ty.data_type() {
            DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
            data_type => data_type.primitive_width(),
        }
        .ok_or_else(|| invalid("temporal output has a foreign result carrier"))?;
        fixed_extent(rows, width)?;
        let target = endpoint::<LEGACY>(ty)
            .ok_or_else(|| invalid("row writer requires a temporal declaration"))?;
        let ty = target
            .temporal()
            .ok_or_else(|| invalid("invalid temporal endpoint"))?;
        let values = TemporalOutputBuilder::new(target, rows)?;
        Ok(TemporalBuffer { ty, values })
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.values.null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        match value {
            Some(value) => output.values.temporal(output.ty, value)?,
            None => output.values.null(),
        }
        Ok(error)
    }

    fn finish(
        output: Self::Buffer,
        _: ScalarCallInput<'_, '_>,
        _: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(output.values.finish())
    }
}

/// Drive a Boolean result whose algorithm needs the complete selection.
/// The caller owns the per-invocation operation, including any controlled
/// wait. Strict nulls, compact ordinals, and diagnostics follow the row writer.
pub fn boolean_rows<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    mut evaluate: impl FnMut(
        usize,
        usize,
        &mut EvaluationCheckpoints<'_>,
    ) -> Result<RowResult<bool>, RowFailure>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let work = RowWork {
        operations: None,
        pattern: None,
        host: None,
        checkpoints: RefCell::new(EvaluationCheckpoints::new(control)),
    };
    work.checkpoints.borrow_mut().flush()?;
    let result = (|| {
        let target = input.contract().result_type();
        <Boolean as Output>::validate(target)?;
        let selection = input.selection();
        let strict = StrictInputs::bind(input, &work)?;
        let mut output = Boolean::start(target, selection.len(), None, &work)?;
        let mut errors = Vec::new();
        for (ordinal, row) in selection.iter().enumerate() {
            work.charge(1)?;
            if strict.is_null(ordinal, row, &work)? {
                Boolean::null(&mut output, &work)?;
                continue;
            }
            let result = evaluate(ordinal, row, &mut work.checkpoints.borrow_mut());
            let (value, error) = fixed_result(result, ordinal, &work)?;
            output.append_option(value);
            if let Some(error) = error {
                record_error(&mut errors, error, false, selection.len(), &mut None, &work)?;
            }
        }
        work.checkpoints.borrow_mut().flush()?;
        let values = Boolean::finish(output, input, &work)?;
        SelectedValues::try_new_observed(
            selection,
            target.data_type(),
            values,
            errors.into_boxed_slice(),
            || work.charge(1),
        )
    })();
    work.checkpoints.into_inner().finish_result(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primitive_geometry_refuses_unrepresentable_backing_before_construction() {
        let width = std::mem::size_of::<f64>();
        let boundary = ALIGNMENT.max(64);
        let max = (isize::MAX as usize / boundary) * boundary / width;
        assert!(fixed_extent(max, width).is_ok());
        use novarocks_failure_types::{FailureProjection, RepresentationBoundary};
        for rows in [max + 1, usize::MAX] {
            let error = fixed_extent(rows, width).unwrap_err();
            assert_eq!(
                error.failure_fact().representation().unwrap().boundary,
                RepresentationBoundary::SingleOutput
            );
        }
    }
}
