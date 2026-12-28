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

//! Contract checks for one ordinary ScalarV1 call.

mod compare;
mod non_null;
mod runs;

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use novarocks_scalar_types::{CompileControlError, FunctionValueType, FunctionVolatility};

use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluatedArgument, FunctionBindingError,
    FunctionId, FunctionSpecializationFailure, KernelFailure, PreparedPureKernel,
    PreparedScalarKernel, PurePreparationSource, RowDataError,
};

use super::output_contract::OutputViolation;
use super::{
    CallCase, CompileCheckFailure, CompileRefusal, ControlEvent, ControlTrace, ControlViolation,
    CountingAllocator, Injection, PreparedCallMismatch, PreparedCallPair, check_compile_baseline,
    check_compile_replay, compile_causes, run_compile_once,
};

pub use runs::{ArgumentKind, ArgumentLayout, Coverage, RunShape};

/// Array slots are indexed by original row. Only Value rows read the expected array.
#[derive(Clone, Debug)]
pub enum ExpectedRow<'a> {
    Value,
    SqlNull,
    RowError {
        reason: DataFailureReason,
        message: &'a str,
        public_diagnostic: Option<&'a str>,
    },
}

/// Each comparison receives one non-NULL actual value and one non-NULL expected value.
pub type ValueComparator = fn(&dyn Array, usize, &dyn Array, usize) -> bool;
pub type AllocatorFactory<'a> = dyn Fn() -> Option<Arc<dyn AggregateStateAllocator>> + 'a;

pub struct ScalarCase<'a> {
    pub call: CallCase<'a>,
    pub batch_rows: usize,
    /// Original arguments used to derive the additional shapes.
    pub arguments: &'a [EvaluatedArgument<'a>],
    pub result_type: &'a FunctionValueType,
    pub expected_values: Option<&'a ArrayRef>,
    pub expected_rows: &'a [ExpectedRow<'a>],
    pub primary_selection: Option<&'a [usize]>,
    /// An optional, explicitly authored shape for the primary selection.
    pub primary_arguments: Option<&'a [EvaluatedArgument<'a>]>,
    pub additional_selection: Option<&'a [usize]>,
    /// Each pair specifies an argument ordinal and a row in its original array.
    pub broadcast_sources: &'a [(usize, usize)],
    pub compare_values: Option<ValueComparator>,
    /// Diagnostics for the three typed refusals that carry a message.
    pub runtime_diagnostics: [&'a str; 3],
    pub additional_runtime_causes: &'a [KernelFailure],
    pub allocator: Option<&'a AllocatorFactory<'a>>,
}

impl<'a> ScalarCase<'a> {
    pub fn new(
        call: CallCase<'a>,
        batch_rows: usize,
        arguments: &'a [EvaluatedArgument<'a>],
        result_type: &'a FunctionValueType,
        expected_values: Option<&'a ArrayRef>,
        expected_rows: &'a [ExpectedRow<'a>],
    ) -> Self {
        Self {
            call,
            batch_rows,
            arguments,
            result_type,
            expected_values,
            expected_rows,
            primary_selection: None,
            primary_arguments: None,
            additional_selection: None,
            broadcast_sources: &[],
            compare_values: None,
            runtime_diagnostics: [
                "injected invalid scalar program",
                "injected internal scalar failure",
                "injected operational scalar failure",
            ],
            additional_runtime_causes: &[],
            allocator: None,
        }
    }

    fn allocator_for_run(&self) -> Option<Arc<dyn AggregateStateAllocator>> {
        match self.allocator {
            Some(factory) => factory(),
            None => Some(Arc::new(CountingAllocator::new(usize::MAX))),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckOperation {
    Input,
    Bind,
    Prepare,
    Instantiate,
    Evaluate,
    Latch,
    Compare,
    Broadcast,
}

#[derive(Clone, Debug)]
pub enum InjectedCause {
    Compile(Injection<CompileControlError>),
    Evaluation(Injection<KernelFailure>),
}

#[derive(Clone, Debug)]
pub struct CheckContext {
    pub sample: String,
    pub binding: String,
    pub function: Option<FunctionId>,
    pub operation: CheckOperation,
    pub source: Option<PurePreparationSource>,
    pub shape: Option<RunShape>,
    pub batch_rows: usize,
    pub selected_rows: Vec<usize>,
    pub arguments: Vec<ArgumentLayout>,
    pub injection: Option<InjectedCause>,
}

impl CheckContext {
    fn new(case: &ScalarCase<'_>) -> Self {
        Self {
            sample: case.call.name.into(),
            binding: format!("{:?}", case.call.binding),
            function: None,
            operation: CheckOperation::Input,
            source: None,
            shape: None,
            batch_rows: case.batch_rows,
            selected_rows: vec![],
            arguments: vec![],
            injection: None,
        }
    }

    fn at(&self, operation: CheckOperation) -> Self {
        Self {
            operation,
            ..self.clone()
        }
    }

    fn fail(&self, issue: CheckIssue) -> CheckFailure {
        CheckFailure::Check {
            context: Box::new(self.clone()),
            issue: Box::new(issue),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowLocation {
    pub selected_ordinal: usize,
    pub original_row: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub struct RowErrorReport {
    pub location: RowLocation,
    pub reason: DataFailureReason,
    pub message: String,
    pub public_diagnostic: Option<String>,
}

#[derive(Debug)]
pub enum CheckIssue {
    Input(String),
    Binding(FunctionBindingError),
    Preparation(FunctionSpecializationFailure),
    PreparationContract(PreparedCallMismatch),
    Compile(CompileCheckFailure),
    UnexpectedVariant(&'static str),
    Kernel(KernelFailure),
    Control {
        violation: ControlViolation,
        events: Vec<ControlEvent>,
        outcome: Result<(), KernelFailure>,
    },
    Replay {
        expected_prefix: Vec<ControlEvent>,
        actual_events: Vec<ControlEvent>,
        outcome: Result<(), KernelFailure>,
    },
    Latch {
        first: KernelFailure,
        subsequent: Option<KernelFailure>,
        events: Vec<ControlEvent>,
    },
    Comparison {
        location: Option<RowLocation>,
        detail: String,
    },
    RowErrors {
        expected: Vec<RowErrorReport>,
        actual: Vec<RowErrorReport>,
    },
    Output(OutputViolation),
}

#[derive(Debug)]
pub enum CheckFailure {
    Panic {
        context: Box<CheckContext>,
        message: String,
    },
    Check {
        context: Box<CheckContext>,
        issue: Box<CheckIssue>,
    },
}

impl CheckFailure {
    pub fn context(&self) -> &CheckContext {
        match self {
            Self::Panic { context, .. } | Self::Check { context, .. } => context,
        }
    }
}

impl fmt::Display for CheckFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: ", self.context())?;
        match self {
            Self::Panic { message, .. } => write!(f, "panicked: {message}"),
            Self::Check { issue, .. } => write!(f, "{issue:?}"),
        }
    }
}

impl std::error::Error for CheckFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        let Self::Check { issue, .. } = self else {
            return None;
        };
        match issue.as_ref() {
            CheckIssue::Binding(error) => Some(error),
            CheckIssue::Preparation(error) => Some(error),
            CheckIssue::Kernel(error) => Some(error),
            _ => None,
        }
    }
}

fn in_operation<T>(
    context: &CheckContext,
    body: impl FnOnce() -> Result<T, CheckFailure>,
) -> Result<T, CheckFailure> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| {
        let message = if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else if let Some(message) = payload.downcast_ref::<&str>() {
            (*message).into()
        } else {
            "panic payload is neither &str nor String".into()
        };
        Err(CheckFailure::Panic {
            context: Box::new(context.clone()),
            message,
        })
    })
}

#[derive(Clone, Debug)]
pub struct ReplayReport<C> {
    pub injection: Injection<C>,
    pub events: Vec<ControlEvent>,
}

#[derive(Clone, Debug)]
pub struct CompileReport {
    pub operation: CheckOperation,
    pub source: Option<PurePreparationSource>,
    pub baseline: Vec<ControlEvent>,
    pub replays: Vec<ReplayReport<CompileControlError>>,
}

#[derive(Debug)]
pub struct RunReport {
    pub context: CheckContext,
    pub coverage: Vec<Coverage>,
    pub values: ArrayRef,
    pub errors: Box<[RowDataError]>,
    pub trace: ControlTrace<KernelFailure>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SkippedCheck {
    RepeatedResults(DifferentialExemption),
    BroadcastUnsupported(usize),
    BroadcastConstant(usize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DifferentialExemption {
    Volatile,
    RngSampling,
    ControlledWait,
}

/// Whether this case was also evaluated with every argument declared non-NULL.
/// Many functions promise a non-NULL result only under such a declaration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NonNullArguments {
    /// The case itself declares them, so its own runs were checked.
    Declared,
    /// `runs` holds the additional evaluation with this coverage.
    Checked,
    NotRun(NonNullRefusal),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NonNullRefusal {
    /// The case gives a compact argument whose rows are already selected.
    CompactArgument,
    /// Every row has a NULL argument.
    NoRow,
    /// The non-NULL declaration selects no overload.
    Binding(FunctionBindingError),
    /// The non-NULL declaration selects another function or overload.
    OtherOverload,
}

#[derive(Debug)]
pub struct ScalarReport {
    pub pair: PreparedCallPair,
    pub compile: Vec<CompileReport>,
    pub runs: Vec<RunReport>,
    pub evaluation_replays: Vec<ReplayReport<KernelFailure>>,
    pub non_null_arguments: NonNullArguments,
    pub skipped: Vec<SkippedCheck>,
}

pub fn check_scalar(case: &ScalarCase<'_>) -> Result<ScalarReport, CheckFailure> {
    let mut context = CheckContext::new(case);
    in_operation(&context, || compare::validate_expected(case, &context))?;

    let (bound, bind_report) = compile_operation(
        &context.at(CheckOperation::Bind),
        |control| case.call.bind(control),
        CheckIssue::Binding,
    )?;
    context.function = Some(bound.function_id.clone());

    let fresh_context = CheckContext {
        source: Some(PurePreparationSource::Fresh),
        ..context.at(CheckOperation::Prepare)
    };
    let (fresh, fresh_report) = compile_operation(
        &fresh_context,
        |control| case.call.prepare_fresh(&bound, control),
        CheckIssue::Preparation,
    )?;
    let frozen_context = CheckContext {
        source: Some(PurePreparationSource::Frozen),
        ..context.at(CheckOperation::Prepare)
    };
    let effects = in_operation(&fresh_context, || {
        Ok(fresh.call_contract().effects().clone())
    })?;
    let (frozen, frozen_report) = compile_operation(
        &frozen_context,
        |control| case.call.prepare_frozen(&bound, &effects, control),
        CheckIssue::Preparation,
    )?;
    let pair = in_operation(&frozen_context, || {
        PreparedCallPair::try_new(bound, fresh, frozen)
            .map_err(|error| frozen_context.fail(CheckIssue::PreparationContract(error)))
    })?;

    let fresh = scalar_kernel(pair.fresh().prepared(), &fresh_context)?;
    let frozen = scalar_kernel(pair.frozen().prepared(), &frozen_context)?;
    for (kernel, context) in [(fresh, &fresh_context), (frozen, &frozen_context)] {
        in_operation(context, || {
            compare::check_result_type(case.result_type, kernel.contract().result_type(), context)
        })?;
    }
    let mut skipped = vec![];
    if effects.value_stability == FunctionVolatility::Volatile {
        skipped.push(SkippedCheck::RepeatedResults(
            DifferentialExemption::Volatile,
        ));
    }
    if effects.observable_effects.rng_sampling {
        skipped.push(SkippedCheck::RepeatedResults(
            DifferentialExemption::RngSampling,
        ));
    }
    if effects.observable_effects.controlled_wait {
        skipped.push(SkippedCheck::RepeatedResults(
            DifferentialExemption::ControlledWait,
        ));
    }

    let repeat_results = skipped.is_empty();
    let mut output = runs::check(
        case,
        fresh,
        frozen,
        &context,
        effects.observable_effects.controlled_wait,
        repeat_results,
        &mut skipped,
    )?;
    let non_null_arguments = non_null::check(
        case,
        pair.bound(),
        &context,
        effects.observable_effects.controlled_wait,
        repeat_results,
        &mut output.runs,
    )?;
    Ok(ScalarReport {
        pair,
        compile: vec![bind_report, fresh_report, frozen_report],
        runs: output.runs,
        evaluation_replays: output.replays,
        non_null_arguments,
        skipped,
    })
}

fn compile_operation<T, E: CompileRefusal>(
    context: &CheckContext,
    operation: impl Fn(&dyn novarocks_scalar_types::PureCompileControl) -> Result<T, E>,
    original_error: impl FnOnce(E) -> CheckIssue,
) -> Result<(T, CompileReport), CheckFailure> {
    let (result, baseline) = in_operation(context, || {
        let (result, trace) = run_compile_once(None, &operation);
        check_compile_baseline(&trace).map_err(|e| context.fail(CheckIssue::Compile(e)))?;
        Ok((result.map_err(|e| context.fail(original_error(e)))?, trace))
    })?;
    let mut replays = vec![];
    for position in baseline.injectable_positions() {
        for cause in compile_causes() {
            let injection = Injection { position, cause };
            let context = CheckContext {
                injection: Some(InjectedCause::Compile(injection.clone())),
                ..context.clone()
            };
            let trace = in_operation(&context, || {
                let (result, trace) = run_compile_once(Some(injection.clone()), &operation);
                check_compile_replay(&baseline, &injection, &result, &trace)
                    .map_err(|e| context.fail(CheckIssue::Compile(e)))?;
                Ok(trace)
            })?;
            replays.push(ReplayReport {
                injection,
                events: trace.events,
            });
        }
    }
    Ok((
        result,
        CompileReport {
            operation: context.operation,
            source: context.source,
            baseline: baseline.events,
            replays,
        },
    ))
}

fn scalar_kernel<'a>(
    prepared: &'a PreparedPureKernel,
    context: &CheckContext,
) -> Result<&'a Arc<dyn PreparedScalarKernel>, CheckFailure> {
    let variant = match prepared {
        PreparedPureKernel::Scalar(kernel) => return Ok(kernel),
        PreparedPureKernel::ScalarInvocation(_) => "ScalarInvocation",
        PreparedPureKernel::HigherOrder(_) => "HigherOrder",
        PreparedPureKernel::Aggregate(_) => "Aggregate",
        PreparedPureKernel::Window(_) => "Window",
        PreparedPureKernel::Table(_) => "Table",
        PreparedPureKernel::ControlIntrinsic(_) => "ControlIntrinsic",
        PreparedPureKernel::OrderedRegexp(_) => "OrderedRegexp",
        PreparedPureKernel::NullIf(_) => "NullIf",
        PreparedPureKernel::Membership(_) => "Membership",
    };
    Err(context.fail(CheckIssue::UnexpectedVariant(variant)))
}

fn control_issue<C>(
    trace: &ControlTrace<C>,
    context: &CheckContext,
    outcome: impl FnOnce() -> Result<(), KernelFailure>,
) -> Result<(), CheckFailure> {
    match &trace.violation {
        Some(violation) => Err(context.fail(CheckIssue::Control {
            violation: violation.clone(),
            events: trace.events.clone(),
            outcome: outcome(),
        })),
        None => Ok(()),
    }
}
