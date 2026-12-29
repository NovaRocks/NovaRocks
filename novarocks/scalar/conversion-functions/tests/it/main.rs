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

mod binding;
mod largeint;
mod nested;
mod preimage;
mod temporal;

use arrow_array::{
    Array, ArrayRef, Int64Array, StringArray, StringViewArray, builder::FixedSizeBinaryBuilder,
};
use arrow_schema::{DataType, TimeUnit};
use novarocks_conversion_functions::ConversionFunctions;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionBindingRequest, FunctionBundleContributor,
    FunctionIntrinsicRowError, FunctionKind, FunctionResultType, FunctionValueType, KernelFailure,
    PreparedPureKernel, PreparedScalarKernel, PureEngineFunctionCatalog, ScalarEvaluationInstance,
    Selection,
    authoring::{ExactPattern, row::kernel_reason},
    testkit::{
        CallBinding, CallCase, CompileRecorder, ControlEvent, CountingAllocator,
        EvaluationRecorder, Injection, PreparedCallPair,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
    value_conversion::{Conversion, Conversion::*, VALUE_CONVERSION_NAME as NAME},
};
use novarocks_scalar_types::{
    DecimalOverflowPolicy::{self, OutputNull, ReportError},
    IntervalField, IntervalQualifier, SemanticParameterId, SemanticParameterRef as Ref,
    SemanticParameterValue as Parameter, SemanticParameters, StatementStartUtc, TemporalMicros,
    TemporalPrecision as P, TemporalType as T, TemporalValue as V, TimeZoneKey, ValueKind,
    ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

fn catalog() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    ConversionFunctions.contribute(&mut builder).unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

fn ty(layout: DataType) -> FunctionValueType {
    FunctionValueType::new(layout, true)
}

fn declared(kind: ValueKind, layout: DataType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(&layout, storage).unwrap(),
    )
    .unwrap()
}

fn clock(temporal: T) -> FunctionValueType {
    declared(ValueKind::Temporal(temporal), temporal.carrier())
}
fn interval(field: IntervalField) -> T {
    T::Interval(
        IntervalQualifier::new(field, field, 4, field.default_fractional_precision()).unwrap(),
    )
}
fn large_type() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        true,
        ValueLogicalType::LargeInt,
    )
    .unwrap()
}
fn large(values: &[Option<i128>]) -> ArrayRef {
    let mut builder = FixedSizeBinaryBuilder::with_capacity(values.len(), 16);
    for value in values {
        match value {
            Some(value) => builder.append_value(value.to_be_bytes()).unwrap(),
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

fn argument(source: &FunctionValueType) -> [FunctionArgument; 1] {
    [FunctionArgument::Value {
        value_type: source.clone(),
        constant: None,
    }]
}

fn request<'a>(
    arguments: &'a [FunctionArgument],
    target: &'a FunctionValueType,
) -> FunctionBindingRequest<'a> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: 1,
        expected_result_type: Some(target),
    }
}

fn prepare(
    op: Conversion,
    source: &FunctionValueType,
    target: &FunctionValueType,
    policy: DecimalOverflowPolicy,
) -> PreparedCallPair {
    let catalog = catalog();
    let metadata = catalog.metadata();
    let control = CompileRecorder::new(None);
    let pattern = ExactPattern::Conversion(op);
    let args = argument(source);
    let resolved = pattern
        .resolve(metadata, request(&args, target), &control)
        .unwrap();
    let id = pattern.identity().unwrap();
    let function = pattern.function_id().unwrap();
    let mut call = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &id,
        },
        &args,
    );
    call.request.expected_result_type = Some(target);
    call.decimal_overflow_policy = policy;
    let zone = Ref::STATEMENT_TIME_ZONE;
    let start = Ref::STATEMENT_START;
    let refs = [start, zone];
    call.environment = match op {
        TemporalZone | TryTemporalZone => &refs[1..],
        TemporalClock | TryTemporalClock => &refs,
        _ => &[],
    };
    call.parameters = std::borrow::Cow::Owned(
        SemanticParameters::try_new([
            (zone.id, Parameter::TimeZone(TimeZoneKey::UTC)),
            (
                start.id,
                Parameter::StatementStartUtc(StatementStartUtc::try_new(86_400, 0).unwrap()),
            ),
            (
                SemanticParameterId::new(333),
                Parameter::TimeZone(TimeZoneKey::UTC),
            ),
        ])
        .unwrap(),
    );
    let bound = call.bind(&control).unwrap();
    assert_eq!(*bound.selected, resolved.selected);
    assert_eq!(bound.selected.overload, id);
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        &[FunctionArgumentType::Value(source.clone())]
    );
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(target.clone())
    );
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    assert_eq!(
        fresh.call_contract().effects().environment.as_ref(),
        call.environment
    );
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    assert!(control.snapshot().violation.is_none());
    PreparedCallPair::try_new(bound, fresh, frozen).unwrap()
}

fn kernels(pair: &PreparedCallPair) -> [Arc<dyn PreparedScalarKernel>; 2] {
    [pair.fresh(), pair.frozen()].map(|prepared| {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected a scalar kernel")
        };
        Arc::clone(kernel)
    })
}

fn kernel(pair: &PreparedCallPair) -> Arc<dyn PreparedScalarKernel> {
    let [_, frozen] = kernels(pair);
    frozen
}

fn instantiate(prepared: Arc<dyn PreparedScalarKernel>) -> ScalarEvaluationInstance {
    ScalarEvaluationInstance::instantiate_with_allocator(
        prepared,
        Some(Arc::new(CountingAllocator::new(usize::MAX))),
    )
    .unwrap()
}

fn instance(pair: &PreparedCallPair) -> ScalarEvaluationInstance {
    instantiate(kernel(pair))
}

fn instances(pair: &PreparedCallPair) -> [ScalarEvaluationInstance; 2] {
    kernels(pair).map(instantiate)
}

fn run(
    pair: &PreparedCallPair,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
) -> ArrayRef {
    let [fresh, frozen] = instances(pair).map(|mut execution| {
        let args = [argument];
        let control = EvaluationRecorder::new(false, None);
        let output = execution
            .evaluate_checked(selection, &args, &control)
            .unwrap();
        assert!(output.errors().is_empty(), "{:?}", output.errors());
        assert!(control.snapshot().violation.is_none());
        Arc::clone(output.values())
    });
    assert_eq!(fresh.to_data(), frozen.to_data());
    frozen
}

fn check(
    op: Conversion,
    source: &FunctionValueType,
    input: &ArrayRef,
    target: &FunctionValueType,
    expected: &ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let catalog = catalog();
    let pattern = ExactPattern::Conversion(op);
    let args = argument(source);
    let function = pattern.function_id().unwrap();
    let id = pattern.identity().unwrap();
    let mut call = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &id,
        },
        &args,
    );
    call.request.expected_result_type = Some(target);
    let runtime = [EvaluatedArgument::Column(input)];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, target, Some(expected), rows);
    case.primary_selection = Some(&[1, 3, 4]);
    case.broadcast_sources = &[(0, 1)];
    check_scalar(&case).unwrap();
}

// Compare a short and padded spelling of one value. The opaque parse is
// bracketed by checkpoints, with no further charge proportional to its length.
fn check_parse_control(pair: &PreparedCallPair, short: &str, long: &str) {
    let evaluate = |text: &str, recorder: &EvaluationRecorder| {
        let input: ArrayRef = Arc::new(StringViewArray::from(vec![text]));
        instance(pair)
            .evaluate_checked(
                Selection::all(1),
                &[EvaluatedArgument::Column(&input)],
                recorder,
            )
            .map(|out| out.errors().len())
    };
    let record = |text: &str| {
        let recorder = EvaluationRecorder::new(false, None);
        let errors = evaluate(text, &recorder).unwrap();
        let trace = recorder.snapshot();
        assert!(trace.violation.is_none());
        let units: usize = trace
            .events
            .iter()
            .map(|event| match event {
                ControlEvent::Checkpoint { units } => *units as usize,
                _ => panic!("unexpected event"),
            })
            .sum();
        (errors, units, trace)
    };
    let (errors, work, _) = record(short);
    let (actual, total, trace) = record(long);
    assert_eq!(actual, errors);
    assert_eq!(total - work, long.len() - short.len());
    for position in trace.injectable_positions() {
        for cause in [
            KernelFailure::Cancelled,
            KernelFailure::DeadlineExceeded,
            KernelFailure::ResourceExhausted,
        ] {
            let recorder = EvaluationRecorder::new(
                false,
                Some(Injection {
                    position,
                    cause: cause.clone(),
                }),
            );
            assert_eq!(evaluate(long, &recorder).unwrap_err(), cause);
            let refusal = recorder.snapshot();
            assert!(refusal.violation.is_none());
            assert_eq!(refusal.events, trace.events[..position]);
        }
    }
}
