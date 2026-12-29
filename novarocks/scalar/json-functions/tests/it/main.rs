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

mod constructors;
mod encoding;
mod legacy;
mod scalar;

use arrow_array::{Array, ArrayRef, LargeBinaryArray, NullArray, StringArray, StringViewArray};
use arrow_schema::DataType;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionBundleContributor, FunctionIntrinsicRowError, FunctionResultType, FunctionValueType,
    KernelFailure, PreparedPureKernel, PreparedScalarKernel, PureEngineFunctionCatalog,
    RowDataError, ScalarEvaluationInstance, SelectedValues, Selection,
    authoring::{FunctionNullBehavior, row::kernel_reason},
    json_sql::{JsonEncoding, JsonFunction},
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder, Injection,
        PreparedCallPair,
    },
};
use novarocks_json_functions::JsonFunctions;
use novarocks_scalar_types::ValueLogicalType;
use std::sync::{Arc, OnceLock};

fn catalog() -> &'static PureEngineFunctionCatalog {
    static CATALOG: OnceLock<PureEngineFunctionCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        JsonFunctions.contribute(&mut builder).unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata
            .definitions()
            .iter()
            .filter(|d| d.pure_definition_exclusion().is_none())
        {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    })
}

fn json(nullable: bool) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        nullable,
        ValueLogicalType::Json,
    )
    .unwrap()
}

fn ty(ty: DataType) -> FunctionValueType {
    FunctionValueType::new(ty, true)
}

fn arguments(types: &[FunctionValueType]) -> Vec<FunctionArgument> {
    types
        .iter()
        .map(|value_type| FunctionArgument::Value {
            value_type: value_type.clone(),
            constant: None,
        })
        .collect()
}

fn prepared(
    op: JsonFunction,
    types: &[FunctionValueType],
    expected: Option<&FunctionValueType>,
) -> Arc<dyn PreparedScalarKernel> {
    let args = arguments(types);
    let id = op.function_id();
    let binding = if op.public() {
        CallBinding::User(op.name())
    } else {
        CallBinding::Trusted(&id)
    };
    let mut call = CallCase::scalar(op.name(), catalog(), binding, &args);
    call.request.expected_result_type = expected;
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    let PreparedPureKernel::Scalar(kernel) = pair.frozen().prepared() else {
        panic!("not a row kernel")
    };
    assert_eq!(
        kernel
            .contract()
            .value_argument_types()
            .cloned()
            .collect::<Vec<_>>(),
        types
    );
    let nullable = !op.constructs() && (op.null_on_error() || types[0].nullable());
    let result = match op {
        JsonFunction::Format => FunctionValueType::new(DataType::Utf8View, nullable),
        JsonFunction::SerializeBinary(_) => FunctionValueType::new(DataType::BinaryView, nullable),
        _ => json(nullable),
    };
    assert_eq!(kernel.contract().result_type(), expected.unwrap_or(&result));
    let effects = pair.call_effects();
    assert_eq!(
        effects.null_behavior,
        if op.constructs() {
            FunctionNullBehavior::CalledOnNull
        } else {
            FunctionNullBehavior::Strict
        }
    );
    assert_eq!(
        effects.own_row_error == FunctionIntrinsicRowError::MayRaise,
        op.may_raise()
    );
    assert!(kernel.permits_selected_row_reuse());
    for i in 0..types.len() {
        assert!(kernel.supports_scalar_broadcast(i));
    }
    assert!(!kernel.supports_scalar_broadcast(types.len()));
    assert!(kernel.create_instance().is_err());
    Arc::clone(kernel)
}

fn rejects(op: JsonFunction, types: &[FunctionValueType]) {
    let args = arguments(types);
    let id = op.function_id();
    let call = CallCase::scalar(op.name(), catalog(), CallBinding::Trusted(&id), &args);
    assert!(
        call.bind(&CompileRecorder::new(None)).is_err(),
        "{op:?} accepted {types:?}"
    );
}

fn host() -> Arc<CountingAllocator> {
    Arc::new(CountingAllocator::new(usize::MAX))
}

fn instantiate(kernel: Arc<dyn PreparedScalarKernel>) -> ScalarEvaluationInstance {
    ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host())).unwrap()
}

fn evaluate(
    kernel: Arc<dyn PreparedScalarKernel>,
    selection: Selection<'_>,
    args: &[EvaluatedArgument<'_>],
) -> (ArrayRef, Vec<RowDataError>) {
    let mut instance = instantiate(kernel);
    let control = EvaluationRecorder::new(false, None);
    let result = instance
        .evaluate_checked(selection, args, &control)
        .unwrap();
    assert!(control.snapshot().violation.is_none());
    (result.values().clone(), result.errors().to_vec())
}

fn unary(
    op: JsonFunction,
    ty: FunctionValueType,
    values: &ArrayRef,
) -> (ArrayRef, Vec<RowDataError>) {
    evaluate(
        prepared(op, &[ty], None),
        Selection::all(values.len()),
        &[EvaluatedArgument::Column(values)],
    )
}

fn parse(values: Vec<Option<&str>>) -> ArrayRef {
    let (result, errors) = unary(
        JsonFunction::Parse,
        ty(DataType::Utf8),
        &(Arc::new(StringArray::from(values)) as ArrayRef),
    );
    assert!(errors.is_empty(), "{errors:?}");
    result
}

fn texts(values: &ArrayRef) -> Vec<Option<String>> {
    let (result, errors) = unary(JsonFunction::Format, json(true), values);
    assert!(errors.is_empty());
    result
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap()
        .iter()
        .map(|s| s.map(str::to_owned))
        .collect()
}

fn check_cancel(kernel: Arc<dyn PreparedScalarKernel>, args: &[EvaluatedArgument<'_>]) {
    let budget = host();
    let run = |injection| {
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(budget.clone()),
        )
        .unwrap();
        let control = EvaluationRecorder::new(false, injection);
        let result = instance.evaluate_checked(Selection::all(1), args, &control);
        (
            result.map(|output| output.errors().len()),
            control.snapshot(),
        )
    };
    let (result, trace) = run(None);
    assert_eq!(result.unwrap(), 0);
    assert!(trace.violation.is_none());
    let checkpoints = trace
        .events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| {
            matches!(
                event,
                novarocks_functions::testkit::ControlEvent::Checkpoint {
                    units: novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK
                }
            )
            .then_some(index + 1)
        })
        .collect::<Vec<_>>();
    assert!(checkpoints.len() >= 3);
    let position = checkpoints[checkpoints.len() / 2];
    let (result, stopped) = run(Some(Injection {
        position,
        cause: KernelFailure::Cancelled,
    }));
    assert!(matches!(result, Err(KernelFailure::Cancelled)));
    assert!(stopped.matches_prefix(trace.prefix_at(position).unwrap()));
    assert!(stopped.violation.is_none());
    assert_eq!(budget.outstanding(), 0);
}
