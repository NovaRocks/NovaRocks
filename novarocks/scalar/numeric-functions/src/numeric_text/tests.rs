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

//! Numeric inputs select Utf8View in the public catalogue. This private fixture
//! gives the same row bodies a text layout witness so we can observe Utf8
//! preflight, its actual measurement count, and the point of host refusal.

use super::*;
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, StringArray, StringViewArray};
use arrow_schema::DataType;
use novarocks_functions::authoring::row::FailureProjection;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionValueType, PreparedPureKernel,
    ScalarEvaluationInstance, Selection,
    aggregate_scalar::checked_utf8_output_offset,
    authoring::row::{RowInputs, TextPreflight},
    testkit::{CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

#[derive(Default)]
struct Probe {
    measured: AtomicUsize,
    emitted: AtomicUsize,
}

struct WithLayout<F> {
    body: F,
    probe: Arc<Probe>,
    repetitions: usize,
}

impl<F: RowFunction<Output = Text, State = ()>> RowFunction for WithLayout<F> {
    type Inputs = (BorrowedText, F::Inputs);
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = F::TEXT_PREFLIGHT;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        self.body.prepare(contract, request, control)
    }
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        state: &(),
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let size = self.body.measure(state, inputs.1, work)?;
        if let RowResult::Value(size) = size {
            self.probe.measured.fetch_add(size, Relaxed);
            // Simulate repeated formatted values without allocating a giant column.
            return Ok(RowResult::Value(size * self.repetitions));
        }
        Ok(RowResult::Null)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &(),
        inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let result = self.body.evaluate(state, inputs.1, writer, work)?;
        self.probe.emitted.fetch_add(1, Relaxed);
        Ok(result)
    }
}

fn witness(view: bool) -> ArrayRef {
    if view {
        Arc::new(StringViewArray::from(vec![""]))
    } else {
        Arc::new(StringArray::from(vec![""]))
    }
}

fn setup<F: RowFunction<Output = Text, State = ()>>(
    body: F,
    inputs: &[EvaluatedArgument<'_>],
    host: &Arc<CountingAllocator>,
    repetitions: usize,
) -> (ScalarEvaluationInstance, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let body = WithLayout {
        body,
        probe: probe.clone(),
        repetitions,
    };
    let profile = Profile::new("text_extent", "test-v1").unwrap();
    let types = inputs
        .iter()
        .map(|arg| match arg.array().data_type() {
            DataType::Utf8 | DataType::Utf8View => TypeSpec::AnyType,
            DataType::Float64 => TypeSpec::Float64,
            DataType::Int64 => TypeSpec::Int64,
            _ => panic!("unexpected fixture input"),
        })
        .collect();
    let mut overload = profile.overload(
        types,
        TypeSpec::Utf8,
        NoRowError,
        RowKernelFactory::new(body),
    );
    overload.result_type = Some(|_, _, _| {
        Ok(novarocks_functions::authoring::ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    let mut builder = EngineFunctionCatalogBuilder::new();
    profile
        .register(&mut builder, Public, vec![overload])
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for def in metadata.definitions() {
        builder.register(def.clone()).unwrap()
    }
    let catalogue = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    let arguments = inputs
        .iter()
        .map(|arg| FunctionArgument::Value {
            value_type: FunctionValueType::new(arg.array().data_type().clone(), false),
            constant: None,
        })
        .collect::<Vec<_>>();
    let control = CompileRecorder::new(None);
    let call = CallCase::scalar(
        profile.name,
        &catalogue,
        CallBinding::User(profile.name),
        &arguments,
    );
    let bound = call.bind(&control).unwrap();
    let PreparedPureKernel::Scalar(kernel) = call
        .prepare_fresh(&bound, &control)
        .unwrap()
        .into_prepared()
    else {
        panic!("expected scalar")
    };
    let instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone())).unwrap();
    assert_eq!(
        instance.contract().result_type().data_type(),
        inputs[0].array().data_type()
    );
    // Offset limits apply to the materialized output, including repeated rows.
    assert!(instance.permits_selected_row_reuse());
    for index in 0..inputs.len() {
        assert!(instance.supports_scalar_broadcast(index))
    }
    (instance, probe)
}

#[test]
fn output_extent_rejects_a_giant_bar_before_any_payload_is_allocated() {
    for view in [false, true] {
        let layout = witness(view);
        let percent = Arc::new(Float64Array::from(vec![0.0])) as ArrayRef;
        let width = Arc::new(Int64Array::from(vec![i64::MAX])) as ArrayRef;
        let inputs = [
            EvaluatedArgument::Scalar(&layout),
            EvaluatedArgument::Column(&percent),
            EvaluatedArgument::Column(&width),
        ];
        let host = Arc::new(CountingAllocator::new(0));
        let (mut kernel, probe) = setup(Bar, &inputs, &host, 1);
        let control = EvaluationRecorder::new(false, None);
        let refusal = kernel
            .evaluate(Selection::all(1), &inputs, &control)
            .unwrap_err();
        assert!(matches!(refusal, KernelFailure::Source(_)), "{refusal:?}");
        assert_eq!(probe.emitted.load(Relaxed), 0);
        assert_eq!(host.reservation_totals(), (0, 0));
        assert!(matches!(
            kernel.evaluate(Selection::all(1), &inputs, &control),
            Err(KernelFailure::InstanceFailed)
        ));
    }
}

#[test]
fn offset_bar_checks_the_committed_prefix_before_padding() {
    assert_eq!(bar::bar_ansi_color(28_301, 168_814), 208);
    let layout = witness(false);
    let percent = Arc::new(Float64Array::from(vec![0.0])) as ArrayRef;
    let width = Arc::new(Int64Array::from(vec![0, i64::from(i32::MAX) - 4])) as ArrayRef;
    let inputs = [
        EvaluatedArgument::Scalar(&layout),
        EvaluatedArgument::Scalar(&percent),
        EvaluatedArgument::Column(&width),
    ];
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let (mut kernel, probe) = setup(Bar, &inputs, &host, 1);
    let control = EvaluationRecorder::new(false, None);
    let refusal = kernel
        .evaluate(Selection::all(2), &inputs, &control)
        .unwrap_err();
    let actual = refusal.failure_fact().representation().unwrap();
    let expected = checked_utf8_output_offset(8, i32::MAX as usize - 4)
        .unwrap_err()
        .failure_fact()
        .representation()
        .unwrap();
    assert_eq!(actual.boundary, expected.boundary);
    assert_eq!(actual.required, expected.required);
    assert_eq!(actual.extent_limit, expected.extent_limit);
    assert_eq!(probe.emitted.load(Relaxed), 1);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn selected_format_payload_counts_each_occurrence_and_funds_before_writing() {
    for view in [false, true] {
        let layout = witness(view);
        let value = Arc::new(Float64Array::from(vec![f64::NEG_INFINITY])) as ArrayRef;
        let inputs = [
            EvaluatedArgument::Scalar(&layout),
            EvaluatedArgument::Scalar(&value),
        ];
        let selection = Selection::try_sparse(6, &[1, 4]).unwrap();
        // Each individual span fits in a signed offset, while two do not.
        let many = i32::MAX as usize / 9;
        let plan_size = 2 * size_of::<Option<usize>>();
        for (repetitions, budget) in [(1, 128 * 1024), (many, 128 * 1024), (1, plan_size)] {
            let host = Arc::new(CountingAllocator::new(budget));
            let (mut kernel, probe) = setup(
                FormatNumber::<Float64Type>::default(),
                &inputs,
                &host,
                repetitions,
            );
            let control = EvaluationRecorder::new(false, None);
            let result = kernel.evaluate(selection, &inputs, &control);
            assert_eq!(probe.measured.load(Relaxed), if view { 0 } else { 18 });
            if budget == plan_size || (!view && repetitions == many) {
                if budget == plan_size {
                    assert!(
                        matches!(result, Err(KernelFailure::ResourceExhausted)),
                        "{result:?}"
                    );
                } else {
                    let extent = result.unwrap_err().failure_fact().representation().unwrap();
                    assert_eq!(extent.required, Some((18 * many) as u64));
                    assert_eq!(extent.extent_limit, Some(i32::MAX as u64));
                }
                if !view {
                    assert_eq!(probe.emitted.load(Relaxed), 0);
                }
            } else {
                let output = result.unwrap();
                let expected = if view {
                    Arc::new(StringViewArray::from(vec!["-9223.37Q"; 2])) as ArrayRef
                } else {
                    Arc::new(StringArray::from(vec!["-9223.37Q"; 2])) as ArrayRef
                };
                assert_eq!(output.values().to_data(), expected.to_data());
                assert_eq!(probe.emitted.load(Relaxed), 2);
            }
            assert_eq!(host.outstanding(), 0);
            let (reserved, released) = host.reservation_totals();
            assert_eq!(reserved, released);
        }
    }
}

#[test]
fn offset_bar_writes_exact_two_and_three_digit_color_fragments() {
    let layout = witness(false);
    let percentages = Arc::new(Float64Array::from(vec![0.5, 1.0])) as ArrayRef;
    let widths = Arc::new(Int64Array::from(vec![6, 1])) as ArrayRef;
    let inputs = [
        EvaluatedArgument::Scalar(&layout),
        EvaluatedArgument::Column(&percentages),
        EvaluatedArgument::Column(&widths),
    ];
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let (mut kernel, _) = setup(Bar, &inputs, &host, 1);
    let output = kernel
        .evaluate(
            Selection::all(2),
            &inputs,
            &EvaluationRecorder::new(false, None),
        )
        .unwrap();
    let expected = StringArray::from(vec![
        "\x1b[38;5;196m█\x1b[38;5;208m█\x1b[38;5;220m█\x1b[0m   ",
        "\x1b[38;5;16m█\x1b[0m",
    ]);
    assert_eq!(output.values().to_data(), expected.to_data());
    drop(output);
    assert_eq!(host.outstanding(), 0);
}
