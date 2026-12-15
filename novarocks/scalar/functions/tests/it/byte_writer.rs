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

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use arrow_array::{Array, ArrayRef, StringArray, StringViewArray};
use arrow_schema::DataType;
use novarocks_failure_types::FailureProjection;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionBindingRequest, FunctionIntrinsicRowError,
    FunctionValueType, KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallContract,
    Selection,
    authoring::{
        FunctionNullBehavior, PureCompileControl, Signature, TypeSpec,
        row::{
            Array as ArrayArg, BorrowedText, Bytes, Integer, RowFailure, RowFunction, RowInputs,
            RowOutput, RowResult, RowWork, Text, TextPreflight, TextValue, TextWriter, Variant,
            VariantWriter,
        },
    },
    testkit::CountingAllocator,
};

use super::{
    row_adapter::{catalogue, instantiate, text_catalogue},
    scalar_rows::Control,
};

mod projection;

struct RollBack;

impl RowFunction for RollBack {
    type Inputs = Text;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let value = value.unwrap();
        if value.with_opaque(|text| text == "bad")? {
            out.append("draft")?;
            return Err(RowFailure::Data(RowDataError::with_static_reason(
                0,
                DataFailureReason::InvalidValue,
                "rejected after writing",
            )));
        }
        if value.with_opaque(str::is_empty)? {
            return Ok(RowResult::Value(()));
        }
        out.append("valid")?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn row_error_cancels_partial_bytes_and_keeps_selected_error_coordinates() {
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        RollBack,
    );
    let ty = FunctionValueType::new(DataType::Utf8, true);
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        Some("ok"),
        None,
        Some("bad"),
        Some(""),
    ]));
    let mut instance = instantiate(&catalog, &[ty], None);
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(
            Selection::try_sparse(4, &[0, 2, 3]).unwrap(),
            &args,
            &Control,
        )
        .unwrap();
    let values = rows
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("valid"), None, Some("")]
    );
    let [error] = rows.errors() else {
        panic!("expected exactly one row failure")
    };
    assert_eq!(error.selected_ordinal(), 1);
    assert_eq!(error.reason(), DataFailureReason::InvalidValue);
    assert_eq!(error.message(), "rejected after writing");
}

struct Borrowed(Arc<AtomicUsize>);

impl RowFunction for Borrowed {
    type Inputs = BorrowedText;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.0.fetch_add(1, Ordering::Relaxed);
        out.append(value.unwrap())?;
        Ok(RowResult::Value(()))
    }
}

struct Budget {
    budget: usize,
    work: AtomicUsize,
    refused: AtomicBool,
    active: Arc<AtomicBool>,
}

impl Budget {
    fn new(budget: usize, active: Arc<AtomicBool>) -> Self {
        Self {
            budget,
            work: AtomicUsize::new(0),
            refused: AtomicBool::new(false),
            active,
        }
    }
}

impl KernelEvaluationControl for Budget {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(
            !self.refused.load(Ordering::Relaxed),
            "work after the first refusal"
        );
        if self.active.load(Ordering::Relaxed)
            && self.work.fetch_add(units as usize, Ordering::Relaxed) + units as usize > self.budget
        {
            self.refused.store(true, Ordering::Relaxed);
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("row functions never wait");
    }
}

#[test]
fn whole_value_borrow_observes_the_byte_budget_before_entering_the_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        Borrowed(Arc::clone(&calls)),
    );
    let ty = FunctionValueType::new(DataType::Utf8, true);
    let input: ArrayRef = Arc::new(StringArray::from(vec!["a".repeat(4_096)]));
    let mut instance = instantiate(&catalog, &[ty], None);
    let control = Budget::new(1024, Arc::new(AtomicBool::new(true)));
    let args = [EvaluatedArgument::Column(&input)];
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &control),
        Err(KernelFailure::Cancelled)
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &control),
        Err(KernelFailure::InstanceFailed)
    ));
}

struct Progress {
    writing: bool,
    started: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
}

impl RowFunction for Progress {
    type Inputs = Text;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.started.store(true, Ordering::Relaxed);
        if self.writing {
            for _ in 0..256 {
                out.append("16 ASCII bytes !")?;
                self.completed.fetch_add(16, Ordering::Relaxed);
            }
        } else {
            let value = value.unwrap();
            for character in value.chars().rev() {
                let _ = character?;
                self.completed.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(RowResult::Value(()))
    }
}

#[test]
fn iterators_and_writers_stop_after_real_prefix_work() {
    for writing in [false, true] {
        let started = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicUsize::new(0));
        let catalog = text_catalogue(
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::NoRowError,
            Progress {
                writing,
                started: Arc::clone(&started),
                completed: Arc::clone(&completed),
            },
        );
        let carrier = DataType::Utf8;
        let input: ArrayRef = Arc::new(StringArray::from(vec!["a".repeat(4_096)]));
        let host = Arc::new(CountingAllocator::new(128 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(carrier, true)],
            Some(host.clone()),
        );
        let budget = Budget::new(768, started);
        let args = [EvaluatedArgument::Column(&input)];
        assert!(matches!(
            instance.evaluate(Selection::all(1), &args, &budget),
            Err(KernelFailure::Cancelled)
        ));
        let prefix = completed.load(Ordering::Relaxed);
        assert!(prefix > 0 && prefix < 4_096, "{writing}: {prefix}");
        assert_eq!(host.outstanding(), 0);
        assert!(matches!(
            instance.evaluate(Selection::all(1), &args, &budget),
            Err(KernelFailure::InstanceFailed)
        ));
        assert_eq!(completed.load(Ordering::Relaxed), prefix);
    }
}

struct Region;

impl RowFunction for Region {
    type Inputs = Text;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        out.borrow(value.unwrap().region(2..18)?)?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn region_copy_and_view_publish_only_the_selected_span_and_retain_aliases() {
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        Region,
    );
    for layout in [DataType::Utf8, DataType::Utf8View] {
        let old = "éabcdefghijklmnopqqq";
        let (input, previous): (ArrayRef, _) = if layout == DataType::Utf8 {
            let array = StringArray::from(vec![old]);
            let pointer = array.value(0).as_ptr().wrapping_add(2);
            (Arc::new(array), pointer)
        } else {
            let array = StringViewArray::from(vec![old]);
            let pointer = array.value(0).as_ptr().wrapping_add(2);
            (Arc::new(array), pointer)
        };
        let host = Arc::new(CountingAllocator::new(128 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(layout.clone(), true)],
            Some(host.clone()),
        );
        let output = {
            let args = [EvaluatedArgument::Column(&input)];
            let rows = instance
                .evaluate(Selection::all(1), &args, &Control)
                .unwrap();
            assert_eq!(rows.values().data_type(), &layout);
            Arc::clone(rows.values())
        };
        let alias = Arc::clone(&output);
        let actual = if let Some(array) = output.as_any().downcast_ref::<StringViewArray>() {
            let text = array.value(0);
            assert_eq!(text.as_ptr(), previous);
            text
        } else {
            let text = output
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0);
            assert_ne!(text.as_ptr(), previous);
            text
        };
        assert_eq!(actual, "abcdefghijklmnop");
        drop(input);
        drop(output);
        assert!(host.outstanding() > 0);
        drop(alias);
        assert_eq!(host.outstanding(), 0);
        let (reserved, refunded) = host.reservation_totals();
        assert_eq!(reserved, refunded);
    }
}

#[test]
fn byte_output_capacity_refuses_the_first_growth_and_refunds_without_publication() {
    let calls = Arc::new(AtomicUsize::new(0));
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        Borrowed(Arc::clone(&calls)),
    );
    let host = Arc::new(CountingAllocator::new(0));
    let input: ArrayRef = Arc::new(StringViewArray::from(vec!["abcdefghijklmnop"]));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Utf8View, true)],
        Some(host.clone()),
    );
    let args = [EvaluatedArgument::Column(&input)];
    assert!(matches!(
        instance.evaluate(Selection::all(1), &args, &Control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(host.reservation_totals(), (0, 0));
    assert_eq!(host.outstanding(), 0);
}

#[derive(Clone, Default)]
struct Measured {
    measurements: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
}

impl RowFunction for Measured {
    type Inputs = BorrowedText;
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Batch;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        self.measurements.fetch_add(1, Ordering::Relaxed);
        match value.unwrap() {
            "bad" => Err(RowFailure::Data(RowDataError::new(
                0,
                "measurement rejected",
            ))),
            "null" => Ok(RowResult::Null),
            "huge" => Ok(RowResult::Value(i32::MAX as usize)),
            "small" => Ok(RowResult::Value(1)),
            text => Ok(RowResult::Value(text.len())),
        }
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        let text = value.unwrap();
        if text == "bad" {
            return Err(RowFailure::Data(RowDataError::new(0, "writer rejected")));
        }
        writer.append(text)?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn batch_preflight_measures_only_demanded_rows_and_skips_failed_payloads() {
    let body = Measured::default();
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        body.clone(),
    );
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Utf8, true)],
        Some(host.clone()),
    );
    assert!(instance.permits_selected_row_reuse());
    assert!(instance.supports_scalar_broadcast(0));
    assert!(!instance.supports_scalar_broadcast(1));
    let input: ArrayRef = Arc::new(StringArray::from(vec![
        Some("huge"),
        Some("ok"),
        Some("bad"),
        None,
        Some("null"),
        Some("é"),
    ]));
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(
            Selection::try_sparse(6, &[1, 2, 3, 4, 5]).unwrap(),
            &args,
            &Control,
        )
        .unwrap();
    let values = rows
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("ok"), None, None, None, Some("é")]
    );
    let [error] = rows.errors() else {
        panic!("one measured error")
    };
    assert_eq!(error.selected_ordinal(), 1);
    assert_eq!(error.message(), "measurement rejected");
    assert_eq!(body.measurements.load(Ordering::Relaxed), 4);
    assert_eq!(body.writes.load(Ordering::Relaxed), 2);
    assert!(host.outstanding() > 0);
    drop(rows);
    assert_eq!(host.outstanding(), 0);

    let mut view = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Utf8View, true)],
        Some(host.clone()),
    );
    assert!(view.permits_selected_row_reuse());
    assert!(view.supports_scalar_broadcast(0));
    let input: ArrayRef = Arc::new(StringViewArray::from(vec!["huge", "bad"]));
    let args = [EvaluatedArgument::Column(&input)];
    let rows = view.evaluate(Selection::all(2), &args, &Control).unwrap();
    assert_eq!(body.measurements.load(Ordering::Relaxed), 4);
    assert_eq!(body.writes.load(Ordering::Relaxed), 4);
    assert_eq!(rows.errors()[0].message(), "writer rejected");
    drop(rows);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn measured_offset_refusal_and_funding_precede_writing_and_roll_back_the_call() {
    for (text, capacity, writes) in [
        ("huge", 128 * 1024, 0),
        ("ok", 2 * size_of::<Option<usize>>(), 0),
        ("small", 128 * 1024, 1),
    ] {
        let body = Measured::default();
        let catalog = text_catalogue(
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::MayRaise,
            body.clone(),
        );
        let host = Arc::new(CountingAllocator::new(capacity));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(DataType::Utf8, true)],
            Some(host.clone()),
        );
        let actual: ArrayRef = Arc::new(StringArray::from(vec![text]));
        let args = [EvaluatedArgument::Scalar(&actual)];
        let error = instance
            .evaluate(Selection::all(2), &args, &Control)
            .unwrap_err();
        if text == "small" {
            assert!(matches!(error, KernelFailure::InvalidProgram(_)));
        } else if text == "huge" {
            let extent = error.failure_fact().representation().unwrap();
            assert_eq!(
                extent.boundary,
                novarocks_failure_types::RepresentationBoundary::SingleOutput
            );
            assert_eq!(extent.required, Some(2 * i32::MAX as u64));
        } else {
            assert!(matches!(error, KernelFailure::ResourceExhausted));
        }
        assert_eq!(body.measurements.load(Ordering::Relaxed), 2);
        assert_eq!(body.writes.load(Ordering::Relaxed), writes);
        assert_eq!(host.outstanding(), 0);
        assert!(matches!(
            instance.evaluate(Selection::all(2), &args, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
    }
}

struct CheckExtent(Arc<AtomicUsize>);

impl RowFunction for CheckExtent {
    type Inputs = BorrowedText;
    type Output = Text;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Row;

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let text = value.unwrap();
        if writer.is_view() {
            writer.check_lower_bound(if text == "huge" {
                u32::MAX as usize + 1
            } else {
                1
            })?;
            writer.preflight(text.len())?;
        } else {
            writer.preflight(1)?;
            writer.preflight(if text == "huge" {
                i32::MAX as usize
            } else {
                text.len() - 1
            })?;
        }
        self.0.fetch_add(1, Ordering::Relaxed);
        writer.append(text)?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn row_preflight_checks_only_the_single_value_before_expansion() {
    for layout in [DataType::Utf8, DataType::Utf8View] {
        let expanded = Arc::new(AtomicUsize::new(0));
        let catalog = text_catalogue(
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::NoRowError,
            CheckExtent(expanded.clone()),
        );
        let host = Arc::new(CountingAllocator::new(128 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(layout.clone(), true)],
            Some(host.clone()),
        );
        assert!(instance.permits_selected_row_reuse());
        assert!(instance.supports_scalar_broadcast(0));
        let input: ArrayRef = if layout == DataType::Utf8 {
            Arc::new(StringArray::from(vec!["ok", "huge"]))
        } else {
            Arc::new(StringViewArray::from(vec!["ok", "huge"]))
        };
        let args = [EvaluatedArgument::Column(&input)];
        let error = instance
            .evaluate(Selection::all(2), &args, &Control)
            .unwrap_err();
        assert!(matches!(error, KernelFailure::Source(_)), "{error:?}");
        assert_eq!(expanded.load(Ordering::Relaxed), 1);
        assert_eq!(host.outstanding(), 0);
        let (reserved, refunded) = host.reservation_totals();
        assert!(reserved > 0);
        assert_eq!(reserved, refunded);
    }
}

struct CopyVariant;

impl RowFunction for CopyVariant {
    type Inputs = Variant;
    type Output = Variant;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        writer: &mut VariantWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        writer.append(value.unwrap())?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn variant_output_requires_a_host_and_never_uses_the_plain_binary_domain() {
    use novarocks_functions::{
        FunctionArgument, PreparedPureKernel, ScalarEvaluationInstance,
        testkit::{CallBinding, CallCase},
    };
    use novarocks_scalar_types::ValueLogicalType;
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Variant], TypeSpec::Variant),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        CopyVariant,
    );
    let value_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let args = [FunctionArgument::Value {
        value_type,
        constant: None,
    }];
    let name = "test_row_body";
    let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &args);
    let bound = call.bind(&Control).unwrap();
    let prepared = call.prepare_fresh(&bound, &Control).unwrap();
    let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
        panic!("expected a scalar kernel")
    };
    assert!(matches!(
        ScalarEvaluationInstance::instantiate(Arc::clone(&kernel)),
        Err(KernelFailure::InvalidProgram(_))
    ));
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone())).unwrap();
    let array: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from(vec![
        Some(&[5_u8, 0, 0, 0, 1, 0, 0, 12, 7][..]),
        None,
    ]));
    let args = [EvaluatedArgument::Column(&array)];
    let result = instance
        .evaluate(Selection::all(2), &args, &Control)
        .unwrap();
    assert_eq!(result.values().to_data(), array.to_data());
    assert!(host.outstanding() > 0);
    drop(result);
    assert_eq!(host.outstanding(), 0);

    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Binary], TypeSpec::Binary),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        CopyVariant,
    );
    let args = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Binary, true),
        constant: None,
    }];
    let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &args);
    let bound = call.bind(&Control).unwrap();
    assert!(call.prepare_fresh(&bound, &Control).is_err());
}

struct WithDiagnostic;

impl RowFunction for WithDiagnostic {
    type Inputs = BorrowedText;
    type Output = Integer;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        match value.unwrap() {
            "ok" => Ok(RowResult::Value(2)),
            bad => Err(work.diagnostic(
                DataFailureReason::InvalidValue,
                format_args!("bad value: {bad}"),
            )),
        }
    }
}

#[test]
fn variable_diagnostics_and_fixed_output_retain_only_their_own_host_backing() {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Int32),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        WithDiagnostic,
    );
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let ty = FunctionValueType::new(DataType::Utf8, true);
    let mut instance = instantiate(&catalog, std::slice::from_ref(&ty), Some(host.clone()));
    assert!(instance.invocation_resource_profile().is_none());
    assert!(instance.permits_selected_row_reuse());
    assert!(instance.supports_scalar_broadcast(0));
    let input: ArrayRef = Arc::new(StringArray::from(vec!["ok", "failed", "ok"]));
    let args = [EvaluatedArgument::Column(&input)];
    let result = instance
        .evaluate(Selection::all(3), &args, &Control)
        .unwrap();
    let error = result.errors()[0].clone();
    assert_eq!(error.selected_ordinal(), 1);
    assert_eq!(error.message(), "bad value: failed");
    let alias = Arc::clone(result.values());
    drop(result);
    let both = host.outstanding();
    drop(error);
    assert!(host.outstanding() > 0 && host.outstanding() < both);
    drop(alias);
    assert_eq!(host.outstanding(), 0);
    let refused = Arc::new(CountingAllocator::new(0));
    let mut instance = instantiate(&catalog, &[ty], Some(refused.clone()));
    assert!(matches!(
        instance.evaluate(Selection::all(3), &args, &Control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(refused.outstanding(), 0);
}

use novarocks_functions::authoring::row::{Boolean, ByteValue, ByteWord, ByteWriter, LikePattern};

struct CopyMeasured;
impl RowFunction for CopyMeasured {
    type Inputs = Bytes;
    type Output = Bytes;
    type State = ();
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<ByteValue<'batch, 'row, 'control>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let len = value.unwrap().byte_len();
        if len == 3 {
            return Err(RowFailure::Data(RowDataError::new(0, "invalid length")));
        }
        Ok(RowResult::Value(len))
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<ByteValue<'batch, 'row, 'control>>,
        out: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let value = value.unwrap();
        assert_ne!(value.byte_len(), 3);
        out.append(value.as_bytes()?)?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn binary_preflight_tracks_only_total_and_skipped_ordinals() {
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        CopyMeasured,
    );
    let input: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
        Some(b"bad".as_slice()),
        None,
        Some(b"bad"),
        Some(b"good"),
    ]));
    let host = Arc::new(CountingAllocator::new(64 * 1024));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Binary, true)],
        Some(host.clone()),
    );
    let args = [EvaluatedArgument::Column(&input)];
    let rows = instance
        .evaluate(
            Selection::try_sparse(4, &[1, 2, 3]).unwrap(),
            &args,
            &Control,
        )
        .unwrap();
    assert_eq!(rows.errors()[0].selected_ordinal(), 1);
    let alias = rows.values().clone();
    drop(rows);
    assert!(host.outstanding() > 0);
    assert_eq!(
        alias
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [None, None, Some(b"good".as_slice())]
    );
    drop(alias);
    assert_eq!(host.outstanding(), 0);
}

struct Decode;
impl RowFunction for Decode {
    type Inputs = ByteWord<4>;
    type Output = Integer;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<Result<[u8; 4], std::array::TryFromSliceError>>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let value = value
            .unwrap()
            .map_err(|_| RowFailure::Data(RowDataError::new(0, "invalid width")))?;
        Ok(RowResult::Value(i32::from_be_bytes(value)))
    }
}

#[test]
fn decoder_funds_only_selected_width_errors() {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Binary], TypeSpec::Int32),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        Decode,
    );
    let mut totals = Vec::new();
    for count in 0..=2 {
        let host = Arc::new(CountingAllocator::new(64 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(DataType::Binary, true)],
            Some(host.clone()),
        );
        let input: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
            Some(b"bad".as_slice()),
            Some(b"bad"),
            Some(b"good"),
            Some(b"good"),
            None,
        ]));
        let args = [EvaluatedArgument::Column(&input)];
        let selection = [2 - count, 3 - count, 4];
        let rows = instance
            .evaluate(
                Selection::try_sparse(5, &selection).unwrap(),
                &args,
                &Control,
            )
            .unwrap();
        assert_eq!(rows.errors().len(), count);
        totals.push(host.reservation_totals());
        drop(rows);
        assert_eq!(host.outstanding(), 0);
    }
    let host = Arc::new(CountingAllocator::new(totals[0].0));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Binary, true)],
        Some(host.clone()),
    );
    let input: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![b"bad".as_slice()]));
    assert!(matches!(
        instance.evaluate(
            Selection::all(3),
            &[EvaluatedArgument::Scalar(&input)],
            &Control
        ),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(host.outstanding(), 0);
    assert!(
        totals[0].0 < totals[1].0 && totals[1].0 < totals[2].0,
        "{totals:?}"
    );
}

struct Matches;
impl RowFunction for Matches {
    type Inputs = (Text, LikePattern);
    type Output = Boolean;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (value, pattern): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        Ok(RowResult::Value(work.like_match(
            value.unwrap().as_str()?,
            pattern.unwrap().as_str()?,
            None,
        )?))
    }
}

#[test]
fn like_tokens_are_funded_on_demand_and_reused_until_instance_drop() {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::Utf8, TypeSpec::Utf8], TypeSpec::Boolean),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        Matches,
    );
    let host = Arc::new(CountingAllocator::new(64 * 1024));
    let mut instance = instantiate(
        &catalog,
        &[
            FunctionValueType::new(DataType::Utf8, true),
            FunctionValueType::new(DataType::Utf8, true),
        ],
        Some(host.clone()),
    );
    let input: ArrayRef = Arc::new(StringArray::from(vec![None, Some("test%")]));
    let args = [EvaluatedArgument::Column(&input); 2];
    let initial = host.outstanding();
    drop(
        instance
            .evaluate(Selection::try_sparse(2, &[0]).unwrap(), &args, &Control)
            .unwrap(),
    );
    assert_eq!(host.outstanding(), initial);
    drop(
        instance
            .evaluate(Selection::all(2), &args, &Control)
            .unwrap(),
    );
    let retained = host.outstanding();
    assert!(retained > initial);
    drop(
        instance
            .evaluate(Selection::all(2), &args, &Control)
            .unwrap(),
    );
    assert_eq!(host.outstanding(), retained);
    drop(instance);
    assert_eq!(host.outstanding(), 0);
    let denied = Arc::new(CountingAllocator::new(0));
    let types = [
        FunctionValueType::new(DataType::Utf8, true),
        FunctionValueType::new(DataType::Utf8, true),
    ];
    let mut instance = instantiate(&catalog, &types, Some(denied.clone()));
    assert!(matches!(
        instance.evaluate(Selection::all(2), &args, &Control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert!(matches!(
        instance.evaluate(Selection::all(2), &args, &Control),
        Err(KernelFailure::InstanceFailed)
    ));
    drop(instance);
    assert_eq!(denied.outstanding(), 0);
}

// A measured whole value can still lend several spans. Both writer families
// must preserve the accessible slice and avoid charging the whole value again.
macro_rules! borrow_and_split {
    ($name:ident, $kind:ty, $assemble:ident, $first:expr, $last:expr) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $kind;
            type Output = ArrayArg<$kind>;
            type State = ();

            fn prepare(
                &self,
                _: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<(), KernelFailure> {
                Ok(())
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                value: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> {
                let value = value.unwrap();
                let whole = value.borrowed()?;
                for _ in 0..2 {
                    out.element(|slot| slot.borrow(value.region(1..whole.len() - 1)?))?;
                }
                out.element(|slot| slot.borrow(value.region(1..3)?))?;
                out.element(|slot| {
                    slot.$assemble(|writer| {
                        writer.append($first)?;
                        writer.append($last)?;
                        Ok(())
                    })
                })?;
                Ok(RowResult::Value(()))
            }
        }
    };
}

borrow_and_split!(TextSpans, Text, text, "multiple ", "fragments");
borrow_and_split!(BinarySpans, Bytes, bytes, b"multiple ", b"fragments");

#[test]
fn whole_value_metering_and_region_borrowing_share_the_same_sliced_source() {
    use arrow_array::{
        BinaryViewArray, ListArray,
        builder::{BinaryViewBuilder, StringViewBuilder},
    };
    use arrow_buffer::Buffer;

    const LENGTH: usize = 4096;
    for binary in [false, true] {
        let mut raw = vec![b'x'; LENGTH * 2];
        raw[2] = if binary { 0xff } else { b'y' };
        raw[LENGTH + 2] = if binary { 0xfe } else { b'z' };
        let original = Buffer::from_vec(raw);
        let mut strings = StringViewBuilder::new();
        let mut bytes = BinaryViewBuilder::new();
        for start in [0, LENGTH] {
            let slice = original.slice_with_length(start, LENGTH);
            if binary {
                let id = bytes.append_block(slice);
                bytes.try_append_view(id, 0, LENGTH as u32).unwrap();
            } else {
                let id = strings.append_block(slice);
                strings.try_append_view(id, 0, LENGTH as u32).unwrap();
            }
        }
        let (input, spec): (ArrayRef, _) = if binary {
            (Arc::new(bytes.finish()), TypeSpec::Binary)
        } else {
            (Arc::new(strings.finish()), TypeSpec::Utf8)
        };
        let signature = Signature::new(vec![spec.clone()], TypeSpec::List(Box::new(spec)));
        let catalog = if binary {
            catalogue(
                signature,
                FunctionNullBehavior::Strict,
                FunctionIntrinsicRowError::NoRowError,
                BinarySpans,
            )
        } else {
            catalogue(
                signature,
                FunctionNullBehavior::Strict,
                FunctionIntrinsicRowError::NoRowError,
                TextSpans,
            )
        };
        let host = Arc::new(CountingAllocator::new(128 * 1024));
        let mut instance = instantiate(
            &catalog,
            &[FunctionValueType::new(input.data_type().clone(), false)],
            Some(host.clone()),
        );
        let control = Budget::new(3 * LENGTH, Arc::new(AtomicBool::new(true)));
        let args = [EvaluatedArgument::Column(&input)];
        let rows = instance
            .evaluate(Selection::all(2), &args, &control)
            .unwrap();
        assert!(rows.errors().is_empty());
        assert!(control.work.load(Ordering::Relaxed) >= 2 * LENGTH);
        let list = rows.values().as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_offsets(), [0, 4, 8]);
        let child = list.values().clone();
        assert_eq!(child.data_type(), input.data_type());
        drop(rows);
        drop(input);
        let get = |row| -> &[u8] {
            if binary {
                child
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap()
                    .value(row)
            } else {
                child
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .value(row)
                    .as_bytes()
            }
        };
        for row in 0..2 {
            let start = row * LENGTH;
            let span = &original.as_slice()[start + 1..start + LENGTH - 1];
            for slot in [4 * row, 4 * row + 1] {
                assert_eq!(get(slot), span);
                assert_eq!(get(slot).as_ptr(), span.as_ptr());
            }
            assert_eq!(get(4 * row + 2), &span[..2]);
            assert_eq!(get(4 * row + 3), b"multiple fragments");
        }
        // One owned region, two slices of a single allocation, plus views.
        assert_eq!(child.to_data().buffers().len(), 4);
        assert!(host.outstanding() > 0);
        drop(child);
        assert_eq!(host.outstanding(), 0);
        assert_eq!(original.strong_count(), 1);
    }
}

struct Parsed(Arc<AtomicUsize>);

impl RowFunction for Parsed {
    type Inputs = BorrowedText;
    type Output = Integer;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        self.0.store(1, Ordering::Relaxed);
        let parsed = work.opaque(|| {
            self.0.store(2, Ordering::Relaxed);
            input.unwrap().trim().parse::<i32>()
        })?;
        self.0.store(3, Ordering::Relaxed);
        parsed.map(RowResult::Value).map_err(|_| {
            RowFailure::Data(RowDataError::with_static_reason(
                0,
                DataFailureReason::InvalidValue,
                "parse",
            ))
        })
    }
}

struct ParseControl {
    phase: Arc<AtomicUsize>,
    stop: usize,
    units: AtomicUsize,
}

impl KernelEvaluationControl for ParseControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK);
        self.units.fetch_add(units as usize, Ordering::Relaxed);
        if self.phase.load(Ordering::Relaxed) == self.stop {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        unreachable!()
    }
}

#[test]
fn whole_text_is_charged_once_and_return_refusal_precedes_value_or_data() {
    let phase = Arc::new(AtomicUsize::new(0));
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Int32),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        Parsed(phase.clone()),
    );
    for view in [false, true] {
        let run = |text: &str, stop| {
            let control = ParseControl {
                phase: phase.clone(),
                stop,
                units: AtomicUsize::new(0),
            };
            phase.store(0, Ordering::Relaxed);
            let input: ArrayRef = if view {
                Arc::new(StringViewArray::from(vec![text]))
            } else {
                Arc::new(StringArray::from(vec![text]))
            };
            let ty = FunctionValueType::new(input.data_type().clone(), true);
            let mut instance = instantiate(&catalog, &[ty], None);
            let args = [EvaluatedArgument::Column(&input)];
            let result = instance.evaluate(Selection::all(1), &args, &control);
            if stop < 3 {
                assert!(matches!(result, Err(KernelFailure::Cancelled)));
                assert_eq!(phase.load(Ordering::Relaxed), stop);
            } else {
                let values = result.unwrap();
                if text.ends_with('x') {
                    assert_eq!(values.errors()[0].message(), "parse");
                } else {
                    assert_eq!(
                        values
                            .values()
                            .as_any()
                            .downcast_ref::<arrow_array::Int32Array>()
                            .unwrap()
                            .value(0),
                        1
                    );
                }
            }
            control.units.load(Ordering::Relaxed)
        };
        for tail in ["1", "x"] {
            let text = format!("{}{}{tail}", " ".repeat(4096), "0".repeat(4096));
            assert_eq!(run(&text, 4), run(tail, 4) + text.len() - tail.len());
            run(&text, 1);
            run(&text, 2);
        }
    }
}

struct Draft;

impl RowFunction for Draft {
    type Inputs = Text;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        input: Option<TextValue<'batch, 'row, 'control>>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let value = input.unwrap();
        let text = value.borrowed()?;
        if text.starts_with('!') {
            writer.borrow(value.region(1..text.len())?)?;
            return Err(RowFailure::Data(RowDataError::new(0, "aborted region")));
        }
        writer.append(text)?;
        Ok(RowResult::Value(()))
    }
}

#[test]
fn aborted_view_releases_the_only_source_and_keeps_successful_neighbors() {
    let catalog = text_catalogue(
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        Draft,
    );
    let host = Arc::new(CountingAllocator::new(128 * 1024));
    let mut instance = instantiate(
        &catalog,
        &[FunctionValueType::new(DataType::Utf8View, true)],
        Some(host.clone()),
    );
    let input = StringViewArray::from(vec!["prefix", "!a long uncommitted region", "suffix"]);
    let block = input.data_buffers()[0].clone();
    let input: ArrayRef = Arc::new(input);
    let args = [EvaluatedArgument::Column(&input)];
    let result = instance
        .evaluate(Selection::all(3), &args, &Control)
        .unwrap();
    assert_eq!(result.errors()[0].selected_ordinal(), 1);
    let alias = result.values().clone();
    drop(result);
    drop(input);
    assert_eq!(block.strong_count(), 1);
    let output = alias.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(
        output.iter().collect::<Vec<_>>(),
        [Some("prefix"), None, Some("suffix")]
    );
    drop(alias);
    assert_eq!(host.outstanding(), 0);
}
