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
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionBindingRequest, FunctionIntrinsicRowError,
    FunctionValueType, KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallContract,
    Selection,
    authoring::{
        CharacterWidth, FunctionNullBehavior, PureCompileControl, Signature, TypeSpec,
        row::{
            BorrowedText, RowFailure, RowFunction, RowResult, RowWork, Text, TextValue, TextWriter,
        },
    },
    testkit::CountingAllocator,
};
use novarocks_scalar_types::CharacterKind;

use super::{
    row_adapter::{catalogue, instantiate},
    scalar_rows::Control,
};

fn signature(arguments: bool) -> Signature {
    let text = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x"));
    if arguments {
        Signature::new(vec![text.clone()], text)
    } else {
        Signature::new(vec![], TypeSpec::Utf8)
    }
}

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
    let catalog = catalogue(
        signature(true),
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
    let catalog = catalogue(
        signature(true),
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
        let catalog = catalogue(
            signature(true),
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
    let catalog = catalogue(
        signature(true),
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
    let catalog = catalogue(
        signature(true),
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
