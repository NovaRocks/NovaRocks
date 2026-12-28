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

//! Real Arrow segments with independent physical origins. Every extra
//! traversal can suspend after a single visit.

use arrow_array::ArrayRef;
use novarocks_functions::testkit::output_contract::{Stage, assert_values};
use novarocks_functions::*;
use novarocks_scalar_types::WindowFrameExclusion;

pub(crate) struct Segments {
    columns: Vec<Vec<ArrayRef>>,
    logical: usize,
    pub(crate) rows: usize,
    width: usize,
    pub(crate) reads: std::cell::Cell<usize>,
}

impl Segments {
    pub(crate) fn new(logical: &[ArrayRef], order: &[ArrayRef], width: usize) -> Self {
        let rows = logical[0].len();
        let columns = logical
            .iter()
            .chain(order)
            .map(|array| {
                (0..rows)
                    .step_by(width)
                    .map(|i| array.slice(i, width.min(rows - i)))
                    .collect()
            })
            .collect();
        Self {
            columns,
            logical: logical.len(),
            rows,
            width,
            reads: std::cell::Cell::new(0),
        }
    }
}

impl WindowInputView for Segments {
    fn rows(&self) -> usize {
        self.rows
    }
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure> {
        Ok(WindowSourceRow {
            batch: position / self.width,
            row: position % self.width,
        })
    }
    fn segment(
        &self,
        arg: WindowArgument,
        position: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        self.reads.set(self.reads.get() + 1);
        let col = match arg {
            WindowArgument::Logical(i) => i,
            WindowArgument::Order(i) => self.logical + i,
        };
        let page = position / self.width;
        let start = page * self.width;
        let array = &self.columns[col][page];
        Ok(WindowSegment {
            rows: WindowRowRange {
                start,
                end: start + array.len(),
            },
            argument: EvaluatedArgument::Column(array),
            ordinal: 0,
            batch_row: 0,
        })
    }
}

pub(crate) fn frame(
    position: usize,
    start: usize,
    end: usize,
    exclusion: WindowFrameExclusion,
) -> WindowRow {
    let peer = WindowRowRange {
        start: position,
        end: position + 1,
    };
    WindowRow {
        position,
        peer,
        peer_ordinal: position,
        frame: WindowFrameRows::resolve(WindowRowRange { start, end }, peer, position, exclusion),
    }
}

/// The cursor of a prepared call. Every completed row it delivers is checked
/// against the declaration. A source position is no array yet and is left to
/// the test that reads it.
struct CheckedCursor {
    contract: std::sync::Arc<WindowCallContract>,
    inner: Box<dyn WindowRowCursor>,
}

impl WindowRowCursor for CheckedCursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        let progress = self.inner.advance(input, row, work, control)?;
        if let WindowProgress::Complete(result) = &progress {
            assert_row(&self.contract, result);
        }
        Ok(progress)
    }
    fn history(&self, channel: WindowArgument) -> WindowHistory {
        self.inner.history(channel)
    }
}

#[track_caller]
fn assert_row(contract: &WindowCallContract, result: &WindowRowResult) {
    let declared = contract.result_type();
    let check = |values: &ArrayRef| {
        assert_values(
            Stage::Window,
            contract.call().function_id(),
            values,
            declared,
        )
    };
    match result {
        WindowRowResult::Source { .. } => {}
        WindowRowResult::Null => check(&arrow_array::new_null_array(declared.data_type(), 1)),
        WindowRowResult::Int64(value) => {
            check(&(std::sync::Arc::new(arrow_array::Int64Array::from(vec![*value])) as ArrayRef))
        }
        WindowRowResult::Float64(value) => {
            check(&(std::sync::Arc::new(arrow_array::Float64Array::from(vec![*value])) as ArrayRef))
        }
        WindowRowResult::Value(values) => {
            assert_eq!(values.len(), 1);
            check(values);
        }
    }
}

pub(crate) fn start_checked(
    kernel: std::sync::Arc<dyn PreparedWindowKernel>,
    context: WindowInvocationContext,
    class: WindowClass,
    host: std::sync::Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    let contract = kernel.contract().clone();
    let inner = kernel.start_stream(context, class, host, control)?;
    Ok(Box::new(CheckedCursor { contract, inner }))
}

pub(crate) fn controlled_step(
    cursor: &mut dyn WindowRowCursor,
    view: &Segments,
    row: WindowRow,
    control: &dyn KernelEvaluationControl,
) -> Result<WindowRowResult, WindowEvaluationFailure> {
    loop {
        let mut grant = 1;
        let mut take = |wanted: usize| {
            let got = grant.min(wanted);
            grant -= got;
            got
        };
        match cursor.advance(view, row, &mut WindowWork::new(&mut take), control)? {
            WindowProgress::Pending => assert_eq!(grant, 0),
            WindowProgress::Complete(value) => return Ok(value),
        }
    }
}

/// Hold every output until after the cursor drops, including results of
/// mutable finalizers. A retry of the same row must not run the finalizer again.
pub(crate) fn stream_snapshots(
    kernel: std::sync::Arc<dyn PreparedWindowKernel>,
    columns: &[ArrayRef],
    ranges: &[(usize, usize)],
    host: std::sync::Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Vec<ArrayRef> {
    let mut cursor = start_checked(
        kernel,
        WindowInvocationContext::partition(0, 0),
        WindowClass::Partition,
        host,
        control,
    )
    .unwrap();
    let view = Segments::new(columns, &[], 1);
    let mut results = Vec::new();
    for (i, &(lower, end)) in ranges.iter().enumerate() {
        let row = frame(i, lower, end, WindowFrameExclusion::NoOthers);
        let before = view.reads.get();
        let mut read = || {
            let WindowRowResult::Value(value) =
                controlled_step(cursor.as_mut(), &view, row, control).unwrap()
            else {
                panic!("expected an independent aggregate snapshot")
            };
            value
        };
        let value = read();
        assert!(std::sync::Arc::ptr_eq(&value, &read()));
        if i > 0 && ranges[i - 1] == ranges[i] {
            assert_eq!(view.reads.get(), before);
        }
        results.push(value);
    }
    results
}

#[derive(Default)]
struct Mutable {
    value: i64,
    updates: usize,
    finishes: usize,
}

impl WindowAccumulator for Mutable {
    fn reset(&mut self, _: &dyn KernelEvaluationControl) -> Result<(), WindowEvaluationFailure> {
        self.value = 0;
        Ok(())
    }
    fn add(
        &mut self,
        _: &dyn WindowInputView,
        _: usize,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        self.value += 1;
        self.updates += 1;
        Ok(())
    }
    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        _: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        self.finishes += 1;
        self.value *= 2;
        Ok(WindowRowResult::Value(std::sync::Arc::new(
            arrow_array::Int64Array::from(vec![self.value]),
        )))
    }
}

#[test]
fn per_row_finalization_changes_the_next_state_without_mutating_a_prior_output() {
    use super::{Fold, Retention, reserve_body};
    use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
    use std::sync::Arc;
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let view = Segments::new(
        &[Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
        &[],
        1,
    );
    for (ends, expected) in [([3, 3, 3], [6, 12, 24]), ([1, 2, 3], [2, 6, 14])] {
        let mut fold = Fold {
            state: Mutable::default(),
            cursor: WindowFoldCursor::default(),
            retention: Retention::Partition,
            history: WindowHistory::default(),
            finalization: WindowFinalization::PerRow,
            _body: reserve_body::<Fold<Mutable>>(host.clone()).unwrap(),
        };
        let mut results = Vec::new();
        for (i, end) in ends.into_iter().enumerate() {
            let row = frame(i, 0, end, WindowFrameExclusion::NoOthers);
            for _ in 0..2 {
                let WindowRowResult::Value(value) =
                    controlled_step(&mut fold, &view, row, &control).unwrap()
                else {
                    panic!("missing mutable result")
                };
                results.push(value);
            }
        }
        assert_eq!((fold.state.updates, fold.state.finishes), (3, 3));
        for (i, value) in results.into_iter().enumerate() {
            assert_eq!(
                value
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .value(0),
                expected[i / 2]
            );
        }
    }
    clean(&host);
}
