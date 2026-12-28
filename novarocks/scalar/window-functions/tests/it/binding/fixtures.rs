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

use arrow_array::{ArrayRef, FixedSizeListArray, Int64Array, StringArray};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::output_contract::assert_window;
use novarocks_functions::*;
use novarocks_scalar_types::WindowFrameExclusion;
use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, ExpressionUseId, RelationCallId, RelationEffectContext,
    SemanticParameters,
};
use novarocks_window_functions::WindowFunctions;
use std::sync::Arc;
use std::{cell::RefCell, ops::Range};

pub(super) const VALUE: WindowArgument = WindowArgument::Logical(0);
pub(super) const OFFSET: WindowArgument = WindowArgument::Logical(1);

pub(super) fn column(array: &ArrayRef) -> FunctionArgument {
    super::value(FunctionValueType::from_legacy_declared_projection(
        array.data_type().clone(),
        true,
    ))
}
pub(super) fn distance(nullable: bool) -> FunctionArgument {
    super::value(FunctionValueType::new(DataType::Int64, nullable))
}
pub(super) fn bigint(value: i64) -> FunctionArgument {
    let value_type = FunctionValueType::new(DataType::Int64, false);
    let pool =
        testkit::constants::pool(Arc::new(Int64Array::from(vec![value])), value_type.clone());
    FunctionArgument::Value {
        value_type,
        constant: Some(pool.value(0).unwrap()),
    }
}

pub(super) fn prepare(
    name: &str,
    arguments: &[FunctionArgument],
    ignore: bool,
) -> Arc<dyn PreparedWindowKernel> {
    prepare_with_frame(name, arguments, ignore, None)
}

pub(super) fn prepare_with_frame(
    name: &str,
    arguments: &[FunctionArgument],
    ignore: bool,
    frame: Option<novarocks_scalar_types::WindowFrame<()>>,
) -> Arc<dyn PreparedWindowKernel> {
    let catalog = testkit::bundle_metadata(&[&WindowFunctions]);
    let control = binding_test_control();
    let request = super::request(arguments);
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Window, request, control)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let context = RelationEffectContext::call(RelationCallId::new(41));
    let uses: Vec<_> = (0..arguments.len())
        .map(|i| Some(ExpressionUseId::new(i as u32 + 11)))
        .collect();
    let input = CallEffectInput {
        context: context.into(),
        argument_uses: CallArgumentUses::SelectedChannels(&uses),
        function_id: &bound.function_id,
        kind: FunctionKind::Window,
        selected: &selected,
        request,
        environment: &[],
        parameters: &SemanticParameters::try_new([]).unwrap(),
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        proof_scope: CallProofScope::Relation(context.identity),
    };
    let call = catalog
        .prepare_fresh_selected(
            input,
            selected.clone(),
            PureCallPreparation::Window {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: WindowCallOptions::try_new(frame, ignore, control).unwrap(),
            },
            control,
        )
        .unwrap();
    match call.into_prepared() {
        PreparedPureKernel::Window(kernel) => kernel,
        _ => panic!("expected a prepared window"),
    }
}

pub(super) fn geometry<'a>(
    prepared: &'a Arc<dyn PreparedWindowKernel>,
    arguments: &'a [EvaluatedArgument<'a>],
    peers: &'a [WindowRowRange],
    frames: &'a [WindowRowRange],
) -> WindowPartitionInput<'a> {
    let control = testkit::EvaluationRecorder::new(false, None);
    let full = FullPartitionWindowInput::try_new(
        prepared.contract(),
        frames.len(),
        arguments,
        &[],
        &control,
    )
    .unwrap();
    WindowPartitionInput::try_new(full, peers, frames, &control).unwrap()
}

/// The first physical row in each batch belongs to another partition.
pub(super) struct Segments {
    batches: Vec<Vec<ArrayRef>>,
    pub(super) reads: RefCell<Vec<(WindowArgument, usize)>>,
}

impl Segments {
    pub(super) fn new(batches: Vec<Vec<ArrayRef>>) -> Self {
        Self {
            batches,
            reads: RefCell::default(),
        }
    }
}

impl WindowInputView for Segments {
    fn rows(&self) -> usize {
        self.batches.iter().map(|batch| batch[0].len() - 1).sum()
    }
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure> {
        let mut row = position + 1;
        for (batch, columns) in self.batches.iter().enumerate() {
            if row < columns[0].len() {
                return Ok(WindowSourceRow { batch, row });
            }
            row -= columns[0].len() - 1;
        }
        panic!("position outside test input")
    }
    fn segment(
        &self,
        channel: WindowArgument,
        position: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        let WindowArgument::Logical(column) = channel else {
            panic!("no function ordering in this fixture")
        };
        self.reads.borrow_mut().push((channel, position));
        let source = self.source(position)?;
        let array = &self.batches[source.batch][column];
        let start = position + 1 - source.row;
        Ok(WindowSegment {
            rows: WindowRowRange {
                start,
                end: start + array.len() - 1,
            },
            argument: EvaluatedArgument::Column(array),
            ordinal: 0,
            batch_row: 1,
        })
    }
}

pub(super) fn row(
    position: usize,
    frame: Range<usize>,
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
        frame: WindowFrameRows::resolve(
            WindowRowRange {
                start: frame.start,
                end: frame.end,
            },
            peer,
            position,
            exclusion,
        ),
    }
}

pub(super) fn advance(
    cursor: &mut dyn WindowRowCursor,
    input: &dyn WindowInputView,
    row: WindowRow,
    mut remaining: usize,
    control: &dyn KernelEvaluationControl,
) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
    cursor.advance(
        input,
        row,
        &mut WindowWork::new(&mut |requested| {
            let granted = remaining.min(requested);
            remaining -= granted;
            granted
        }),
        control,
    )
}

pub(super) const ROWS: usize = 2048;
const WIDTH: usize = 1 << 20;

/// A top-level VARCHAR binds as Utf8View. A one-item fixed list keeps the
/// original Utf8 child and adds no offset column of its own.
pub(super) fn utf8_rows(values: Vec<&str>) -> ArrayRef {
    Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        1,
        Arc::new(StringArray::from(values)),
        None,
    ))
}

pub(super) fn utf8_values(rows: &ArrayRef) -> &StringArray {
    let list = rows.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(list.value_length(), 1);
    list.values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
}

pub(super) fn repeated_source() -> ArrayRef {
    let text = "w".repeat(WIDTH);
    let mut values = vec![""; ROWS];
    values[0] = &text;
    utf8_rows(values)
}

/// Traversing the layout accounts for 2^31 bytes without allocating that
/// output. The two sampled pages exercise the actual selected copy path.
pub(super) fn check_repeated_source(
    prepared: std::sync::Arc<dyn PreparedWindowKernel>,
    input: WindowPartitionInput<'_>,
    control: &dyn KernelEvaluationControl,
) {
    let mut cursor = prepared
        .clone()
        .start_stream(
            WindowInvocationContext::partition(0, 0),
            WindowClass::Partition,
            std::sync::Arc::new(testkit::CountingAllocator::new(usize::MAX)),
            control,
        )
        .unwrap();
    let mut part = prepared.clone().begin_partition(input, control).unwrap();
    let mut total = 0;
    for page in (0..ROWS).step_by(2) {
        let mut bytes = 0;
        let positions = [page, page + 1];
        for position in positions {
            let current = row(position, 0..ROWS, WindowFrameExclusion::NoOthers);
            assert!(matches!(
                advance(cursor.as_mut(), &input.full_input(), current, 0, control).unwrap(),
                WindowProgress::Complete(WindowRowResult::Source {
                    channel: WindowArgument::Logical(0),
                    position: 0
                })
            ));
            part.visit_output_row_offsets(
                position,
                &mut |column, span| {
                    assert_eq!(column, 0);
                    bytes += span;
                    Ok(())
                },
                control,
            )
            .unwrap();
        }
        assert_eq!(bytes, WIDTH * 2);
        total += bytes;
        if page == 0 || page + 2 == ROWS {
            let page = part
                .evaluate(Selection::try_sparse(ROWS, &positions).unwrap(), 2, control)
                .inspect(|out| assert_window(prepared.contract(), out))
                .unwrap();
            let values = utf8_values(page.values());
            assert_eq!(values.value(0).len(), WIDTH);
            assert_eq!(values.value(1), values.value(0));
        }
    }
    assert_eq!(total, 1usize << 31);
}
