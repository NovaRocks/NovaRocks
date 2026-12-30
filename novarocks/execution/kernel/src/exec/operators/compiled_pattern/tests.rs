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

//! The input is `(user, seq, view, buy)`. A label's condition is one of the
//! boolean columns, so the fixture needs no function calls.

use std::num::NonZeroU32;

use arrow::array::Int64Array;
use arrow::buffer::Buffer;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::ProgramNodeKind;
use novarocks_physical_plan::{
    ConstantPools, FragmentId, NodeId, NullOrdering, OrderingKey, RowPatternSpec, SortDirection,
    SortExpr, SortMode, ValueId, ValueOrigin,
};
use novarocks_scalar_types::{EvaluationDemand, RowPattern, RowPatternTerm};

use super::*;
use crate::exec::operators::family_fixture::{
    boolean, cell, compile, constant_sources as cv, int64, package, values,
};
use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use crate::exec::pipeline::test_driver::TestDriver;
use crate::runtime::layout_probe::LayoutProbe;

const USER: usize = 0;
const SEQ: usize = 1;
const VIEW: usize = 2;
const BUY: usize = 3;

type Row = (Option<i64>, i64, Option<bool>, Option<bool>);

const fn view(user: i64, seq: i64) -> Row {
    (Some(user), seq, Some(true), Some(false))
}
const fn buy(user: i64, seq: i64) -> Row {
    (Some(user), seq, Some(false), Some(true))
}

/// The labels a read can name. No label means the current row.
type Read<'a> = (usize, &'a [u32]);

struct Shape<'a> {
    partitioned: bool,
    /// Labels in pattern order. The first use of a label fixes its ordinal.
    pattern: &'a [u32],
    definitions: &'a [(u32, Read<'a>)],
    measures: &'a [Read<'a>],
}

/// `PATTERN (V B) DEFINE V AS view, B AS buy MEASURES V.seq, B.seq`.
const VIEW_THEN_BUY: Shape<'_> = Shape {
    partitioned: true,
    pattern: &[0, 1],
    definitions: &[(0, (VIEW, &[])), (1, (BUY, &[]))],
    measures: &[(SEQ, &[0]), (SEQ, &[1])],
};

fn pattern(labels: &[u32]) -> RowPattern {
    let label = |label: &u32| RowPatternTerm::Label(RowPatternLabel::new(*label));
    let mut terms = labels.iter().map(label).collect::<Vec<_>>();
    if terms.len() > 1 {
        terms.push(RowPatternTerm::Concatenation(terms.len() as u32));
    }
    RowPattern::try_new(terms.into()).unwrap()
}

/// `Values -> Sort(user, seq) -> RowPattern`.
fn program(shape: &Shape<'_>) -> Arc<LocalProgram> {
    let sources = cv::Sources::new();
    let mut builder = cv::FragmentBuilder::new(FragmentId::new(36), &sources);
    let [source, sort, node] = [0, 1, 2].map(NodeId::new);
    let types = [int64(true), int64(false), boolean(true), boolean(true)];
    let row = vec![
        cell(Some(1)),
        cell(Some(1)),
        cv::boolean(true),
        cv::boolean(false),
    ];
    let columns = values(&mut builder, source, &types, &[row]);
    let keys = if shape.partitioned {
        &[USER, SEQ][..]
    } else {
        &[SEQ]
    };
    let order = keys
        .iter()
        .map(|key| {
            let unit = builder.unit(sort).unwrap();
            let expr = unit
                .add(None, types[*key].clone(), ExprKind::input(columns[*key]))
                .unwrap();
            SortExpr {
                expr: unit
                    .root(expr, EvaluationDemand::Value, RootScope::Port(0))
                    .unwrap(),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }
        })
        .collect();
    builder
        .add_sort(sort, source, order, SortMode::Global)
        .unwrap();

    let bind = |builder: &mut cv::FragmentBuilder, read: &Read<'_>, origin| {
        let ty = types[read.0].clone().with_nullable(true).unwrap();
        let output: ValueId = builder.add_value(ty, origin).unwrap();
        RowPatternRead {
            source: columns[read.0],
            navigation: RowPatternNavigation {
                labels: read.1.iter().map(|it| RowPatternLabel::new(*it)).collect(),
            },
            output,
        }
    };
    let mut reads = Vec::new();
    let mut definitions = Vec::new();
    for (ordinal, (label, read)) in (0..).zip(shape.definitions) {
        let read = bind(
            &mut builder,
            read,
            ValueOrigin::RowPatternRead { node, ordinal },
        );
        let unit = builder.unit(node).unwrap();
        let condition = unit
            .add(None, boolean(true), ExprKind::input(read.output))
            .unwrap();
        let root = unit
            .root(condition, EvaluationDemand::TruthOnly, RootScope::Port(0))
            .unwrap();
        definitions.push((RowPatternLabel::new(*label), root));
        reads.push(read);
    }
    let measures = (4..)
        .zip(shape.measures)
        .map(|(output_ordinal, read)| {
            let origin = ValueOrigin::NodeOutput {
                node,
                output_ordinal,
            };
            bind(&mut builder, read, origin)
        })
        .collect();
    let labels = shape.pattern.iter().max().unwrap() + 1;
    let spec = RowPatternSpec {
        partition_by: if shape.partitioned {
            Box::from([columns[USER]])
        } else {
            Box::default()
        },
        order_by: Box::from([OrderingKey {
            value: columns[SEQ],
            direction: SortDirection::Ascending,
            null_ordering: NullOrdering::Last,
        }]),
        labels: (0..labels).map(|it| format!("L{it}").into()).collect(),
        pattern: pattern(shape.pattern),
        reads: reads.into(),
        definitions: definitions.into(),
        measures,
    };
    builder.add_row_pattern(node, sort, spec).unwrap();
    compile(package(builder, node, ConstantPools::empty(), 1), 1)
}

struct Harness {
    program: Arc<LocalProgram>,
    schema: ChunkSchemaRef,
    state: RuntimeState,
    operator: Box<dyn Operator>,
    pages: WorkPages,
}

impl Harness {
    fn new(shape: &Shape<'_>, output_rows: u32) -> Self {
        let program = program(shape);
        let nodes = program.graph().nodes();
        let (index, input, spec) = nodes
            .iter()
            .enumerate()
            .find_map(|(index, node)| match node.kind() {
                ProgramNodeKind::RowPattern { input, spec } => Some((index, *input, spec)),
                _ => None,
            })
            .expect("one row pattern");
        let layout = nodes[input.index()].output_layout();
        let schema = crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap();
        let state = RuntimeState::default();
        let factory = RowPatternOperatorFactory::try_new(
            &program,
            ProgramNodeId::new(index),
            input,
            spec,
            state.error_state(),
        )
        .unwrap();
        let mut operator = factory.create(1, 0);
        operator.set_construction_factory(
            try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                LayoutProbe::new("row pattern input"),
                state.error_state(),
            )
            .unwrap(),
        );
        operator.bind_runtime_state(&state).unwrap();
        operator.prepare().unwrap();
        let mut policy = WorkPages::ENGINE.output_policy();
        policy.max_rows = NonZeroU32::new(output_rows).unwrap();
        Self {
            program: Arc::clone(&program),
            schema,
            state,
            operator,
            pages: WorkPages::new(policy),
        }
    }

    fn chunk(&self, rows: &[Row]) -> Chunk {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(rows.iter().map(|row| row.0).collect::<Int64Array>()),
            Arc::new(rows.iter().map(|row| Some(row.1)).collect::<Int64Array>()),
            Arc::new(rows.iter().map(|row| row.2).collect::<BooleanArray>()),
            Arc::new(rows.iter().map(|row| row.3).collect::<BooleanArray>()),
        ];
        let batch = RecordBatch::try_new(self.schema.arrow_schema_ref(), columns).unwrap();
        Chunk::try_new_with_chunk_schema(batch, Arc::clone(&self.schema)).unwrap()
    }

    /// The matches of `rows` when they arrive `step` at a time, each as its
    /// `user` and its measures.
    fn matches(mut self, rows: &[Row], step: usize) -> Vec<Vec<Option<i64>>> {
        let chunks = rows
            .chunks(step)
            .map(|rows| self.chunk(rows))
            .collect::<Vec<_>>();
        let mut driver =
            TestDriver::with_pages(self.operator.as_mut(), self.state.error_state(), self.pages);
        let mut output = Vec::new();
        for chunk in chunks {
            output.extend(driver.input_and_collect(chunk).unwrap());
        }
        driver.signal_eos().unwrap();
        output.extend(driver.collect_until_finished().unwrap());
        assert!(output.iter().all(|chunk| chunk.len() <= self.pages.rows()));
        let width = self.program.graph().nodes().last().unwrap();
        let width = width.output_layout().slots().len();
        output
            .iter()
            .flat_map(|chunk| {
                let numbers = std::iter::once(USER).chain(4..width);
                let columns = numbers
                    .map(|column| {
                        let column = chunk.columns()[column].as_any();
                        column.downcast_ref::<Int64Array>().unwrap()
                    })
                    .collect::<Vec<_>>();
                (0..chunk.len())
                    .map(|row| {
                        let cell =
                            |column: &&Int64Array| column.is_valid(row).then(|| column.value(row));
                        columns.iter().map(cell).collect()
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

/// Every way of cutting the input finds the same matches.
fn check(shape: &Shape<'_>, rows: &[Row], expected: &[&[Option<i64>]]) {
    for step in [1, 2, 3, rows.len().max(1)] {
        for output_rows in [1, 4096] {
            assert_eq!(
                Harness::new(shape, output_rows).matches(rows, step),
                expected,
                "{step} input rows, {output_rows} output rows"
            );
        }
    }
}

#[test]
fn a_failed_attempt_restarts_after_its_own_first_row() {
    let rows = [view(1, 1), view(1, 2), buy(1, 3), buy(2, 1)];
    let matched: &[Option<i64>] = &[Some(1), Some(2), Some(3)];
    check(&VIEW_THEN_BUY, &rows, &[matched]);
    check(&VIEW_THEN_BUY, &[], &[]);
}

#[test]
fn a_match_stays_inside_its_partition_and_consumes_its_rows() {
    // The null user is one partition. The last view never gets its buy.
    let rows = [
        view(1, 1),
        buy(1, 2),
        view(1, 3),
        buy(1, 4),
        view(1, 5),
        buy(2, 1),
        view(2, 2),
        (None, 1, Some(true), Some(false)),
        (None, 2, Some(false), Some(true)),
        (None, 3, Some(true), Some(false)),
    ];
    check(
        &VIEW_THEN_BUY,
        &rows,
        &[
            &[Some(1), Some(1), Some(2)],
            &[Some(1), Some(3), Some(4)],
            &[None, Some(1), Some(2)],
        ],
    );
    let whole = Shape {
        partitioned: false,
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), buy(2, 2), view(3, 3)];
    check(&whole, &rows, &[&[Some(1), Some(1), Some(2)]]);
}

#[test]
fn an_unknown_condition_rejects_the_row() {
    let rows = [
        (Some(1), 1, None, Some(false)),
        (Some(1), 2, Some(true), Some(false)),
        (Some(1), 3, Some(false), None),
    ];
    check(&VIEW_THEN_BUY, &rows, &[]);
}

#[test]
fn a_repeated_label_reads_its_latest_row() {
    // PATTERN (V V X), where X accepts every row.
    let shape = Shape {
        pattern: &[0, 0, 1],
        definitions: &[(0, (VIEW, &[]))],
        measures: &[(SEQ, &[0]), (SEQ, &[1]), (SEQ, &[]), (SEQ, &[0, 1])],
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), buy(1, 2), view(1, 3), view(1, 4), buy(1, 5)];
    let matched: &[Option<i64>] = &[Some(1), Some(4), Some(5), Some(5), Some(5)];
    check(&shape, &rows, &[matched]);
}

#[test]
fn a_condition_sees_the_labels_assigned_so_far() {
    // DEFINE V AS B.view reads a label without a row, so nothing matches.
    let shape = Shape {
        definitions: &[(0, (VIEW, &[1]))],
        ..VIEW_THEN_BUY
    };
    check(&shape, &[view(1, 1), view(1, 2)], &[]);
    // DEFINE V AS V.view, B AS V.view: the second row looks at the first.
    let shape = Shape {
        definitions: &[(0, (VIEW, &[0])), (1, (VIEW, &[0]))],
        ..VIEW_THEN_BUY
    };
    let rows = [buy(1, 1), view(1, 2), buy(1, 3), buy(1, 4)];
    check(&shape, &rows, &[&[Some(1), Some(2), Some(3)]]);
}

#[test]
fn rows_before_the_current_attempt_are_released() {
    let mut harness = Harness::new(&VIEW_THEN_BUY, 4096);
    let chunks = [vec![buy(1, 1); 8], vec![view(1, 9)], vec![view(1, 10)]];
    let chunks = chunks.map(|rows| harness.chunk(&rows));
    let held = chunks
        .iter()
        .map(|chunk| chunk.columns()[SEQ].to_data().buffers()[0].clone())
        .collect::<Vec<_>>();
    // The operator keeps the storage of its input under arrays of its own.
    let is_live = |buffer: &Buffer| buffer.strong_count() > 1;
    let mut driver = TestDriver::with_pages(
        harness.operator.as_mut(),
        harness.state.error_state(),
        harness.pages,
    );
    for chunk in chunks {
        assert!(driver.input_and_collect(chunk).unwrap().is_empty());
    }
    let live = held.iter().map(is_live);
    assert_eq!(live.collect::<Vec<_>>(), [false, false, true]);
    // A stop leaves nothing to a later drive.
    driver
        .operator_mut()
        .begin_exit(ExitReason::Canceled)
        .unwrap();
    drop(driver);
    drop(harness);
    assert!(!held.iter().any(is_live));
}
