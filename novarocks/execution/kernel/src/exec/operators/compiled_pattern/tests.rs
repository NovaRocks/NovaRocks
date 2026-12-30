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
//! boolean columns or an aggregate of one, so the fixture needs no scalar call.

use std::num::NonZeroU32;

use arrow::array::Int64Array;
use arrow::buffer::Buffer;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::ProgramNodeKind;
use novarocks_physical_plan::{
    AggregateCall, AggregateCallId, AggregatePhase, FragmentId, FragmentSink, NodeId, NullOrdering,
    OrderingKey, PlanVersionId, ResultField, ResultPort, RowPatternSpec, SortDirection, SortExpr,
    SortMode, ValueId, ValueOrigin,
};
use novarocks_scalar_types::{
    EvaluationDemand, RowPattern, RowPatternFold, RowPatternQuantifier, RowPatternTerm,
    SemanticParameters,
};

use super::*;
use crate::exec::operators::aggregate_fixture::{self, extrema_catalog};
use crate::exec::operators::family_fixture::{
    FixtureControl, boolean, cell, constant_sources as cv, int64, values,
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

/// Not input columns.
const NAME: usize = 4;
const NUMBER: usize = 5;

/// Not an input column either: the result of the call with this place.
const FOLD: usize = 6;

/// A function, its argument and the rows that it takes in.
type Fold<'a> = (&'a str, usize, &'a [u32], RowPatternExtent);

/// A value and the row that supplies it.
type Read<'a> = (usize, At<'a>);

#[derive(Clone, Copy)]
struct At<'a> {
    labels: &'a [u32],
    from_first: bool,
    skipped: u32,
    whole_match: bool,
    shift: i32,
}

/// The latest row with one of these labels. No label means the current row.
const fn of(labels: &[u32]) -> At<'_> {
    At {
        labels,
        from_first: false,
        skipped: 0,
        whole_match: false,
        shift: 0,
    }
}

const fn shifted(labels: &[u32], shift: i32) -> At<'_> {
    At {
        shift,
        ..of(labels)
    }
}

struct Shape<'a> {
    partitioned: bool,
    /// The number of labels.
    labels: u32,
    pattern: &'a [RowPatternTerm],
    skip: RowPatternSkip,
    output: RowPatternOutput,
    definitions: &'a [(u32, Read<'a>)],
    measures: &'a [Read<'a>],
    /// The results outside conditions follow the measures.
    folds: &'a [Fold<'a>],
}

/// `PATTERN (V B) DEFINE V AS view, B AS buy MEASURES V.seq, B.seq`.
const VIEW_THEN_BUY: Shape<'_> = Shape {
    partitioned: true,
    labels: 2,
    pattern: &[label(0), label(1), RowPatternTerm::Concatenation(2)],
    skip: RowPatternSkip::PastLastRow,
    output: RowPatternOutput::OneRow,
    definitions: &[(0, (VIEW, of(&[]))), (1, (BUY, of(&[])))],
    measures: &[(SEQ, of(&[0])), (SEQ, of(&[1]))],
    folds: &[],
};

const fn label(ordinal: u32) -> RowPatternTerm {
    RowPatternTerm::Label(RowPatternLabel::new(ordinal))
}

const PLUS: RowPatternTerm = RowPatternTerm::Quantified(RowPatternQuantifier {
    at_least: 1,
    at_most: None,
    greedy: true,
});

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
        let source = match read.0 {
            NAME => RowPatternSource::Classifier,
            NUMBER => RowPatternSource::MatchNumber,
            column => RowPatternSource::Input(columns[column]),
        };
        let ty = source.match_type();
        let ty = ty.unwrap_or_else(|| types[read.0].clone().with_nullable(true).unwrap());
        let output: ValueId = builder.add_value(ty, origin).unwrap();
        RowPatternRead {
            source,
            navigation: RowPatternNavigation {
                labels: (read.1.labels.iter())
                    .map(|it| RowPatternLabel::new(*it))
                    .collect(),
                from_first: read.1.from_first,
                skipped: read.1.skipped,
                whole_match: read.1.whole_match,
                shift: read.1.shift,
            },
            output,
        }
    };
    let catalog = extrema_catalog();
    let mut rows = Vec::new();
    let mut calls = Vec::new();
    let mut folds = Vec::new();
    for (ordinal, (function, column, labels, extent)) in (0..).zip(shape.folds) {
        let origin = ValueOrigin::RowPatternRead { node, ordinal };
        let row = bind(&mut builder, &(*column, of(&[])), origin);
        let ty = types[*column].clone().with_nullable(true).unwrap();
        let bound = aggregate_fixture::bind(&catalog, function, std::slice::from_ref(&ty));
        let unit = builder.unit(node).unwrap();
        let argument = unit.add(None, ty, ExprKind::input(row.output)).unwrap();
        let argument = unit.root(argument, EvaluationDemand::Value, RootScope::Port(0));
        let id = AggregateCallId::new(ordinal);
        let result = bound.result_type().with_nullable(true).unwrap();
        let origin = ValueOrigin::AggregateResult { call: id };
        calls.push(AggregateCall {
            filter_root: None,
            id,
            binding: bound.binding(AggregatePhase::Single),
            arguments: Box::from([argument.unwrap()]),
            distinct: false,
            order_by: Box::default(),
            output: builder.add_value(result, origin).unwrap(),
        });
        folds.push(RowPatternFold {
            labels: labels.iter().map(|it| RowPatternLabel::new(*it)).collect(),
            extent: *extent,
        });
        rows.push(row);
    }
    let mut reads = Vec::new();
    let mut definitions = Vec::new();
    for (label, read) in shape.definitions {
        let value = if read.0 >= FOLD {
            calls[read.0 - FOLD].output
        } else {
            let ordinal = u32::try_from(rows.len() + reads.len()).unwrap();
            let origin = ValueOrigin::RowPatternRead { node, ordinal };
            reads.push(bind(&mut builder, read, origin));
            reads.last().unwrap().output
        };
        let unit = builder.unit(node).unwrap();
        let condition = unit.add(None, boolean(true), ExprKind::input(value));
        let root = unit
            .root(
                condition.unwrap(),
                EvaluationDemand::TruthOnly,
                RootScope::Port(1),
            )
            .unwrap();
        definitions.push((RowPatternLabel::new(*label), root));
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
        labels: (0..shape.labels)
            .map(|it| format!("L{it}").into())
            .collect(),
        pattern: RowPattern::try_new(shape.pattern.into()).unwrap(),
        skip: shape.skip.clone(),
        output: shape.output,
        rows: rows.into(),
        reads: reads.into(),
        definitions: definitions.into(),
        measures,
        calls: calls.into(),
        folds: folds.into(),
    };
    builder.add_row_pattern(node, sort, spec).unwrap();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let sink = FragmentSink::Result;
    let fragment = aggregate_fixture::finish(builder, node, sink, 1, &catalog, &parameters);
    let output = fragment.nodes()[&node].output.clone();
    let field = |value: &ValueId| {
        let ty = fragment.values()[value].ty.clone();
        ResultField {
            domain: crate::test_result_domain::result_value_domain(&ty),
            name: "c".into(),
            alias: None,
            value: *value,
            ty,
        }
    };
    let port = ResultPort {
        fragment: fragment.id(),
        fields: output.columns.iter().map(field).collect(),
        output,
    };
    let mut plan = cv::PlanBuilder::new(PlanVersionId::try_new([36; 16]).unwrap(), &sources)
        .with_semantic_parameters(parameters);
    let id = fragment.id();
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(port).unwrap();
    let plan = plan.finish_observed(&FixtureControl).unwrap();
    let package = aggregate_fixture::packages(&plan).remove(&id).unwrap();
    aggregate_fixture::compile(package, &catalog, 1, true)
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

    /// The output for `rows` when they arrive `step` at a time: of each row its
    /// `user` and its measures. A label name appears as its ordinal.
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
                        match column.downcast_ref::<StringArray>() {
                            Some(names) => {
                                let ordinal = |name: &str| name[1..].parse::<i64>().unwrap();
                                names.iter().map(|name| name.map(ordinal)).collect()
                            }
                            None => column.downcast_ref::<Int64Array>().unwrap().clone(),
                        }
                    })
                    .collect::<Vec<_>>();
                (0..chunk.len())
                    .map(|row| {
                        let cell =
                            |column: &Int64Array| column.is_valid(row).then(|| column.value(row));
                        columns.iter().map(cell).collect()
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

impl Harness {
    /// The failure while `rows` arrive at once.
    fn failure(mut self, rows: &[Row]) -> String {
        let chunk = self.chunk(rows);
        let mut driver =
            TestDriver::with_pages(self.operator.as_mut(), self.state.error_state(), self.pages);
        driver.input_and_collect(chunk).unwrap_err().to_string()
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
        pattern: &[
            label(0),
            label(0),
            label(1),
            RowPatternTerm::Concatenation(3),
        ],
        definitions: &[(0, (VIEW, of(&[])))],
        measures: &[
            (SEQ, of(&[0])),
            (SEQ, of(&[1])),
            (SEQ, of(&[])),
            (SEQ, of(&[0, 1])),
        ],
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
        definitions: &[(0, (VIEW, of(&[1])))],
        ..VIEW_THEN_BUY
    };
    check(&shape, &[view(1, 1), view(1, 2)], &[]);
    // DEFINE V AS V.view, B AS V.view: the second row looks at the first.
    let shape = Shape {
        definitions: &[(0, (VIEW, of(&[0]))), (1, (VIEW, of(&[0])))],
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

/// `PATTERN (V+ B)` with every skip clause.
#[test]
fn the_skip_clause_names_the_next_start() {
    let labels = |ordinal| Box::from([RowPatternLabel::new(ordinal)]);
    let rows = [view(1, 1), view(1, 2), view(1, 3), buy(1, 4), buy(1, 5)];
    let found: &[Option<i64>] = &[Some(1), Some(3), Some(4)];
    for (skip, count) in [
        (RowPatternSkip::PastLastRow, 1),
        (RowPatternSkip::ToNextRow, 3),
        (RowPatternSkip::ToLast(labels(1)), 1),
        (RowPatternSkip::ToFirst(labels(1)), 1),
    ] {
        let shape = Shape {
            pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
            measures: &[(SEQ, of(&[0])), (SEQ, of(&[1]))],
            skip,
            ..VIEW_THEN_BUY
        };
        check(&shape, &rows, &vec![found; count]);
    }
    // PATTERN (V+ B) after SKIP TO LAST V: the last view starts again.
    let shape = Shape {
        pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
        measures: &[(SEQ, of(&[0])), (SEQ, of(&[1]))],
        skip: RowPatternSkip::ToLast(labels(0)),
        ..VIEW_THEN_BUY
    };
    let harness = Harness::new(&shape, 4096);
    let rows = [view(1, 1), view(1, 2), buy(1, 3)];
    assert!(harness.failure(&rows).contains("cannot skip to first row"));
}

#[test]
fn a_skip_without_a_later_row_fails() {
    let labels = |ordinal| Box::from([RowPatternLabel::new(ordinal)]);
    for (skip, message) in [
        (
            RowPatternSkip::ToFirst(labels(0)),
            "cannot skip to first row",
        ),
        (RowPatternSkip::ToLast(labels(2)), "not present in match"),
    ] {
        let shape = Shape {
            labels: 3,
            skip,
            ..VIEW_THEN_BUY
        };
        let error = Harness::new(&shape, 4096).failure(&[view(1, 1), buy(1, 2)]);
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn an_empty_match_takes_one_row_and_reads_none() {
    // PATTERN (V?) matches one view, and no row where there is none.
    let optional = RowPatternTerm::Quantified(RowPatternQuantifier {
        at_least: 0,
        at_most: Some(1),
        greedy: true,
    });
    let shape = Shape {
        labels: 1,
        pattern: &[label(0), optional],
        definitions: &[(0, (VIEW, of(&[])))],
        measures: &[(SEQ, of(&[0])), (SEQ, of(&[]))],
        ..VIEW_THEN_BUY
    };
    let rows = [buy(1, 1), view(1, 2), buy(2, 1)];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), None, None],
            &[Some(1), Some(2), Some(2)],
            &[Some(2), None, None],
        ],
    );
    let anchored = Shape {
        pattern: &[
            RowPatternTerm::PartitionStart,
            label(0),
            PLUS,
            RowPatternTerm::PartitionEnd,
            RowPatternTerm::Concatenation(3),
        ],
        ..shape
    };
    let rows = [view(1, 1), view(1, 2), view(2, 1), buy(2, 2), view(2, 3)];
    check(&anchored, &rows, &[&[Some(1), Some(2), Some(2)]]);
}

/// Several threads can wait at one label with different rows behind them.
#[test]
fn threads_that_read_different_rows_are_tested_apart() {
    // PATTERN ((V | X) (V | X) B), where B needs the latest V to be a buy.
    let either = [label(0), label(2), RowPatternTerm::Alternation(2)];
    let pattern = [
        &either[..],
        &either,
        &[label(1), RowPatternTerm::Concatenation(3)],
    ]
    .concat();
    let shape = Shape {
        labels: 3,
        pattern: &pattern,
        definitions: &[(1, (BUY, of(&[0])))],
        measures: &[(SEQ, of(&[0])), (SEQ, of(&[2])), (SEQ, of(&[1]))],
        ..VIEW_THEN_BUY
    };
    // V X and X X read another V than V V and X V.
    let rows = [buy(1, 1), view(1, 2), view(1, 3)];
    check(&shape, &rows, &[&[Some(1), Some(1), Some(2), Some(3)]]);
    let rows = [view(1, 1), buy(1, 2), view(1, 3)];
    check(&shape, &rows, &[&[Some(1), Some(2), None, Some(3)]]);
}

const OPTIONAL: RowPatternTerm = RowPatternTerm::Quantified(RowPatternQuantifier {
    at_least: 0,
    at_most: Some(1),
    greedy: true,
});

/// `PATTERN (V+ B)`, returning each row with its own prefix of the match.
#[test]
fn a_returned_row_sees_the_match_up_to_itself() {
    let shape = Shape {
        pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
        output: RowPatternOutput::AllRows,
        measures: &[
            (SEQ, of(&[0])),
            (SEQ, of(&[1])),
            (NAME, of(&[])),
            (NAME, of(&[0])),
            (NUMBER, of(&[])),
        ],
        ..VIEW_THEN_BUY
    };
    let rows = [
        view(1, 1),
        view(1, 2),
        buy(1, 3),
        buy(1, 4),
        view(2, 1),
        buy(2, 2),
    ];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), Some(1), None, Some(0), Some(0), Some(1)],
            &[Some(1), Some(2), None, Some(0), Some(0), Some(1)],
            &[Some(1), Some(2), Some(3), Some(1), Some(0), Some(1)],
            &[Some(2), Some(1), None, Some(0), Some(0), Some(1)],
            &[Some(2), Some(1), Some(2), Some(1), Some(0), Some(1)],
        ],
    );
    // One row sees the complete match.
    let shape = Shape {
        output: RowPatternOutput::OneRow,
        ..shape
    };
    check(
        &shape,
        &rows,
        &[
            &[Some(1), Some(2), Some(3), Some(1), Some(0), Some(1)],
            &[Some(2), Some(1), Some(2), Some(1), Some(0), Some(1)],
        ],
    );
}

/// `PATTERN (V {- V+ -} B)`: an excluded row is still the latest one of its
/// label, and the search continues after it.
#[test]
fn an_excluded_row_belongs_to_the_match() {
    let shape = Shape {
        pattern: &[
            label(0),
            label(0),
            PLUS,
            RowPatternTerm::Excluded,
            label(1),
            RowPatternTerm::Concatenation(3),
        ],
        output: RowPatternOutput::AllRows,
        measures: &[(SEQ, of(&[])), (SEQ, of(&[0]))],
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), view(1, 2), view(1, 3), buy(1, 4)];
    check(
        &shape,
        &rows,
        &[&[Some(1), Some(1), Some(1)], &[Some(1), Some(4), Some(3)]],
    );
    // A match can exclude every row it has.
    let shape = Shape {
        pattern: &[
            label(0),
            label(1),
            RowPatternTerm::Concatenation(2),
            RowPatternTerm::Excluded,
        ],
        ..shape
    };
    check(&shape, &[view(1, 1), buy(1, 2)], &[]);
}

/// `PATTERN (V?)`: a match without rows has a number but nothing to read.
#[test]
fn the_output_mode_decides_which_empty_matches_show() {
    let rows = [buy(1, 1), view(1, 2), buy(1, 3)];
    let empty = |number| vec![Some(1), None, None, Some(number)];
    let found = vec![Some(1), Some(2), Some(0), Some(2)];
    let all = vec![empty(1), found.clone(), empty(3)];
    for (output, expected) in [
        (RowPatternOutput::OneRow, all.clone()),
        (RowPatternOutput::AllRows, vec![found]),
        (RowPatternOutput::AllRowsShowEmpty, all.clone()),
        (RowPatternOutput::AllRowsWithUnmatched, all),
    ] {
        let shape = Shape {
            labels: 1,
            pattern: &[label(0), OPTIONAL],
            output,
            definitions: &[(0, (VIEW, of(&[])))],
            measures: &[(SEQ, of(&[])), (NAME, of(&[])), (NUMBER, of(&[]))],
            ..VIEW_THEN_BUY
        };
        let expected = expected.iter().map(Vec::as_slice).collect::<Vec<_>>();
        check(&shape, &rows, &expected);
    }
}

/// An unmatched row is one that no earlier match covers, also when a match
/// continues inside the previous one.
#[test]
fn an_unmatched_row_returns_once_without_a_match() {
    let shape = Shape {
        pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
        skip: RowPatternSkip::ToNextRow,
        output: RowPatternOutput::AllRowsWithUnmatched,
        measures: &[(SEQ, of(&[])), (NUMBER, of(&[]))],
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), view(1, 2), buy(1, 3), buy(1, 4), view(2, 1)];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), Some(1), Some(1)],
            &[Some(1), Some(2), Some(1)],
            &[Some(1), Some(3), Some(1)],
            &[Some(1), Some(2), Some(2)],
            &[Some(1), Some(3), Some(2)],
            // The buy at 3 starts no match either, but one covers it.
            &[Some(1), None, None],
            &[Some(2), None, None],
        ],
    );
}

/// `PATTERN (V+ B)`, where the purchase also needs a view two rows before.
#[test]
fn a_condition_can_read_rows_outside_its_match() {
    let shape = Shape {
        pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
        definitions: &[(0, (VIEW, shifted(&[], -2))), (1, (BUY, of(&[])))],
        measures: &[
            (SEQ, shifted(&[], -3)),
            (SEQ, shifted(&[], 1)),
            (SEQ, shifted(&[], 2)),
            (NAME, shifted(&[], -1)),
            (NAME, shifted(&[], 1)),
        ],
        ..VIEW_THEN_BUY
    };
    // The first two rows have no row before them, and the partition ends the
    // reads after the last one.
    let rows = [
        view(1, 1),
        view(1, 2),
        view(1, 3),
        buy(1, 4),
        view(1, 5),
        view(2, 1),
        view(2, 2),
        view(2, 3),
        buy(2, 4),
    ];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), Some(1), Some(5), None, Some(0), None],
            &[Some(2), Some(1), None, None, Some(0), None],
        ],
    );
}

/// Measures count from both ends, over the rows so far or over the whole match.
#[test]
fn a_measure_passes_over_rows_of_its_labels() {
    let skipping = |from_first, whole_match, shift| At {
        from_first,
        skipped: 1,
        whole_match,
        shift,
        ..of(&[0])
    };
    let measures = [
        (SEQ, skipping(true, false, 0)),
        (SEQ, skipping(false, false, 0)),
        (SEQ, skipping(true, true, 0)),
        (SEQ, skipping(false, true, 0)),
        (NAME, skipping(false, true, 2)),
    ];
    let shape = Shape {
        pattern: &[label(0), PLUS, label(1), RowPatternTerm::Concatenation(2)],
        output: RowPatternOutput::AllRows,
        measures: &measures,
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), view(1, 2), view(1, 3), buy(1, 4)];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), None, None, Some(2), Some(2), Some(1)],
            &[Some(1), Some(2), Some(1), Some(2), Some(2), Some(1)],
            &[Some(1), Some(2), Some(2), Some(2), Some(2), Some(1)],
            &[Some(1), Some(2), Some(2), Some(2), Some(2), Some(1)],
        ],
    );
}

#[test]
fn an_aggregate_follows_the_returned_rows_or_sees_the_whole_match() {
    // PATTERN (V B+), where B accepts every row that buys.
    let shape = Shape {
        pattern: &[label(0), label(1), PLUS, RowPatternTerm::Concatenation(2)],
        output: RowPatternOutput::AllRowsWithUnmatched,
        measures: &[(SEQ, of(&[]))],
        folds: &[
            ("max", SEQ, &[1], RowPatternExtent::Running),
            ("count", SEQ, &[1], RowPatternExtent::Running),
            ("max", SEQ, &[], RowPatternExtent::Whole),
        ],
        ..VIEW_THEN_BUY
    };
    // The last row is outside every match, and so has no count either.
    let rows = [view(1, 1), buy(1, 2), buy(1, 3), view(1, 4)];
    check(
        &shape,
        &rows,
        &[
            &[Some(1), Some(1), None, Some(0), Some(3)],
            &[Some(1), Some(2), Some(2), Some(1), Some(3)],
            &[Some(1), Some(3), Some(3), Some(2), Some(3)],
            &[Some(1), None, None, None, None],
        ],
    );
}

#[test]
fn a_condition_aggregates_the_rows_of_its_own_attempt() {
    // PATTERN ((A | B) C), where C needs a view among the rows of B. The first
    // choice for the first row has none.
    let choice = Shape {
        labels: 3,
        pattern: &[
            label(0),
            label(1),
            RowPatternTerm::Alternation(2),
            label(2),
            RowPatternTerm::Concatenation(2),
        ],
        definitions: &[(2, (FOLD, of(&[])))],
        measures: &[(NAME, of(&[0, 1]))],
        folds: &[("max", VIEW, &[1], RowPatternExtent::Attempt)],
        ..VIEW_THEN_BUY
    };
    check(&choice, &[view(1, 1), buy(1, 2)], &[&[Some(1), Some(1)]]);
    check(&choice, &[buy(1, 1), view(1, 2)], &[]);

    // PATTERN (A+), where A needs a view in every row so far, its own included.
    let every = Shape {
        labels: 1,
        pattern: &[label(0), PLUS],
        definitions: &[(0, (FOLD, of(&[])))],
        measures: &[(SEQ, shifted(&[], 0))],
        folds: &[
            ("min", VIEW, &[0], RowPatternExtent::Attempt),
            ("count", SEQ, &[], RowPatternExtent::Running),
        ],
        ..VIEW_THEN_BUY
    };
    let rows = [view(1, 1), view(1, 2), buy(1, 3), view(1, 4)];
    let expected: [&[_]; 2] = [&[Some(1), Some(2), Some(2)], &[Some(1), Some(4), Some(1)]];
    check(&every, &rows, &expected);

    // The operator forgets most earlier results in a match this long.
    let rows = (0..5000).map(|seq| view(1, seq)).collect::<Vec<_>>();
    let expected = [vec![Some(1), Some(4999), Some(5000)]];
    assert_eq!(Harness::new(&every, 4096).matches(&rows, 700), expected);
}
