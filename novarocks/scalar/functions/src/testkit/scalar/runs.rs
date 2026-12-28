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

use std::sync::Arc;

use arrow_array::{ArrayRef, UInt64Array};
use arrow_select::take::{TakeOptions, take};

use crate::testkit::output_contract::{DeliveredOutput, check_output};
use crate::testkit::{EvaluationRecorder, Injection, callback_causes};
use crate::{
    EvaluatedArgument, KernelFailure, PreparedScalarKernel, PurePreparationSource,
    ScalarEvaluationInstance, SelectedValues, Selection,
};

use super::{
    CheckContext, CheckFailure, CheckIssue, CheckOperation, ControlTrace, ExpectedRow,
    InjectedCause, ReplayReport, RunReport, ScalarCase, SkippedCheck, compare, control_issue,
    in_operation,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArgumentKind {
    Column,
    SelectedColumn,
    Scalar,
    Constant,
    ConstantView,
}

impl ArgumentKind {
    fn of(argument: EvaluatedArgument<'_>) -> Self {
        match argument {
            EvaluatedArgument::Column(_) => Self::Column,
            EvaluatedArgument::SelectedColumn(_) => Self::SelectedColumn,
            EvaluatedArgument::Scalar(_) => Self::Scalar,
            EvaluatedArgument::Constant(_) => Self::Constant,
            EvaluatedArgument::ConstantView(_) => Self::ConstantView,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArgumentLayout {
    pub kind: ArgumentKind,
    pub rows: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunShape {
    Original,
    Compact,
    Authored,
    BroadcastScalar { argument: usize, source_row: usize },
    BroadcastColumn { argument: usize, source_row: usize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Author,
    Full,
    DefaultSparse,
    AdditionalSelection,
    Empty,
    Broadcast,
    NonNullArguments,
}

struct Shape<'a> {
    selection: Selection<'a>,
    arguments: &'a [EvaluatedArgument<'a>],
    kind: RunShape,
}

impl<'a> Shape<'a> {
    fn context(
        &self,
        base: &CheckContext,
        source: PurePreparationSource,
    ) -> Result<CheckContext, CheckFailure> {
        let mut context = CheckContext {
            source: Some(source),
            shape: Some(self.kind),
            selected_rows: self.selection.iter().collect(),
            ..base.at(CheckOperation::Evaluate)
        };
        context.arguments = in_operation(&context, || {
            Ok(self
                .arguments
                .iter()
                .copied()
                .enumerate()
                .map(|(ordinal, argument)| match self.kind {
                    RunShape::Compact if matches!(argument, EvaluatedArgument::Column(_)) => {
                        ArgumentLayout {
                            kind: ArgumentKind::SelectedColumn,
                            rows: self.selection.len(),
                        }
                    }
                    RunShape::BroadcastScalar { argument, .. } if ordinal == argument => {
                        ArgumentLayout {
                            kind: ArgumentKind::Scalar,
                            rows: 1,
                        }
                    }
                    RunShape::BroadcastColumn { argument, .. } if ordinal == argument => {
                        ArgumentLayout {
                            kind: ArgumentKind::Column,
                            rows: self.selection.batch_rows(),
                        }
                    }
                    _ => ArgumentLayout {
                        kind: ArgumentKind::of(argument),
                        rows: argument.array().len(),
                    },
                })
                .collect())
        })?;
        Ok(context)
    }
}

struct Runner<'a, 'case> {
    case: &'case ScalarCase<'a>,
    context: &'case CheckContext,
    allows_wait: bool,
}

pub(super) struct Output {
    pub runs: Vec<RunReport>,
    pub replays: Vec<ReplayReport<KernelFailure>>,
}

pub(super) fn check(
    case: &ScalarCase<'_>,
    fresh: &Arc<dyn PreparedScalarKernel>,
    frozen: &Arc<dyn PreparedScalarKernel>,
    context: &CheckContext,
    allows_wait: bool,
    repeat_results: bool,
    skipped: &mut Vec<SkippedCheck>,
) -> Result<Output, CheckFailure> {
    let runner = Runner {
        case,
        context,
        allows_wait,
    };
    let primary = Shape {
        selection: runner.selection(case.primary_selection)?,
        arguments: case.primary_arguments.unwrap_or(case.arguments),
        kind: if case.primary_arguments.is_some() {
            RunShape::Authored
        } else {
            RunShape::Original
        },
    };
    let mut runs = vec![runner.check_expected(
        fresh,
        PurePreparationSource::Fresh,
        &primary,
        Coverage::Author,
    )?];
    let replays = runner.replay(fresh, &primary, &runs[0].trace)?;
    if repeat_results {
        runs.push(runner.check_expected(
            frozen,
            PurePreparationSource::Frozen,
            &primary,
            Coverage::Author,
        )?);
        let sparse_rows = default_sparse(case.expected_rows)
            .map_err(|detail| context.fail(CheckIssue::Input(detail)))?;
        let sparse = runner.selection(Some(&sparse_rows))?;
        runner.expand(fresh, sparse, &mut runs)?;
        runner.broadcast(fresh, sparse, &mut runs, skipped)?;
    }
    Ok(Output { runs, replays })
}

impl Runner<'_, '_> {
    fn selection<'a>(&self, rows: Option<&'a [usize]>) -> Result<Selection<'a>, CheckFailure> {
        match rows {
            Some(rows) => Selection::try_sparse(self.case.batch_rows, rows).map_err(|err| {
                let ctx = CheckContext {
                    selected_rows: rows.to_vec(),
                    ..self.context.clone()
                };
                ctx.fail(CheckIssue::Input(err.to_string()))
            }),
            None => Ok(Selection::all(self.case.batch_rows)),
        }
    }

    fn expand(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        sparse: Selection<'_>,
        runs: &mut Vec<RunReport>,
    ) -> Result<(), CheckFailure> {
        self.run_shape(
            prepared,
            self.selection(None)?,
            RunShape::Original,
            Coverage::Full,
            runs,
        )?;
        for kind in [RunShape::Original, RunShape::Compact] {
            self.run_shape(prepared, sparse, kind, Coverage::DefaultSparse, runs)?;
        }
        if let Some(rows) = self.case.additional_selection {
            let selection = self.selection(Some(rows))?;
            for kind in [RunShape::Original, RunShape::Compact] {
                self.run_shape(
                    prepared,
                    selection,
                    kind,
                    Coverage::AdditionalSelection,
                    runs,
                )?;
            }
        }
        self.run_shape(
            prepared,
            self.selection(Some(&[]))?,
            RunShape::Original,
            Coverage::Empty,
            runs,
        )
    }

    fn run_shape(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        selection: Selection<'_>,
        kind: RunShape,
        coverage: Coverage,
        runs: &mut Vec<RunReport>,
    ) -> Result<(), CheckFailure> {
        // Scalar and constant arguments are unchanged by selecting a compact layout.
        let kind = if kind == RunShape::Compact
            && !self
                .case
                .arguments
                .iter()
                .any(|arg| matches!(arg, EvaluatedArgument::Column(_)))
        {
            RunShape::Original
        } else {
            kind
        };
        if let Some(prior) = runs.iter_mut().find(|run| {
            run.context.source == Some(PurePreparationSource::Fresh)
                && run.context.shape == Some(kind)
                && run
                    .context
                    .selected_rows
                    .iter()
                    .copied()
                    .eq(selection.iter())
        }) {
            prior.coverage.push(coverage);
        } else {
            let shape = Shape {
                selection,
                arguments: self.case.arguments,
                kind,
            };
            runs.push(self.check_expected(
                prepared,
                PurePreparationSource::Fresh,
                &shape,
                coverage,
            )?);
        }
        Ok(())
    }

    fn check_expected(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        source: PurePreparationSource,
        shape: &Shape<'_>,
        coverage: Coverage,
    ) -> Result<RunReport, CheckFailure> {
        let ctx = shape.context(self.context, source)?;
        let run = self.run(prepared, shape, &ctx, coverage)?;
        let ctx = ctx.at(CheckOperation::Compare);
        in_operation(&ctx, || compare::expected(self.case, &run, &ctx))?;
        Ok(run)
    }

    fn run(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        shape: &Shape<'_>,
        ctx: &CheckContext,
        coverage: Coverage,
    ) -> Result<RunReport, CheckFailure> {
        let (result, trace) = self.evaluate(prepared, shape, ctx, None)?;
        let (values, errors) = result.map_err(|error| ctx.fail(CheckIssue::Kernel(error)))?;
        let output_ctx = ctx.at(CheckOperation::Compare);
        in_operation(&output_ctx, || {
            let contract = prepared.contract();
            check_output(
                DeliveredOutput {
                    values: &values,
                    errors: &errors,
                    original_rows: Some(&ctx.selected_rows),
                },
                contract.result_type(),
                contract.effects().own_row_error,
            )
            .map_err(|violation| output_ctx.fail(CheckIssue::Output(violation)))
        })?;
        Ok(RunReport {
            context: ctx.clone(),
            coverage: vec![coverage],
            values,
            errors,
            trace,
        })
    }

    fn replay(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        shape: &Shape<'_>,
        baseline: &ControlTrace<KernelFailure>,
    ) -> Result<Vec<ReplayReport<KernelFailure>>, CheckFailure> {
        let ctx = shape.context(self.context, PurePreparationSource::Fresh)?;
        let mut replays = vec![];
        for position in baseline.injectable_positions() {
            let expected = baseline
                .prefix_at(position)
                .expect("recorded baseline injection position");
            for cause in callback_causes(self.case.runtime_diagnostics)
                .into_iter()
                .chain(self.case.additional_runtime_causes.iter().cloned())
            {
                let injection = Injection { position, cause };
                let ctx = CheckContext {
                    injection: Some(InjectedCause::Evaluation(injection.clone())),
                    ..ctx.clone()
                };
                let (result, trace) =
                    self.evaluate(prepared, shape, &ctx, Some(injection.clone()))?;
                if result.as_ref().err() != Some(&injection.cause)
                    || trace.refusal.as_ref() != Some(&injection)
                    || !trace.matches_prefix(expected)
                {
                    return Err(ctx.fail(CheckIssue::Replay {
                        expected_prefix: expected.to_vec(),
                        actual_events: trace.events,
                        outcome: result.as_ref().map(|_| ()).map_err(Clone::clone),
                    }));
                }
                replays.push(ReplayReport {
                    injection,
                    events: trace.events,
                });
            }
        }
        Ok(replays)
    }

    fn evaluate(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        shape: &Shape<'_>,
        ctx: &CheckContext,
        injection: Option<Injection<KernelFailure>>,
    ) -> Result<(Result<Values, KernelFailure>, ControlTrace<KernelFailure>), CheckFailure> {
        let instantiate_ctx = ctx.at(CheckOperation::Instantiate);
        let mut instance = in_operation(&instantiate_ctx, || {
            ScalarEvaluationInstance::instantiate_with_allocator(
                Arc::clone(prepared),
                self.case.allocator_for_run(),
            )
            .map_err(|error| instantiate_ctx.fail(CheckIssue::Kernel(error)))
        })?;
        let control = EvaluationRecorder::new(self.allows_wait, injection);
        in_operation(ctx, || {
            with_arguments(shape, ctx, |arguments| {
                let result = instance.evaluate(shape.selection, arguments, &control);
                let trace = control.snapshot();
                if let Err(first) = &result {
                    let latch_ctx = ctx.at(CheckOperation::Latch);
                    in_operation(&latch_ctx, || {
                        let control = EvaluationRecorder::new(self.allows_wait, None);
                        let subsequent = instance
                            .evaluate(shape.selection, arguments, &control)
                            .err();
                        let trace = control.snapshot();
                        if subsequent != Some(KernelFailure::InstanceFailed)
                            || !trace.events.is_empty()
                        {
                            return Err(latch_ctx.fail(CheckIssue::Latch {
                                first: first.clone(),
                                subsequent,
                                events: trace.events,
                            }));
                        }
                        Ok(())
                    })?;
                }
                control_issue(&trace, ctx, || {
                    result.as_ref().map(|_| ()).map_err(Clone::clone)
                })?;
                let result = match result {
                    Ok(output) => {
                        if !output
                            .selection()
                            .same_rows_observed(shape.selection, || Ok::<_, CheckFailure>(()))?
                        {
                            return Err(ctx.at(CheckOperation::Compare).fail(
                                CheckIssue::Comparison {
                                    location: None,
                                    detail: "returned scalar selection does not match its input"
                                        .into(),
                                },
                            ));
                        }
                        let (_, values, errors) = output.into_parts();
                        Ok((values, errors))
                    }
                    Err(error) => Err(error),
                };
                Ok((result, trace))
            })
        })
    }

    fn broadcast(
        &self,
        prepared: &Arc<dyn PreparedScalarKernel>,
        selection: Selection<'_>,
        runs: &mut Vec<RunReport>,
        skipped: &mut Vec<SkippedCheck>,
    ) -> Result<(), CheckFailure> {
        let mut sources = vec![None; self.case.arguments.len()];
        for &(argument, source_row) in self.case.broadcast_sources {
            let source = sources.get_mut(argument).filter(|source| source.is_none())
                .ok_or_else(|| self.context.at(CheckOperation::Broadcast).fail(CheckIssue::Input(
                    format!("invalid or repeated broadcast source for argument {argument} at row {source_row}")
                )))?;
            *source = Some(source_row);
        }
        for (ordinal, (argument, authored_row)) in
            self.case.arguments.iter().copied().zip(sources).enumerate()
        {
            let source_row = authored_row.unwrap_or(0);
            let scalar = Shape {
                selection,
                arguments: self.case.arguments,
                kind: RunShape::BroadcastScalar {
                    argument: ordinal,
                    source_row,
                },
            };
            let column = Shape {
                kind: RunShape::BroadcastColumn {
                    argument: ordinal,
                    source_row,
                },
                ..scalar
            };
            let ctx = scalar.context(self.context, PurePreparationSource::Fresh)?;
            let supported = in_operation(&ctx.at(CheckOperation::Broadcast), || {
                if authored_row.is_some() && source_row >= argument.array().len() {
                    return Err(ctx.fail(CheckIssue::Input(format!(
                        "broadcast source row {source_row} is outside argument {ordinal}"
                    ))));
                }
                Ok(prepared.supports_scalar_broadcast(ordinal))
            })?;
            if !supported {
                skipped.push(SkippedCheck::BroadcastUnsupported(ordinal));
                continue;
            }
            if argument.constant_value().is_some() {
                skipped.push(SkippedCheck::BroadcastConstant(ordinal));
                continue;
            }
            let column_ctx = column.context(self.context, PurePreparationSource::Fresh)?;
            let left = self.run(prepared, &scalar, &ctx, Coverage::Broadcast)?;
            let right = self.run(prepared, &column, &column_ctx, Coverage::Broadcast)?;
            let ctx = ctx.at(CheckOperation::Broadcast);
            in_operation(&ctx, || compare::broadcast(&left, &right, &ctx))?;
            runs.extend([left, right]);
        }
        Ok(())
    }
}

type Values = (ArrayRef, Box<[crate::RowDataError]>);

fn with_arguments<T>(
    shape: &Shape<'_>,
    ctx: &CheckContext,
    evaluate: impl FnOnce(&[EvaluatedArgument<'_>]) -> Result<T, CheckFailure>,
) -> Result<T, CheckFailure> {
    match shape.kind {
        RunShape::Original | RunShape::Authored => evaluate(shape.arguments),
        RunShape::Compact => {
            let indices =
                UInt64Array::from_iter_values(shape.selection.iter().map(|row| row as u64));
            let compact = shape
                .arguments
                .iter()
                .map(|argument| match argument {
                    EvaluatedArgument::Column(array) => {
                        let values = gather(array, &indices, ctx)?;
                        SelectedValues::try_new(
                            shape.selection,
                            array.data_type(),
                            values,
                            Box::default(),
                        )
                        .map(Some)
                        .map_err(|err| ctx.fail(CheckIssue::Input(err.to_string())))
                    }
                    _ => Ok(None),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let arguments = shape
                .arguments
                .iter()
                .copied()
                .zip(&compact)
                .map(|(original, compact)| {
                    compact
                        .as_ref()
                        .map_or(original, EvaluatedArgument::SelectedColumn)
                })
                .collect::<Vec<_>>();
            evaluate(&arguments)
        }
        RunShape::BroadcastScalar {
            argument,
            source_row,
        }
        | RunShape::BroadcastColumn {
            argument,
            source_row,
        } => {
            let original = shape.arguments[argument].array();
            if source_row >= original.len() {
                return Err(ctx.fail(CheckIssue::Input(format!(
                    "broadcast source row {source_row} is outside argument {argument}"
                ))));
            }
            let one = original.slice(source_row, 1);
            let column;
            let mut arguments = shape.arguments.to_vec();
            arguments[argument] = if matches!(shape.kind, RunShape::BroadcastScalar { .. }) {
                EvaluatedArgument::Scalar(&one)
            } else {
                let indices = UInt64Array::from(vec![0_u64; shape.selection.batch_rows()]);
                column = gather(&one, &indices, ctx)?;
                EvaluatedArgument::Column(&column)
            };
            evaluate(&arguments)
        }
    }
}

fn gather(
    array: &ArrayRef,
    indices: &UInt64Array,
    ctx: &CheckContext,
) -> Result<ArrayRef, CheckFailure> {
    take(
        array.as_ref(),
        indices,
        Some(TakeOptions { check_bounds: true }),
    )
    .map_err(|err| ctx.fail(CheckIssue::Input(err.to_string())))
}

#[derive(Clone, Copy, Debug)]
enum RowCategory {
    Value,
    SqlNull,
    RowError,
}

impl From<&ExpectedRow<'_>> for RowCategory {
    fn from(row: &ExpectedRow<'_>) -> Self {
        match row {
            ExpectedRow::Value => Self::Value,
            ExpectedRow::SqlNull => Self::SqlNull,
            ExpectedRow::RowError { .. } => Self::RowError,
        }
    }
}

/// Evaluate these rows of the original arguments once, with a new instance.
pub(super) fn evaluate_rows(
    case: &ScalarCase<'_>,
    prepared: &Arc<dyn PreparedScalarKernel>,
    context: &CheckContext,
    allows_wait: bool,
    rows: &[usize],
) -> Result<RunReport, CheckFailure> {
    let runner = Runner {
        case,
        context,
        allows_wait,
    };
    let shape = Shape {
        selection: runner.selection(Some(rows))?,
        arguments: case.arguments,
        kind: RunShape::Original,
    };
    let ctx = shape.context(context, PurePreparationSource::Fresh)?;
    runner.run(prepared, &shape, &ctx, Coverage::NonNullArguments)
}

fn default_sparse(rows: &[ExpectedRow<'_>]) -> Result<Vec<usize>, String> {
    let mut counts = [0; 3];
    let mut first = [None; 3];
    for (row, expected) in rows.iter().enumerate().skip(1) {
        let category = RowCategory::from(expected) as usize;
        counts[category] += 1;
        first[category].get_or_insert(row);
    }

    let mut deficiencies = vec![];
    if let Some(initial) = rows.first().map(RowCategory::from)
        && counts[initial as usize] == 0
    {
        deficiencies.push(format!(
            "{initial:?} occurs only at row 0; add a positive-row representative"
        ));
    }
    if rows.len() < 4 {
        deficiencies.push(format!(
            "add rows to reach at least four (received {})",
            rows.len()
        ));
    }
    if !deficiencies.is_empty() {
        return Err(format!(
            "cannot form default sparse selection: {}",
            deficiencies.join("; ")
        ));
    }

    let hole = (2..rows.len() - 1).find(|&row| counts[RowCategory::from(&rows[row]) as usize] > 1);
    let Some(hole) = hole else {
        let unique = (2..rows.len() - 1)
            .map(|row| format!("row {row} ({:?})", RowCategory::from(&rows[row])))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "cannot form default sparse selection: internal rows are sole positive-row representatives ({unique}); append another {:?} row",
            RowCategory::from(&rows[2])
        ));
    };

    let mut selected = vec![hole - 1, hole + 1];
    let mut included = [false; 3];
    for &row in &selected {
        included[RowCategory::from(&rows[row]) as usize] = true;
    }
    for (category, first) in first.into_iter().enumerate() {
        if included[category] {
            continue;
        }
        if let Some(row) = first {
            let representative = if row == hole {
                (row + 1..rows.len())
                    .find(|&row| RowCategory::from(&rows[row]) as usize == category)
                    .expect("the skipped row has another positive representative")
            } else {
                row
            };
            selected.push(representative);
        }
    }
    selected.sort_unstable();
    Ok(selected)
}
