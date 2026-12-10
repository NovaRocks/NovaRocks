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

use std::error::Error;

use arrow_array::Array;
use novarocks_failure_types::{FailureFact, FailureProjection, SharedFailureCause};
use novarocks_type_contract::{FunctionValueType, arrow_data_types_exact};

use super::{
    CheckContext, CheckFailure, CheckIssue, ExpectedRow, RowErrorReport, RowLocation, RunReport,
    ScalarCase, ValueComparator,
};

pub(super) fn validate_expected(
    case: &ScalarCase<'_>,
    ctx: &CheckContext,
) -> Result<(), CheckFailure> {
    if case.expected_rows.len() != case.batch_rows {
        return Err(ctx.fail(CheckIssue::Input(format!(
            "expected {} authored rows, received {}",
            case.batch_rows,
            case.expected_rows.len()
        ))));
    }
    let expects_values = case
        .expected_rows
        .iter()
        .any(|row| matches!(row, ExpectedRow::Value));
    if expects_values && case.expected_values.is_none() {
        return Err(ctx.fail(CheckIssue::Input(
            "Value rows require an expected Arrow array".into(),
        )));
    }
    if let Some(values) = case.expected_values {
        if values.len() != case.batch_rows
            || !arrow_data_types_exact(values.data_type(), case.result_type.data_type())
        {
            return Err(ctx.fail(CheckIssue::Input(format!(
                "expected array must have {} rows of {:?}; got {} rows of {:?}",
                case.batch_rows,
                case.result_type.data_type(),
                values.len(),
                values.data_type()
            ))));
        }
        let nulls = values.logical_nulls();
        for (row, expected) in case.expected_rows.iter().enumerate() {
            if matches!(expected, ExpectedRow::Value)
                && nulls.as_ref().is_some_and(|nulls| nulls.is_null(row))
            {
                return Err(ctx.fail(CheckIssue::Input(format!(
                    "expected Value at row {row} has a NULL array slot"
                ))));
            }
        }
    }
    Ok(())
}

pub(super) fn check_result_type(
    expected: &FunctionValueType,
    actual: &FunctionValueType,
    ctx: &CheckContext,
) -> Result<(), CheckFailure> {
    if expected != actual {
        return mismatch(
            ctx,
            None,
            format!("expected result declaration {expected:?}, got {actual:?}"),
        );
    }
    Ok(())
}

pub(super) fn expected(
    case: &ScalarCase<'_>,
    run: &RunReport,
    ctx: &CheckContext,
) -> Result<(), CheckFailure> {
    if !arrow_data_types_exact(case.result_type.data_type(), run.values.data_type())
        || run.values.len() != ctx.selected_rows.len()
    {
        return mismatch(
            ctx,
            None,
            format!(
                "expected {} result rows of {:?}; got {} rows of {:?}",
                ctx.selected_rows.len(),
                case.result_type.data_type(),
                run.values.len(),
                run.values.data_type()
            ),
        );
    }

    // Compare journals before NULLs: a misplaced error can have valid NULL slots.
    let expected_errors = ctx
        .selected_rows
        .iter()
        .copied()
        .enumerate()
        .filter_map(
            |(selected_ordinal, original_row)| match &case.expected_rows[original_row] {
                ExpectedRow::RowError {
                    reason,
                    message,
                    public_diagnostic,
                } => Some(RowErrorReport {
                    location: RowLocation {
                        selected_ordinal,
                        original_row,
                    },
                    reason: *reason,
                    message: (*message).into(),
                    public_diagnostic: public_diagnostic.map(str::to_owned),
                }),
                _ => None,
            },
        )
        .collect::<Vec<_>>();
    let actual_errors = errors(run);
    if actual_errors != expected_errors {
        return Err(ctx.fail(CheckIssue::RowErrors {
            expected: expected_errors,
            actual: actual_errors,
        }));
    }

    let nulls = run.values.logical_nulls();
    for (selected_ordinal, original_row) in ctx.selected_rows.iter().copied().enumerate() {
        let location = Some(RowLocation {
            selected_ordinal,
            original_row,
        });
        let actual_null = nulls
            .as_ref()
            .is_some_and(|nulls| nulls.is_null(selected_ordinal));
        match case.expected_rows[original_row] {
            ExpectedRow::Value if actual_null => {
                return mismatch(ctx, location, "expected a value, got SQL NULL".into());
            }
            ExpectedRow::Value => {
                let expected = case
                    .expected_values
                    .expect("validated expected value array");
                let compare = case.compare_values.unwrap_or(same_value);
                if !compare(
                    run.values.as_ref(),
                    selected_ordinal,
                    expected.as_ref(),
                    original_row,
                ) {
                    return mismatch(
                        ctx,
                        location,
                        format!(
                            "expected {:?}, got {:?}",
                            expected.slice(original_row, 1),
                            run.values.slice(selected_ordinal, 1),
                        ),
                    );
                }
            }
            ExpectedRow::SqlNull | ExpectedRow::RowError { .. } if !actual_null => {
                return mismatch(
                    ctx,
                    location,
                    "expected SQL NULL or a NULL error slot, got a value".into(),
                );
            }
            _ => {}
        }
    }
    Ok(())
}

fn same_value(left: &dyn Array, li: usize, right: &dyn Array, ri: usize) -> bool {
    // Arrow compares the reachable values, including primitive bit patterns,
    // independently of the storage offsets or bytes in NULL slots.
    left.slice(li, 1).to_data() == right.slice(ri, 1).to_data()
}

pub(super) fn broadcast(
    scalar: &RunReport,
    column: &RunReport,
    ctx: &CheckContext,
) -> Result<(), CheckFailure> {
    let scalar_errors = errors(scalar);
    let column_errors = errors(column);
    if scalar_errors != column_errors {
        return Err(ctx.fail(CheckIssue::RowErrors {
            expected: scalar_errors,
            actual: column_errors,
        }));
    }
    for (left, right) in scalar.errors.iter().zip(column.errors.iter()) {
        let (scalar_source, column_source) = (source_fact(left), source_fact(right));
        if scalar_source != column_source {
            let selected_ordinal = left.selected_ordinal();
            return mismatch(
                ctx,
                Some(RowLocation {
                    selected_ordinal,
                    original_row: ctx.selected_rows[selected_ordinal],
                }),
                format!(
                    "broadcast Scalar error source {scalar_source:?} differs from Column {column_source:?}"
                ),
            );
        }
    }
    if !arrow_data_types_exact(scalar.values.data_type(), column.values.data_type()) {
        return mismatch(
            ctx,
            None,
            format!(
                "broadcast Scalar carrier {:?} differs from Column carrier {:?}",
                scalar.values.data_type(),
                column.values.data_type()
            ),
        );
    }
    let scalar_nulls = scalar.values.logical_nulls();
    let column_nulls = column.values.logical_nulls();
    let compare: ValueComparator = same_value;
    for (ordinal, row) in ctx.selected_rows.iter().copied().enumerate() {
        let left_null = scalar_nulls
            .as_ref()
            .is_some_and(|nulls| nulls.is_null(ordinal));
        let right_null = column_nulls
            .as_ref()
            .is_some_and(|nulls| nulls.is_null(ordinal));
        if left_null != right_null
            || (!left_null
                && !compare(
                    scalar.values.as_ref(),
                    ordinal,
                    column.values.as_ref(),
                    ordinal,
                ))
        {
            return mismatch(
                ctx,
                Some(RowLocation {
                    selected_ordinal: ordinal,
                    original_row: row,
                }),
                format!(
                    "broadcast Scalar {:?} differs from Column {:?}",
                    scalar.values.slice(ordinal, 1),
                    column.values.slice(ordinal, 1)
                ),
            );
        }
    }
    Ok(())
}

fn source_fact(error: &crate::RowDataError) -> Option<FailureFact> {
    error
        .source()?
        .downcast_ref::<SharedFailureCause>()
        .map(FailureProjection::failure_fact)
}

fn errors(run: &RunReport) -> Vec<RowErrorReport> {
    run.errors
        .iter()
        .map(|error| {
            let selected_ordinal = error.selected_ordinal();
            RowErrorReport {
                location: RowLocation {
                    selected_ordinal,
                    original_row: run.context.selected_rows[selected_ordinal],
                },
                reason: error.reason(),
                message: error.message().to_owned(),
                public_diagnostic: error.public_diagnostic().map(str::to_owned),
            }
        })
        .collect()
}

fn mismatch(
    ctx: &CheckContext,
    location: Option<RowLocation>,
    detail: String,
) -> Result<(), CheckFailure> {
    Err(ctx.fail(CheckIssue::Comparison { location, detail }))
}
