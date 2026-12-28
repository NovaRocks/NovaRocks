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

//! Check delivered function results against the declaration of the call.
//!
//! The walk reads only the returned arrays. It shares no code with the
//! evaluation checks of the kernels, and it evaluates nothing.

use std::fmt;

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, GenericListArray, MapArray, OffsetSizeTrait, StructArray,
    UnionArray, cast::AsArray,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    FunctionIntrinsicRowError, FunctionValueType, ValueKind, ValueTypeRef, arrow_data_types_exact,
};

use crate::{
    AggregateCallContract, FunctionId, HigherOrderCallContract, RowDataError, ScalarCallContract,
    SelectedValues, TableCallContract, WindowCallContract,
};

/// One delivered result and the call domain it answers.
#[derive(Clone, Copy, Debug)]
pub struct DeliveredOutput<'a> {
    pub values: &'a ArrayRef,
    pub errors: &'a [RowDataError],
    /// Original row of every result position. None means the positions
    /// themselves, as for aggregate groups and expanded rows.
    pub original_rows: Option<&'a [usize]>,
}

impl<'a> DeliveredOutput<'a> {
    pub fn values(values: &'a ArrayRef) -> Self {
        Self {
            values,
            errors: &[],
            original_rows: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OutputViolation {
    Length {
        expected: usize,
        actual: usize,
    },
    Type {
        expected: DataType,
        actual: DataType,
    },
    /// The declaration states that the function reports no row errors.
    UndeclaredRowError {
        ordinal: usize,
    },
    /// Error positions are ordered, unique, in range and hold NULL.
    RowErrorPosition {
        ordinal: usize,
    },
    /// A successful position holds NULL where the declaration requires a value.
    RequiredNull {
        ordinal: usize,
        original_row: usize,
        path: String,
    },
}

impl fmt::Display for OutputViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Length { expected, actual } => {
                write!(f, "expected {expected} results, got {actual}")
            }
            Self::Type { expected, actual } => {
                write!(f, "declared result {expected:?}, delivered {actual:?}")
            }
            Self::UndeclaredRowError { ordinal } => write!(
                f,
                "result {ordinal} reports a row error the declaration excludes"
            ),
            Self::RowErrorPosition { ordinal } => {
                write!(f, "row error {ordinal} is not an ordered NULL result")
            }
            Self::RequiredNull {
                ordinal,
                original_row,
                path,
            } => write!(
                f,
                "successful result {ordinal} (original row {original_row}) is NULL at required {path}"
            ),
        }
    }
}

/// Reject a successful NULL that the declaration excludes. NULL slots of row
/// errors and children below a NULL ancestor carry no value and are skipped.
pub fn check_output(
    output: DeliveredOutput<'_>,
    declared: &FunctionValueType,
    row_errors: FunctionIntrinsicRowError,
) -> Result<(), OutputViolation> {
    let DeliveredOutput {
        values,
        errors,
        original_rows,
    } = output;
    if let Some(rows) = original_rows
        && rows.len() != values.len()
    {
        return Err(OutputViolation::Length {
            expected: rows.len(),
            actual: values.len(),
        });
    }
    if !arrow_data_types_exact(values.data_type(), declared.data_type()) {
        return Err(OutputViolation::Type {
            expected: declared.data_type().clone(),
            actual: values.data_type().clone(),
        });
    }
    let nulls = values.logical_nulls();
    let mut failed = vec![false; values.len()];
    let mut next = 0;
    for error in errors {
        let ordinal = error.selected_ordinal();
        if row_errors != FunctionIntrinsicRowError::MayRaise {
            return Err(OutputViolation::UndeclaredRowError { ordinal });
        }
        if ordinal < next
            || ordinal >= values.len()
            || nulls.as_ref().is_none_or(|nulls| nulls.is_valid(ordinal))
        {
            return Err(OutputViolation::RowErrorPosition { ordinal });
        }
        failed[ordinal] = true;
        next = ordinal + 1;
    }
    let live = (0..values.len())
        .filter(|&row| !failed[row])
        .map(|row| Live { row, ordinal: row })
        .collect::<Vec<_>>();
    required(values.as_ref(), declared.value_type(), &live, "value").map_err(|(ordinal, path)| {
        OutputViolation::RequiredNull {
            ordinal,
            original_row: original_rows.map_or(ordinal, |rows| rows[ordinal]),
            path,
        }
    })
}

/// Walk every row of one array, reporting its first missing required value.
pub fn check_reachable(array: &dyn Array, declared: &ValueTypeRef) -> Result<(), (usize, String)> {
    let live = (0..array.len())
        .map(|row| Live { row, ordinal: row })
        .collect::<Vec<_>>();
    required(array, declared, &live, "value")
}

/// Check one evaluation of an ordinary or demand-driven scalar call.
#[track_caller]
pub fn assert_scalar(contract: &ScalarCallContract, output: &SelectedValues<'_>) {
    assert_selected(
        Stage::Scalar,
        contract.function_id(),
        output,
        contract.result_type(),
        contract.effects().own_row_error,
    );
}

/// A body reports its own failures, so the outer call may carry row errors
/// that its own declaration excludes.
#[track_caller]
pub fn assert_higher_order(contract: &HigherOrderCallContract, output: &SelectedValues<'_>) {
    assert_selected(
        Stage::Scalar,
        contract.call().function_id(),
        output,
        contract.result_type(),
        FunctionIntrinsicRowError::MayRaise,
    );
}

/// The phase of the call decides whether this is a state or a final value.
#[track_caller]
pub fn assert_aggregate(contract: &AggregateCallContract, output: &ArrayRef) {
    let (stage, declared) = if contract.phase().produces_final_result() {
        (Stage::AggregateFinal, contract.final_type())
    } else {
        (Stage::AggregateIntermediate, contract.intermediate_type())
    };
    assert_values(stage, contract.call().function_id(), output, declared);
}

#[track_caller]
pub fn assert_window(contract: &WindowCallContract, output: &SelectedValues<'_>) {
    assert_selected(
        Stage::Window,
        contract.call().function_id(),
        output,
        contract.result_type(),
        FunctionIntrinsicRowError::NoRowError,
    );
}

#[track_caller]
pub fn assert_table(contract: &TableCallContract, columns: &[ArrayRef]) {
    let declared = contract.result_types();
    let function = contract.call().function_id();
    assert_eq!(columns.len(), declared.len(), "{function:?} columns");
    for (column, declared) in columns.iter().zip(declared) {
        assert_eq!(column.len(), columns[0].len(), "{function:?} rows");
        assert_values(Stage::Table, function, column, declared);
    }
}

/// Check values that have neither a row selection nor row errors, such as
/// groups, or a result read from one source position.
#[track_caller]
pub fn assert_values(
    stage: Stage,
    function: &FunctionId,
    values: &ArrayRef,
    declared: &FunctionValueType,
) {
    report(
        stage,
        function,
        check_output(
            DeliveredOutput::values(values),
            declared,
            FunctionIntrinsicRowError::NoRowError,
        ),
    );
}

#[track_caller]
fn assert_selected(
    stage: Stage,
    function: &FunctionId,
    output: &SelectedValues<'_>,
    declared: &FunctionValueType,
    row_errors: FunctionIntrinsicRowError,
) {
    let rows = output.selection().iter().collect::<Vec<_>>();
    report(
        stage,
        function,
        check_output(
            DeliveredOutput {
                values: output.values(),
                errors: output.errors(),
                original_rows: Some(&rows),
            },
            declared,
            row_errors,
        ),
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Scalar,
    AggregateIntermediate,
    AggregateFinal,
    Window,
    Table,
}

#[track_caller]
fn report(stage: Stage, function: &FunctionId, result: Result<(), OutputViolation>) {
    if let Err(violation) = result {
        panic!("{stage:?} {}: {violation}", function.as_str());
    }
}

/// One reachable position of an array and the result it belongs to.
#[derive(Clone, Copy)]
struct Live {
    row: usize,
    ordinal: usize,
}

type Missing = (usize, String);

fn required(
    array: &dyn Array,
    declared: &ValueTypeRef,
    live: &[Live],
    path: &str,
) -> Result<(), Missing> {
    let nulls = array.logical_nulls();
    let is_null = |row: usize| {
        array.data_type() == &DataType::Null
            || nulls.as_ref().is_some_and(|nulls| nulls.is_null(row))
    };
    if !declared.nullable()
        && let Some(missing) = live.iter().find(|live| is_null(live.row))
    {
        return Err((missing.ordinal, path.into()));
    }
    if declared.child_count() == 0 {
        return Ok(());
    }
    // The active branch of a union has its own declaration, also when NULL.
    if let ValueKind::Union(fields) = declared.kind() {
        let array = array
            .as_any()
            .downcast_ref::<UnionArray>()
            .expect("declared union carrier");
        for field in fields {
            let branch = live
                .iter()
                .filter(|live| array.type_id(live.row) == field.type_id)
                .map(|live| Live {
                    row: array.value_offset(live.row),
                    ordinal: live.ordinal,
                })
                .collect::<Vec<_>>();
            required(
                array.child(field.type_id).as_ref(),
                field.field.value_type(),
                &branch,
                &format!("{path}.{}", field.field.name()),
            )?;
        }
        return Ok(());
    }
    let present = live
        .iter()
        .copied()
        .filter(|live| !is_null(live.row))
        .collect::<Vec<_>>();
    if let Some(dictionary) = array.as_any_dictionary_opt() {
        let keys = dictionary.normalized_keys();
        let decoded = present
            .iter()
            .map(|live| Live {
                row: keys[live.row],
                ordinal: live.ordinal,
            })
            .collect::<Vec<_>>();
        return required(dictionary.values().as_ref(), declared, &decoded, path);
    }
    let child = |ordinal| {
        declared
            .child_type_at(ordinal)
            .expect("declared nested child")
    };
    let element = format!("{path}[]");
    match array.data_type() {
        DataType::Struct(_) => {
            let array: &StructArray = array.as_struct();
            for (ordinal, (field, values)) in array.fields().iter().zip(array.columns()).enumerate()
            {
                required(
                    values.as_ref(),
                    child(ordinal),
                    &present,
                    &format!("{path}.{}", field.name()),
                )?;
            }
            Ok(())
        }
        DataType::List(_) => list(array.as_list::<i32>(), child(0), &present, &element),
        DataType::LargeList(_) => list(array.as_list::<i64>(), child(0), &present, &element),
        DataType::FixedSizeList(_, _) => {
            let array: &FixedSizeListArray = array.as_fixed_size_list();
            let width = array.value_length() as usize;
            let rows = ranges(&present, |row| {
                let start = array.value_offset(row) as usize;
                start..start + width
            });
            required(array.values().as_ref(), child(0), &rows, &element)
        }
        DataType::Map(_, _) => {
            let array: &MapArray = array.as_map();
            let offsets = array.value_offsets();
            let rows = ranges(&present, |row| {
                offsets[row] as usize..offsets[row + 1] as usize
            });
            let path = |part| format!("{path}[].{part}");
            required(array.keys().as_ref(), child(0), &rows, &path("key"))?;
            required(array.values().as_ref(), child(1), &rows, &path("value"))
        }
        carrier => panic!("no walk for nested carrier {carrier:?}"),
    }
}

fn list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    declared: &ValueTypeRef,
    present: &[Live],
    path: &str,
) -> Result<(), Missing> {
    let offsets = array.value_offsets();
    let rows = ranges(present, |row| {
        offsets[row].as_usize()..offsets[row + 1].as_usize()
    });
    required(array.values().as_ref(), declared, &rows, path)
}

fn ranges(present: &[Live], range: impl Fn(usize) -> std::ops::Range<usize>) -> Vec<Live> {
    present
        .iter()
        .flat_map(|live| {
            range(live.row).map(|row| Live {
                row,
                ordinal: live.ordinal,
            })
        })
        .collect()
}
