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

//! Typed comparison of two result relations.
//!
//! Every value is exact by its declared type except REAL and DOUBLE, which
//! tolerate rounding at any nesting depth. A verdict never depends on how well
//! a difference can be explained: rows are paired only to locate cells.
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;

use anyhow::{Result, bail, ensure};
use novarocks_sql_parser::ast::{Query, SetExpr, TrinoStatement};
use novarocks_test_trino_client::{
    Column, StatementResult, TrinoValue, TypeArgument, TypeSignature,
};
use serde::Serialize;

use super::execution::check_columns;
use super::{Block, parse_cell, parse_type, render_cell};

/// Largest number of columns, cells or rows printed for one difference.
const DISPLAY_ITEMS: usize = 20;
/// Largest number of characters printed for one value.
const DISPLAY_CHARS: usize = 200;

#[derive(Clone, Debug, PartialEq)]
pub struct Relation {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<TrinoValue>>,
}

impl Relation {
    pub fn from_block(block: &Block) -> Result<Self> {
        let Block::Typed { types, names, rows } = block else {
            bail!("only a typed golden block holds a relation");
        };
        ensure!(
            types.len() == names.len(),
            "golden type and name widths differ"
        );
        let columns = types
            .iter()
            .zip(names)
            .map(|(type_name, name)| {
                Ok(Column {
                    name: name.clone(),
                    type_name: type_name.clone(),
                    type_signature: parse_type(type_name)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = rows
            .iter()
            .map(|row| {
                ensure!(
                    row.len() == columns.len(),
                    "golden data width differs from its types"
                );
                row.iter()
                    .zip(&columns)
                    .map(|(cell, column)| parse_cell(&column.type_signature, cell))
                    .collect()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { columns, rows })
    }

    pub fn from_result(result: &StatementResult) -> Result<Self> {
        ensure!(
            result.is_result_set(),
            "statement {} returned no relation",
            result.query_id
        );
        check_columns(&result.columns)?;
        ensure!(
            result
                .rows
                .iter()
                .all(|row| row.len() == result.columns.len()),
            "Trino result width differs from its columns"
        );
        Ok(Self {
            columns: result.columns.clone(),
            rows: result.rows.clone(),
        })
    }
}

/// The declaration that decided whether row order is compared.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderBasis {
    /// `@order_sensitive` on the step or in the file preface.
    Explicit,
    /// `--order-sensitive-default` on the command line.
    ManualDefault,
    /// The producing statement sorts its final rows.
    TopLevelOrderBy,
    /// Nothing asks for an order.
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Rules {
    pub ordered: bool,
    pub order_basis: OrderBasis,
    /// Absolute tolerance accepted for finite REAL and DOUBLE values, in
    /// addition to the relative tolerance of their type.
    pub epsilon: Option<f64>,
}

impl Rules {
    /// `statement` is the statement that produced the result being compared.
    pub fn resolve(
        explicit: Option<bool>,
        manual_default: bool,
        statement: &str,
        epsilon: Option<f64>,
    ) -> Self {
        let (ordered, order_basis) = match explicit {
            Some(ordered) => (ordered, OrderBasis::Explicit),
            None if manual_default => (true, OrderBasis::ManualDefault),
            None if has_top_level_order(statement) => (true, OrderBasis::TopLevelOrderBy),
            None => (false, OrderBasis::None),
        };
        Self {
            ordered,
            order_basis,
            epsilon,
        }
    }
}

/// Whether the outermost query sorts the rows it returns.
///
/// Text that does not parse promises no order.
pub fn has_top_level_order(statement: &str) -> bool {
    matches!(
        novarocks_sql_parser::parser::parse_statement(statement),
        Ok(TrinoStatement::Query(query)) if query_orders_rows(&query)
    )
}

fn query_orders_rows(query: &Query) -> bool {
    let mut query = query;
    loop {
        if query.modifiers.order_by.is_some() {
            return true;
        }
        match &*query.body {
            // The parser keeps the modifiers of a plain SELECT on the SELECT.
            SetExpr::Select(select) => return select.modifiers.order_by.is_some(),
            // Parentheses around the whole statement. An outer LIMIT or OFFSET
            // makes the inner query a subquery, whose order is not kept.
            SetExpr::Query(inner) if query.modifiers.is_empty() => query = &inner.query,
            _ => return false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Comparison {
    pub rules: Rules,
    pub difference: Option<Difference>,
}

impl Comparison {
    pub fn is_equal(&self) -> bool {
        self.difference.is_none()
    }
}

/// Everything that differs between two relations. Rows and columns count from
/// one, and values are canonical golden text at the scale of their own side.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Difference {
    /// Rows are not compared when the widths differ.
    pub column_count: Option<CountDifference>,
    pub columns: Vec<ColumnDifference>,
    pub row_count: Option<CountDifference>,
    /// How rows were matched to locate `cells`. Absent without a reliable match.
    pub pairing: Option<Pairing>,
    pub cells: Vec<CellDifference>,
    /// Expected rows without a counterpart, listed when rows are not paired.
    pub missing_rows: Vec<RowOccurrences>,
    /// Actual rows without a counterpart, listed when rows are not paired.
    pub extra_rows: Vec<RowOccurrences>,
    /// An ordered comparison failed although both sides hold the same rows.
    pub only_row_order_differs: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct CountDifference {
    pub expected: usize,
    pub actual: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ColumnDifference {
    pub column: usize,
    pub expected: Option<ColumnHeader>,
    pub actual: Option<ColumnHeader>,
    pub name_differs: bool,
    pub type_differs: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ColumnHeader {
    pub name: String,
    #[serde(rename = "type")]
    pub type_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pairing {
    Position,
    /// Names of exact columns that identify each row once on both sides.
    Key(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CellDifference {
    pub expected_row: usize,
    pub actual_row: usize,
    /// The values of the pairing key, in the order of its columns.
    pub key: Vec<String>,
    pub column: usize,
    pub name: String,
    pub expected: String,
    pub actual: String,
    /// Exact `actual - expected` when both columns are DECIMAL.
    pub decimal_difference: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RowOccurrences {
    pub count: usize,
    pub first_row: usize,
    pub values: Vec<String>,
}

pub fn compare_relations(expected: &Relation, actual: &Relation, rules: &Rules) -> Comparison {
    let mut difference = Difference {
        column_count: count_difference(expected.columns.len(), actual.columns.len()),
        columns: column_differences(&expected.columns, &actual.columns),
        row_count: count_difference(expected.rows.len(), actual.rows.len()),
        ..Default::default()
    };
    if difference.column_count.is_none() {
        RowComparison::new(expected, actual, rules).explain(&mut difference);
    }
    Comparison {
        rules: *rules,
        difference: (difference != Difference::default()).then_some(difference),
    }
}

fn count_difference(expected: usize, actual: usize) -> Option<CountDifference> {
    (expected != actual).then_some(CountDifference { expected, actual })
}

fn same_type(expected: &Column, actual: &Column) -> bool {
    expected.type_signature == actual.type_signature && expected.type_name == actual.type_name
}

fn column_differences(expected: &[Column], actual: &[Column]) -> Vec<ColumnDifference> {
    let header = |column: &Column| ColumnHeader {
        name: column.name.clone(),
        type_name: column.type_name.clone(),
    };
    (0..expected.len().max(actual.len()))
        .filter_map(|index| {
            let (expected, actual) = (expected.get(index), actual.get(index));
            let (name_differs, type_differs) = match (expected, actual) {
                (Some(expected), Some(actual)) => {
                    (expected.name != actual.name, !same_type(expected, actual))
                }
                _ => (false, false),
            };
            (expected.is_none() || actual.is_none() || name_differs || type_differs).then(|| {
                ColumnDifference {
                    column: index + 1,
                    expected: expected.map(header),
                    actual: actual.map(header),
                    name_differs,
                    type_differs,
                }
            })
        })
        .collect()
}

/// A finite REAL or DOUBLE, widened without loss. Negative zero is stored as
/// zero so that equal values also sort alike.
#[derive(Clone, Copy, Debug)]
struct Float {
    value: f64,
    relative_tolerance: f64,
}

impl Float {
    fn close_to(self, other: Self, epsilon: Option<f64>) -> bool {
        let difference = (self.value - other.value).abs();
        difference <= self.relative_tolerance * self.value.abs().max(other.value.abs())
            || epsilon.is_some_and(|epsilon| difference <= epsilon)
    }
}

/// A value split into the part that must match exactly and its finite floats
/// in visiting order. Equal exact parts imply the same number of floats, each
/// at the same place and of the same type.
#[derive(Clone, Debug, Default)]
struct Parts {
    exact: Vec<u8>,
    floats: Vec<Float>,
}

impl Parts {
    fn of(value: &TrinoValue) -> Self {
        let mut parts = Self::default();
        parts.push(value);
        parts
    }

    fn push(&mut self, value: &TrinoValue) {
        use TrinoValue as V;
        match value {
            V::Null => self.exact.push(b'N'),
            V::Boolean(value) => self.exact.extend([b'B', u8::from(*value)]),
            V::Integer(value) => {
                self.exact.push(b'I');
                self.exact.extend(value.to_be_bytes());
            }
            V::Real(value) => self.push_float(b'R', f64::from(*value), 1e-5),
            V::Double(value) => self.push_float(b'D', *value, 1e-11),
            V::Text(value) => self.push_bytes(b'T', value.as_bytes()),
            V::Binary(value) => self.push_bytes(b'X', value),
            V::Variant(value) => self.push_bytes(b'V', value.as_bytes()),
            V::Array(values) | V::Row(values) => {
                self.push_length(b'A', values.len());
                for value in values {
                    self.push(value);
                }
            }
            V::Map(entries) => {
                let mut entries = entries
                    .iter()
                    .map(|(key, value)| (Self::of(key).into_exact(), value))
                    .collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                self.push_length(b'M', entries.len());
                for (key, value) in entries {
                    self.push_bytes(b'K', &key);
                    self.push(value);
                }
            }
        }
    }

    fn push_float(&mut self, tag: u8, value: f64, relative_tolerance: f64) {
        let class = match value {
            value if value.is_nan() => b'n',
            f64::INFINITY => b'+',
            f64::NEG_INFINITY => b'-',
            _ => {
                self.floats.push(Float {
                    value: if value == 0.0 { 0.0 } else { value },
                    relative_tolerance,
                });
                b'f'
            }
        };
        self.exact.extend([tag, class]);
    }

    fn push_length(&mut self, tag: u8, length: usize) {
        self.exact.push(tag);
        self.exact.extend((length as u64).to_be_bytes());
    }

    fn push_bytes(&mut self, tag: u8, bytes: &[u8]) {
        self.push_length(tag, bytes.len());
        self.exact.extend(bytes);
    }

    /// Map keys must match exactly even when they are floats.
    fn into_exact(mut self) -> Vec<u8> {
        for float in self.floats {
            self.exact.extend(float.value.to_bits().to_be_bytes());
        }
        self.exact
    }

    fn matches(&self, other: &Self, epsilon: Option<f64>) -> bool {
        self.exact == other.exact
            && self
                .floats
                .iter()
                .zip(&other.floats)
                .all(|(left, right)| left.close_to(*right, epsilon))
    }

    /// A total order, unlike closeness, which is not transitive.
    fn cmp_floats(&self, other: &Self) -> Ordering {
        self.floats
            .iter()
            .zip(&other.floats)
            .map(|(left, right)| left.value.total_cmp(&right.value))
            .find(|ordering| ordering.is_ne())
            .unwrap_or(Ordering::Equal)
    }
}

struct RowComparison<'a> {
    expected: &'a Relation,
    actual: &'a Relation,
    rules: &'a Rules,
    /// Cells of `expected` and `actual`, by row.
    expected_cells: Vec<Vec<Parts>>,
    actual_cells: Vec<Vec<Parts>>,
}

impl<'a> RowComparison<'a> {
    fn new(expected: &'a Relation, actual: &'a Relation, rules: &'a Rules) -> Self {
        // A type difference already fails. DECIMAL columns of another precision
        // or scale still compare by number, so the same number is not reported
        // a second time as a cell.
        let by_number = expected
            .columns
            .iter()
            .zip(&actual.columns)
            .map(|(expected, actual)| {
                is_decimal(expected) && is_decimal(actual) && !same_type(expected, actual)
            })
            .collect::<Vec<_>>();
        let cells = |relation: &Relation| {
            relation
                .rows
                .iter()
                .map(|row| {
                    row.iter()
                        .zip(&by_number)
                        .map(|(value, by_number)| match value {
                            TrinoValue::Text(text) if *by_number => {
                                Parts::of(&TrinoValue::Text(Decimal::parse(text).map_or_else(
                                    || text.clone(),
                                    |decimal| decimal.without_trailing_zeros().to_string(),
                                )))
                            }
                            _ => Parts::of(value),
                        })
                        .collect()
                })
                .collect()
        };
        Self {
            expected,
            actual,
            rules,
            expected_cells: cells(expected),
            actual_cells: cells(actual),
        }
    }

    fn explain(&self, difference: &mut Difference) {
        let same_count = self.expected_cells.len() == self.actual_cells.len();
        if self.rules.ordered && same_count {
            difference.cells = self.positional_cells();
            if !difference.cells.is_empty() {
                let (missing, extra) = self.unmatched_rows();
                difference.pairing = Some(Pairing::Position);
                difference.only_row_order_differs =
                    missing.is_empty() && extra.is_empty() && difference.columns.is_empty();
            }
            return;
        }
        let (missing, extra) = self.unmatched_rows();
        if missing.is_empty() && extra.is_empty() {
            return;
        }
        // One row on each side can only correspond to the other one.
        if same_count && self.expected_cells.len() == 1 {
            difference.cells = self.positional_cells();
            difference.pairing = Some(Pairing::Position);
        } else if let Some(KeyPairing { key, rows }) = self.pair_by_unique_key() {
            difference.cells = rows
                .into_iter()
                .flat_map(|(expected, actual)| self.differing_cells(expected, actual, &key))
                .collect();
            difference.pairing = Some(Pairing::Key(
                key.iter()
                    .map(|column| self.expected.columns[*column].name.clone())
                    .collect(),
            ));
        } else {
            difference.missing_rows = occurrences(self.expected, &missing);
            difference.extra_rows = occurrences(self.actual, &extra);
        }
    }

    /// Rows of each side left over by the multiset comparison.
    ///
    /// Rows are grouped by their exact part and sorted by their floats inside a
    /// group. Both sides match when the sorted groups match pair by pair.
    fn unmatched_rows(&self) -> (Vec<usize>, Vec<usize>) {
        let whole_rows = |cells: &[Vec<Parts>]| {
            cells
                .iter()
                .map(|row| {
                    let mut whole = Parts::default();
                    for cell in row {
                        whole.exact.extend(&cell.exact);
                        whole.floats.extend(&cell.floats);
                    }
                    whole
                })
                .collect::<Vec<_>>()
        };
        let expected = whole_rows(&self.expected_cells);
        let actual = whole_rows(&self.actual_cells);
        let mut groups = HashMap::<&[u8], (Vec<usize>, Vec<usize>)>::new();
        for (row, parts) in expected.iter().enumerate() {
            groups.entry(&parts.exact).or_default().0.push(row);
        }
        for (row, parts) in actual.iter().enumerate() {
            groups.entry(&parts.exact).or_default().1.push(row);
        }
        let (mut missing, mut extra) = (Vec::new(), Vec::new());
        for (mut left, mut right) in groups.into_values() {
            left.sort_by(|a, b| expected[*a].cmp_floats(&expected[*b]));
            right.sort_by(|a, b| actual[*a].cmp_floats(&actual[*b]));
            let (mut left, mut right) = (left.as_slice(), right.as_slice());
            while let ([expected_row, left_rest @ ..], [actual_row, right_rest @ ..]) =
                (left, right)
            {
                let (e, a) = (&expected[*expected_row], &actual[*actual_row]);
                if e.matches(a, self.rules.epsilon) {
                    (left, right) = (left_rest, right_rest);
                } else if e.cmp_floats(a).is_lt() {
                    missing.push(*expected_row);
                    left = left_rest;
                } else {
                    extra.push(*actual_row);
                    right = right_rest;
                }
            }
            missing.extend(left);
            extra.extend(right);
        }
        missing.sort_unstable();
        extra.sort_unstable();
        (missing, extra)
    }

    fn positional_cells(&self) -> Vec<CellDifference> {
        (0..self.expected_cells.len())
            .flat_map(|row| self.differing_cells(row, row, &[]))
            .collect()
    }

    fn differing_cells(
        &self,
        expected_row: usize,
        actual_row: usize,
        key: &[usize],
    ) -> Vec<CellDifference> {
        let cells = self.expected_cells[expected_row]
            .iter()
            .zip(&self.actual_cells[actual_row]);
        cells
            .enumerate()
            .filter(|(_, (expected, actual))| !expected.matches(actual, self.rules.epsilon))
            .map(|(column, _)| {
                let expected = &self.expected.rows[expected_row][column];
                let actual = &self.actual.rows[actual_row][column];
                let expected_column = &self.expected.columns[column];
                let actual_column = &self.actual.columns[column];
                CellDifference {
                    expected_row: expected_row + 1,
                    actual_row: actual_row + 1,
                    key: key
                        .iter()
                        .map(|column| {
                            cell_text(
                                &self.expected.columns[*column],
                                &self.expected.rows[expected_row][*column],
                            )
                        })
                        .collect(),
                    column: column + 1,
                    name: expected_column.name.clone(),
                    expected: cell_text(expected_column, expected),
                    actual: cell_text(actual_column, actual),
                    decimal_difference: match (expected, actual) {
                        (TrinoValue::Text(expected), TrinoValue::Text(actual))
                            if is_decimal(expected_column) && is_decimal(actual_column) =>
                        {
                            decimal_difference(expected, actual)
                        }
                        _ => None,
                    },
                }
            })
            .collect()
    }

    /// The shortest leading run of exact columns that identifies every row once
    /// on both sides with the same set of values. A column whose values do not
    /// agree with the run before it cannot belong to the key and is skipped.
    fn pair_by_unique_key(&self) -> Option<KeyPairing> {
        let count = self.expected_cells.len();
        if count != self.actual_cells.len() {
            return None;
        }
        let mut key = Vec::new();
        let mut expected_keys = vec![Vec::new(); count];
        let mut actual_keys = vec![Vec::new(); count];
        for (column, (expected, actual)) in self
            .expected
            .columns
            .iter()
            .zip(&self.actual.columns)
            .enumerate()
        {
            if !same_type(expected, actual) || holds_floats(&expected.type_signature) {
                continue;
            }
            let extend = |keys: &[Vec<u8>], cells: &[Vec<Parts>]| {
                keys.iter()
                    .zip(cells)
                    .map(|(key, row)| [key.as_slice(), row[column].exact.as_slice()].concat())
                    .collect::<Vec<_>>()
            };
            let expected_next = extend(&expected_keys, &self.expected_cells);
            let actual_next = extend(&actual_keys, &self.actual_cells);
            let expected_order = sorted_indexes(&expected_next);
            let actual_order = sorted_indexes(&actual_next);
            let agrees = expected_order
                .iter()
                .zip(&actual_order)
                .all(|(expected, actual)| expected_next[*expected] == actual_next[*actual]);
            if !agrees {
                continue;
            }
            key.push(column);
            if expected_order
                .windows(2)
                .all(|pair| expected_next[pair[0]] != expected_next[pair[1]])
            {
                let mut rows = expected_order
                    .into_iter()
                    .zip(actual_order)
                    .collect::<Vec<_>>();
                rows.sort_unstable();
                return Some(KeyPairing { key, rows });
            }
            (expected_keys, actual_keys) = (expected_next, actual_next);
        }
        None
    }
}

struct KeyPairing {
    key: Vec<usize>,
    /// Expected and actual row with the same key.
    rows: Vec<(usize, usize)>,
}

fn sorted_indexes(keys: &[Vec<u8>]) -> Vec<usize> {
    let mut indexes = (0..keys.len()).collect::<Vec<_>>();
    indexes.sort_by(|left, right| keys[*left].cmp(&keys[*right]));
    indexes
}

fn is_decimal(column: &Column) -> bool {
    column.type_signature.raw_type == "decimal"
}

fn holds_floats(signature: &TypeSignature) -> bool {
    matches!(signature.raw_type.as_str(), "real" | "double")
        || signature.arguments.iter().any(|argument| match argument {
            TypeArgument::Type(child) => holds_floats(child),
            TypeArgument::NamedType(field) => holds_floats(&field.type_signature),
            TypeArgument::Long(_) => false,
        })
}

fn cell_text(column: &Column, value: &TrinoValue) -> String {
    // A value outside its declared type has no canonical text, but it still
    // belongs in the diagnosis.
    render_cell(&column.type_signature, value).unwrap_or_else(|_| format!("{value:?}"))
}

fn occurrences(relation: &Relation, rows: &[usize]) -> Vec<RowOccurrences> {
    let mut found = Vec::<RowOccurrences>::new();
    let mut positions = HashMap::<Vec<String>, usize>::new();
    for row in rows {
        let values = relation.rows[*row]
            .iter()
            .zip(&relation.columns)
            .map(|(value, column)| cell_text(column, value))
            .collect::<Vec<_>>();
        let position = *positions.entry(values.clone()).or_insert_with(|| {
            found.push(RowOccurrences {
                count: 0,
                first_row: row + 1,
                values,
            });
            found.len() - 1
        });
        found[position].count += 1;
    }
    found
}

/// A decimal number as sign and digits, most significant digit first.
struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    scale: usize,
}

impl Decimal {
    fn parse(text: &str) -> Option<Self> {
        let (negative, magnitude) = match text.strip_prefix('-') {
            Some(magnitude) => (true, magnitude),
            None => (false, text),
        };
        let (integer, fraction) = magnitude.split_once('.').unwrap_or((magnitude, ""));
        let digits = integer
            .bytes()
            .chain(fraction.bytes())
            .map(|byte| byte.is_ascii_digit().then(|| byte - b'0'))
            .collect::<Option<Vec<_>>>()?;
        (!digits.is_empty()).then_some(Self {
            negative,
            digits,
            scale: fraction.len(),
        })
    }

    fn without_trailing_zeros(mut self) -> Self {
        while self.scale > 0 && self.digits.last() == Some(&0) {
            self.digits.pop();
            self.scale -= 1;
        }
        self
    }

    /// The same number with at least `integer` integer digits at `scale`.
    fn resized(&self, integer: usize, scale: usize) -> Vec<u8> {
        let mut digits = vec![0; integer - (self.digits.len() - self.scale)];
        digits.extend(&self.digits);
        digits.resize(integer + scale, 0);
        digits
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (integer, fraction) = self.digits.split_at(self.digits.len() - self.scale);
        let leading = integer.iter().take_while(|digit| **digit == 0).count();
        let integer = &integer[leading..];
        if self.negative && self.digits.iter().any(|digit| *digit != 0) {
            f.write_str("-")?;
        }
        if integer.is_empty() {
            f.write_str("0")?;
        }
        for digit in integer {
            write!(f, "{digit}")?;
        }
        if !fraction.is_empty() {
            f.write_str(".")?;
        }
        for digit in fraction {
            write!(f, "{digit}")?;
        }
        Ok(())
    }
}

/// Exact `actual - expected` at the larger scale.
fn decimal_difference(expected: &str, actual: &str) -> Option<String> {
    let (expected, actual) = (Decimal::parse(expected)?, Decimal::parse(actual)?);
    let scale = expected.scale.max(actual.scale);
    // One more digit receives the carry of an addition.
    let integer =
        1 + (expected.digits.len() - expected.scale).max(actual.digits.len() - actual.scale);
    let left = actual.resized(integer, scale);
    let right = expected.resized(integer, scale);
    let mut digits = vec![0; integer + scale];
    let negative = if actual.negative != expected.negative {
        let mut carry = 0;
        for index in (0..digits.len()).rev() {
            let sum = left[index] + right[index] + carry;
            digits[index] = sum % 10;
            carry = sum / 10;
        }
        actual.negative
    } else {
        let (larger, smaller, negative) = if left >= right {
            (&left, &right, actual.negative)
        } else {
            (&right, &left, !actual.negative)
        };
        let mut borrow = 0;
        for index in (0..digits.len()).rev() {
            let subtrahend = smaller[index] + borrow;
            borrow = u8::from(larger[index] < subtrahend);
            digits[index] = larger[index] + 10 * borrow - subtrahend;
        }
        negative
    };
    Some(
        Decimal {
            negative,
            digits,
            scale,
        }
        .to_string(),
    )
}

/// Bounded text for logs. The serialized value stays complete.
impl fmt::Display for Comparison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let order = match (self.rules.ordered, self.rules.order_basis) {
            (true, OrderBasis::Explicit) => "ordered as declared",
            (true, OrderBasis::ManualDefault) => "ordered by --order-sensitive-default",
            (true, _) => "ordered by the top-level ORDER BY",
            (false, OrderBasis::Explicit) => "unordered as declared",
            (false, _) => "unordered",
        };
        let Some(difference) = &self.difference else {
            return write!(f, "results match ({order})");
        };
        write!(f, "results differ ({order}")?;
        if let Some(epsilon) = self.rules.epsilon {
            write!(f, ", float epsilon {epsilon}")?;
        }
        write!(f, ")")?;
        difference.fmt(f)
    }
}

impl fmt::Display for Difference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.only_row_order_differs {
            let row = self.cells.first().map_or(0, |cell| cell.expected_row);
            write!(f, "\n  only the row order differs, first at row {row}")?;
        }
        if let Some(count) = self.column_count {
            write!(
                f,
                "\n  column count: expected {}, actual {}; rows are not compared",
                count.expected, count.actual
            )?;
        }
        write_items(f, &self.columns, "columns", |f, column| {
            write!(f, "column {}:", column.column)?;
            match (&column.expected, &column.actual) {
                (Some(expected), Some(actual)) => {
                    if column.name_differs {
                        write!(f, " name expected {}", clipped(&expected.name))?;
                        write!(f, ", actual {}", clipped(&actual.name))?;
                    } else {
                        write!(f, " {}", clipped(&expected.name))?;
                    }
                    if column.type_differs {
                        write!(f, "; type expected {}", clipped(&expected.type_name))?;
                        write!(f, ", actual {}", clipped(&actual.type_name))?;
                    }
                    Ok(())
                }
                (Some(header), None) => write_header(f, "missing", header),
                (None, Some(header)) => write_header(f, "unexpected", header),
                (None, None) => Ok(()),
            }
        })?;
        if let Some(count) = self.row_count {
            write!(
                f,
                "\n  row count: expected {}, actual {}",
                count.expected, count.actual
            )?;
        }
        if !self.cells.is_empty() {
            write!(f, "\n  {} cells differ, rows paired by ", self.cells.len())?;
            match &self.pairing {
                Some(Pairing::Key(names)) => write!(f, "key ({})", names.join(", "))?,
                _ => f.write_str("position")?,
            }
        }
        write_items(f, &self.cells, "cells", |f, cell| {
            write!(f, "row {}", cell.expected_row)?;
            if cell.actual_row != cell.expected_row {
                write!(f, " (actual row {})", cell.actual_row)?;
            }
            if !cell.key.is_empty() {
                write!(f, " [{}]", clipped(&cell.key.join(", ")))?;
            }
            write!(f, " {}:", clipped(&cell.name))?;
            write!(f, " expected {}", clipped(&cell.expected))?;
            write!(f, ", actual {}", clipped(&cell.actual))?;
            match &cell.decimal_difference {
                Some(difference) => write!(f, ", difference {difference}"),
                None => Ok(()),
            }
        })?;
        for (label, rows) in [("missing", &self.missing_rows), ("extra", &self.extra_rows)] {
            write_items(f, rows, "distinct rows", |f, row| {
                write!(
                    f,
                    "{label} row x{}, first at row {}:",
                    row.count, row.first_row
                )?;
                write!(f, " [{}]", clipped(&row.values.join(", ")))
            })?;
        }
        Ok(())
    }
}

fn write_header(f: &mut fmt::Formatter<'_>, label: &str, header: &ColumnHeader) -> fmt::Result {
    write!(f, " {label} {} ", clipped(&header.name))?;
    f.write_str(&clipped(&header.type_name))
}

fn write_items<T>(
    f: &mut fmt::Formatter<'_>,
    items: &[T],
    noun: &str,
    write: impl Fn(&mut fmt::Formatter<'_>, &T) -> fmt::Result,
) -> fmt::Result {
    for item in items.iter().take(DISPLAY_ITEMS) {
        f.write_str("\n    ")?;
        write(f, item)?;
    }
    if items.len() > DISPLAY_ITEMS {
        write!(f, "\n    ... {} more {noun}", items.len() - DISPLAY_ITEMS)?;
    }
    Ok(())
}

fn clipped(text: &str) -> String {
    match text.char_indices().nth(DISPLAY_CHARS) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_string(),
    }
}
