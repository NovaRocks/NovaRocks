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

//! What a Parquet file states about one leaf, in the terms of the domain that
//! judges it.
//!
//! Row groups and pages publish the same kind of facts through different
//! carriers, so both are translated here by one set of rules. A bound is handed
//! over only when the leaf's physical type, annotation and declared order make
//! it a bound of the domain's own type; otherwise that side stays open and only
//! the NULL facts are used.

use std::cmp::Ordering;

use novarocks_connector_types::{BoundsJudgement, ConnectorValueRef, ConnectorValueType};
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, SortOrder, TimeUnit, Type};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use crate::{FileError, FileErrorKind, FileResult, ParquetLeafPredicate};

/// The facts one row group or one page states about a leaf.
#[derive(Clone, Copy, Debug)]
pub(super) struct LeafFacts<'a> {
    may_have_null: bool,
    may_have_non_null: bool,
    lower: Option<ConnectorValueRef<'a>>,
    upper: Option<ConnectorValueRef<'a>>,
}

impl LeafFacts<'_> {
    pub(super) fn judge(&self, predicate: &ParquetLeafPredicate) -> FileResult<BoundsJudgement> {
        predicate
            .domain()
            .judge_bounds(
                self.may_have_null,
                self.may_have_non_null,
                self.lower,
                self.upper,
            )
            .map_err(FileError::from)
    }

    /// Whether non-null values are described by a bound on both sides. A page
    /// without one is kept for lack of evidence, not because it matched.
    pub(super) fn has_both_bounds(&self) -> bool {
        !self.may_have_non_null || (self.lower.is_some() && self.upper.is_some())
    }
}

/// One stored endpoint before it is given the domain's type.
#[derive(Clone, Copy)]
pub(super) enum StoredValue<'a> {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Bytes(&'a [u8]),
}

/// How a leaf answers for one domain type.
#[derive(Clone, Copy)]
pub(super) struct LeafTranslation {
    value_type: ConnectorValueType,
    required: bool,
    bounds: BoundsUse,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum BoundsUse {
    /// Both the current and the deprecated statistics fields.
    Any,
    /// Only the deprecated fields, which predate the declared order.
    DeprecatedOnly,
    /// Only the current fields: the deprecated ones compare bytes as signed.
    CurrentOnly,
    None,
}

impl LeafTranslation {
    pub(super) fn new(
        metadata: &ParquetMetaData,
        predicate: &ParquetLeafPredicate,
    ) -> FileResult<Self> {
        let file = metadata.file_metadata();
        let leaf = predicate.leaf();
        if leaf >= file.schema_descr().num_columns() {
            return Err(FileError::invalid(format!(
                "Parquet predicate names leaf {leaf} of a file with {} leaves",
                file.schema_descr().num_columns()
            )));
        }
        let column = file.schema_descr().column(leaf);
        let value_type = predicate.domain().value_type();
        let order = file.column_order(leaf);
        let bounds = if value_type == ConnectorValueType::Varchar {
            // Text needs a declared unsigned order; the sort order implied by
            // the column type does not say how the writer compared.
            if column.physical_type() == Type::BYTE_ARRAY
                && order == ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED)
            {
                BoundsUse::CurrentOnly
            } else {
                BoundsUse::None
            }
        } else if !carries(&column, value_type) {
            BoundsUse::None
        } else if matches!(
            order,
            ColumnOrder::TYPE_DEFINED_ORDER(_) | ColumnOrder::UNDEFINED
        ) {
            BoundsUse::Any
        } else {
            BoundsUse::DeprecatedOnly
        };
        Ok(Self {
            value_type,
            required: column.max_def_level() == 0,
            bounds,
        })
    }

    pub(super) fn comparable(&self) -> bool {
        self.bounds != BoundsUse::None
    }

    /// Whether this leaf's pages can be told apart. Text is judged by row
    /// group only.
    pub(super) fn judges_pages(&self) -> bool {
        self.value_type != ConnectorValueType::Varchar
    }

    pub(super) fn row_group<'a>(
        &self,
        row_group: &'a RowGroupMetaData,
        leaf: usize,
    ) -> FileResult<LeafFacts<'a>> {
        let statistics = row_group.column(leaf).statistics();
        let null_count = statistics.and_then(Statistics::null_count_opt);
        let (may_have_null, may_have_non_null) = match null_count {
            _ if self.required => (false, true),
            Some(nulls) => (nulls != 0, i64::try_from(nulls) != Ok(row_group.num_rows())),
            None => (true, true),
        };
        let usable = statistics.filter(|statistics| match self.bounds {
            BoundsUse::Any => true,
            BoundsUse::DeprecatedOnly => statistics.is_min_max_deprecated(),
            BoundsUse::CurrentOnly => !statistics.is_min_max_deprecated(),
            BoundsUse::None => false,
        });
        let (lower, upper) = usable.map_or((None, None), statistics_bounds);
        self.facts(may_have_null, may_have_non_null, lower, upper)
    }

    pub(super) fn page<'a>(
        &self,
        index: &'a ColumnIndexMetaData,
        page: usize,
    ) -> FileResult<LeafFacts<'a>> {
        // Only the index's own marker says a page holds nothing but NULL; a
        // count that happens to equal the page's rows does not.
        let (may_have_null, may_have_non_null) = if index.is_null_page(page) {
            (true, false)
        } else {
            (!self.required && index.null_count(page) != Some(0), true)
        };
        let (lower, upper) = if self.bounds == BoundsUse::Any {
            page_bounds(index, page)
        } else {
            (None, None)
        };
        self.facts(may_have_null, may_have_non_null, lower, upper)
    }

    fn facts<'a>(
        &self,
        may_have_null: bool,
        may_have_non_null: bool,
        lower: Option<StoredValue<'a>>,
        upper: Option<StoredValue<'a>>,
    ) -> FileResult<LeafFacts<'a>> {
        let (lower, upper) = if may_have_non_null {
            (
                lower.and_then(|value| endpoint(value, self.value_type)),
                upper.and_then(|value| endpoint(value, self.value_type)),
            )
        } else {
            (None, None)
        };
        // Reversed bounds would look disjoint from everything and silently
        // drop the rows they are supposed to describe.
        if let (Some(low), Some(high)) = (&lower, &upper)
            && low.try_compare_same_type(high) == Some(Ordering::Greater)
        {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                "Parquet statistics publish a lower bound above their upper bound",
            ));
        }
        Ok(LeafFacts {
            may_have_null,
            may_have_non_null,
            lower,
            upper,
        })
    }
}

/// Whether the leaf stores values of `value_type`, in its unit and time zone.
fn carries(column: &ColumnDescriptor, value_type: ConnectorValueType) -> bool {
    use ConnectorValueType as Value;

    let physical = column.physical_type();
    let logical = column.logical_type_ref();
    let converted = column.converted_type();
    let signed_integer = |width: Option<i8>| match logical {
        Some(LogicalType::Integer(integer)) => {
            integer.is_signed && width.is_none_or(|width| integer.bit_width == width)
        }
        Some(_) => false,
        None => match converted {
            ConvertedType::NONE => true,
            ConvertedType::INT_8 | ConvertedType::INT_16 | ConvertedType::INT_32 => width.is_none(),
            ConvertedType::INT_64 => width.is_none_or(|width| width == 64),
            _ => false,
        },
    };
    let timestamp = |unit: TimeUnit, utc: bool| {
        physical == Type::INT64
            && match logical {
                Some(LogicalType::Timestamp(timestamp)) => {
                    timestamp.unit == unit && timestamp.is_adjusted_to_u_t_c == utc
                }
                Some(_) => false,
                // The legacy annotations are defined as UTC instants.
                None => {
                    utc && unit == TimeUnit::MICROS && converted == ConvertedType::TIMESTAMP_MICROS
                }
            }
    };
    match value_type {
        Value::Boolean => physical == Type::BOOLEAN,
        Value::TinyInt | Value::SmallInt | Value::Integer => {
            physical == Type::INT32 && signed_integer(None)
        }
        Value::BigInt => match physical {
            Type::INT32 => signed_integer(None),
            Type::INT64 => signed_integer(Some(64)),
            _ => false,
        },
        Value::Date => {
            physical == Type::INT32
                && match logical {
                    Some(logical) => *logical == LogicalType::Date,
                    None => converted == ConvertedType::DATE,
                }
        }
        Value::TimeMicros => {
            physical == Type::INT64
                && match logical {
                    Some(LogicalType::Time(time)) => time.unit == TimeUnit::MICROS,
                    Some(_) => false,
                    None => converted == ConvertedType::TIME_MICROS,
                }
        }
        Value::TimestampMillis => timestamp(TimeUnit::MILLIS, false),
        Value::TimestampMicros => timestamp(TimeUnit::MICROS, false),
        Value::TimestampTzMicros => timestamp(TimeUnit::MICROS, true),
        Value::TimestampNanos => timestamp(TimeUnit::NANOS, false),
        Value::TimestampTzNanos => timestamp(TimeUnit::NANOS, true),
        Value::Real
        | Value::Double
        | Value::Decimal { .. }
        | Value::Temporal(_)
        | Value::Varchar
        | Value::Varbinary
        | Value::Uuid
        | Value::Fixed { .. }
        | Value::NonComparable => false,
    }
}

/// Give a stored endpoint the domain's type, or nothing when it has no exact
/// value there: a widened file may hold integers its narrower column cannot.
pub(super) fn endpoint(
    value: StoredValue<'_>,
    value_type: ConnectorValueType,
) -> Option<ConnectorValueRef<'_>> {
    use ConnectorValueRef as Bound;
    use ConnectorValueType as Value;

    Some(match (value_type, value) {
        (Value::Boolean, StoredValue::Boolean(value)) => Bound::Boolean(value),
        (Value::TinyInt, StoredValue::Int32(value)) => Bound::TinyInt(i8::try_from(value).ok()?),
        (Value::SmallInt, StoredValue::Int32(value)) => Bound::SmallInt(i16::try_from(value).ok()?),
        (Value::Integer, StoredValue::Int32(value)) => Bound::Integer(value),
        (Value::BigInt, StoredValue::Int32(value)) => Bound::BigInt(i64::from(value)),
        (Value::BigInt, StoredValue::Int64(value)) => Bound::BigInt(value),
        (Value::Date, StoredValue::Int32(value)) => Bound::Date(value),
        (Value::TimeMicros, StoredValue::Int64(value)) => Bound::TimeMicros(value),
        (Value::TimestampMillis, StoredValue::Int64(value)) => Bound::TimestampMillis(value),
        (Value::TimestampMicros, StoredValue::Int64(value)) => Bound::TimestampMicros(value),
        (Value::TimestampTzMicros, StoredValue::Int64(value)) => Bound::TimestampTzMicros(value),
        (Value::TimestampNanos, StoredValue::Int64(value)) => Bound::TimestampNanos(value),
        (Value::TimestampTzNanos, StoredValue::Int64(value)) => Bound::TimestampTzNanos(value),
        (Value::Varchar, StoredValue::Bytes(value)) => {
            Bound::Varchar(std::str::from_utf8(value).ok()?)
        }
        _ => return None,
    })
}

type StoredBounds<'a> = (Option<StoredValue<'a>>, Option<StoredValue<'a>>);

fn statistics_bounds(statistics: &Statistics) -> StoredBounds<'_> {
    match statistics {
        Statistics::Boolean(values) => (
            values.min_opt().copied().map(StoredValue::Boolean),
            values.max_opt().copied().map(StoredValue::Boolean),
        ),
        Statistics::Int32(values) => (
            values.min_opt().copied().map(StoredValue::Int32),
            values.max_opt().copied().map(StoredValue::Int32),
        ),
        Statistics::Int64(values) => (
            values.min_opt().copied().map(StoredValue::Int64),
            values.max_opt().copied().map(StoredValue::Int64),
        ),
        Statistics::ByteArray(_) => (
            statistics.min_bytes_opt().map(StoredValue::Bytes),
            statistics.max_bytes_opt().map(StoredValue::Bytes),
        ),
        _ => (None, None),
    }
}

/// Text pages are not judged, so only the scalar indexes are read.
fn page_bounds(index: &ColumnIndexMetaData, page: usize) -> StoredBounds<'_> {
    match index {
        ColumnIndexMetaData::BOOLEAN(values) => (
            values.min_value(page).copied().map(StoredValue::Boolean),
            values.max_value(page).copied().map(StoredValue::Boolean),
        ),
        ColumnIndexMetaData::INT32(values) => (
            values.min_value(page).copied().map(StoredValue::Int32),
            values.max_value(page).copied().map(StoredValue::Int32),
        ),
        ColumnIndexMetaData::INT64(values) => (
            values.min_value(page).copied().map(StoredValue::Int64),
            values.max_value(page).copied().map(StoredValue::Int64),
        ),
        _ => (None, None),
    }
}
