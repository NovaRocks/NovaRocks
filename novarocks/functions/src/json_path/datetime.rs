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

//! Trino SQL/JSON datetime values and prepared format templates.

mod template;
mod value;

#[cfg(test)]
mod tests;

use std::cmp::Ordering;

use arrow_schema::DataType;
use novarocks_type_contract::{
    CompileCheckpoints, FunctionValueType, TemporalType, TemporalValue, ValueKind, ValueLayout,
    ValueTypeRef, ValueTypeStorageLifetime,
};

use crate::KernelFailure;
use crate::datetime_value::parse_trino_date32_untrimmed_observed;
use crate::json_value::{JsonWork, Scalar};
use crate::temporal_cast::{Dependencies, Facts, Input, Output, Pair, Type};
use crate::temporal_value::{
    LiteralError, parse_time_literal_observed, parse_timestamp_literal_observed,
};

use super::PathAuthorError;
pub(super) use template::PreparedDatetimeTemplate;

#[derive(Clone, Copy)]
enum DateKind {
    Date,
    Temporal(TemporalType),
}

impl DateKind {
    fn value_type(self) -> FunctionValueType {
        let Self::Temporal(temporal) = self else {
            return FunctionValueType::new(DataType::Date32, false);
        };
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(ValueKind::Temporal(temporal), false, storage.clone())
            .expect("valid temporal type");
        let layout = ValueLayout::try_from_normalized_arrow(temporal.carrier(), storage)
            .expect("valid temporal carrier");
        FunctionValueType::try_from_value(value, layout).expect("valid temporal declaration")
    }
}

pub(super) fn resolve_type(
    source: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, PathAuthorError> {
    Ok(template::scan(source, |_, _| Ok(()), work)?.value_type())
}

pub(super) fn evaluate<'a>(
    text: &str,
    work: &mut impl JsonWork,
) -> Result<Option<Scalar<'a>>, KernelFailure> {
    // The 484 path overload uses presence of a literal space before testing
    // for a colon. ASCII tab by itself never selects the timestamp parser.
    let mut timestamp = false;
    let mut time = false;
    for byte in text.bytes() {
        work.step()?;
        if byte == b' ' {
            timestamp = true;
            break;
        }
        time |= byte == b':';
    }
    if timestamp || time {
        let step = || work.step().map_err(TemporalTextError::Host);
        let result = if timestamp {
            parse_timestamp_literal_observed(text, step)
        } else {
            parse_time_literal_observed(text, step)
        };
        return match result {
            Ok(value) => Ok(Some(Scalar::Temporal {
                ty: value.ty,
                value: value.value,
            })),
            Err(TemporalTextError::Invalid) => Ok(None),
            Err(TemporalTextError::Host(error)) => Err(error),
        };
    }

    Ok(parse_trino_date32_untrimmed_observed(text, |_| work.step())?.map(Scalar::Date))
}

enum TemporalTextError {
    Invalid,
    Host(KernelFailure),
}

impl From<LiteralError> for TemporalTextError {
    fn from(_: LiteralError) -> Self {
        Self::Invalid
    }
}

pub(super) fn compare_temporal(
    left_type: TemporalType,
    left: TemporalValue,
    right_type: TemporalType,
    right: TemporalValue,
) -> Option<Ordering> {
    if std::mem::discriminant(&left) != std::mem::discriminant(&right) {
        return None;
    }
    Some(
        left.relation_key(left_type)
            .ok()?
            .cmp(&right.relation_key(right_type).ok()?),
    )
}

pub(super) fn compare(left: Scalar<'_>, right: Scalar<'_>, facts: Facts) -> Option<Ordering> {
    match (left, right) {
        (Scalar::Date(left), Scalar::Date(right)) => Some(left.cmp(&right)),
        (Scalar::Date(days), Scalar::Temporal { ty, value }) => {
            compare_date(days, ty, value, facts)
        }
        (Scalar::Temporal { ty, value }, Scalar::Date(days)) => {
            compare_date(days, ty, value, facts).map(Ordering::reverse)
        }
        (Scalar::Temporal { ty: lt, value: lv }, Scalar::Temporal { ty: rt, value: rv }) => {
            let common = lt.common_type(rt)?;
            let left = promote(lt, lv, common, facts)?;
            let right = promote(rt, rv, common, facts)?;
            compare_temporal(common, left, common, right)
        }
        _ => None,
    }
}

fn compare_date(
    day: i32,
    ty: TemporalType,
    other: TemporalValue,
    facts: Facts,
) -> Option<Ordering> {
    let dependencies = match ty {
        TemporalType::Timestamp(_) => Dependencies::None,
        TemporalType::TimestampWithTimeZone(_) => Dependencies::Zone,
        _ => return None,
    };
    let pair = Pair {
        source: Type::Date,
        target: Type::Temporal(ty),
        dependencies,
    };
    let Output::Temporal(date) = pair.convert(Input::Date(day), facts).ok()? else {
        unreachable!("temporal comparison target");
    };
    compare_temporal(ty, date, ty, other)
}

fn promote(
    source: TemporalType,
    value: TemporalValue,
    common: TemporalType,
    facts: Facts,
) -> Option<TemporalValue> {
    if source.is_lossless_widening_to(common) || source == common {
        return Some(value);
    }
    let dependencies = match (source, common) {
        (TemporalType::Time(_), TemporalType::TimeWithTimeZone(_)) => Dependencies::Clock,
        (TemporalType::Timestamp(_), TemporalType::TimestampWithTimeZone(_)) => Dependencies::Zone,
        _ => Dependencies::None,
    };
    let pair = Pair {
        source: Type::Temporal(source),
        target: Type::Temporal(common),
        dependencies,
    };
    let Output::Temporal(value) = pair.convert(Input::Temporal(value), facts).ok()? else {
        unreachable!("temporal comparison target");
    };
    Some(value)
}
