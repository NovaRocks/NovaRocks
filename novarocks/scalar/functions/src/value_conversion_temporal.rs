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

use crate::kernel_control::{internal, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::temporal_cast::{Pair, Type};
use crate::temporal_output::TemporalOutputBuilder;
use crate::temporal_value::{LiteralError, TemporalTextFormat, format};
use crate::{EvaluatedArgument, KernelFailure, RowDataError, Selection};
use arrow_array::{Array, ArrayRef};
use novarocks_scalar_types::{FunctionValueType, TemporalType};
use novarocks_value_arrays::decode::PreparedTemporalArray;
/// A same-family precision increase changes no temporal value, even when
/// the exact result declaration uses a different Arrow carrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LosslessTemporalWiden {
    source: TemporalType,
    target: TemporalType,
}

impl LosslessTemporalWiden {
    pub(crate) fn bind(source: &FunctionValueType, target: &FunctionValueType) -> Option<Self> {
        let source = source.value_type().temporal()?;
        let target = target.value_type().temporal()?;
        source
            .is_lossless_widening_to(target)
            .then_some(Self { source, target })
    }

    pub(crate) fn evaluate(
        self,
        argument: EvaluatedArgument<'_>,
        selection: Selection<'_>,
        nullable: bool,
        inherited: &[RowDataError],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let source = PreparedTemporalArray::bind(self.source, argument.array().as_ref(), nullable)
            .map_err(|_| invalid("temporal cast input differs from its frozen source"))?;
        work.flush()?;
        let mut output = TemporalOutputBuilder::new(Type::Temporal(self.target), selection.len())?;
        work.flush()?;
        let mut inherited = inherited.iter().peekable();
        for (ordinal, logical_row) in selection.iter().enumerate() {
            work.step()?;
            if inherited
                .next_if(|error| error.selected_ordinal() == ordinal)
                .is_some()
            {
                output.null();
                continue;
            }
            let row = argument.value_row(ordinal, logical_row);
            let value = source
                .value(row)
                .map_err(|_| invalid("temporal cast encountered an invalid frozen carrier"))?;
            match value {
                Some(value) => output.temporal(self.target, value)?,
                None => output.null(),
            }
        }
        if inherited.next().is_some() {
            return Err(invalid(
                "temporal widening journal exceeds its selected domain",
            ));
        }
        work.flush()?;
        let output = output.finish();
        work.flush()?;
        Ok(output)
    }
}

/// The original dependency-free temporal-to-VARCHAR conversion, available
/// to collection calls which consume individual elements.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TemporalTextCast(Type);

impl TemporalTextCast {
    pub(crate) fn bind(source: &FunctionValueType, target: &FunctionValueType) -> Option<Self> {
        let pair = Pair::bind(source, target)?;
        (pair.target == Type::Text && pair.source.temporal().is_some()).then_some(Self(pair.source))
    }

    pub(crate) fn evaluate(
        self,
        array: &dyn Array,
        row: usize,
        nullable: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<String>, KernelFailure> {
        let ty = self
            .0
            .temporal()
            .ok_or_else(|| invalid("text source has no temporal declaration"))?;
        let source = PreparedTemporalArray::bind(ty, array, nullable)
            .map_err(|_| invalid("temporal cast input differs from its frozen source"))?;
        let Some(value) = source
            .value(row)
            .map_err(|_| invalid("temporal cast encountered an invalid frozen carrier"))?
        else {
            return Ok(None);
        };
        format_cast_text(ty, value, work).map(Some)
    }
}

// A single canonical temporal rendering includes fixed-width calendar/time,
// fraction, offset and an installed IANA zone name.
pub(super) const TEMPORAL_CAST_TEXT_SCRATCH: usize = 512;

fn format_cast_text(
    ty: novarocks_scalar_types::TemporalType,
    value: novarocks_scalar_types::TemporalValue,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<String, KernelFailure> {
    let mut text = String::new();
    work.flush()?;
    format(&mut text, ty, value, TemporalTextFormat::Cast)
        .map_err(|_| internal("validated temporal value failed text projection"))?;
    Ok(text)
}

#[derive(Debug)]
pub struct CastFailure(pub LiteralError);

impl std::fmt::Display for CastFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "Cannot cast temporal value: {}", self.0)
    }
}

impl std::error::Error for CastFailure {}

impl novarocks_failure_types::FailureProjection for CastFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact};
        use novarocks_function_types::kernel_failure::{
            INVALID_CAST_ARGUMENT, NUMERIC_OUT_OF_RANGE,
        };
        let reason = match self.0 {
            LiteralError::DateMidnightOverflow | LiteralError::IntervalRange => {
                NUMERIC_OUT_OF_RANGE
            }
            _ => INVALID_CAST_ARGUMENT,
        };
        FailureFact::new(FailureClass::Data, reason)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal_cast::{Facts, Input};
    use novarocks_failure_types::FailureProjection;
    use novarocks_function_types::kernel_failure::{INVALID_CAST_ARGUMENT, NUMERIC_OUT_OF_RANGE};
    use novarocks_scalar_types::{TemporalPrecision, TimeZoneKey};

    // Observe the precise step and target before the error is projected to a row.
    #[test]
    fn midnight_overflow_is_numeric_only_for_a_local_timestamp() {
        let facts = Facts {
            locale: None,
            zone: Some(TimeZoneKey::UTC),
            start: None,
        };
        for precision in [
            TemporalPrecision::WHOLE_SECONDS,
            TemporalPrecision::PICOSECONDS,
        ] {
            for (ty, cause, reason) in [
                (
                    TemporalType::Timestamp(precision),
                    LiteralError::DateMidnightOverflow,
                    NUMERIC_OUT_OF_RANGE,
                ),
                (
                    TemporalType::TimestampWithTimeZone(precision),
                    LiteralError::Range,
                    INVALID_CAST_ARGUMENT,
                ),
            ] {
                let pair = Pair::bind_types(Type::Date, Type::Temporal(ty)).unwrap();
                assert!(pair.convert(Input::Date(0), facts).is_ok());
                for days in [i32::MIN, i32::MAX] {
                    let error = pair.convert(Input::Date(days), facts).unwrap_err();
                    assert_eq!(error, cause);
                    assert_eq!(CastFailure(error).failure_fact().reason(), reason);
                }
                let text = Pair::bind_types(Type::Text, Type::Temporal(ty)).unwrap();
                let error = text.convert(Input::Text("invalid"), facts).unwrap_err();
                assert_eq!(
                    CastFailure(error).failure_fact().reason(),
                    INVALID_CAST_ARGUMENT
                );
            }
        }
    }
}
