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

use super::*;

/// Check the durable value read from the original h. Its order proof was
/// made when that value was written; only repaired To groups rerun it.
pub(super) fn check_previous(
    input: ScalarCallInput<'_, '_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let [global, old_rows, previous] = input.arguments() else {
        return Err(invalid(
            "BIGINT AVG repair has a different previous-value binding",
        ));
    };
    let globals = global
        .array()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid("BIGINT AVG repair requires a BOOLEAN global flag"))?;
    let values = previous
        .array()
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| invalid("BIGINT AVG repair requires its previous DOUBLE value"))?;
    let selection = input.selection();
    Layout::array::<f64>(selection.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut result = Float64Builder::with_capacity(selection.len());
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let global_row = global.value_row(ordinal, row);
        let previous_row = previous.value_row(ordinal, row);
        if global_row >= globals.len()
            || globals.is_null(global_row)
            || previous_row >= values.len()
        {
            return Err(invalid(
                "BIGINT AVG repair has an invalid previous-value carrier",
            ));
        }
        let rows = nullable_count_at(old_rows.array(), old_rows.value_row(ordinal, row))?;
        let value = (!values.is_null(previous_row)).then(|| values.value(previous_row));
        if !valid_previous(globals.value(global_row), rows, value) {
            return Err(KernelFailure::from_domain(
                AggregateStateInconsistency::InvalidAverageEvidence,
            ));
        }
        result.append_option(value);
    }
    work.flush()?;
    Ok(Arc::new(result.finish()))
}

fn valid_previous(global: bool, rows: Option<i64>, value: Option<f64>) -> bool {
    match rows {
        None => value.is_none(),
        Some(0) => global && value.is_none(),
        Some(rows) if rows > 0 => value.is_none_or(|value| {
            // The furthest rounded BIGINT operand has magnitude 2^63.
            // Ordinary i64 inputs have no negative-zero term, and their
            // smallest nonzero average is well above the subnormal range.
            value.abs() <= (1_u64 << 63) as f64 && (value != 0.0 || value.to_bits() == 0)
        }),
        Some(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn previous_value_keeps_sql_null_distinct_from_absent_or_empty_group() {
        assert!(valid_previous(false, None, None));
        assert!(valid_previous(true, Some(0), None));
        assert!(valid_previous(false, Some(1), None));
        assert!(valid_previous(false, Some(1), Some((1_u64 << 63) as f64)));
        assert!(valid_previous(false, Some(2), Some(0.0)));
        assert!(!valid_previous(false, Some(2), Some(-0.0)));
        assert!(!valid_previous(false, Some(0), None));
        assert!(!valid_previous(true, Some(0), Some(0.0)));
        assert!(!valid_previous(false, None, Some(0.0)));
        assert!(!valid_previous(false, Some(-1), None));
        for non_value in [f64::INFINITY, f64::NAN, f64::MAX] {
            assert!(!valid_previous(false, Some(1), Some(non_value)));
        }
    }
}
