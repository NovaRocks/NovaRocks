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

/// Select the checked delta state (0) or the exact recomputed state (1).
/// A NULL ignores the ordinary initial group emitted outside a global scope.
pub(super) fn finish(
    input: ScalarCallInput<'_, '_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let [global, touched, repaired, expected, demand, rows] = input.arguments() else {
        return Err(invalid(
            "group repair receipt has a different exact argument layout",
        ));
    };
    let globals = global
        .array()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid("group repair receipt requires a BOOLEAN global flag"))?;
    let selection = input.selection();
    Layout::array::<i64>(selection.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut result = Int64Builder::with_capacity(selection.len());
    for (ordinal, batch_row) in selection.iter().enumerate() {
        work.step()?;
        let global_row = global.value_row(ordinal, batch_row);
        if global_row >= globals.len() || globals.is_null(global_row) {
            return Err(invalid(
                "group repair receipt has a NULL or missing global flag",
            ));
        }
        let required =
            |arg: EvaluatedArgument<'_>| count_at(arg.array(), arg.value_row(ordinal, batch_row));
        let optional = |arg: EvaluatedArgument<'_>| {
            nullable_count_at(arg.array(), arg.value_row(ordinal, batch_row))
        };
        let receipt = RepairRows {
            global: globals.value(global_row),
            touched_count: required(*touched)?,
            repaired_count: required(*repaired)?,
            expected_rows: optional(*expected)?,
            needs_repair: optional(*demand)?,
            repaired_rows: optional(*rows)?,
        };
        result.append_option(settle(receipt).map_err(KernelFailure::from_domain)?);
    }
    work.flush()?;
    Ok(Arc::new(result.finish()))
}

#[derive(Clone, Copy, Debug)]
struct RepairRows {
    global: bool,
    touched_count: i64,
    repaired_count: i64,
    expected_rows: Option<i64>,
    needs_repair: Option<i64>,
    repaired_rows: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RepairRowsFailure {
    InvalidReceipt,
    UnexpectedGroup,
    MissingGroup,
    MismatchingRows,
}

impl std::fmt::Display for RepairRowsFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidReceipt => "aggregate repair has an inconsistent group receipt",
            Self::UnexpectedGroup => "aggregate repair returned a group outside its scope",
            Self::MissingGroup => "aggregate repair omitted a required group",
            Self::MismatchingRows => "aggregate repair contradicted the checked group cardinality",
        })
    }
}

impl std::error::Error for RepairRowsFailure {}

impl novarocks_failure_contract::FailureProjection for RepairRowsFailure {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        use novarocks_failure_contract::{FailureClass, FailureFact};
        FailureFact::new(
            FailureClass::Invariant,
            crate::aggregate_maintenance::MV_AGGREGATE_STATE_INCONSISTENT,
        )
    }
}

impl novarocks_failure_contract::OuterFailureProjection for RepairRowsFailure {}

fn settle(receipt: RepairRows) -> Result<Option<i64>, RepairRowsFailure> {
    use RepairRowsFailure::*;
    let repaired = match (receipt.repaired_count, receipt.repaired_rows) {
        (0, None) => None,
        (1, Some(rows)) if rows > 0 || (rows == 0 && receipt.global) => Some(rows),
        _ => return Err(InvalidReceipt),
    };
    let (expected, needs_repair) = match (
        receipt.touched_count,
        receipt.expected_rows,
        receipt.needs_repair,
    ) {
        (0, None, None) if receipt.global && repaired == Some(0) => return Ok(None),
        (0, None, None) => return Err(UnexpectedGroup),
        (1, Some(rows), Some(flag @ (0 | 1))) if rows >= 0 => (rows, flag == 1),
        _ => return Err(InvalidReceipt),
    };
    if !needs_repair {
        return if repaired.is_none() || (receipt.global && repaired == Some(0)) {
            Ok(Some(0))
        } else {
            Err(UnexpectedGroup)
        };
    }
    match repaired {
        Some(rows) if rows == expected => Ok(Some(1)),
        Some(_) => Err(MismatchingRows),
        None if expected == 0 && !receipt.global => Ok(Some(0)),
        None => Err(MissingGroup),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOUCHED: RepairRows = RepairRows {
        global: false,
        touched_count: 1,
        repaired_count: 1,
        expected_rows: Some(2),
        needs_repair: Some(1),
        repaired_rows: Some(2),
    };

    #[test]
    fn exact_repair_receipt_checks_multiplicity_and_cardinality() {
        assert_eq!(settle(TOUCHED), Ok(Some(1)));
        assert_eq!(
            settle(RepairRows {
                repaired_rows: Some(3),
                ..TOUCHED
            }),
            Err(RepairRowsFailure::MismatchingRows)
        );
        assert_eq!(
            settle(RepairRows {
                repaired_count: 0,
                repaired_rows: None,
                ..TOUCHED
            }),
            Err(RepairRowsFailure::MissingGroup)
        );
        assert_eq!(
            settle(RepairRows {
                repaired_count: 0,
                repaired_rows: None,
                expected_rows: Some(0),
                ..TOUCHED
            }),
            Ok(Some(0))
        );
        assert_eq!(
            settle(RepairRows {
                touched_count: 2,
                ..TOUCHED
            }),
            Err(RepairRowsFailure::InvalidReceipt)
        );
        assert_eq!(
            settle(RepairRows {
                needs_repair: Some(0),
                ..TOUCHED
            }),
            Err(RepairRowsFailure::UnexpectedGroup)
        );
    }

    #[test]
    fn global_initial_receipt_distinguishes_a_real_empty_repair() {
        let synthetic = RepairRows {
            global: true,
            touched_count: 0,
            repaired_count: 1,
            expected_rows: None,
            needs_repair: None,
            repaired_rows: Some(0),
        };
        assert_eq!(settle(synthetic), Ok(None));
        assert_eq!(
            settle(RepairRows {
                global: true,
                expected_rows: Some(0),
                repaired_rows: Some(0),
                ..TOUCHED
            }),
            Ok(Some(1))
        );
        assert_eq!(
            settle(RepairRows {
                global: true,
                needs_repair: Some(0),
                repaired_rows: Some(0),
                ..TOUCHED
            }),
            Ok(Some(0))
        );
    }
}
