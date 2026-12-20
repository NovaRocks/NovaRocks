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
//! Reversible private MV state over prepared, equal-contribution reductions.

use arrow::array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
use novarocks_functions::{
    AggregateMaintenanceContract, AggregateMaintenanceError, AggregateMaintenanceValue,
    AggregateNumericDelta, AggregateNumericResult, AggregateNumericState,
    AggregateStateInconsistency, ExactSumI128V1, ExactSumI256V1, KernelEvaluationControl,
    KernelFailure,
};

use crate::runtime::task::{ExecutionFailure, ExecutionReason, ExecutionResult};

#[derive(Debug)]
struct StateInconsistent(AggregateStateInconsistency);

impl std::fmt::Display for StateInconsistent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::error::Error for StateInconsistent {}
impl FailureProjection for StateInconsistent {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            ExecutionReason::MvAggregateStateInconsistent.reason(),
        )
    }
}

#[derive(Debug)]
struct InvalidStateLane(&'static str);

impl std::fmt::Display for InvalidStateLane {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.0)
    }
}
impl std::error::Error for InvalidStateLane {}
impl FailureProjection for InvalidStateLane {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            ExecutionReason::AggregateGroupContract.reason(),
        )
    }
}

fn invalid_lane(message: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_domain(InvalidStateLane(message))
}

fn maintenance_failure(error: AggregateMaintenanceError) -> ExecutionFailure {
    match error {
        AggregateMaintenanceError::Inconsistent(cause) => {
            ExecutionFailure::from_domain(StateInconsistent(cause))
        }
        AggregateMaintenanceError::Kernel(cause) => cause.into(),
    }
}

/// T components read from the actual group row, in bound component order.
pub(super) fn read_numeric_state(
    contract: &AggregateMaintenanceContract,
    arrays: &[ArrayRef],
    row: usize,
) -> ExecutionResult<AggregateNumericState> {
    if arrays.len() != contract.components().len() {
        return Err(invalid_lane(
            "aggregate state row has a different component count",
        ));
    }
    for (array, component) in arrays.iter().zip(contract.components()) {
        if array.data_type() != component.value_type.data_type()
            || row >= array.len()
            || array.is_null(row)
        {
            return Err(invalid_lane(
                "aggregate state row differs from its numeric component layout",
            ));
        }
    }
    let count = |ordinal: usize| {
        arrays[ordinal]
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|array| array.value(row))
            .ok_or_else(|| invalid_lane("aggregate state count has a different carrier"))
    };
    let fixed = |ordinal: usize| {
        arrays[ordinal]
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map(|array| array.value(row))
            .ok_or_else(|| invalid_lane("aggregate state wide sum has a different carrier"))
    };
    Ok(match contract.numeric_empty_state()? {
        AggregateNumericState::Count(_) => AggregateNumericState::Count(count(0)?),
        AggregateNumericState::SumI128 { .. } => AggregateNumericState::SumI128 {
            sum: ExactSumI128V1::decode(fixed(0)?.try_into().map_err(|_| {
                invalid_lane("aggregate state wide sum has a different i128 byte width")
            })?),
            non_nulls: count(1)?,
        },
        AggregateNumericState::SumI256 { .. } => AggregateNumericState::SumI256 {
            sum: ExactSumI256V1::decode(fixed(0)?.try_into().map_err(|_| {
                invalid_lane("aggregate state wide sum has a different i256 byte width")
            })?),
            non_nulls: count(1)?,
        },
        AggregateNumericState::Boolean { .. } => AggregateNumericState::Boolean {
            true_count: count(0)?,
            false_count: count(1)?,
        },
    })
}

/// One bounded reversible accumulator. The input is the net weight after
/// exact contribution cancellation for this call by its group.
pub(super) struct NumericMaintenance {
    contract: AggregateMaintenanceContract,
    delta: AggregateNumericDelta,
}

impl NumericMaintenance {
    pub(super) fn try_new(contract: &AggregateMaintenanceContract) -> Result<Self, KernelFailure> {
        Ok(Self {
            contract: contract.clone(),
            delta: contract.numeric_delta()?,
        })
    }

    pub(super) fn add(
        &mut self,
        value: Option<(&ArrayRef, usize)>,
        weight: i64,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        let value = value
            .map(|(array, row)| AggregateMaintenanceValue::try_new(array, row))
            .transpose()?;
        self.delta
            .add(value, weight, control)
            .map_err(maintenance_failure)
    }

    pub(super) fn apply(
        self,
        old: Option<AggregateNumericState>,
        old_rows: i64,
        new_rows: i64,
    ) -> ExecutionResult<AggregateNumericState> {
        let state = match old {
            Some(state) => state,
            None if old_rows == 0 => self.contract.numeric_empty_state()?,
            None => {
                return Err(invalid_lane(
                    "aggregate state row is missing for an existing group",
                ));
            }
        };
        self.delta
            .apply(state, old_rows, new_rows)
            .map_err(maintenance_failure)
    }
}

/// Read and finalize the T row through the original bound call.
pub(super) fn finalize_numeric(
    contract: &AggregateMaintenanceContract,
    state: AggregateNumericState,
    group_rows: i64,
) -> ExecutionResult<AggregateNumericResult> {
    contract
        .finish_numeric(state, group_rows)
        .map_err(maintenance_failure)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NumericStateCell {
    Count(i64),
    WideI128([u8; 16]),
    WideI256([u8; 32]),
}

/// Write exactly the component bytes chosen by the original function owner.
pub(super) fn encode_numeric_state(state: AggregateNumericState) -> [Option<NumericStateCell>; 2] {
    use NumericStateCell::{Count, WideI128, WideI256};
    match state {
        AggregateNumericState::Count(count) => [Some(Count(count)), None],
        AggregateNumericState::SumI128 { sum, non_nulls } => {
            [Some(WideI128(sum.encode())), Some(Count(non_nulls))]
        }
        AggregateNumericState::SumI256 { sum, non_nulls } => {
            [Some(WideI256(sum.encode())), Some(Count(non_nulls))]
        }
        AggregateNumericState::Boolean {
            true_count,
            false_count,
        } => [Some(Count(true_count)), Some(Count(false_count))],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use novarocks_functions::{FunctionArgument, FunctionBindingRequest};
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, DecimalOverflowPolicy, FunctionKind, FunctionValueType,
        PureCompileControl,
    };
    use std::sync::Arc;

    struct Control;

    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("pure numeric maintenance never waits")
        }
    }

    fn sum() -> AggregateMaintenanceContract {
        let args = [FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int64, true),
            constant: None,
        }];
        let binding =
            crate::test_catalogue::installed(&[&crate::test_catalogue::AggregateFunctions])
                .metadata()
                .resolve_bound_trusted(
                    "sum",
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        arguments: &args,
                        logical_argument_count: args.len(),
                        expected_result_type: None,
                    },
                    &Control,
                )
                .unwrap();
        AggregateMaintenanceContract::for_binding(
            &binding,
            false,
            DecimalOverflowPolicy::ReportError,
            None,
        )
        .unwrap()
    }

    #[test]
    fn rpc_numeric_state_round_trips_cold_lanes_and_retracts_original_value() {
        let contract = sum();
        let input: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
        let mut initial = NumericMaintenance::try_new(&contract).unwrap();
        initial.add(Some((&input, 0)), 1, &Control).unwrap();
        initial.add(Some((&input, 1)), 1, &Control).unwrap();
        let state = initial.apply(None, 0, 2).unwrap();
        let [
            Some(NumericStateCell::WideI128(bytes)),
            Some(NumericStateCell::Count(count)),
        ] = encode_numeric_state(state)
        else {
            panic!("expected exact sum and non-null count");
        };
        assert_eq!(bytes, 30i128.to_be_bytes());
        assert_eq!(count, 2);
        let stored = [
            Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes)).unwrap())
                as ArrayRef,
            Arc::new(Int64Array::from(vec![count])),
        ];
        let cold = read_numeric_state(&contract, &stored, 0).unwrap();
        let mut next = NumericMaintenance::try_new(&contract).unwrap();
        next.add(Some((&input, 0)), -1, &Control).unwrap();
        next.add(Some((&input, 2)), 1, &Control).unwrap();
        let state = next.apply(Some(cold), 2, 2).unwrap();
        assert_eq!(
            finalize_numeric(&contract, state, 2).unwrap(),
            AggregateNumericResult::BigInt(Some(50))
        );
    }

    #[test]
    fn numeric_over_retraction_preserves_typed_data_failure() {
        let contract = sum();
        let input: ArrayRef = Arc::new(Int64Array::from(vec![10]));
        let mut next = NumericMaintenance::try_new(&contract).unwrap();
        next.add(Some((&input, 0)), -1, &Control).unwrap();
        let cause = next.apply(None, 0, 0).unwrap_err();
        assert_eq!(
            cause.failure_fact(),
            FailureFact::new(
                FailureClass::Data,
                ExecutionReason::MvAggregateStateInconsistent.reason(),
            )
        );
    }
}
