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

use super::{
    AggregateMaintenanceAdmission, AggregateMaintenanceContract, AggregateMaintenanceError,
    AggregateMaintenanceValue, AggregateReproducibility, AggregateStateInconsistency,
    DecimalAverageReproducibilityUnproven, Operation,
};
use crate::{
    KernelEvaluationControl, KernelFailure,
    builtin::{
        aggregate_basic::{BasicValue, Decimal128AverageRounding, read_basic_value},
        aggregate_sum::{self as sum_owner, Contribution, SumDomain},
    },
    kernel_control::{internal, invalid},
};
use arrow_buffer::i256;
use arrow_schema::DataType;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExactSumI128V1(i128);

impl ExactSumI128V1 {
    pub const fn decode(bytes: [u8; 16]) -> Self {
        Self(i128::from_be_bytes(bytes))
    }

    pub const fn encode(self) -> [u8; 16] {
        self.0.to_be_bytes()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExactSumI256V1(i256);

impl ExactSumI256V1 {
    pub const fn decode(bytes: [u8; 32]) -> Self {
        Self(i256::from_be_bytes(bytes))
    }

    pub const fn encode(self) -> [u8; 32] {
        self.0.to_be_bytes()
    }
}

/// The state row's independently typed numeric columns, in layout order.
/// The contract validates recovered counts against the old group row count
/// before using them and never interprets a different operation's columns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateNumericState {
    Count(i64),
    SumI128 { sum: ExactSumI128V1, non_nulls: i64 },
    SumI256 { sum: ExactSumI256V1, non_nulls: i64 },
    Boolean { true_count: i64, false_count: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateNumericResult {
    Count(i64),
    BigInt(Option<i64>),
    LargeInt(Option<[u8; 16]>),
    Decimal128(Option<i128>),
    Boolean(Option<bool>),
}

#[derive(Clone, Copy, Debug, Default)]
struct Multiplicity {
    inserted: i64,
    retracted: i64,
}

impl Multiplicity {
    fn checked(inserted: i64, retracted: i64) -> Result<Self, AggregateMaintenanceError> {
        if inserted < 0 || retracted < 0 {
            return Err(AggregateStateInconsistency::DeltaCountOverflow.into());
        }
        Ok(Self {
            inserted,
            retracted,
        })
    }

    fn for_weight(weight: i64) -> Result<Self, AggregateMaintenanceError> {
        Ok(if weight < 0 {
            Self {
                inserted: 0,
                retracted: weight
                    .checked_neg()
                    .ok_or(AggregateStateInconsistency::DeltaCountOverflow)?,
            }
        } else {
            Self {
                inserted: weight,
                retracted: 0,
            }
        })
    }

    fn merge(self, other: Self) -> Result<Self, AggregateMaintenanceError> {
        let add_counts = |left: i64, right: i64| {
            left.checked_add(right)
                .ok_or(AggregateStateInconsistency::DeltaCountOverflow)
        };
        Ok(Self {
            inserted: add_counts(self.inserted, other.inserted)?,
            retracted: add_counts(self.retracted, other.retracted)?,
        })
    }

    fn apply(
        self,
        old: i64,
        old_rows: i64,
        new_rows: i64,
    ) -> Result<i64, AggregateMaintenanceError> {
        if !(0..=old_rows).contains(&old) {
            return Err(AggregateStateInconsistency::InvalidOldCount {
                count: old,
                group_rows: old_rows,
            }
            .into());
        }
        if self.retracted > old {
            return Err(AggregateStateInconsistency::ExcessRetraction {
                required: self.retracted,
                available: old,
            }
            .into());
        }
        let count = i128::from(old - self.retracted) + i128::from(self.inserted);
        if count > i128::from(new_rows) {
            return Err(AggregateStateInconsistency::InvalidNewCount {
                count,
                group_rows: new_rows,
            }
            .into());
        }
        Ok(count as i64)
    }
}

#[derive(Clone, Copy, Debug)]
enum Delta {
    Count(Multiplicity),
    SumI128(i128, Multiplicity),
    SumI256(i256, Multiplicity),
    Boolean {
        true_count: Multiplicity,
        false_count: Multiplicity,
    },
}

impl Delta {
    fn merge(self, other: Self) -> Result<Self, AggregateMaintenanceError> {
        let overflow = || internal("aggregate numeric delta exceeds its exact representation");
        Ok(match (self, other) {
            (Self::Count(left), Self::Count(right)) => Self::Count(left.merge(right)?),
            (Self::SumI128(a, left), Self::SumI128(b, right)) => {
                Self::SumI128(a.checked_add(b).ok_or_else(overflow)?, left.merge(right)?)
            }
            (Self::SumI256(a, left), Self::SumI256(b, right)) => {
                Self::SumI256(a.checked_add(b).ok_or_else(overflow)?, left.merge(right)?)
            }
            (
                Self::Boolean {
                    true_count: left_true,
                    false_count: left_false,
                },
                Self::Boolean {
                    true_count: right_true,
                    false_count: right_false,
                },
            ) => Self::Boolean {
                true_count: left_true.merge(right_true)?,
                false_count: left_false.merge(right_false)?,
            },
            _ => {
                return Err(invalid("aggregate numeric delta has a different state domain").into());
            }
        })
    }
}

/// Exact signed SUM components with independent insertion and retraction
/// multiplicities. This is the transient exchange layout, not a T row.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PersistedSumDelta {
    Narrow(ExactSumI128V1, i64, i64),
    Wide(ExactSumI256V1, i64, i64),
}

pub(crate) fn apply_group_count_transition(
    old_rows: i64,
    inserted: i64,
    retracted: i64,
) -> Result<i64, AggregateMaintenanceError> {
    super::validate_group_counts(old_rows, 0)?;
    Multiplicity::checked(inserted, retracted)?.apply(old_rows, old_rows, i64::MAX)
}

pub(crate) fn apply_count_transition(
    old_count: i64,
    old_rows: i64,
    inserted: i64,
    retracted: i64,
    new_rows: i64,
) -> Result<i64, AggregateMaintenanceError> {
    super::validate_group_counts(old_rows, new_rows)?;
    Multiplicity::checked(inserted, retracted)?.apply(old_count, old_rows, new_rows)
}

pub(crate) fn apply_boolean_transition(
    old_counts: [i64; 2],
    old_rows: i64,
    inserted: [i64; 2],
    retracted: [i64; 2],
    new_rows: i64,
) -> Result<[i64; 2], AggregateMaintenanceError> {
    super::validate_group_counts(old_rows, new_rows)?;
    apply_boolean_counts(
        old_counts,
        [
            Multiplicity::checked(inserted[0], retracted[0])?,
            Multiplicity::checked(inserted[1], retracted[1])?,
        ],
        old_rows,
        new_rows,
    )
}

fn apply_boolean_counts(
    [old_true, old_false]: [i64; 2],
    [true_changes, false_changes]: [Multiplicity; 2],
    old_rows: i64,
    new_rows: i64,
) -> Result<[i64; 2], AggregateMaintenanceError> {
    let new_true = true_changes.apply(old_true, old_rows, new_rows)?;
    let new_false = false_changes.apply(old_false, old_rows, new_rows)?;
    let old_total = i128::from(old_true) + i128::from(old_false);
    let new_total = i128::from(new_true) + i128::from(new_false);
    if old_total > i128::from(old_rows) || new_total > i128::from(new_rows) {
        return Err(AggregateStateInconsistency::InvalidBooleanCounts.into());
    }
    Ok([new_true, new_false])
}

/// A bounded reduction of net contributions for one exact aggregate call.
/// The caller groups and cancels equal contributions before feeding them here.
/// It can combine reductions from disjoint contributions in any order.
#[derive(Clone, Debug)]
pub struct AggregateNumericDelta {
    contract: AggregateMaintenanceContract,
    delta: Delta,
}

impl AggregateMaintenanceContract {
    pub fn numeric_empty_state(&self) -> Result<AggregateNumericState, KernelFailure> {
        Ok(match self.0.operation {
            Operation::Count { .. } => AggregateNumericState::Count(0),
            Operation::IntegerSum => AggregateNumericState::SumI128 {
                sum: ExactSumI128V1::default(),
                non_nulls: 0,
            },
            Operation::LargeIntSum
            | Operation::DecimalSum { .. }
            | Operation::DecimalAverage { .. } => AggregateNumericState::SumI256 {
                sum: ExactSumI256V1::default(),
                non_nulls: 0,
            },
            Operation::Boolean { .. } => AggregateNumericState::Boolean {
                true_count: 0,
                false_count: 0,
            },
            _ => return Err(invalid("aggregate has no numeric maintenance state")),
        })
    }

    pub fn numeric_delta(&self) -> Result<AggregateNumericDelta, KernelFailure> {
        let multiplicity = Multiplicity::default();
        let delta = match self.numeric_empty_state()? {
            AggregateNumericState::Count(_) => Delta::Count(multiplicity),
            AggregateNumericState::SumI128 { .. } => Delta::SumI128(0, multiplicity),
            AggregateNumericState::SumI256 { .. } => Delta::SumI256(i256::ZERO, multiplicity),
            AggregateNumericState::Boolean { .. } => Delta::Boolean {
                true_count: multiplicity,
                false_count: multiplicity,
            },
        };
        Ok(AggregateNumericDelta {
            contract: self.clone(),
            delta,
        })
    }

    /// Check the ordinary DECIMAL accumulator over every possible subset
    /// and merge of a complete group, including its final rescale.
    pub(crate) fn require_complete_numeric_reproducibility(
        &self,
        state: AggregateNumericState,
    ) -> Result<(), KernelFailure> {
        if self.admission()
            != AggregateMaintenanceAdmission::RequiresReproducibility(
                AggregateReproducibility::DecimalAverageOrdinarySum,
            )
        {
            return Ok(());
        }
        let AggregateNumericState::SumI256 { non_nulls, .. } = state else {
            return Err(invalid(
                "MV DECIMAL AVG proof lost its exact non-null count",
            ));
        };
        if !self.decimal_average_group_count_is_exact(non_nulls) {
            return Err(KernelFailure::from_domain(
                DecimalAverageReproducibilityUnproven { non_nulls },
            ));
        }
        Ok(())
    }

    pub fn finish_numeric(
        &self,
        state: AggregateNumericState,
        group_rows: i64,
    ) -> Result<AggregateNumericResult, AggregateMaintenanceError> {
        let state = self.numeric_delta()?.apply(state, group_rows, group_rows)?;
        self.require_complete_numeric_reproducibility(state)?;
        Ok(match (self.0.operation, state) {
            (Operation::Count { .. }, AggregateNumericState::Count(value)) => {
                AggregateNumericResult::Count(value)
            }
            (Operation::IntegerSum, AggregateNumericState::SumI128 { sum, non_nulls }) => {
                AggregateNumericResult::BigInt(
                    (non_nulls != 0)
                        .then(|| sum_owner::finish_bigint(sum.0))
                        .transpose()?,
                )
            }
            (Operation::LargeIntSum, AggregateNumericState::SumI256 { sum, non_nulls }) => {
                AggregateNumericResult::LargeInt(
                    (non_nulls != 0)
                        .then(|| sum_owner::finish_largeint(sum.0))
                        .transpose()?,
                )
            }
            (Operation::DecimalSum { .. }, AggregateNumericState::SumI256 { sum, non_nulls }) => {
                let value = if non_nulls == 0 {
                    None
                } else {
                    sum_owner::finish_decimal(sum.0, self.0.overflow)?
                };
                AggregateNumericResult::Decimal128(value)
            }
            (
                Operation::DecimalAverage {
                    input_scale,
                    output_scale,
                },
                AggregateNumericState::SumI256 { sum, non_nulls },
            ) => {
                let value = if non_nulls == 0 {
                    None
                } else {
                    let sum = sum
                        .0
                        .to_i128()
                        .ok_or(AggregateStateInconsistency::OrdinaryAverageSumOutOfRange)?;
                    Some(
                        Decimal128AverageRounding::new(input_scale, output_scale)?
                            .finish(sum, non_nulls)?,
                    )
                };
                AggregateNumericResult::Decimal128(value)
            }
            (
                Operation::Boolean { any },
                AggregateNumericState::Boolean {
                    true_count,
                    false_count,
                },
            ) => AggregateNumericResult::Boolean((true_count != 0 || false_count != 0).then_some(
                if any {
                    true_count != 0
                } else {
                    false_count == 0
                },
            )),
            _ => {
                return Err(
                    internal("numeric maintenance state no longer matches its operation").into(),
                );
            }
        })
    }
}

impl AggregateNumericDelta {
    pub fn add(
        &mut self,
        input: Option<AggregateMaintenanceValue<'_>>,
        weight: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        super::observed(control, |work| {
            let input = self.contract.checked_input(input)?;
            if weight == 0
                || (input.is_none()
                    && !matches!(
                        self.contract.0.operation,
                        Operation::Count { all_rows: true }
                    ))
            {
                return Ok(self.delta);
            }
            let multiplicity = Multiplicity::for_weight(weight)?;
            let contribution = match self.delta {
                Delta::Count(_) => Delta::Count(multiplicity),
                Delta::SumI128(..) => {
                    let value = input.expect("numeric sum requires its selected argument");
                    let Some(Contribution::Narrow(number)) = sum_owner::read_input(
                        SumDomain::Integer,
                        value.array.as_ref(),
                        value.row,
                        work,
                    )?
                    else {
                        return Err(
                            internal("integer SUM did not read its exact contribution").into()
                        );
                    };
                    Delta::SumI128(number * i128::from(weight), multiplicity)
                }
                Delta::SumI256(..) => {
                    let domain = match self.contract.0.operation {
                        Operation::LargeIntSum => SumDomain::LargeInt,
                        _ => SumDomain::Decimal,
                    };
                    let value = input.expect("wide numeric sum requires its selected argument");
                    let Some(Contribution::Wide(number)) =
                        sum_owner::read_input(domain, value.array.as_ref(), value.row, work)?
                    else {
                        return Err(internal("wide SUM did not read its exact contribution").into());
                    };
                    let weighted = number
                        .checked_mul(i256::from_i128(i128::from(weight)))
                        .ok_or_else(|| {
                            internal("aggregate weighted value exceeds its exact representation")
                        })?;
                    Delta::SumI256(weighted, multiplicity)
                }
                Delta::Boolean { .. } => {
                    let value = input.expect("boolean fold requires its selected argument");
                    let Some(BasicValue::Boolean(value)) =
                        read_basic_value(value.array.as_ref(), value.row, work)?
                    else {
                        return Err(internal(
                            "boolean fold did not read its selected contribution",
                        )
                        .into());
                    };
                    Delta::Boolean {
                        true_count: if value {
                            multiplicity
                        } else {
                            Multiplicity::default()
                        },
                        false_count: if value {
                            Multiplicity::default()
                        } else {
                            multiplicity
                        },
                    }
                }
            };
            self.delta.merge(contribution)
        })
        .map(|delta| {
            self.delta = delta;
        })
    }

    pub fn merge(&mut self, other: Self) -> Result<(), AggregateMaintenanceError> {
        if self.contract != other.contract {
            return Err(
                invalid("aggregate numeric deltas use different maintenance contracts").into(),
            );
        }
        self.delta = self.delta.merge(other.delta)?;
        Ok(())
    }

    /// Consume one checked positive partial from the exact builder exchange.
    pub(crate) fn merge_positive_state(
        &mut self,
        state: AggregateNumericState,
        group_rows: i64,
    ) -> Result<(), AggregateMaintenanceError> {
        let state = self
            .contract
            .numeric_delta()?
            .apply(state, group_rows, group_rows)?;
        let inserted = |count| Multiplicity {
            inserted: count,
            retracted: 0,
        };
        let incoming = match state {
            AggregateNumericState::Count(count) => Delta::Count(inserted(count)),
            AggregateNumericState::SumI128 { sum, non_nulls } => {
                Delta::SumI128(sum.0, inserted(non_nulls))
            }
            AggregateNumericState::SumI256 { sum, non_nulls } => {
                Delta::SumI256(sum.0, inserted(non_nulls))
            }
            AggregateNumericState::Boolean {
                true_count,
                false_count,
            } => Delta::Boolean {
                true_count: inserted(true_count),
                false_count: inserted(false_count),
            },
        };
        self.delta = self.delta.merge(incoming)?;
        Ok(())
    }

    pub(crate) fn sum_delta_components(&self) -> Result<PersistedSumDelta, KernelFailure> {
        Ok(match self.delta {
            Delta::SumI128(sum, counts) => {
                PersistedSumDelta::Narrow(ExactSumI128V1(sum), counts.inserted, counts.retracted)
            }
            Delta::SumI256(sum, counts) => {
                PersistedSumDelta::Wide(ExactSumI256V1(sum), counts.inserted, counts.retracted)
            }
            _ => return Err(invalid("MV delta has no exact SUM components")),
        })
    }

    pub(crate) fn merge_sum_delta(
        &mut self,
        components: PersistedSumDelta,
    ) -> Result<(), AggregateMaintenanceError> {
        let (value, counts, delta) = match components {
            PersistedSumDelta::Narrow(sum, inserted, retracted) => {
                let counts = Multiplicity::checked(inserted, retracted)?;
                (
                    i256::from_i128(sum.0),
                    counts,
                    Delta::SumI128(sum.0, counts),
                )
            }
            PersistedSumDelta::Wide(sum, inserted, retracted) => {
                let counts = Multiplicity::checked(inserted, retracted)?;
                (sum.0, counts, Delta::SumI256(sum.0, counts))
            }
        };
        let (lower, upper) = self.contract.sum_input_bounds()?;
        let added = i256::from_i128(i128::from(counts.inserted));
        let removed = i256::from_i128(i128::from(counts.retracted));
        if value < lower * added - upper * removed || value > upper * added - lower * removed {
            return Err(AggregateStateInconsistency::ImpossibleExactSum.into());
        }
        self.delta = self.delta.merge(delta)?;
        Ok(())
    }

    pub fn apply(
        self,
        old: AggregateNumericState,
        old_rows: i64,
        new_rows: i64,
    ) -> Result<AggregateNumericState, AggregateMaintenanceError> {
        super::validate_group_counts(old_rows, new_rows)?;
        let overflow = || internal("maintenance sum exceeds its exact representation");
        Ok(match (self.delta, old) {
            (Delta::Count(changes), AggregateNumericState::Count(count)) => {
                let next = changes.apply(count, old_rows, new_rows)?;
                if matches!(
                    self.contract.0.operation,
                    Operation::Count { all_rows: true }
                ) {
                    validate_full_count(count, old_rows)?;
                    validate_full_count(next, new_rows)?;
                }
                AggregateNumericState::Count(next)
            }
            (Delta::SumI128(value, changes), AggregateNumericState::SumI128 { sum, non_nulls }) => {
                let next = changes.apply(non_nulls, old_rows, new_rows)?;
                self.contract
                    .validate_sum(i256::from_i128(sum.0), non_nulls)?;
                let new_sum = sum.0.checked_add(value).ok_or_else(overflow)?;
                self.contract.validate_sum(i256::from_i128(new_sum), next)?;
                AggregateNumericState::SumI128 {
                    sum: ExactSumI128V1(new_sum),
                    non_nulls: next,
                }
            }
            (Delta::SumI256(value, changes), AggregateNumericState::SumI256 { sum, non_nulls }) => {
                let next = changes.apply(non_nulls, old_rows, new_rows)?;
                self.contract.validate_sum(sum.0, non_nulls)?;
                let new_sum = sum.0.checked_add(value).ok_or_else(overflow)?;
                self.contract.validate_sum(new_sum, next)?;
                AggregateNumericState::SumI256 {
                    sum: ExactSumI256V1(new_sum),
                    non_nulls: next,
                }
            }
            (
                Delta::Boolean {
                    true_count: true_changes,
                    false_count: false_changes,
                },
                AggregateNumericState::Boolean {
                    true_count,
                    false_count,
                },
            ) => {
                let [new_true, new_false] = apply_boolean_counts(
                    [true_count, false_count],
                    [true_changes, false_changes],
                    old_rows,
                    new_rows,
                )?;
                AggregateNumericState::Boolean {
                    true_count: new_true,
                    false_count: new_false,
                }
            }
            _ => {
                return Err(invalid("aggregate numeric state has a different state domain").into());
            }
        })
    }
}

fn validate_full_count(count: i64, group_rows: i64) -> Result<(), AggregateMaintenanceError> {
    if count != group_rows {
        return Err(
            AggregateStateInconsistency::CountAllDisagreesWithGroup { count, group_rows }.into(),
        );
    }
    Ok(())
}

impl AggregateMaintenanceContract {
    fn validate_sum(&self, sum: i256, non_nulls: i64) -> Result<(), AggregateMaintenanceError> {
        if non_nulls == 0 {
            return if sum == i256::ZERO {
                Ok(())
            } else {
                Err(AggregateStateInconsistency::NonzeroEmptySum.into())
            };
        }
        let (lower, upper) = self.sum_input_bounds()?;
        let count = i256::from_i128(i128::from(non_nulls));
        if sum < lower * count || sum > upper * count {
            return Err(AggregateStateInconsistency::ImpossibleExactSum.into());
        }
        Ok(())
    }
    fn sum_input_bounds(&self) -> Result<(i256, i256), KernelFailure> {
        let (lower, upper) = match self.input().map(|ty| ty.data_type()) {
            Some(DataType::Int8) => (i128::from(i8::MIN), i128::from(i8::MAX)),
            Some(DataType::Int16) => (i128::from(i16::MIN), i128::from(i16::MAX)),
            Some(DataType::Int32) => (i128::from(i32::MIN), i128::from(i32::MAX)),
            Some(DataType::Int64) => (i128::from(i64::MIN), i128::from(i64::MAX)),
            Some(DataType::FixedSizeBinary(16)) => (i128::MIN, i128::MAX),
            Some(DataType::Decimal128(precision, _)) => {
                let magnitude = 10_i128.pow(u32::from(*precision)) - 1;
                (-magnitude, magnitude)
            }
            _ => return Err(internal("exact aggregate sum has a foreign input type")),
        };
        Ok((i256::from_i128(lower), i256::from_i128(upper)))
    }
}
