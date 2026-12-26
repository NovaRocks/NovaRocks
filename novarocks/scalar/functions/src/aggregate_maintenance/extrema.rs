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
    AggregateMaintenanceContract, AggregateMaintenanceError, AggregateMaintenanceUpdate,
    AggregateMaintenanceValue, AggregateStateInconsistency, Operation,
};
use crate::{
    EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
    aggregate_values::{
        aggregate_extrema::{ExtremaOperation, ExtremaValue, compare_extrema, read},
        aggregate_extrema_utf8::{compare as compare_bytes, maintenance_bytes},
    },
    kernel_control::invalid,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{FunctionValueType, TemporalType, ValueKind, ValueLogicalType};

pub fn signed_extremum_integral_input(value: &FunctionValueType) -> bool {
    value.logical_type() == ValueLogicalType::Physical
        && matches!(
            value.value_type().kind(),
            ValueKind::Scalar(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64)
        )
        && matches!(
            value.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
}
use std::cmp::Ordering;

/// Borrowed rows stay in the original input or Iceberg state scan. The
/// execution host materializes one selected representative when it writes T.
#[derive(Clone, Copy, Debug)]
pub struct AggregateExtremumState<'a> {
    pub value: Option<AggregateMaintenanceValue<'a>>,
    pub multiplicity: i64,
    pub non_nulls: i64,
}

impl AggregateExtremumState<'_> {
    pub const fn empty() -> Self {
        Self {
            value: None,
            multiplicity: 0,
            non_nulls: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ComparisonValue<'a> {
    Fixed(ExtremaValue),
    Bytes(&'a [u8]),
}

#[derive(Clone, Copy, Debug)]
struct Candidate<'a> {
    original: AggregateMaintenanceValue<'a>,
    comparison: ComparisonValue<'a>,
}

#[derive(Clone, Copy, Debug)]
struct Edge<'a> {
    candidate: Candidate<'a>,
    count: i64,
    uniform_representation: bool,
}

/// A bounded signed extremum summary. Contributions must first be reduced
/// by the exact input value including differences visible in the result.
#[derive(Clone, Debug)]
pub struct AggregateExtremumDelta<'rows> {
    contract: AggregateMaintenanceContract,
    direction: ExtremaOperation,
    inserted: i64,
    retracted: i64,
    positive_edge: Option<Edge<'rows>>,
    negative_edge: Option<Edge<'rows>>,
}

impl AggregateMaintenanceContract {
    pub fn extremum_delta<'rows>(&self) -> Result<AggregateExtremumDelta<'rows>, KernelFailure> {
        let Operation::Extremum { minimum } = self.0.operation else {
            return Err(invalid("aggregate has no extremum state"));
        };
        Ok(AggregateExtremumDelta {
            contract: self.clone(),
            direction: if minimum {
                ExtremaOperation::Min
            } else {
                ExtremaOperation::Max
            },
            inserted: 0,
            retracted: 0,
            positive_edge: None,
            negative_edge: None,
        })
    }

    /// Rehydrate only a selected fixed-integral receipt whose two lanes
    /// were reduced from exactly cancelled contributions.
    pub fn extremum_delta_from_integral_summary<'rows>(
        &self,
        positive: AggregateExtremumState<'rows>,
        negative: AggregateExtremumState<'rows>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateExtremumDelta<'rows>, AggregateMaintenanceError> {
        if !self.input().is_some_and(signed_extremum_integral_input) {
            return Err(
                invalid("signed extremum receipt lacks exact integral representatives").into(),
            );
        }
        let mut delta = self.extremum_delta()?;
        super::observed(control, |work| {
            delta.positive_edge = delta.summary_edge(positive, work)?;
            delta.negative_edge = delta.summary_edge(negative, work)?;
            if let (Some(plus), Some(minus)) = (delta.positive_edge, delta.negative_edge)
                && delta.compare(plus.candidate, minus.candidate, work)? == Ordering::Equal
            {
                return Err(AggregateStateInconsistency::InvalidExtremaWitness.into());
            }
            delta.inserted = positive.non_nulls;
            delta.retracted = negative.non_nulls;
            Ok(delta)
        })
    }
}

impl<'rows> AggregateExtremumDelta<'rows> {
    fn summary_edge(
        &self,
        lane: AggregateExtremumState<'rows>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Edge<'rows>>, AggregateMaintenanceError> {
        use AggregateStateInconsistency::InvalidExtremaWitness;
        if !(0..=lane.non_nulls).contains(&lane.multiplicity)
            || (lane.non_nulls == 0) != (lane.multiplicity == 0)
            || (lane.non_nulls == 0) != lane.value.is_none()
        {
            return Err(InvalidExtremaWitness.into());
        }
        let Some(value) = lane.value else {
            return Ok(None);
        };
        let Some(value) = self.contract.checked_input(Some(value))? else {
            return Err(InvalidExtremaWitness.into());
        };
        let candidate = self.candidate(value, work)?;
        if !matches!(
            candidate.comparison,
            ComparisonValue::Fixed(ExtremaValue::I64(_))
        ) {
            return Err(InvalidExtremaWitness.into());
        }
        Ok(Some(Edge {
            candidate,
            count: lane.multiplicity,
            uniform_representation: true,
        }))
    }

    fn candidate(
        &self,
        value: AggregateMaintenanceValue<'rows>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Candidate<'rows>, KernelFailure> {
        let ty = self.contract.input().expect("extremum binds one argument");
        let comparison =
            if novarocks_value_arrays::ByteLayout::from_data_type(ty.data_type()).is_some() {
                work.step()?;
                ComparisonValue::Bytes(maintenance_bytes(value.array, ty.data_type(), value.row)?)
            } else {
                let value = read(value.array.as_ref(), value.row, ty, work)?
                    .ok_or_else(|| invalid("extremum candidate is unexpectedly NULL"))?;
                ComparisonValue::Fixed(value)
            };
        Ok(Candidate {
            original: value,
            comparison,
        })
    }

    fn compare(
        &self,
        left: Candidate<'_>,
        right: Candidate<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Ordering, KernelFailure> {
        let order = match (left.comparison, right.comparison) {
            (ComparisonValue::Bytes(left), ComparisonValue::Bytes(right)) => {
                let ty = self
                    .contract
                    .input()
                    .ok_or_else(|| invalid("extremum comparison lacks its bound input"))?;
                compare_bytes(left, right, ty, work)?
            }
            (ComparisonValue::Fixed(left), ComparisonValue::Fixed(right)) => compare_extrema(
                left,
                right,
                self.direction,
                self.contract
                    .input()
                    .and_then(|ty| ty.value_type().temporal()),
                work,
            )?,
            _ => return Err(invalid("extremum values use different bound domains")),
        };
        work.step()?;
        Ok(match self.direction {
            ExtremaOperation::Min => order,
            ExtremaOperation::Max => order.reverse(),
        })
    }

    // Called after comparison equality. Other admitted domains have exactly
    // one visible representative in a comparison-equivalent class.
    fn same_representation(&self, left: Candidate<'_>, right: Candidate<'_>) -> bool {
        match (left.comparison, right.comparison) {
            (
                ComparisonValue::Fixed(ExtremaValue::F64(left)),
                ComparisonValue::Fixed(ExtremaValue::F64(right)),
            ) => left.to_bits() == right.to_bits(),
            (
                ComparisonValue::Fixed(ExtremaValue::Temporal(left)),
                ComparisonValue::Fixed(ExtremaValue::Temporal(right)),
            ) => left == right,
            _ => true,
        }
    }

    fn class_can_alias(&self, value: Candidate<'_>) -> bool {
        match value.comparison {
            ComparisonValue::Fixed(ExtremaValue::F64(value)) => value == 0.0 || value.is_nan(),
            ComparisonValue::Fixed(ExtremaValue::Temporal(_)) => self
                .contract
                .input()
                .and_then(|ty| ty.value_type().temporal())
                .is_some_and(|ty| {
                    matches!(
                        ty,
                        TemporalType::TimeWithTimeZone(_) | TemporalType::TimestampWithTimeZone(_)
                    )
                }),
            _ => false,
        }
    }

    fn combine_edge(
        &self,
        left: Option<Edge<'rows>>,
        right: Option<Edge<'rows>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Edge<'rows>>, AggregateMaintenanceError> {
        let (Some(left), Some(right)) = (left, right) else {
            return Ok(left.or(right));
        };
        Ok(Some(
            match self.compare(left.candidate, right.candidate, work)? {
                Ordering::Less => left,
                Ordering::Greater => right,
                Ordering::Equal => Edge {
                    candidate: left.candidate,
                    count: add_counts(left.count, right.count)?,
                    uniform_representation: left.uniform_representation
                        && right.uniform_representation
                        && self.same_representation(left.candidate, right.candidate),
                },
            },
        ))
    }

    pub fn add(
        &mut self,
        input: AggregateMaintenanceValue<'rows>,
        weight: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        let next = super::observed(control, |work| {
            let Some(input) = self.contract.checked_input(Some(input))? else {
                return Ok(None);
            };
            if weight == 0 {
                return Ok(None);
            }
            let size = weight
                .checked_abs()
                .ok_or(AggregateStateInconsistency::DeltaCountOverflow)?;
            let edge = Some(Edge {
                candidate: self.candidate(input, work)?,
                count: size,
                uniform_representation: true,
            });
            Ok(Some(if weight > 0 {
                (
                    add_counts(self.inserted, size)?,
                    self.retracted,
                    self.combine_edge(self.positive_edge, edge, work)?,
                    self.negative_edge,
                )
            } else {
                (
                    self.inserted,
                    add_counts(self.retracted, size)?,
                    self.positive_edge,
                    self.combine_edge(self.negative_edge, edge, work)?,
                )
            }))
        })?;
        if let Some((inserted, retracted, positive_edge, negative_edge)) = next {
            self.inserted = inserted;
            self.retracted = retracted;
            self.positive_edge = positive_edge;
            self.negative_edge = negative_edge;
        }
        Ok(())
    }

    pub fn merge(
        &mut self,
        other: Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        if self.contract != other.contract {
            return Err(invalid("extremum summaries use different maintenance contracts").into());
        }
        let (inserted, retracted, positive_edge, negative_edge) =
            super::observed(control, |work| {
                Ok((
                    add_counts(self.inserted, other.inserted)?,
                    add_counts(self.retracted, other.retracted)?,
                    self.combine_edge(self.positive_edge, other.positive_edge, work)?,
                    self.combine_edge(self.negative_edge, other.negative_edge, work)?,
                ))
            })?;
        self.inserted = inserted;
        self.retracted = retracted;
        self.positive_edge = positive_edge;
        self.negative_edge = negative_edge;
        Ok(())
    }

    pub fn apply(
        self,
        old: AggregateExtremumState<'rows>,
        old_rows: i64,
        new_rows: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateMaintenanceUpdate<AggregateExtremumState<'rows>>, AggregateMaintenanceError>
    {
        super::observed(control, |work| {
            self.apply_observed(old, old_rows, new_rows, work)
        })
    }

    fn apply_observed(
        &self,
        old: AggregateExtremumState<'rows>,
        old_rows: i64,
        new_rows: i64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<AggregateMaintenanceUpdate<AggregateExtremumState<'rows>>, AggregateMaintenanceError>
    {
        use AggregateMaintenanceUpdate::{NeedsRecompute, Ready};
        use AggregateStateInconsistency as Inconsistent;
        super::validate_group_counts(old_rows, new_rows)?;
        if !(0..=old_rows).contains(&old.non_nulls)
            || !(0..=old.non_nulls).contains(&old.multiplicity)
            || (old.non_nulls == 0) != (old.multiplicity == 0)
            || (old.non_nulls == 0) != old.value.is_none()
        {
            return Err(Inconsistent::InvalidExtremaWitness.into());
        }
        check_retraction(self.retracted, old.non_nulls)?;
        let next_non_nulls = i128::from(old.non_nulls - self.retracted) + i128::from(self.inserted);
        if next_non_nulls > i128::from(new_rows) {
            return Err(Inconsistent::InvalidNewCount {
                count: next_non_nulls,
                group_rows: new_rows,
            }
            .into());
        }
        let next_non_nulls = next_non_nulls as i64;

        let Some(value) = old.value else {
            return match self.positive_edge {
                Some(edge) => Ok(self.new_extremum(edge, next_non_nulls)),
                None => Ok(Ready(AggregateExtremumState::empty())),
            };
        };
        let Some(value) = self.contract.checked_input(Some(value))? else {
            return Err(Inconsistent::InvalidExtremaWitness.into());
        };
        let current = self.candidate(value, work)?;
        let removed_from_class = if let Some(negative) = self.negative_edge {
            match self.compare(negative.candidate, current, work)? {
                Ordering::Less => return Err(Inconsistent::RetractionBetterThanExtremum.into()),
                Ordering::Equal => {
                    if old.multiplicity == 1
                        && self.class_can_alias(current)
                        && !self.same_representation(current, negative.candidate)
                    {
                        return Err(Inconsistent::InvalidExtremaWitness.into());
                    }
                    negative.count
                }
                Ordering::Greater => 0,
            }
        } else {
            0
        };
        check_retraction(removed_from_class, old.multiplicity)?;
        check_retraction(
            self.retracted - removed_from_class,
            old.non_nulls - old.multiplicity,
        )?;

        let positive_class = self
            .positive_edge
            .map(|edge| {
                self.compare(edge.candidate, current, work)
                    .map(|order| (edge, order))
            })
            .transpose()?;
        let inserted_into_class = match positive_class {
            Some((edge, Ordering::Equal)) => edge.count,
            _ => 0,
        };
        let distinct_class_lower = match positive_class {
            Some((edge, Ordering::Less | Ordering::Greater)) => edge.count,
            _ => 0,
        };
        let remaining_in_class = old.multiplicity - removed_from_class;
        let witness_lower = i128::from(remaining_in_class) + i128::from(inserted_into_class);
        if witness_lower + i128::from(distinct_class_lower) > i128::from(next_non_nulls) {
            return Err(Inconsistent::InvalidExtremaWitness.into());
        }

        if next_non_nulls == 0 {
            return Ok(Ready(AggregateExtremumState::empty()));
        }
        if let Some((edge, Ordering::Less)) = positive_class {
            return Ok(self.new_extremum(edge, next_non_nulls));
        }
        // A better positive class might have hidden other positive classes
        // before this point. Once it has been handled, this count is exact.
        let multiplicity = witness_lower as i64;
        if multiplicity == 0 {
            return Ok(NeedsRecompute);
        }
        if remaining_in_class == 0 {
            let Some((edge, Ordering::Equal)) = positive_class else {
                return Err(Inconsistent::InvalidExtremaWitness.into());
            };
            return Ok(self.new_extremum(edge, next_non_nulls));
        }

        if self.class_can_alias(current) {
            if removed_from_class != 0 || old.multiplicity != 1 {
                return Ok(NeedsRecompute);
            }
            if let Some((edge, Ordering::Equal)) = positive_class
                && (!edge.uniform_representation
                    || !self.same_representation(current, edge.candidate))
            {
                return Ok(NeedsRecompute);
            }
        }
        Ok(Ready(AggregateExtremumState {
            value: Some(value),
            multiplicity,
            non_nulls: next_non_nulls,
        }))
    }

    fn new_extremum(
        &self,
        edge: Edge<'rows>,
        non_nulls: i64,
    ) -> AggregateMaintenanceUpdate<AggregateExtremumState<'rows>> {
        if edge.uniform_representation {
            AggregateMaintenanceUpdate::Ready(AggregateExtremumState {
                value: Some(edge.candidate.original),
                multiplicity: edge.count,
                non_nulls,
            })
        } else {
            AggregateMaintenanceUpdate::NeedsRecompute
        }
    }
}

fn add_counts(a: i64, b: i64) -> Result<i64, AggregateStateInconsistency> {
    a.checked_add(b)
        .ok_or(AggregateStateInconsistency::DeltaCountOverflow)
}

fn check_retraction(required: i64, available: i64) -> Result<(), AggregateStateInconsistency> {
    if required > available {
        return Err(AggregateStateInconsistency::ExcessRetraction {
            required,
            available,
        });
    }
    Ok(())
}
