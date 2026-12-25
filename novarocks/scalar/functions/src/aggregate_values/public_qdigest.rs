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

//! Airlift 451's public quantile digest over an exact signed 64-bit order.
//! The SQL declaration owns the meaning of that order. The wire has no field
//! for BIGINT, REAL, or DOUBLE, and stores no lossy conversion of BIGINT.

mod tree;
mod wire;

use self::tree::{NONE, Tree, ZERO_WEIGHT};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarWork, aggregate_vec_with_capacity};
use crate::kernel_control::internal;
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
};
use allocator_api2::vec::Vec as HostVec;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use std::{fmt, sync::Arc};

pub const DEFAULT_ACCURACY: f64 = 0.01;
pub const DEFAULT_WEIGHT: i64 = 1;
const MERGE_EPSILON: f64 = 1.0e-6;
const RESCALE_THRESHOLD_SECONDS: i64 = 50;

pub type PublicQDigestBytes = HostVec<u8, HostAggregateAllocator>;
pub type PublicQDigestValues = HostVec<i64, HostAggregateAllocator>;

pub struct PublicQDigest {
    max_error: f64,
    alpha: f64,
    landmark: i64,
    min: i64,
    max: i64,
    tree: Tree,
}

#[derive(Debug)]
enum InvalidArgument {
    Accuracy(f64),
    Weight(i64),
}
impl fmt::Display for InvalidArgument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accuracy(value) => write!(
                f,
                "Percentile accuracy must be exclusively between 0 and 1, was {}",
                JavaDouble(*value)
            ),
            Self::Weight(value) => write!(f, "Percentile weight must be > 0, was {value}"),
        }
    }
}
impl std::error::Error for InvalidArgument {}
impl FailureProjection for InvalidArgument {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, INVALID_FUNCTION_ARGUMENT)
    }
}
impl OuterFailureProjection for InvalidArgument {}

#[derive(Debug)]
enum InvalidQDigest {
    Payload(String),
    Quantile,
}
impl fmt::Display for InvalidQDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Payload(message) => f.write_str(message),
            Self::Quantile => f.write_str("quantile must be between [0,1]"),
        }
    }
}
impl std::error::Error for InvalidQDigest {}
impl FailureProjection for InvalidQDigest {
    fn failure_fact(&self) -> FailureFact {
        use novarocks_failure_types::kernel_reason;
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Payload(_) => kernel_reason::INVALID_QDIGEST,
                Self::Quantile => kernel_reason::INVALID_QDIGEST_QUANTILE,
            },
        )
    }
}
impl OuterFailureProjection for InvalidQDigest {}
fn invalid_qdigest(message: impl Into<String>) -> KernelFailure {
    KernelFailure::from_domain(InvalidQDigest::Payload(message.into()))
}

struct JavaDouble(f64);
impl fmt::Display for JavaDouble {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        crate::json_value::write_scalar_text(f, crate::json_value::Scalar::Double(self.0))
    }
}

fn validate_accuracy(value: f64) -> Result<(), KernelFailure> {
    if value > 0.0 && value < 1.0 {
        Ok(())
    } else {
        Err(KernelFailure::from_domain(InvalidArgument::Accuracy(value)))
    }
}

pub fn real_to_sortable(value: f32) -> i64 {
    let bits = if value.is_nan() {
        f32::NAN.to_bits()
    } else {
        value.to_bits()
    } as i32;
    i64::from(bits ^ ((bits >> 31) & i32::MAX))
}

pub fn real_from_sortable(value: i64) -> f32 {
    let bits = value as i32;
    f32::from_bits((bits ^ ((bits >> 31) & i32::MAX)) as u32)
}

pub fn double_to_sortable(value: f64) -> i64 {
    let bits = if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    } as i64;
    bits ^ ((bits >> 63) & i64::MAX)
}

pub fn double_from_sortable(bits: i64) -> f64 {
    f64::from_bits((bits ^ ((bits >> 63) & i64::MAX)) as u64)
}

impl PublicQDigest {
    pub fn try_new(
        accuracy: f64,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        control.checkpoint(0)?;
        validate_accuracy(accuracy)?;
        let allocator = HostAggregateAllocator::try_new(host)?;
        control.checkpoint(0)?;
        Ok(Self {
            max_error: accuracy,
            alpha: 0.0,
            landmark: 0,
            min: i64::MAX,
            max: i64::MIN,
            tree: Tree::empty(allocator),
        })
    }

    pub fn max_error(&self) -> f64 {
        self.max_error
    }

    pub fn alpha(&self) -> f64 {
        self.alpha
    }

    pub fn retained_bytes(&self) -> usize {
        self.tree.retained_bytes()
    }

    /// SQL checks every contributing row's accuracy, then its weight. Only
    /// the original first row sets the aggregate's compression tolerance.
    pub fn update(
        slot: &mut Option<Self>,
        value: i64,
        weight: i64,
        accuracy: f64,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(0)?;
        validate_accuracy(accuracy)?;
        let mut digest = match slot.take() {
            Some(existing) => existing,
            None => Self::try_new(accuracy, host, control)?,
        };
        if weight <= 0 {
            *slot = Some(digest);
            return Err(KernelFailure::from_domain(InvalidArgument::Weight(weight)));
        }
        if digest.alpha != 0.0 {
            return Err(internal("qdigest_agg cannot update a decaying state"));
        }
        let mut work = EvaluationCheckpoints::new(control);
        digest.min = digest.min.min(value);
        digest.max = digest.max.max(value);
        digest
            .tree
            .insert(value, weight as f64, digest.max_error, &mut work)?;
        work.finish()?;
        *slot = Some(digest);
        Ok(())
    }

    // Only decoding an internal exchange payload changes the failure class.
    // Compatibility checks between two independently valid inputs remain data errors.
    fn from_partial(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Self::from_bytes(bytes, host, control).map_err(|error| {
            if error.failure_fact().reason()
                == novarocks_failure_types::kernel_reason::INVALID_QDIGEST
            {
                internal("corrupt QDigest phase state")
            } else {
                error
            }
        })
    }

    pub fn combine_public(
        slot: &mut Option<Self>,
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Self::merge_input(
            slot,
            Self::from_partial(bytes, host, control)?,
            true,
            control,
        )
    }

    pub fn merge_partial(
        slot: &mut Option<Self>,
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let source = Self::from_partial(bytes, host, control)?;
        if source.alpha != 0.0 {
            return Err(internal("qdigest_agg cannot merge a decaying state"));
        }
        Self::merge_input(slot, source, false, control)
    }

    pub fn merge_public(
        slot: &mut Option<Self>,
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        Self::merge_input(slot, Self::from_bytes(bytes, host, control)?, true, control)
    }

    fn merge_input(
        slot: &mut Option<Self>,
        source: Self,
        public: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let Some(existing) = slot.as_ref() else {
            *slot = Some(source);
            return Ok(());
        };
        if public && !nearly_equal(existing.max_error, source.max_error) {
            return Err(merge_error(
                "accuracies",
                existing.max_error,
                source.max_error,
            ));
        }
        if public && !nearly_equal(existing.alpha, source.alpha) {
            return Err(merge_error("alpha values", existing.alpha, source.alpha));
        }
        if existing.alpha != source.alpha {
            return Err(invalid_qdigest(format!(
                "Expected QuantileDigest to have alpha {}, but was {}",
                JavaDouble(existing.alpha),
                JavaDouble(source.alpha)
            )));
        }
        let landmark = if existing.alpha == 0.0 {
            existing.landmark
        } else {
            let landmark = existing.landmark.max(source.landmark);
            let now = control.monotonic_host_seconds()?;
            if now.wrapping_sub(landmark) >= RESCALE_THRESHOLD_SECONDS {
                now
            } else {
                landmark
            }
        };
        // Any interruption after mutation aborts this aggregate. Its slot
        // cannot expose a partly merged tree and all acquired blocks retire.
        let mut target = slot.take().expect("the retained state was just checked");
        let mut work = EvaluationCheckpoints::new(control);
        let mut source_factor = 1.0;
        if target.alpha != 0.0 {
            if target.landmark != landmark {
                let factor = decay_factor(target.alpha, landmark, target.landmark);
                target.tree.rescale(factor, &mut work)?;
                target.landmark = landmark;
            }
            source_factor = decay_factor(source.alpha, landmark, source.landmark);
        }
        target
            .tree
            .merge_from(&source.tree, source_factor, target.max_error, &mut work)?;
        target.min = target.min.min(source.min);
        target.max = target.max.max(source.max);
        work.finish()?;
        *slot = Some(target);
        Ok(())
    }

    pub fn value_at(
        &self,
        quantile: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<i64, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let result = self.value_at_observed(quantile, &mut work)?;
        work.finish()?;
        Ok(result)
    }

    pub fn values_at(
        &self,
        quantiles: impl ExactSizeIterator<Item = f64>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicQDigestValues, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let mut values = aggregate_vec_with_capacity(
            self.tree.allocator(),
            quantiles.len(),
            "allocate qdigest quantiles",
            &mut ScalarWork::new(Some(&mut work)),
        )?;
        for quantile in quantiles {
            work.step()?;
            values.push(self.value_at_observed(quantile, &mut work)?);
        }
        work.finish()?;
        Ok(values)
    }

    fn value_at_observed(
        &self,
        quantile: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<i64, KernelFailure> {
        if !(0.0..=1.0).contains(&quantile) {
            return Err(KernelFailure::from_domain(InvalidQDigest::Quantile));
        }
        let rank = quantile * self.tree.weighted_count;
        let mut count = 0.0;
        let bound = self.tree.find_post_order(false, work, |node| {
            count += node.weight;
            count > rank
        })?;
        Ok(bound.map_or(self.max, |node| node.upper_bound().min(self.max)))
    }

    pub fn quantile_at(
        &self,
        value: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<f64>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let normalization = || {
            Ok::<_, KernelFailure>(if self.alpha == 0.0 {
                1.0
            } else {
                decay_factor(self.alpha, control.monotonic_host_seconds()?, self.landmark)
            })
        };
        if self.tree.weighted_count / normalization()? == 0.0
            || self.tree.root == NONE
            || value > self.max
            || value < self.min
        {
            return Ok(None);
        }
        let max = self
            .tree
            .find_post_order(true, &mut work, |node| node.weight >= ZERO_WEIGHT)?
            .map_or(self.max, |node| node.upper_bound().min(self.max));
        let min = self
            .tree
            .find_post_order(false, &mut work, |node| node.weight >= ZERO_WEIGHT)?
            .map_or(self.min, |node| node.lower_bound().max(self.min));
        let result = if (min..=max).contains(&value) {
            // The histogram and the final count are separate Airlift ticker
            // reads. A second boundary can fall between those observations.
            let bucket_factor = normalization()?;
            let mut before = 0.0;
            self.tree.find_post_order(false, &mut work, |node| {
                if node.upper_bound() >= value {
                    true
                } else {
                    before += node.weight;
                    false
                }
            })?;
            let total = self.tree.weighted_count / normalization()?;
            Some((before / bucket_factor) / total)
        } else {
            None
        };
        work.finish()?;
        Ok(result)
    }
}

fn nearly_equal(left: f64, right: f64) -> bool {
    let difference = (left - right).abs();
    left == right
        || if left == 0.0 || right == 0.0 || difference < f64::MIN_POSITIVE {
            difference < MERGE_EPSILON * f64::MIN_POSITIVE
        } else {
            difference / (left.abs() + right.abs()).min(f64::MAX) < MERGE_EPSILON
        }
}

fn merge_error(parameter: &str, left: f64, right: f64) -> KernelFailure {
    invalid_qdigest(format!(
        "Cannot merge qdigests with different {parameter} ({} vs. {})",
        JavaDouble(left),
        JavaDouble(right)
    ))
}

fn decay_factor(alpha: f64, landmark: i64, original: i64) -> f64 {
    (alpha * landmark.wrapping_sub(original) as f64).exp()
}
