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

use super::{Centroid, InvalidTDigest, PublicTDigest, PublicTDigestValues, reserve};
use crate::kernel_control::{invalid, invalid_function_argument};
use crate::{EvaluationCheckpoints, KernelEvaluationControl, KernelFailure};
use allocator_api2::vec::Vec as HostVec;
use std::cmp::Ordering;

impl PublicTDigest {
    pub fn value_at(
        &self,
        quantile: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<f64, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let mut output = [quantile];
        validate(&output, &mut work)?;
        self.evaluate(&mut output, &mut work)?;
        work.finish()?;
        Ok(output[0])
    }

    pub fn values_at(
        &self,
        quantiles: &[f64],
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicTDigestValues, KernelFailure> {
        self.values_at_iter(quantiles.iter().copied().map(Ok), control)
    }

    /// Gather one selected row into its charged output. Validate the complete
    /// order before checking ranges and reuse the buffer for interpolation.
    pub fn values_at_iter(
        &self,
        quantiles: impl ExactSizeIterator<Item = Result<f64, KernelFailure>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicTDigestValues, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let mut output = HostVec::new_in(self.centroids.allocator().clone());
        reserve(&mut output, quantiles.len(), &mut work)?;
        for quantile in quantiles {
            work.step()?;
            if output.len() == output.capacity() {
                return Err(invalid(
                    "TDigest quantile iterator exceeded its declared length",
                ));
            }
            output.push(quantile?);
        }
        validate(&output, &mut work)?;
        self.evaluate(&mut output, &mut work)?;
        work.finish()?;
        Ok(output)
    }

    fn evaluate(
        &self,
        output: &mut [f64],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if output.is_empty() {
            return Ok(());
        }
        if self.needs_merge && self.centroids.len() > 1 {
            let mut value = self.snapshot(work)?;
            value.compact(value.compression * 2.0, work)?;
            value.query_compacted(output, work)
        } else {
            self.query_compacted(output, work)
        }
    }

    fn query_compacted(
        &self,
        output: &mut [f64],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (first, last) = match self.centroids.as_slice() {
            [] => return fill(output, f64::NAN, work),
            [only] => return fill(output, only.mean, work),
            [first, .., last] => (*first, *last),
        };
        for offset in output.iter_mut() {
            *offset *= self.total_weight;
            work.step()?;
        }

        let mut index = 0;
        while index < output.len() && output[index] < 1.0 {
            output[index] = self.min;
            index += 1;
            work.step()?;
        }
        while index < output.len() && output[index] < first.weight / 2.0 {
            output[index] = self.min
                + interpolate(output[index], 1.0, self.min, first.weight / 2.0, first.mean);
            index += 1;
            work.step()?;
        }
        let high_boundary = self.total_weight - 1.0;
        let high_tail = last.weight / 2.0;
        while index < output.len()
            && output[index] <= high_boundary
            && self.total_weight - output[index] <= high_tail
            && high_tail > 1.0
        {
            output[index] = self.high_value(output[index], last);
            index += 1;
            work.step()?;
        }
        if index < output.len() && output[index] >= high_boundary {
            return fill(&mut output[index..], self.max, work);
        }

        // Airlift tests the upper endpoint before entering this loop.
        // Later quantiles keep advancing the same cursor, even above that
        // endpoint, until it reaches the final centroid.
        let mut position = 0;
        let mut rank = first.weight / 2.0;
        while index < output.len() {
            work.step()?;
            let offset = output[index];
            let mut delta =
                (self.centroids[position].weight + self.centroids[position + 1].weight) / 2.0;
            while position < self.centroids.len() - 1 && rank + delta <= offset {
                rank += delta;
                position += 1;
                if position < self.centroids.len() - 1 {
                    delta = (self.centroids[position].weight + self.centroids[position + 1].weight)
                        / 2.0;
                }
                work.step()?;
            }
            if position == self.centroids.len() - 1 {
                while index < output.len() && output[index] <= high_boundary && high_tail > 1.0 {
                    output[index] = self.high_value(output[index], last);
                    index += 1;
                    work.step()?;
                }
                return fill(&mut output[index..], self.max, work);
            }
            let left = self.centroids[position];
            let right = self.centroids[position + 1];
            output[index] = between(left, right, offset - rank, delta);
            index += 1;
        }
        Ok(())
    }

    fn high_value(&self, offset: f64, last: Centroid) -> f64 {
        self.max
            + interpolate(
                self.total_weight - offset,
                1.0,
                self.max,
                last.weight / 2.0,
                last.mean,
            )
    }
}

fn validate(quantiles: &[f64], work: &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure> {
    // Trino validates array ordering before invoking Airlift's range check.
    // Java Double.compare treats all NaNs alike and distinguishes signed zero.
    for pair in quantiles.windows(2) {
        work.step()?;
        let ordering = match (pair[0].is_nan(), pair[1].is_nan()) {
            (false, false) => pair[0].total_cmp(&pair[1]),
            (left, right) => left.cmp(&right),
        };
        if ordering == Ordering::Greater {
            return Err(invalid_function_argument(
                "percentiles must be sorted in increasing order",
            ));
        }
    }
    for &value in quantiles {
        work.step()?;
        if !value.is_nan() && !(0.0..=1.0).contains(&value) {
            return Err(KernelFailure::from_domain(InvalidTDigest::Quantile));
        }
    }
    Ok(())
}

fn fill(
    output: &mut [f64],
    value: f64,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    for item in output {
        *item = value;
        work.step()?;
    }
    Ok(())
}

fn between(left: Centroid, right: Centroid, offset: f64, delta: f64) -> f64 {
    if left.weight == 1.0 && offset < left.weight / 2.0 {
        return left.mean;
    }
    if right.weight == 1.0 && offset >= left.weight / 2.0 {
        return right.mean;
    }
    let (offset, length) = if left.weight == 1.0 {
        (offset - left.weight / 2.0, right.weight / 2.0)
    } else if right.weight == 1.0 {
        (offset, left.weight / 2.0)
    } else {
        (offset, delta)
    };
    left.mean + interpolate(offset, 0.0, left.mean, length, right.mean)
}

fn interpolate(x: f64, x0: f64, y0: f64, x1: f64, y1: f64) -> f64 {
    (x - x0) / (x1 - x0) * (y1 - y0)
}
