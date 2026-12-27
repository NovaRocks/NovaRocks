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
    moments::{LogSum, Moments},
    regression::Regression,
    *,
};
use allocator_api2::boxed::Box as HostBox;
use hashbrown::{HashSet, hash_map::DefaultHashBuilder};

#[derive(Clone, Copy, Debug)]
pub(super) enum Statistic {
    Mean(LogSum),
    Skewness(Moments),
    Kurtosis(Moments),
    Slope(Regression),
    Intercept(Regression),
}

impl Statistic {
    pub(super) fn empty(meaning: AggregateSemantics) -> Self {
        match meaning {
            AggregateSemantics::GeometricMean => Self::Mean(LogSum::default()),
            AggregateSemantics::Skewness => Self::Skewness(Moments::default()),
            AggregateSemantics::Kurtosis => Self::Kurtosis(Moments::default()),
            AggregateSemantics::RegressionSlope => Self::Slope(Regression::default()),
            AggregateSemantics::RegressionIntercept => Self::Intercept(Regression::default()),
            _ => unreachable!("statistical registration"),
        }
    }
}

type Keys = HashSet<[u64; 2], DefaultHashBuilder, HostAggregateAllocator>;

pub(crate) struct State {
    count: i64,
    statistic: Statistic,
    keys: Option<HostBox<Keys, HostAggregateAllocator>>,
}

impl State {
    pub(super) fn new(
        statistic: Statistic,
        allocator: Option<HostAggregateAllocator>,
    ) -> Result<Self, KernelFailure> {
        let keys = allocator
            .map(|host| {
                HostBox::try_new_in(
                    Keys::with_hasher_in(DefaultHashBuilder::default(), host.clone()),
                    host.clone(),
                )
                .map_err(|_| host.take_failure())
            })
            .transpose()?;
        Ok(Self {
            count: 0,
            statistic,
            keys,
        })
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.keys.as_deref().map_or(0, |keys| {
            size_of::<Keys>()
                + keys.allocator().metadata_bytes()
                + keys.raw_table().allocation_info().1.size()
        })
    }

    pub(super) fn reset(
        &mut self,
        initial: Statistic,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if let Some(keys) = &mut self.keys {
            for _ in keys.drain() {
                work.step()?;
            }
        }
        self.count = 0;
        self.statistic = initial;
        Ok(())
    }

    pub(super) fn admit(
        &mut self,
        key: [u64; 2],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let Some(keys) = &mut self.keys else {
            return Ok(true);
        };
        if keys.contains(&key) {
            return Ok(false);
        }
        if keys.len() == keys.capacity() {
            work.flush()?;
            keys.try_reserve(1)
                .map_err(|_| keys.allocator().take_failure())?;
            work.flush()?;
        }
        Ok(keys.insert(key))
    }

    pub(super) fn update(&mut self, first: f64, second: f64) -> Result<(), KernelFailure> {
        let next = self
            .count
            .checked_add(1)
            .ok_or_else(|| internal("statistical sample count overflow"))?;
        match &mut self.statistic {
            Statistic::Mean(s) => s.update(first),
            Statistic::Skewness(s) | Statistic::Kurtosis(s) => s.update(self.count, first),
            Statistic::Slope(s) | Statistic::Intercept(s) => s.update(self.count, first, second),
        }
        self.count = next;
        Ok(())
    }

    pub(super) fn result(&self) -> Option<f64> {
        match self.statistic {
            Statistic::Mean(s) => s.mean(self.count),
            Statistic::Skewness(s) => s.skewness(self.count),
            Statistic::Kurtosis(s) => s.kurtosis(self.count),
            Statistic::Slope(s) => s.slope(),
            Statistic::Intercept(s) => s.intercept(),
        }
    }

    // The checked overload, argument types and state format travel in the
    // call contract. A null partial represents an empty sample. Nonempty
    // values contain a positive count and either one or four DOUBLE fields.
    pub(super) fn append(&self, out: &mut BinaryBuilder) -> Result<(), KernelFailure> {
        if self.count == 0 {
            out.append_null();
            return Ok(());
        }
        let mut bytes = [0u8; 40];
        bytes[..8].copy_from_slice(&self.count.to_le_bytes());
        let components = match self.statistic {
            Statistic::Mean(s) => [s.0, 0., 0., 0.],
            Statistic::Skewness(s) | Statistic::Kurtosis(s) => [s.mean, s.m2, s.m3, s.m4],
            Statistic::Slope(s) | Statistic::Intercept(s) => [s.mean_x, s.mean_y, s.c2, s.m2_x],
        };
        let width = self.width();
        for (chunk, value) in bytes[8..width]
            .as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip(components)
        {
            chunk.copy_from_slice(&value.to_le_bytes());
        }
        checked_utf8_output_offset(out.values_slice().len() + width)?;
        out.append_value(&bytes[..width]);
        Ok(())
    }

    fn width(&self) -> usize {
        if matches!(self.statistic, Statistic::Mean(_)) {
            16
        } else {
            40
        }
    }

    pub(super) fn merge(&mut self, bytes: &[u8]) -> Result<(), KernelFailure> {
        if bytes.len() != self.width() {
            return Err(internal("statistical partial has incorrect length"));
        }
        let right = i64::from_le_bytes(bytes[..8].try_into().unwrap());
        if right <= 0 {
            return Err(internal("statistical partial requires a positive count"));
        }
        let left = self.count;
        let total = left
            .checked_add(right)
            .ok_or_else(|| internal("statistical sample count overflow"))?;
        let field =
            |offset: usize| f64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
        match &mut self.statistic {
            Statistic::Mean(s) => s.0 += field(8),
            Statistic::Skewness(s) | Statistic::Kurtosis(s) => {
                let other = Moments {
                    mean: field(8),
                    m2: field(16),
                    m3: field(24),
                    m4: field(32),
                };
                s.merge(other, left, right);
            }
            Statistic::Slope(s) | Statistic::Intercept(s) => {
                let other = Regression {
                    mean_x: field(8),
                    mean_y: field(16),
                    c2: field(24),
                    m2_x: field(32),
                };
                s.merge(other, left, right);
            }
        }
        self.count = total;
        Ok(())
    }
}
