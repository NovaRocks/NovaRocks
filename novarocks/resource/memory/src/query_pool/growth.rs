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

//! A single operation owns the difference between recorded and realized growth.
// Design: ADR-0337 (docs/adr/ADR-0337-account-query-growth-before-allocation.md)
use super::{ExceededMemoryLimit, MemoryLimitStatus, MemoryTrackingContext};
use crate::sync::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrowthError {
    Exceeded(ExceededMemoryLimit),
    QueryLimit {
        requested: u64,
        required_growth: u64,
        allocated: i64,
        limit: u64,
    },
    Unrepresentable,
}

/// Outstanding bytes for one operation. Drop returns only the unused balance.
#[derive(Debug)]
pub struct MemoryGrowth {
    context: MemoryTrackingContext,
    remaining: u64,
}

impl MemoryTrackingContext {
    pub fn growth(&self) -> MemoryGrowth {
        MemoryGrowth {
            context: self.clone(),
            remaining: 0,
        }
    }
}

impl MemoryGrowth {
    pub fn remaining_bytes(&self) -> u64 {
        self.remaining
    }

    /// Required growth may overcommit the pool, but never the query.
    pub fn set_bytes(&mut self, target: u64) -> Result<(), GrowthError> {
        self.set_target(target, false).map(|_| ())
    }

    /// Only callers with an equivalent alternative may decline this growth.
    pub fn try_set_bytes(&mut self, target: u64) -> Result<bool, GrowthError> {
        self.set_target(target, true)
    }

    fn release(&mut self, target: u64) {
        let bytes = self.remaining - target;
        if bytes != 0 {
            self.context.query().consume_growth(bytes);
            self.context.account_growth(-(bytes as i64));
            self.remaining = target;
        }
    }

    fn check_attempt(&self) -> Result<(), GrowthError> {
        match self.context.attempt().status() {
            MemoryLimitStatus::Open => Ok(()),
            MemoryLimitStatus::Exceeded(failure) => Err(GrowthError::Exceeded(failure)),
        }
    }

    // A concurrent physical report can win while this operation tries to
    // acquire capacity. Recheck after rolling back any provisional credit.
    pub(super) fn refuse(
        &self,
        target: u64,
        optional: bool,
        allocated: i64,
    ) -> Result<bool, GrowthError> {
        self.check_attempt()?;
        if optional {
            Ok(false)
        } else {
            Err(GrowthError::QueryLimit {
                requested: target,
                required_growth: target - self.remaining,
                allocated,
                limit: self.context.query().limit_bytes(),
            })
        }
    }

    fn set_target(&mut self, target: u64, optional: bool) -> Result<bool, GrowthError> {
        if target <= self.remaining {
            self.release(target);
            return Ok(true);
        }
        #[cfg(not(loom))]
        if crate::attribution::tls::memory_delta(self.context.query()) != 0 {
            crate::attribution::tls::flush();
        }
        self.check_attempt()?;
        let query = self.context.query();
        let pool = query.pool();
        let limit = query.limit_bytes();
        let required_growth = target - self.remaining;
        if target > limit {
            return self.refuse(target, optional, query.accounted_bytes());
        }
        i64::try_from(target).map_err(|_| GrowthError::Unrepresentable)?;
        let delta = required_growth as i64;
        if optional && !pool.try_credit(delta) {
            self.check_attempt()?;
            return Ok(false);
        }
        if let Err(before) = query.0.bytes.try_credit(delta) {
            if optional {
                pool.report(-delta);
            }
            return self.refuse(target, optional, before);
        }
        if !optional {
            pool.report(delta);
        }
        self.context.account_growth(delta);
        query
            .0
            .outstanding
            .fetch_add(required_growth, Ordering::AcqRel);
        pool.outstanding
            .fetch_add(required_growth, Ordering::AcqRel);
        self.remaining = target;
        Ok(true)
    }

    /// Bind only for the synchronous allocation. A later turn may resume this
    /// operation on another thread without re-registering the balance.
    #[cfg(not(loom))]
    pub fn run<T>(
        &mut self,
        allocate: impl FnOnce() -> T,
    ) -> Result<T, crate::lane::CoverageError> {
        self.context.run(|| {
            crate::attribution::tls::with_growth(&self.context, &mut self.remaining, allocate)
        })
    }
}

impl Drop for MemoryGrowth {
    fn drop(&mut self) {
        self.release(0);
    }
}
