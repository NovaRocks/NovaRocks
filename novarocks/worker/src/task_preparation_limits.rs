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

//! Deployable preparation limits and metric publication cadence.

use std::time::Duration;

/// Minimum interval between metric-only publications; lifecycle facts publish immediately.
pub const METRIC_PUBLISH_MIN_INTERVAL: Duration = Duration::from_millis(250);

/// Number of real preparation threads in this Worker process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskPreparationLimits {
    workers: std::num::NonZeroUsize,
}
impl TaskPreparationLimits {
    pub fn try_new(workers: usize) -> Result<Self, String> {
        let workers = std::num::NonZeroUsize::new(workers)
            .ok_or_else(|| "preparation worker count must be positive".to_owned())?;
        Ok(Self { workers })
    }
    pub const fn workers(self) -> usize {
        self.workers.get()
    }
}
impl Default for TaskPreparationLimits {
    fn default() -> Self {
        Self::try_new(4).expect("positive worker count")
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn physical_threads_must_be_positive() {
        assert!(TaskPreparationLimits::try_new(0).is_err());
        assert_eq!(TaskPreparationLimits::try_new(5).unwrap().workers(), 5);
    }
}
