// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The writer reads this one clock at abandonment checks. Arrival at an
//! authorized ingress is the access, including while its request is queued.

use crate::MonotonicInstant;
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

#[derive(Default)]
pub(crate) struct LastAccess(AtomicU64);

impl LastAccess {
    pub fn record(&self, arrival: MonotonicInstant) {
        let millis = u64::try_from(arrival.since_origin().as_millis()).unwrap_or(u64::MAX);
        // There is no associated payload to publish.
        self.0.fetch_max(millis, Ordering::Relaxed);
    }

    pub fn load(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_millis(self.0.load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests;
