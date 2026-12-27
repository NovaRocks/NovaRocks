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

//! Deterministic layout requests and refusal injection for construction tests.
//! A trace describes the lifetime of test requests only. There are no parents,
//! transfers, query policy or allocator hooks.
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, ResourceDimension, ResourceFacts,
    domain,
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
struct Events {
    requests: i64,
    releases: i64,
    peak: i64,
    reject_above: Option<i64>,
}

#[derive(Debug)]
pub struct LayoutProbe {
    site: String,
    events: Mutex<Events>,
}

impl LayoutProbe {
    pub fn new(site: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            site: site.into(),
            events: Mutex::default(),
        })
    }
    pub fn label(&self) -> &str {
        &self.site
    }
    pub fn reject_above(&self, threshold: i64) {
        self.events.lock().unwrap().reject_above = Some(threshold);
    }
    pub fn refusal_threshold(&self) -> Option<i64> {
        self.events.lock().unwrap().reject_above
    }
    pub fn current(&self) -> i64 {
        let events = self.events.lock().unwrap();
        events.requests - events.releases
    }
    pub fn allocated(&self) -> i64 {
        self.events.lock().unwrap().requests
    }
    pub fn deallocated(&self) -> i64 {
        self.events.lock().unwrap().releases
    }
    pub fn peak(&self) -> i64 {
        self.events.lock().unwrap().peak
    }
    /// Tests observe failed requests and their matching rollback independently.
    pub fn request(&self, bytes: i64) -> Result<(), LayoutRefusal> {
        self.request_facts(bytes).map_err(|facts| LayoutRefusal {
            detail: format!(
                "layout refusal at {}: current {} bytes, limit {} bytes",
                self.site, facts.committed, facts.limit
            ),
            facts,
        })
    }
    pub fn request_facts(&self, bytes: i64) -> Result<(), RefusedLayout> {
        assert!(bytes >= 0);
        let mut events = self.events.lock().unwrap();
        events.requests += bytes;
        let live = events.requests - events.releases;
        events.peak = events.peak.max(live);
        if let Some(limit) = events.reject_above
            && live > limit
        {
            return Err(RefusedLayout {
                requested: bytes as u64,
                limit: limit as u64,
                committed: live as u64,
            });
        }
        Ok(())
    }
    pub fn release(&self, bytes: i64) {
        let mut events = self.events.lock().unwrap();
        events.releases += bytes;
        assert!(events.releases <= events.requests);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefusedLayout {
    pub requested: u64,
    pub limit: u64,
    pub committed: u64,
}
impl FailureProjection for RefusedLayout {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(domain::MEMORY, std::num::NonZeroU16::new(8).unwrap()),
        )
        .with_resource(ResourceFacts {
            request_scope: None,
            constraint_scope: None,
            dimension: ResourceDimension::Bytes,
            requested: Some(self.requested),
            required_growth: None,
            limit: Some(self.limit),
            live: None,
            committed: Some(self.committed),
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LayoutRefusal {
    detail: String,
    facts: RefusedLayout,
}
impl LayoutRefusal {
    pub fn detail(&self) -> &str {
        &self.detail
    }
}
impl std::fmt::Display for LayoutRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
impl std::error::Error for LayoutRefusal {}
impl FailureProjection for LayoutRefusal {
    fn failure_fact(&self) -> FailureFact {
        self.facts.failure_fact()
    }
}

#[derive(Debug)]
pub struct LayoutReceipt {
    probe: Arc<LayoutProbe>,
    bytes: i64,
}
impl LayoutReceipt {
    pub fn try_new(bytes: usize, probe: Arc<LayoutProbe>) -> Result<Self, LayoutRefusal> {
        let bytes = i64::try_from(bytes).unwrap();
        let receipt = Self { probe, bytes };
        receipt.probe.request(bytes)?;
        Ok(receipt)
    }
}
impl Drop for LayoutReceipt {
    fn drop(&mut self) {
        self.probe.release(self.bytes);
    }
}
