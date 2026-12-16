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

//! Exercise the private startup boundary without exhausting process-wide lanes.

use super::*;

#[test]
fn disabled_cache_does_not_acquire_observation_records() {
    let layout = WorkerMemoryLayout::new(1024, None, None).unwrap();
    let cache = compose(layout, false, || panic!("unexpected service observation")).unwrap();
    assert!(cache.is_none());
}

#[test]
fn positive_budget_requires_service_coverage_before_publication() {
    let layout = WorkerMemoryLayout::with_cache_budget(1024, None, None, 128).unwrap();
    let failure = compose(layout, false, || Err(CoverageGap::ObservationExhausted))
        .err()
        .expect("reject incomplete cache coverage");
    let message = failure.to_string();
    for fact in ["file cache", "128 bytes", "ObservationExhausted"] {
        assert!(message.contains(fact), "{message}");
    }
    let redacted = compose(layout, true, || Err(CoverageGap::ObservationExhausted))
        .err()
        .expect("coverage still required")
        .to_string();
    assert!(redacted.contains("ObservationExhausted"));
    assert!(!redacted.contains("128"));
}
