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

//! Real host instances own the private installation and one-time RF snapshot.
use super::*;

#[test]
fn a_release_seals_the_runtime_filter_observation_and_reports_it() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            participant_contribution(1),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    let instance = fixture.instances.lock().unwrap()[&node_execution].clone();
    let evidence = instance.seal_runtime_filter_evidence();
    // A read can complete while the catalog and query context remain installed.
    assert!(fixture.query_leases() > 0);
    let snapshot = evidence.runtime_filter().unwrap().bytes();
    let repeat = instance.seal_runtime_filter_evidence();
    assert_eq!(snapshot, repeat.runtime_filter().unwrap().bytes());
    let released = fixture.release(node_execution);
    assert_eq!(snapshot, released.runtime_filter().unwrap().bytes());
    assert_eq!(fixture.query_leases(), 0);
    let telemetry = final_runtime_filter_telemetry(&evidence)
        .expect("the sealed content has a Backend projection")
        .expect("a release that held a participant reports its observation");
    assert!(
        telemetry.available().is_some(),
        "a sealed participant reports an available contribution, not an \
         unavailable reason: {telemetry:?}"
    );
}

/// A backend that installed no participant reports no contribution, which
/// is a different fact from an empty one.
#[test]
fn a_release_without_a_participant_reports_no_contribution() {
    let fixture = Fixture::new();
    let node_execution = node_execution(1);
    fixture
        .establish(
            node_execution,
            vec![catalog_properties()],
            no_contribution(),
            &credential(1, ANNOUNCED_SCOPE, live_until()),
        )
        .expect("a complete establish");

    let instance = fixture.instances.lock().unwrap()[&node_execution].clone();
    assert!(
        instance
            .seal_runtime_filter_evidence()
            .runtime_filter()
            .is_none()
    );
    assert!(
        fixture.release(node_execution).runtime_filter().is_none(),
        "a query with no runtime filter on this backend must not report an \
         empty contribution"
    );
}
