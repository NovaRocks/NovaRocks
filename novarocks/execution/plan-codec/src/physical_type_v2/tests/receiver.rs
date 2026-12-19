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

use super::super::*;
use crate::physical_type_v2::testkit::receiver::*;

#[test]
fn receiver_materialization_host_shares_original_outputs_and_control_trace() {
    let p = wide(64);
    let direct = Control::default();
    let (expected, facts) = run(&p, limits(), 0, &direct).unwrap();
    let hosted = Control::default();
    let mut host = scope(false);
    let actual = run_host(&p, limits(), &hosted, &mut host).unwrap();
    assert_eq!((host.calls, host.ran), (1, 1));
    let frozen =
        combine_namespace_facts(host.execution_facts.unwrap(), host.facts.unwrap(), SOURCE)
            .unwrap();
    // The funding invoice forecasts later scope/cache/retention requests and
    // opaque numeric work. The original receiver is still the actual request
    // contributor; this forecast never charges its counters or ports again.
    assert_eq!(frozen.definition_count, facts.definition_count);
    assert_eq!(frozen.expanded_node_count, facts.expanded_node_count);
    assert_eq!(frozen.string_bytes, facts.string_bytes);
    assert!(frozen.allocation_requests_upper_bound >= facts.allocation_requests_upper_bound);
    assert!(
        frozen.allocation_request_bytes_upper_bound >= facts.allocation_request_bytes_upper_bound
    );
    assert!(
        frozen.coexisting_source_and_request_bytes_upper_bound
            >= facts.coexisting_source_and_request_bytes_upper_bound
    );
    assert!(frozen.cumulative_work_upper_bound >= facts.cumulative_work_upper_bound);
    assert_eq!(
        actual.source_field(u32::MAX),
        expected.source_field(u32::MAX)
    );
    assert!(actual.source_field(u32::MAX).is_some());
    assert_eq!(actual.value_type(0), expected.value_type(0));
    assert_eq!(trace(&hosted), trace(&direct));
    assert!(actual.source_metadata_namespace().is_some());
}
