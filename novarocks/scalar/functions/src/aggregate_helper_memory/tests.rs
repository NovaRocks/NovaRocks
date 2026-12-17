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

//! Inspect the private observation grant separately from typed allocator metadata.

use super::*;
use crate::source_custody_direct_tests::Host;

#[test]
fn aggregate_helper_memory_charges_only_the_three_live_diagnostic_payloads() {
    let host = Arc::new(Host::default());
    let allocator: Arc<dyn AggregateStateAllocator> = host.clone();
    let grant = reserve_observation_backing(Some(&allocator)).unwrap();
    let expected = 3 * crate::MAX_ROW_ERROR_MESSAGE_BYTES;
    assert_eq!(grant.remaining_bytes(), expected);
    assert_eq!(host.ledger.lock().unwrap().events, [(true, expected)]);
    drop(grant);
    host.zero();
    assert!(matches!(
        reserve_observation_backing(None),
        Err(KernelFailure::InvalidProgram(_))
    ));
}
