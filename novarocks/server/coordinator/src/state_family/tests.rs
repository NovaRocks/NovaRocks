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

//! The coordinator manifest contains only runtime state.
use super::{classification::DurabilityAdmission, manifest::StateFamily};

/// Probe the former key spellings against the remaining manifest.
const RETIRED_PREFIXES: &[&[u8]] = &[
    b"\0novarocks/cp/v1/control",
    b"\0novarocks/cp/v1/lease/",
    b"novarocks/coordinator/views/v1/",
    b"novarocks/coordinator/views/v2/",
    b"novarocks/coordinator/table-maintenance/v7/",
    b"novarocks/coordinator/mv/accelerator/v4/",
];
#[test]
fn retired_family_keys_are_attributable_to_no_registered_family() {
    for retired in RETIRED_PREFIXES {
        let mut key = retired.to_vec();
        key.extend_from_slice(b"probe-suffix");
        assert_eq!(
            StateFamily::for_key(&key),
            None,
            "retired prefix {} is registered in the manifest again",
            String::from_utf8_lossy(retired)
        );
    }
}

#[test]
fn no_coordinator_family_admits_persistence() {
    for family in StateFamily::ALL {
        assert_eq!(
            family.durability_admission(),
            DurabilityAdmission::Forbidden
        );
        assert!(family.persistent_prefix().is_none());
    }
}
