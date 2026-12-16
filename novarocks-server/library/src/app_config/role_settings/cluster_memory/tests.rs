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

// Exercise the FE's private derivation rules before publication to role metadata.
use super::*;

#[test]
fn cluster_memory_limits_derive_total_only_when_missing() {
    assert_eq!(
        limits(None, None).unwrap(),
        ClusterMemoryLimits {
            user_bytes: 20 << 30,
            total_bytes: 40 << 30
        }
    );
    assert_eq!(
        limits(Some("1.5kB"), None).unwrap(),
        ClusterMemoryLimits {
            user_bytes: 1536,
            total_bytes: 3072
        }
    );
    assert_eq!(
        limits(Some("0B"), None).unwrap(),
        ClusterMemoryLimits {
            user_bytes: 0,
            total_bytes: 0
        }
    );
    let maximum = "9223372036854775807B";
    assert!(matches!(
        limits(Some(maximum), None),
        Err(LimitError::User(_))
    ));
    assert_eq!(
        limits(Some(maximum), Some(maximum)).unwrap(),
        ClusterMemoryLimits {
            user_bytes: i64::MAX as u64,
            total_bytes: i64::MAX as u64
        }
    );
    assert!(matches!(
        limits(Some("1GB"), Some("1B")),
        Err(LimitError::Total(_))
    ));
    assert!(matches!(
        limits(Some("50%"), None),
        Err(LimitError::User(_))
    ));
    assert!(matches!(
        limits(None, Some("-1B")),
        Err(LimitError::Total(_))
    ));
}

#[test]
fn derived_total_inherits_the_user_source_visibility() {
    assert_eq!(
        visibility(true, None),
        (Visibility::Private, Visibility::Private)
    );
    assert_eq!(
        visibility(true, Some(false)),
        (Visibility::Private, Visibility::Public)
    );
    assert_eq!(
        visibility(false, Some(true)),
        (Visibility::Public, Visibility::Private)
    );
}

#[test]
fn cluster_memory_policy_requires_a_supported_killer() {
    use LowMemoryKillerPolicy::*;
    assert_eq!(
        LowMemoryKillerPolicy::default(),
        TotalReservationOnBlockedNodes
    );
    for text in ["total-reservation", "ToTal-RESERVATION"] {
        assert_eq!(LowMemoryKillerPolicy::parse(text), Ok(TotalReservation));
    }
    for text in [
        "total-reservation-on-blocked-nodes",
        "TOTAL-Reservation-On-Blocked-Nodes",
    ] {
        assert_eq!(
            LowMemoryKillerPolicy::parse(text),
            Ok(TotalReservationOnBlockedNodes)
        );
    }
    for text in ["none", "NoNe"] {
        assert_eq!(
            LowMemoryKillerPolicy::parse(text),
            Err("Disabling the low-memory killer is unsupported")
        );
    }
    assert!(LowMemoryKillerPolicy::parse("unknown").is_err());
}
