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

//! Cleanup retains the primary error and the independent cluster and fixture failures.

use super::super::{ObservedScenarioFailure, finish_observed_scenario};

#[test]
fn cleanup_keeps_owned_primary_and_secondary_error_sources() {
    let primary = std::fs::File::open("/dev/null/no-original-file").unwrap_err();
    let error = finish_observed_scenario(
        Some(primary.into()),
        Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into()),
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into()),
    )
    .unwrap_err();
    let owned = error.downcast_ref::<ObservedScenarioFailure>().unwrap();
    assert!(
        owned
            .primary
            .as_ref()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .is_some()
    );
    assert_eq!(
        owned
            .cluster
            .as_ref()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert!(owned.fixture.is_some());
    assert!(finish_observed_scenario(None, Ok(()), Ok(())).is_ok());
}
