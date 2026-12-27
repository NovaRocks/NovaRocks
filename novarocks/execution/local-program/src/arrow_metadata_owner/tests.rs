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

//! Inspect the original private allocation failure shared by cloned metadata errors.

use super::*;
use novarocks_failure_types::{FailureClass, FailureProjection};
#[test]
fn actual_standard_reservation_source_survives_clone_without_inferred_quota() {
    use std::error::Error;
    let source = Vec::<u8>::new().try_reserve(usize::MAX).unwrap_err();
    let failure = MetadataOwnerError::allocation_failed(source);
    let copied = failure.clone();
    assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
    assert_eq!(failure.failure_fact().reason().code(), 2);
    assert!(failure.failure_fact().resource().is_none());
    let source = failure.source().unwrap().source().unwrap();
    let copied_source = copied.source().unwrap().source().unwrap();
    assert!(std::ptr::eq(source, copied_source));
    assert!(
        source
            .source()
            .unwrap()
            .is::<std::collections::TryReserveError>()
    );
}
