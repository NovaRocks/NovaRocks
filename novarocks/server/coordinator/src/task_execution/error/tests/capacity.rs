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

//! Check private input projection at the original task boundary.

use super::super::*;
use novarocks_execution_types::failure::{FailureClass, FailureProjection, ResourceDimension};
#[test]
fn measured_request_bytes_and_known_zero_survive_the_canonical_boundary() {
    use novarocks_coordination_types::CapacityBound;
    for bound in [
        CapacityBound::OperationBytes {
            limit: 0,
            actual: 0,
        },
        CapacityBound::OperationBytes {
            limit: 7,
            actual: 11,
        },
    ] {
        let original = bound.failure_fact();
        let failure = novarocks_attempt::failure::AttemptFailure::TaskProtocol(Box::new(
            novarocks_attempt::error::TaskExecutionError::Capacity(bound),
        ));
        let projected =
            novarocks_attempt::port_projection::project_failure(&failure, &mut |_| None).unwrap();
        let input = projected.input();
        assert_eq!(input.fact(), original);
        let facts = input.fact().resource().unwrap();
        assert_eq!(facts.dimension, ResourceDimension::Bytes);
        let (limit, actual) = match bound {
            CapacityBound::OperationBytes { limit, actual } => (limit, actual),
            _ => unreachable!(),
        };
        assert_eq!(facts.limit, Some(limit as u64));
        assert_eq!(facts.requested, Some(actual as u64));
        assert_eq!(facts.required_growth, None);
        assert_eq!(facts.live, None);
        assert_eq!(facts.committed, None);
        assert_eq!(input.fact().class(), FailureClass::Resource);
    }
}
#[test]
fn descriptor_and_request_boundaries_delegate_the_original_owner_fact() {
    use novarocks_execution_types::failure::FailureProjection;
    let descriptor = DescriptorError::SenderOrdinalOutOfRange {
        ordinal: 1,
        count: 1,
    };
    assert_eq!(
        TaskExecutionError::Descriptor(descriptor.clone())
            .preparation_input()
            .fact(),
        descriptor.failure_fact()
    );
    let request = RequestError::EmptyEdgeSet;
    assert_eq!(
        TaskExecutionError::Request(request.clone())
            .preparation_input()
            .fact(),
        request.failure_fact()
    );
}
