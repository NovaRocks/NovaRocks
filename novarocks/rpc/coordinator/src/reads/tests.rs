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

//! White-box: these exits happen before any reply exists, and a peer cannot
//! provoke all of them. The rows a peer can provoke are checked in the FE.
use super::*;
use crate::transport::ChannelAcquisitionError;
use std::io::{Error, ErrorKind};

#[test]
fn a_channel_that_was_never_obtained_is_retried_unless_its_binding_is_wrong() {
    let fatal = root_channel_failure(&ChannelAcquisitionError::fatal("private binding detail"));
    assert!(matches!(fatal.kind, RootFailureKind::ResultProtocol) && !fatal.retryable);
    for error in [
        ChannelAcquisitionError::retryable_network("private dial detail"),
        ChannelAcquisitionError::LocalInternal("private local detail".into()),
    ] {
        let refused = root_channel_failure(&error);
        assert!(matches!(refused.kind, RootFailureKind::TransportRefused) && refused.retryable);
        assert!(!refused.detail.contains("private"));
    }
}

#[test]
fn an_unready_channel_reports_a_lost_backend_only_with_evidence() {
    let lost = root_unready_failure(&Error::from(ErrorKind::ConnectionReset));
    assert!(matches!(lost.kind, RootFailureKind::BackendLost) && lost.retryable);
    let unready = root_unready_failure(&Error::other("connection closed"));
    assert!(matches!(unready.kind, RootFailureKind::TransportRefused) && unready.retryable);
}

#[test]
fn a_status_with_no_cause_reports_no_chain() {
    assert!(transport_error_chain(&tonic::Status::resource_exhausted("full")).is_empty());
}

#[test]
fn only_a_lost_final_read_counts_as_unanswered() {
    for code in [
        tonic::Code::Unavailable,
        tonic::Code::DeadlineExceeded,
        tonic::Code::Cancelled,
        tonic::Code::Unknown,
    ] {
        assert!(matches!(
            classify_final_read_status("read", &tonic::Status::new(code, "same detail")),
            FinalReadError::Unanswered(detail) if detail.contains("same detail")
        ));
    }
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::NotFound,
        tonic::Code::PermissionDenied,
        tonic::Code::ResourceExhausted,
        tonic::Code::FailedPrecondition,
        tonic::Code::OutOfRange,
        tonic::Code::Unimplemented,
        tonic::Code::Internal,
        tonic::Code::DataLoss,
        tonic::Code::Unauthenticated,
    ] {
        assert!(matches!(
            classify_final_read_status("read", &tonic::Status::new(code, "same detail")),
            FinalReadError::Refused(detail) if detail.contains("same detail")
        ));
    }
}

#[test]
fn only_a_fatal_connection_failure_refuses_a_final_read() {
    assert!(matches!(
        FinalReadError::from(ChannelAcquisitionError::fatal("wrong key")),
        FinalReadError::Refused(detail) if detail.contains("wrong key")
    ));
    assert!(matches!(
        FinalReadError::from(ChannelAcquisitionError::retryable_network("reset")),
        FinalReadError::Unanswered(detail) if detail.contains("reset")
    ));
}

#[test]
fn an_unsealed_node_record_is_not_an_answer() {
    assert!(matches!(
        classify_node_outcome(OperationOutcome::OperationTimedOut),
        Err(FinalReadError::Unanswered(_))
    ));
    for outcome in [OperationOutcome::Gone, OperationOutcome::ResourceExhausted] {
        assert!(matches!(
            classify_node_outcome(outcome),
            Ok(FinalNodeExecutionInfoRead::Unavailable(original)) if original == outcome
        ));
    }
}
