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

use super::*;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureClass, FailureProjection};

#[test]
fn connector_row_mutation_refusal_keeps_its_original_fact_through_dml() {
    for denied in [false, true] {
        for kind in [
            ConnectorErrorKind::InvalidRequest,
            ConnectorErrorKind::Internal,
            ConnectorErrorKind::Cancelled,
            ConnectorErrorKind::DeadlineExceeded,
            ConnectorErrorKind::ResourceExhausted,
            ConnectorErrorKind::Unavailable,
        ] {
            // Identical diagnostic text cannot give a system or control
            // failure the InvalidRequest author's user-error identity.
            let original =
                ConnectorError::new(kind, "Row-level changes require an Iceberg v2 or v3 table");
            let fact = original.failure_fact();
            let outcome = if denied {
                Ok(ConnectorRowMutationPreparationOutcome::Denied(original))
            } else {
                Err(original)
            };
            let failure = match row_mutation_preparation(outcome) {
                Ok(_) => panic!("scripted connector refusal cannot prepare a mutation"),
                Err(failure) => failure.into_dml_error(None),
            };
            let application = failure
                .application_error()
                .expect("typed application error");
            let source = application
                .failure_cause()
                .expect("original connector cause");
            let connector = source
                .downcast_ref::<ConnectorError>()
                .expect("original ConnectorError remains available");
            assert_eq!(connector.kind(), kind);
            assert_eq!(source.failure_fact(), fact);
            assert_eq!(failure.execution_failure().unwrap().fact(), fact);
            let expected_class = match kind {
                ConnectorErrorKind::InvalidRequest => FailureClass::Data,
                ConnectorErrorKind::Internal => FailureClass::Unexpected,
                ConnectorErrorKind::Cancelled | ConnectorErrorKind::DeadlineExceeded => {
                    FailureClass::Control
                }
                ConnectorErrorKind::ResourceExhausted => FailureClass::Resource,
                ConnectorErrorKind::Unavailable => FailureClass::Dependency,
                _ => unreachable!(),
            };
            assert_eq!(fact.class(), expected_class);
        }
    }
}

#[test]
fn nonconnector_row_mutation_diagnostics_keep_the_existing_engine_route() {
    let failure = DmlExecutionError::from(
        "InvalidRequest: Row-level changes require an Iceberg v2 or v3 table".to_owned(),
    )
    .into_dml_error(None);
    assert!(failure.application_error().is_none());
    assert!(failure.execution_failure().is_none());
    assert!(failure.to_string().starts_with("Executor:"));
}
