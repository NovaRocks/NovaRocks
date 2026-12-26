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

//! Shared real workload and progress substrate for metadata source tests.
use std::{
    future::Future,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    task::{Context, Poll, Waker},
};

use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorMetadataMaintenanceIoProfile,
};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::session_control::GovernedStatementResidual;
use novarocks_query::statement_error::StatementError;
use novarocks_query::test_support::AdmittedQuery;
use novarocks_query_admission::{AdmissionConfig, CancellationReason};
use novarocks_resource_api::SharedDependency;

use super::MetadataIoAdmission;

// This creates the real original substrate and actual result configuration;
// neither the dependency count nor profile geometry is a quota.
pub(crate) fn original_governor() -> (StatementService, AdmittedQuery) {
    let count = 8;
    let control = StatementService::new(
        AdmissionConfig {
            query_concurrency_limit: count,
            ..AdmissionConfig::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();

    control.admission.open();
    let root = control.test_query();
    (control, root)
}

/// Quote the real production source body through its owning module.
pub(crate) fn body_metadata_bytes() -> u64 {
    super::MetadataIoAdmission::body_metadata_bytes().unwrap()
}

/// Check that a statement residual retires after its I/O source met an ordinary
/// refusal: with a request that was stopped and has exited, and with a source
/// that the statement was cancelled too early to start.
pub(crate) fn refused_statement_io(
    residual: impl Fn(Arc<MetadataIoAdmission>) -> Box<dyn GovernedStatementResidual>,
) {
    for started in [true, false] {
        refused_statement_io_case(&residual, started);
    }
}

fn refused_statement_io_case(
    residual: &impl Fn(Arc<MetadataIoAdmission>) -> Box<dyn GovernedStatementResidual>,
    started: bool,
) {
    let (control, root) = original_governor();
    let bytes = body_metadata_bytes();
    let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroU64::new(bytes).unwrap(),
        NonZeroU64::new(128).unwrap(),
        vec![SharedDependency::LocalHost],
    )
    .unwrap();
    let io = MetadataIoAdmission::new(root.statement.clone(), profile, bytes).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    if started {
        assert!(io.poll_progress(&root.statement, &mut cx).unwrap());
        let mut refused = Box::pin(io.request(SharedDependency::LocalHost).unwrap().admitted());
        root.statement.cancel(CancellationReason::Requested);
        io.poll_progress(&root.statement, &mut cx).unwrap();
        assert!(matches!(
            refused.as_mut().poll(&mut cx),
            Poll::Ready(Err(_))
        ));
    } else {
        root.statement.cancel(CancellationReason::Requested);
        assert!(io.poll_progress(&root.statement, &mut cx).is_err());
    }
    assert!(matches!(io.failure(), Some(StatementError::Cancelled(_))));
    assert!(io.health_failure().is_none());

    let mut residual = residual(io);
    assert!(matches!(
        residual.poll_retirement(&mut cx),
        Poll::Ready(Ok(
            novarocks_query::session_control::ResidualDisposition::Retired
        ))
    ));
    drop(residual);

    root.statement.settle();
    control.admission.close();
    control.assert_idle();
}
