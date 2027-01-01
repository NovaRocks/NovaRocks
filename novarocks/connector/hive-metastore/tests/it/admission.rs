// SPDX-License-Identifier: Apache-2.0

use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoProgressSource,
    ConnectorIoRequest, ConnectorIoRequestSource, ConnectorPayloadRetentionGuard,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_resource_api::SharedDependency;
use std::{
    any::Any,
    num::NonZeroU64,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

#[derive(Default)]
pub(super) struct Admissions {
    pub(super) seen: Mutex<Vec<String>>,
    pub(super) deny: Option<String>,
}

impl ConnectorIoAdmissionPort for Admissions {
    fn request(&self, dependency: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
        let SharedDependency::Thrift(origin) = dependency else {
            panic!("expected a Thrift dependency")
        };
        let uri = origin.as_str();
        self.seen.lock().unwrap().push(uri.to_owned());
        if self.deny.as_deref() == Some(uri) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "endpoint denied",
            ));
        }
        Ok(ConnectorIoRequest::from_original(Arc::new(Granted)))
    }

    fn request_owned(&self, _: NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
        unreachable!()
    }
    fn publication_obligation_started(&self) {
        unreachable!()
    }
    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        unreachable!()
    }
}

struct Granted;
impl ConnectorIoRequestSource for Granted {
    fn exit_waker(&self) -> Waker {
        Waker::noop().clone()
    }
    fn poll_admitted(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(Ok(()))
    }
    fn poll_include_dependency(
        &self,
        _: &SharedDependency,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        unreachable!()
    }
    fn reserve_stream(&self) -> Result<(), ConnectorError> {
        unreachable!()
    }
    fn stream_closed(&self) {
        unreachable!()
    }
    fn install_stream_cleanup_in(
        &self,
        _: &mut Option<ConnectorIoCleanupFuture>,
    ) -> Result<(), ConnectorError> {
        unreachable!()
    }
    fn stream_custody_lost(&self) {
        unreachable!()
    }
    fn record_cleanup_failure(&self, _: Box<dyn Any + Send>) -> Result<(), Box<dyn Any + Send>> {
        unreachable!()
    }
    fn attach_original_progress(
        &self,
        _: Arc<dyn ConnectorIoProgressSource>,
    ) -> Result<(), ConnectorError> {
        unreachable!()
    }
}
