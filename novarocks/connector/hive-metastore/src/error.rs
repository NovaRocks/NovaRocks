// SPDX-License-Identifier: Apache-2.0

use crate::wire::generated as rpc;
use novarocks_resource_api::ThriftServiceOrigin;
use std::fmt;

pub type Result<T> = std::result::Result<T, MetastoreError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    SetUgi,
    GetAllDatabases,
    GetDatabases,
    GetDatabase,
    GetTableMeta,
    GetTableNamesByFilter,
    GetTableRequest,
    GetTable,
    GetFields,
    GetPartitionNames,
    GetPartitionNamesByValues,
    GetPartition,
    GetPartitionsByNames,
    GetTableStatistics,
    GetPartitionStatistics,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    Admission,
    PermissionDenied,
    Cancelled,
    Deadline,
    Connect,
    Transport,
    Timeout,
    UnknownMethod,
    Missing,
    InvalidObject,
    Metastore,
    Application,
    InvalidResponse,
    InvalidRequest,
    Worker,
}

/// Display never includes a client identity, raw HMS exception or table parameters.
/// Keep the original exception for diagnostics and for the method-level retry policy.
#[derive(Debug)]
pub struct MetastoreError {
    pub endpoint: Option<ThriftServiceOrigin>,
    pub method: Method,
    pub kind: ErrorKind,
    cause: Box<dyn std::error::Error + Send + Sync>,
}

impl MetastoreError {
    pub(crate) fn new<'a>(
        endpoint: impl Into<Option<&'a ThriftServiceOrigin>>,
        method: Method,
        kind: ErrorKind,
        cause: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self {
            endpoint: endpoint.into().cloned(),
            method,
            kind,
            cause: cause.into(),
        }
    }

    pub(crate) fn control(
        endpoint: &ThriftServiceOrigin,
        method: Method,
        error: novarocks_connector_types::ConnectorError,
    ) -> Self {
        use novarocks_connector_types::ConnectorErrorKind;
        let kind = match error.kind() {
            ConnectorErrorKind::DeadlineExceeded => ErrorKind::Deadline,
            ConnectorErrorKind::Cancelled => ErrorKind::Cancelled,
            ConnectorErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            _ => ErrorKind::Admission,
        };
        Self::new(endpoint, method, kind, error)
    }

    pub(crate) fn rpc(
        endpoint: &ThriftServiceOrigin,
        method: Method,
        error: thrift::Error,
    ) -> Self {
        use thrift::{ApplicationErrorKind, Error, TransportErrorKind};
        let kind = match &error {
            Error::Application(e) => match e.kind {
                ApplicationErrorKind::UnknownMethod => ErrorKind::UnknownMethod,
                ApplicationErrorKind::MissingResult
                | ApplicationErrorKind::InvalidMessageType
                | ApplicationErrorKind::WrongMethodName
                | ApplicationErrorKind::BadSequenceId
                | ApplicationErrorKind::ProtocolError => ErrorKind::InvalidResponse,
                _ => ErrorKind::Application,
            },
            Error::Transport(e) => match e.kind {
                TransportErrorKind::TimedOut => ErrorKind::Timeout,
                TransportErrorKind::NegativeSize | TransportErrorKind::SizeLimit => {
                    ErrorKind::InvalidResponse
                }
                _ => ErrorKind::Transport,
            },
            Error::Protocol(_) => ErrorKind::InvalidResponse,
            Error::User(e)
                if e.is::<rpc::NoSuchObjectException>()
                    || e.is::<rpc::UnknownDBException>()
                    || e.is::<rpc::UnknownTableException>() =>
            {
                ErrorKind::Missing
            }
            Error::User(e) if e.is::<rpc::InvalidObjectException>() => ErrorKind::InvalidObject,
            // These methods have no separate access-denied exception in the IDL.
            // A MetaException is a service failure, including an authorization denial.
            Error::User(_) => ErrorKind::Metastore,
        };
        Self::new(endpoint, method, kind, error)
    }
}

impl fmt::Display for MetastoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hive Metastore {:?} failed", self.method)?;
        if let Some(origin) = &self.endpoint {
            write!(f, " at {}", origin.as_str())?;
        }
        write!(f, " ({:?})", self.kind)
    }
}

impl std::error::Error for MetastoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_failure_types::{FailureFact, FailureProjection};
#[derive(Debug)]
struct ServiceFailure(Kind, MetastoreError);
impl std::fmt::Display for ServiceFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.1.fmt(f)
    }
}
impl std::error::Error for ServiceFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.1)
    }
}
impl FailureProjection for ServiceFailure {
    fn failure_fact(&self) -> FailureFact {
        self.0.failure_fact()
    }
}
impl From<MetastoreError> for Error {
    fn from(error: MetastoreError) -> Error {
        if let Some(cause) =
            std::error::Error::source(&error).and_then(|e| e.downcast_ref::<Error>())
        {
            return cause.clone();
        }
        let kind = match error.kind {
            ErrorKind::Cancelled => {
                return Error::observed_cancellation("Hive Metastore request cancelled");
            }
            ErrorKind::Deadline => {
                return Error::observed_deadline("Hive Metastore deadline elapsed");
            }
            ErrorKind::PermissionDenied => Kind::PermissionDenied,
            ErrorKind::InvalidResponse | ErrorKind::InvalidObject => Kind::CorruptData,
            ErrorKind::InvalidRequest => Kind::InvalidRequest,
            ErrorKind::Worker => Kind::Internal,
            _ => Kind::Unavailable,
        };
        Error::from_domain(kind, ServiceFailure(kind, error))
    }
}
