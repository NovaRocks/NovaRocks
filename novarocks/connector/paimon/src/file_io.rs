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

//! The SDK receives a request-scoped provider, never the bucket-wide operator.
mod service;

use crate::access::Installation;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_fs::{FileCancellation, FileError, FileErrorKind, FileRangeBinding, FileResult};
use opendal::{OperationContext, Operator};
use paimon::io::{FileIO, FileIOBuilder, FileIOProvider};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct Warehouse(String);

fn denied() -> FileError {
    FileError::new(
        FileErrorKind::Permission,
        "outside the authorized Paimon warehouse or ambiguous object name",
    )
}

// Compare literal object keys. In particular, %2F does not delimit a component.
fn check_key(key: &str) -> FileResult<()> {
    let body = key.strip_suffix('/').unwrap_or(key);
    if key.trim() != key
        || key.contains(['?', '#', '\\'])
        || key.chars().any(char::is_control)
        || body.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(denied());
    }
    Ok(())
}

impl Warehouse {
    pub(crate) fn parse(uri: &str) -> FileResult<Self> {
        let rest = uri.strip_prefix("s3://").ok_or_else(denied)?;
        check_key(rest)?;
        let bucket = rest.split('/').next().ok_or_else(denied)?;
        if !bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        {
            return Err(denied());
        }
        Ok(Self(uri.trim_end_matches('/').to_owned()))
    }

    pub(crate) fn uri(&self) -> &str {
        &self.0
    }

    pub(super) fn relative<'a>(&self, target: &'a str) -> FileResult<&'a str> {
        let suffix = target.strip_prefix(&self.0).ok_or_else(denied)?;
        if suffix.is_empty() || suffix == "/" {
            return Ok("");
        }
        let key = suffix.strip_prefix('/').ok_or_else(denied)?;
        check_key(key)?;
        Ok(key)
    }
}

#[derive(Default)]
pub(crate) struct Delivered {
    pub bytes: std::sync::atomic::AtomicU64,
    pub requests: std::sync::atomic::AtomicU64,
    pub nanos: std::sync::atomic::AtomicU64,
}

pub(crate) const RANGE_BYTES: u64 = 8 * 1024 * 1024;

pub struct ManagedIo {
    pub(crate) delivered: Arc<Delivered>,
    io: FileIO,
    stop: FileCancellation,
}

impl ManagedIo {
    pub(crate) fn new(
        installation: Arc<Installation>,
        request: ConnectorRequestContext,
        ranges: Option<FileRangeBinding>,
        stop: FileCancellation,
    ) -> Result<Self, ConnectorError> {
        stop.check()?;
        let delivered = Arc::new(Delivered::default());
        let provider = Provider(Arc::new(Session {
            delivered: delivered.clone(),
            installation,
            request,
            ranges,
            stop: stop.clone(),
        }));
        let io = FileIOBuilder::new("s3")
            .with_provider(Arc::new(provider))
            .build()
            .map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "invalid managed Paimon FileIO configuration",
                )
            })?;
        Ok(Self {
            io,
            stop,
            delivered,
        })
    }

    pub fn cancel(&self) {
        self.stop.cancel();
    }

    pub(crate) fn sdk(&self) -> &FileIO {
        &self.io
    }

    pub async fn list(&self, directory: &str) -> Result<Vec<String>, ConnectorError> {
        let entries = self.sdk().list_status(directory).await.map_err(sdk_error)?;
        Ok(entries.into_iter().map(|entry| entry.path).collect())
    }

    pub async fn size(&self, path: &str) -> Result<u64, ConnectorError> {
        let input = self.sdk().new_input(path).map_err(sdk_error)?;
        Ok(input.metadata().await.map_err(sdk_error)?.size)
    }

    /// Return a bounded input through the same SDK path used by table readers.
    pub async fn read_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> Result<bytes::Bytes, ConnectorError> {
        use paimon::io::FileRead;
        let input = self.sdk().new_input(path).map_err(sdk_error)?;
        let reader = input.reader().await.map_err(sdk_error)?;
        reader.read(range).await.map_err(sdk_error)
    }
}

pub(crate) fn sdk_error(error: paimon::Error) -> ConnectorError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(detail) = cause {
        if let Some(file) = detail.downcast_ref::<FileError>() {
            return ConnectorError::from(file);
        }
        if let Some(connector) = detail.downcast_ref::<ConnectorError>() {
            return connector.clone();
        }
        cause = detail.source();
    }
    match error {
        paimon::Error::DataInvalid { .. }
        | paimon::Error::ConfigInvalid { .. }
        | paimon::Error::DataTypeInvalid { .. } => {
            ConnectorError::new(ConnectorErrorKind::CorruptData, "invalid Paimon metadata")
        }
        paimon::Error::Unsupported { .. } => ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "unsupported Paimon operation",
        ),
        _ => ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "Paimon storage operation failed",
        ),
    }
}

struct Session {
    delivered: Arc<Delivered>,
    installation: Arc<Installation>,
    request: ConnectorRequestContext,
    ranges: Option<FileRangeBinding>,
    stop: FileCancellation,
}

struct Provider(Arc<Session>);

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Paimon read-only storage")
    }
}

#[async_trait::async_trait]
impl FileIOProvider for Provider {
    async fn create(&self, path: &str) -> paimon::Result<(Operator, String)> {
        let session = &self.0;
        session.stop.check().map_err(service::error)?;
        let relative = session
            .installation
            .warehouse()
            .relative(path)
            .map_err(service::error)?;
        let service = service::ReadOnly::new(session.clone());
        Ok((
            Operator::from_parts(OperationContext::default(), Arc::new(service)),
            relative.to_owned(),
        ))
    }

    async fn write_atomic_if_not_exists(
        &self,
        _: &str,
        _: bytes::Bytes,
    ) -> paimon::Result<Option<bool>> {
        Err(paimon::Error::Unsupported {
            message: "read-only Paimon warehouse".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_literal_warehouse_descendants_are_addressable() {
        let warehouse = Warehouse::parse("s3://lake/prod/").unwrap();
        assert_eq!(warehouse.relative("s3://lake/prod").unwrap(), "");
        assert_eq!(
            warehouse.relative("s3://lake/prod/a%2Fb/").unwrap(),
            "a%2Fb/"
        );
        for path in [
            "s3://lake/prod_backup/a",
            "s3://lake/prod/../a",
            "s3://lake/prod/./a",
            "s3://other/prod/a",
            "s3a://lake/prod/a",
            "file:///tmp/a",
            "s3://lake/prod/a//b",
            "s3://lake/prod/a ",
            "s3://lake/prod/ a",
            "s3://lake/prod/a?x",
            "s3://lake/prod/a#x",
            "s3://lake/prod//",
            "s3://lake/prod/a\\b",
        ] {
            assert!(warehouse.relative(path).is_err(), "{path}");
        }
    }
}

#[cfg(test)]
mod integration;
