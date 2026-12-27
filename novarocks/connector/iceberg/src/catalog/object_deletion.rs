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

//! Statement authorization and receipt ordering for Iceberg file deletion.

use std::future::Future;

use novarocks_connector_api::connector::{ConnectorPublication, ConnectorRequestContext};
use novarocks_connector_types::ConnectorError;
use novarocks_fs::FsScheme;

use super::listing_admission::ListingAdmission;
use crate::access_binding::IcebergReadBinding;
use crate::fs_io::IcebergFsAccess;

/// S3 DeleteObjects accepts at most 1,000 keys in one request.
pub(crate) const DELETE_BATCH_SIZE: usize = 1000;

pub(crate) fn delete_batch_size(access: &IcebergFsAccess) -> usize {
    effective_batch_size(
        access.handle().scheme(),
        access.operator().info().capability().delete_max_size,
    )
}

fn effective_batch_size(scheme: FsScheme, limit: Option<usize>) -> usize {
    if scheme == FsScheme::ObjectStore {
        limit.unwrap_or(1).clamp(1, DELETE_BATCH_SIZE)
    } else {
        1
    }
}

#[test]
fn object_deletion_honors_the_backend_limit_and_single_delete_only_handles() {
    assert_eq!(
        effective_batch_size(FsScheme::ObjectStore, Some(1200)),
        1000
    );
    assert_eq!(effective_batch_size(FsScheme::ObjectStore, Some(27)), 27);
    assert_eq!(effective_batch_size(FsScheme::ObjectStore, None), 1);
    assert_eq!(effective_batch_size(FsScheme::Local, Some(40)), 1);
    assert_eq!(effective_batch_size(FsScheme::Hdfs, None), 1);
}

pub(crate) struct ObjectDeletion<'a> {
    pub(crate) context: &'a ConnectorRequestContext,
    pub(crate) binding: &'a IcebergReadBinding,
    pub(crate) admission: &'a ListingAdmission,
}

impl ObjectDeletion<'_> {
    // Design: ADR-0340 (docs/adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)
    pub(crate) async fn send(
        &self,
        operation: &ConnectorPublication,
        location: &str,
        check: impl Fn() -> Result<(), ConnectorError>,
        call: impl Future<Output = Result<(), ConnectorError>>,
        settle: impl FnOnce(Result<(), ConnectorError>) -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        self.admission
            .run_wait_for_exit(self.context, async {
                check()?;
                let _io = self.binding.admit_non_http_io(location).await?;
                check()?;
                self.context.publication_obligation_started()?;
                check()?;
                operation.authorize()?;
                // Record the result before the outer wait can project a concurrent stop.
                // The S3 signer admits actual HTTP requests inside the authorized call.
                settle(call.await)
            })
            .await
    }
}

/// A storage transport may have wrapped the original statement admission error.
pub(crate) fn original_storage_failure(
    error: &(dyn std::error::Error + 'static),
) -> Option<ConnectorError> {
    let mut source = Some(error);
    while let Some(cause) = source {
        if let Some(error) = cause.downcast_ref::<ConnectorError>() {
            return Some(error.clone());
        }
        source = cause.source();
    }
    None
}
