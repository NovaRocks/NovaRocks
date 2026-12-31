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

//! Refuse a known worker authorization mismatch before handing out the split.
//! Metadata consumed by the coordinator keeps its own file authorization.

use super::{
    ConnectorError, ConnectorSplitBatch, DynamicFilterSnapshot, IcebergChangeSplit,
    IcebergColumnHandle, IcebergTypedBoundary, TypedConnectorSplitSource,
};
use crate::access_binding::IcebergReadBinding;
use crate::typed_read::IcebergReadSplit;
use std::task::{Context, Poll};

pub(super) struct WorkerFiles {
    pub(super) source: Box<dyn TypedConnectorSplitSource<IcebergTypedBoundary>>,
    pub(super) binding: IcebergReadBinding,
}

impl WorkerFiles {
    fn admit(
        &self,
        batch: ConnectorSplitBatch<IcebergReadSplit>,
    ) -> Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError> {
        for split in batch.splits() {
            let data = match split {
                IcebergReadSplit::Data(data) => data,
                IcebergReadSplit::ChangeWindow(change) => {
                    if let IcebergChangeSplit::VisibilityDifference(rows) = change {
                        for delete in rows.from_deletes().iter() {
                            self.binding.admit_worker_location(delete?.path())?;
                        }
                    }
                    change.data()
                }
                IcebergReadSplit::TableChanges(change) => {
                    self.binding.admit_worker_location(change.path())?;
                    continue;
                }
                IcebergReadSplit::SystemManifest(split) => {
                    self.binding
                        .admit_worker_location(split.manifest().path())?;
                    continue;
                }
                IcebergReadSplit::SystemRelation(_) => continue,
            };
            self.binding.admit_worker_location(data.path())?;
            for delete in data.deletes().iter() {
                self.binding.admit_worker_location(delete?.path())?;
            }
        }
        Ok(batch)
    }
}

impl TypedConnectorSplitSource<IcebergTypedBoundary> for WorkerFiles {
    fn profile_snapshot(
        &self,
    ) -> novarocks_connector_api::connector::read_stack::SplitSourceProfile {
        self.source.profile_snapshot()
    }

    fn initial_dynamic_filter_wait_request(&self) -> std::time::Duration {
        self.source.initial_dynamic_filter_wait_request()
    }

    fn default_initial_wait_cap(&self) -> Option<std::time::Duration> {
        self.source.default_initial_wait_cap()
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError> {
        let batch = self.source.next_batch(max_size, filter)?;
        self.admit(batch)
    }

    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
        filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Poll<Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError>> {
        let batch = std::task::ready!(self.source.poll_next_batch(cx, max_size, filter))?;
        Poll::Ready(self.admit(batch))
    }

    fn is_finished(&self) -> bool {
        self.source.is_finished()
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.source.close()
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.source.poll_close(cx)
    }
}
