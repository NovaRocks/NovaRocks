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

//! Deliver catalog reachability through the existing worker data runtime.
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_catalog::prune::{PruneOutcome, PruneTransport, SendPrune};
use novarocks_connector_types::CatalogHandle;
use novarocks_coordinator_rpc::transport::{CatalogPruneSendOutcome, prune_catalogs};
use novarocks_rpc_codec::catalog::PruneCatalogsRequest;
use std::collections::BTreeSet;
use std::sync::Arc;

impl PruneTransport for CoordinatorDataRuntime {
    fn prepare(&self, reachable: BTreeSet<CatalogHandle>) -> Result<SendPrune, String> {
        let request = PruneCatalogsRequest::new(reachable).map_err(|error| error.to_string())?;
        let runtime = self.clone();
        Ok(Arc::new(move |endpoint, process, timeout| {
            prune_catalogs(&runtime, endpoint, process, &request, timeout).map(|response| {
                match response {
                    CatalogPruneSendOutcome::Accepted => PruneOutcome::Accepted,
                    CatalogPruneSendOutcome::Rejected { safe_detail } => {
                        PruneOutcome::Rejected { safe_detail }
                    }
                }
            })
        }))
    }
    fn spawn(&self, work: futures::future::BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()> {
        self.spawn(work)
    }
}
