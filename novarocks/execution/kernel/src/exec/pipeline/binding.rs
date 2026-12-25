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

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::exec::node::scan::ScanOp;
use crate::runtime::exchange::ExchangeReceiveEndpoint;

/// The receive endpoint of every exchange input, keyed by its receiver node.
#[derive(Clone, Debug, Default)]
pub struct ExchangeBindings(BTreeMap<i32, Arc<ExchangeReceiveEndpoint>>);

impl ExchangeBindings {
    pub fn insert(&mut self, node_id: i32, endpoint: Arc<ExchangeReceiveEndpoint>) {
        self.0.insert(node_id, endpoint);
    }
    pub fn get(&self, node_id: i32) -> Option<Arc<ExchangeReceiveEndpoint>> {
        self.0.get(&node_id).cloned()
    }
    /// Every bound receiver node id, ascending.
    pub fn node_ids(&self) -> impl Iterator<Item = i32> + '_ {
        self.0.keys().copied()
    }
}

/// Per-node scan bindings: the instance-local bound `ScanOp` keyed by node_id.
#[derive(Clone, Default)]
pub struct ScanBindings(BTreeMap<i32, Arc<dyn ScanOp>>);

impl ScanBindings {
    pub fn insert(&mut self, node_id: i32, op: Arc<dyn ScanOp>) {
        self.0.insert(node_id, op);
    }
    pub fn get(&self, node_id: i32) -> Option<Arc<dyn ScanOp>> {
        self.0.get(&node_id).cloned()
    }
    /// Every bound scan node id, ascending.
    pub fn node_ids(&self) -> impl Iterator<Item = i32> + '_ {
        self.0.keys().copied()
    }
}

// `dyn ScanOp` is not `Debug`, so print only the bound node ids. Enough for
// `Result::expect_err`-style diagnostics without touching the ops.
impl std::fmt::Debug for ScanBindings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanBindings")
            .field("node_ids", &self.0.keys().collect::<Vec<_>>())
            .finish()
    }
}
