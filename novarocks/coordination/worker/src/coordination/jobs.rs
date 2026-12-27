// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::TaskIngressRetirement;
use novarocks_execution_types::TaskIdentity;
use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub(crate) enum NodeJob {
    Materialize,
    Execute(TaskIdentity),
    Apply(TaskIdentity),
    ApplyShared,
    Dispose(u64),
    SealRoot(TaskIdentity),
    Release,
}

/// The outer supervisor keeps the unsent answers when a writer fails.
pub(crate) struct ExecutionWaits {
    pub start: Option<oneshot::Sender<()>>,
    pub stopped: Option<oneshot::Sender<()>>,
    pub retirement: Option<oneshot::Sender<TaskIngressRetirement>>,
}
