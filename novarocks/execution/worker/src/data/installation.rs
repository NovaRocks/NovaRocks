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

use crate::root_result_channel::RootResultChannel;
use novarocks_execution::runtime::exchange::ExchangeReceiveEndpoint;
use novarocks_execution_types::{
    TaskDescriptor, TaskIdentity, task_execution::creation::PreparedTaskFacts,
};
use std::{fmt, sync::Arc};
/// Pure preparation facts and the exact runtime owner created alongside them.
/// The node execution's creation transaction takes the optional root atomically;
/// transport handles never enter the shared execution-types vocabulary.
pub struct PreparedTaskInstallation {
    withdrawable_edges: std::collections::BTreeSet<novarocks_execution_types::ExchangeEdgeId>,
    facts: PreparedTaskFacts,
    root: Option<Arc<RootResultChannel>>,
    exchange: Box<[Arc<ExchangeReceiveEndpoint>]>,
}
impl std::fmt::Debug for PreparedTaskInstallation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedTaskInstallation")
            .field("facts", &self.facts)
            .field("has_root", &self.root.is_some())
            .finish()
    }
}
impl PreparedTaskInstallation {
    pub fn new(
        facts: PreparedTaskFacts,
        root: Option<Arc<RootResultChannel>>,
    ) -> Result<Self, PreparedInstallationFailure> {
        if root.is_some()
            && facts.sink_kind() != novarocks_execution_types::FragmentSinkKind::Result
        {
            return Err(PreparedInstallationFailure::RootSink);
        }
        Ok(Self {
            facts,
            root,
            withdrawable_edges: Default::default(),
            exchange: Default::default(),
        })
    }
    pub fn facts(&self) -> PreparedTaskFacts {
        self.facts
    }
    pub fn validate_task(
        &self,
        descriptor: &TaskDescriptor,
    ) -> Result<(), PreparedInstallationFailure> {
        if let Some(root) = self.root.as_ref()
            && root.spec().task != descriptor.identity()
        {
            return Err(PreparedInstallationFailure::RootTask {
                expected: descriptor.identity(),
                actual: root.spec().task,
            });
        }
        Ok(())
    }
    pub fn with_withdrawable_edges(
        mut self,
        edges: std::collections::BTreeSet<novarocks_execution_types::ExchangeEdgeId>,
    ) -> Self {
        self.withdrawable_edges = edges;
        self
    }
    /// The complete receive endpoints of this Task. The node execution owns
    /// them from installation on, and the execution job still closes them.
    pub fn with_exchange_endpoints(
        mut self,
        endpoints: Box<[Arc<ExchangeReceiveEndpoint>]>,
    ) -> Self {
        self.exchange = endpoints;
        self
    }
    pub fn take_exchange_endpoints(&mut self) -> Box<[Arc<ExchangeReceiveEndpoint>]> {
        std::mem::take(&mut self.exchange)
    }
    pub fn into_parts(
        self,
    ) -> (
        PreparedTaskFacts,
        Option<Arc<RootResultChannel>>,
        std::collections::BTreeSet<novarocks_execution_types::ExchangeEdgeId>,
    ) {
        (self.facts, self.root, self.withdrawable_edges)
    }
}

#[derive(Debug)]
pub enum PreparedInstallationFailure {
    RootSink,
    RootTask {
        expected: novarocks_execution_types::TaskIdentity,
        actual: novarocks_execution_types::TaskIdentity,
    },
}
impl fmt::Display for PreparedInstallationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RootSink => f.write_str("bounded root channel requires a result sink"),
            Self::RootTask { expected, actual } => write!(
                f,
                "prepared root channel names a different task: expected {expected}, got {actual}"
            ),
        }
    }
}
impl std::error::Error for PreparedInstallationFailure {}
impl novarocks_execution_types::failure::FailureProjection for PreparedInstallationFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        FailureFact::new(
            FailureClass::Invariant,
            match self {
                Self::RootSink => R::PreparedRootSink,
                Self::RootTask { .. } => R::PreparedRootTask,
            }
            .reason(),
        )
    }
}

impl PreparedTaskInstallation {
    pub(crate) fn offer(
        self,
        task: TaskIdentity,
        data: Arc<super::NodeData>,
    ) -> novarocks_worker::TaskInstallation {
        let Self {
            withdrawable_edges,
            root,
            exchange,
            ..
        } = self;
        novarocks_worker::TaskInstallation {
            withdrawable_edges,
            install: Box::new(move || {
                data.endpoints.adopt(task, exchange);
                match root {
                    Some(channel) => data.roots.adopt(channel).map_err(|_| {
                        novarocks_worker_decisions::node_execution::CoreError::IllegalFact
                    }),
                    None => Ok(None),
                }
            }),
        }
    }
}
