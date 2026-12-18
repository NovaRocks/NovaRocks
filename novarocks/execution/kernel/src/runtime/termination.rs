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

//! Local termination observations. These never authorize a protocol transition.

use std::{fmt::Display, time::Duration};

use novarocks_observation_markers::{DETACHED_WORK, DETACHED_WORK_EXITED};
use prometheus::{IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkKind {
    Statement,
    Publication,
    ArtifactCleanup,
    SuccessResidual,
    LogicalCleanup,
    InternalCompute,
    Blocking,
    Task,
    NodeExecution,
    RootProducer,
}

impl WorkKind {
    fn label(self) -> &'static str {
        match self {
            Self::Statement => "statement",
            Self::Publication => "publication",
            Self::ArtifactCleanup => "artifact_cleanup",
            Self::SuccessResidual => "success_residual",
            Self::LogicalCleanup => "logical_cleanup",
            Self::InternalCompute => "internal_compute",
            Self::Blocking => "blocking",
            Self::Task => "task",
            Self::NodeExecution => "node_execution",
            Self::RootProducer => "root_producer",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DetachReason {
    Deadline,
    UnprovenExit,
    Shutdown,
}

impl DetachReason {
    fn label(self) -> &'static str {
        match self {
            Self::Deadline => "deadline",
            Self::UnprovenExit => "unproven_exit",
            Self::Shutdown => "shutdown",
        }
    }
}

/// Clones share one role's observations, including when both roles run locally.
#[derive(Clone, Debug)]
pub struct Termination {
    timeout: Duration,
    pending: IntGaugeVec,
    total: IntCounterVec,
}

impl Termination {
    pub const DEFAULT_TIMEOUT: Duration =
        novarocks_execution_types::DEFAULT_TASK_TERMINATION_TIMEOUT;

    pub fn coordinator(timeout: Duration) -> Self {
        use WorkKind::*;
        Self::new(
            timeout,
            &[
                Statement,
                Publication,
                ArtifactCleanup,
                SuccessResidual,
                LogicalCleanup,
                InternalCompute,
                Blocking,
            ],
        )
    }

    pub fn worker(timeout: Duration) -> Self {
        use WorkKind::*;
        Self::new(timeout, &[Task, NodeExecution, RootProducer])
    }

    fn new(timeout: Duration, kinds: &[WorkKind]) -> Self {
        let pending = IntGaugeVec::new(
            Opts::new(
                "novarocks_detached_work_current",
                "Local work detached without a confirmed exit.",
            ),
            &["kind"],
        )
        .expect("fixed detached work descriptor");
        let total = IntCounterVec::new(
            Opts::new(
                "novarocks_detached_work_total",
                "First local detachments by cause.",
            ),
            &["kind", "reason"],
        )
        .expect("fixed detachment counter descriptor");
        for kind in kinds {
            pending.with_label_values(&[kind.label()]);
            for reason in [
                DetachReason::Deadline,
                DetachReason::UnprovenExit,
                DetachReason::Shutdown,
            ] {
                total.with_label_values(&[kind.label(), reason.label()]);
            }
        }
        Self {
            timeout,
            pending,
            total,
        }
    }

    /// Only for the process owner deciding whether runtime teardown is safe.
    pub fn has_detached_work(&self) -> bool {
        use prometheus::core::Collector;
        self.pending.collect().iter().any(|family| {
            family
                .get_metric()
                .iter()
                .any(|sample| sample.get_gauge().get_value() > 0.0)
        })
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    pub fn register(&self, registry: &Registry) -> Result<(), String> {
        registry
            .register(Box::new(self.pending.clone()))
            .and_then(|()| registry.register(Box::new(self.total.clone())))
            .map_err(|error| format!("register detached work metrics: {error}"))
    }

    /// Called once by the lowest live owner after its local decision.
    pub fn detach(
        &self,
        query_id: impl Display,
        kind: WorkKind,
        reason: DetachReason,
        waited: Duration,
        effects: Option<&str>,
    ) -> DetachedWork {
        let kind = kind.label();
        let reason = reason.label();
        let query_id = query_id.to_string();
        let pending = self.pending.with_label_values(&[kind]);
        pending.inc();
        self.total.with_label_values(&[kind, reason]).inc();
        let waited_ms = waited.as_millis();
        let effects = effects.unwrap_or("none");
        tracing::warn!(
            "{DETACHED_WORK} query_id={query_id} kind={kind} reason={reason} waited_ms={waited_ms} effects={effects}"
        );
        DetachedWork {
            query_id,
            kind,
            pending,
        }
    }
}

/// Dropping this observation is not evidence that the work stopped.
#[must_use = "Keep the observation until the original exit is confirmed"]
#[derive(Debug)]
pub struct DetachedWork {
    query_id: String,
    kind: &'static str,
    pending: IntGauge,
}

impl DetachedWork {
    pub fn exited(self, outcome: impl Display) {
        self.pending.dec();
        tracing::info!(
            "{DETACHED_WORK_EXITED} query_id={} kind={} outcome={outcome}",
            self.query_id,
            self.kind
        );
    }
}
