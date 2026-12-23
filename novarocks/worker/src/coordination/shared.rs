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
//! Shared installation and runtime-filter transmission belong to the node,
//! even when a contribution originated in a single Task.
use super::{
    message::{NodeMessage, Sender},
    root::RootCustody,
};
use crate::{
    FinalNodeExecutionEvidence, HostRejection, NodeExecutionHostInstance,
    NodeExecutionMaterializationControl, SharedFactsRequest, TaskPreparer,
};
use futures::FutureExt;
use novarocks_coordination_runtime::{JobExecutor, JobScope, OutstandingJobs};
use novarocks_execution_types::{
    NodeExecutionCreationHeader, NodeExecutionRef, TaskFailureCategory,
    failure::{FailureClass, FailureFact, FailureProjection, SharedFailureCause},
    operation::{DomainFailureOutcome, NodeExecutionDomainUpdate},
};
use novarocks_resource_api::stop::StopToken;
use novarocks_worker_decisions::node_execution::DomainRefusal;
use std::{
    num::NonZeroU64,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, OnceLock},
};

pub trait SharedHostFactory: Send + Sync {
    fn create(
        self: Arc<Self>,
        node: NodeExecutionRef,
        senders: FilterSenders,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection>;
}

pub(crate) type JobHandoff = Arc<dyn Fn(OutstandingJobs<(), ()>) + Send + Sync>;

type SenderJobs = Vec<JobScope<(), ()>>;

/// Each participant registers its sender against the actual data runtime.
/// The list is taken once, after the last possible installation job exits.
#[derive(Clone)]
pub struct FilterSenders {
    jobs: Arc<Mutex<Option<SenderJobs>>>,
    report: Arc<dyn Fn(SharedFailureCause) + Send + Sync>,
    handoff: JobHandoff,
}

impl FilterSenders {
    fn new(sender: &Arc<Sender>, handoff: JobHandoff) -> Self {
        let sender = Arc::downgrade(sender);
        Self {
            jobs: Arc::new(Mutex::new(Some(Vec::new()))),
            report: Arc::new(move |cause| {
                if let Some(sender) = sender.upgrade() {
                    let failure = HostRejection::from_domain(TaskFailureCategory::Execution, cause);
                    let _ = sender.send(NodeMessage::DeliveryFailed { failure });
                }
            }),
            handoff,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn for_test() -> Self {
        Self::new(
            &Arc::new(Sender::default()),
            Arc::new(|_| panic!("fixture left a filter sender running")),
        )
    }

    pub fn delivery_failure_reporter(&self) -> Arc<dyn Fn(SharedFailureCause) + Send + Sync> {
        self.report.clone()
    }

    pub fn start(
        &self,
        runtime: tokio::runtime::Handle,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        let handoff = self.handoff.clone();
        let mut participant = JobScope::new(move |jobs| handoff(jobs));
        let stop = participant.stop_token();
        let report = self.report.clone();
        let job = async move {
            let result = AssertUnwindSafe(async move {
                tokio::select! {
                    biased;
                    _=stop.stopped()=>{},
                    _=future=>{},
                }
            })
            .catch_unwind()
            .await;
            if result.is_err() {
                report(SharedFailureCause::new(SenderPanic));
            }
        };
        let mut jobs = self.jobs.lock().expect("node filter senders");
        let pending = jobs.as_mut().expect("filter sender started after seal");
        assert!(
            participant
                .spawn(&JobExecutor::data(runtime), (), job)
                .is_ok(),
            "new sender scope"
        );
        pending.push(participant);
    }

    pub async fn join(&self) {
        let mut pending = self
            .jobs
            .lock()
            .expect("node filter senders")
            .take()
            .expect("single filter seal");
        let now = tokio::time::Instant::now();
        for participant in &mut pending {
            participant.close(now)
        }
        for mut participant in pending {
            while let Some(((), exit)) = participant.next().await {
                if let Err(error) = exit {
                    tracing::error!(%error,"Runtime filter sender failed to exit normally");
                }
            }
        }
    }
}

#[derive(Debug)]
struct SenderPanic;
impl std::fmt::Display for SenderPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime filter sender panicked")
    }
}
impl std::error::Error for SenderPanic {}
impl FailureProjection for SenderPanic {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            crate::failure_reason::WorkerFailureReason::NodeExecutionWorkUnresolved.reason(),
        )
    }
}

struct Materialization<'a>(&'a StopToken);
impl NodeExecutionMaterializationControl for Materialization<'_> {
    fn is_stopped(&self) -> bool {
        self.0.is_stopped()
    }
}

pub(crate) struct Shared {
    pub node: NodeExecutionRef,
    sender: Arc<Sender>,
    instance: Mutex<Option<Arc<dyn NodeExecutionHostInstance>>>,
    filters: FilterSenders,
    evidence: OnceLock<FinalNodeExecutionEvidence>,
}

impl Shared {
    pub fn new(node: NodeExecutionRef, sender: Arc<Sender>, handoff: JobHandoff) -> Arc<Self> {
        Arc::new(Self {
            node,
            filters: FilterSenders::new(&sender, handoff),
            sender,
            instance: Mutex::new(None),
            evidence: OnceLock::new(),
        })
    }

    /// Retain the instance before calling out. Even an unwinding installation
    /// leaves the original host available to the release job.
    pub fn materialize(
        &self,
        factory: Arc<dyn SharedHostFactory>,
        header: &NodeExecutionCreationHeader,
        stop: &StopToken,
    ) {
        let result = factory
            .create(self.node, self.filters.clone())
            .and_then(|host| {
                *self.instance.lock().expect("node host") = Some(host.clone());
                let request = SharedFactsRequest::new(
                    self.node,
                    header.catalog_binding(),
                    header.initial_runtime_filter(),
                    header.query_options(),
                    header.initial_credential(),
                    header.identity(),
                )
                .with_query_deadline(header.query_deadline());
                host.materialize(request, &Materialization(stop))
            });
        let _ = self.sender.send(NodeMessage::Materialized(result));
    }

    pub fn apply(&self, operation: NonZeroU64, update: &NodeExecutionDomainUpdate) {
        let instance = self
            .instance
            .lock()
            .expect("node host")
            .clone()
            .expect("materialized host");
        let result = instance.advance_shared_domain(update).map_err(|error| {
            Box::new(DomainRefusal {
                outcome: DomainFailureOutcome::InvalidStateOrRequest,
                failure: error.operation_failure(),
            })
        });
        let _ = self
            .sender
            .send(NodeMessage::SharedUpdateApplied { operation, result });
    }

    /// Start only after observing the last business job exit. A cleanup panic
    /// is diagnostic and does not suppress any later cleanup step.
    pub async fn release(
        self: Arc<Self>,
        executor: JobExecutor,
        roots: Arc<RootCustody>,
        preparer: Arc<dyn TaskPreparer>,
    ) -> Released {
        let host = self.instance.lock().expect("node host").take();
        let handoff = self.filters.handoff.clone();
        let mut jobs = JobScope::new(move |jobs| handoff(jobs));
        if let Some(instance) = host.clone() {
            let shared = self.clone();
            assert!(
                jobs.spawn_blocking(&executor, (), move || {
                    let _ = shared.evidence.set(instance.seal_runtime_filter_evidence());
                })
                .is_ok()
            );
            collect(&mut jobs, self.node, "seal").await;
        }
        if let Some(evidence) = self.evidence.get() {
            let _ = self
                .sender
                .send(NodeMessage::EvidenceSealed(evidence.clone()));
        }
        self.filters.join().await;
        roots.wait_for_exit().await;
        let shared = self.clone();
        let normal = Arc::new(OnceLock::new());
        let result = normal.clone();
        assert!(
            jobs.spawn_blocking(&executor, (), move || {
                if let Some(instance) = host {
                    let _ = shared.evidence.set(instance.release());
                    drop(instance);
                }
                let _ = result.set(preparer.retains_normal_close(shared.node));
            })
            .is_ok()
        );
        collect(&mut jobs, self.node, "release").await;
        Released {
            evidence: self.evidence.get().cloned(),
            normal_close: normal.get().copied(),
        }
    }
}

async fn collect(jobs: &mut JobScope<(), ()>, node: NodeExecutionRef, phase: &'static str) {
    if let Some(((), Err(error))) = jobs.next().await {
        tracing::error!(?node,phase,%error,"Node cleanup job failed");
    }
}

pub(crate) struct Released {
    pub evidence: Option<FinalNodeExecutionEvidence>,
    pub normal_close: Option<bool>,
}
