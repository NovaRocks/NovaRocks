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

//! Bind access to the original connector sources and dispatch their jobs.
use super::super::{
    jobs::{JobKey, Request, Running, SplitJob, SplitJobId, SplitJobKind, Work},
    message::{Message, Sender},
};
use crate::{
    query_execution::{
        split_assignment::source::SplitJobResult, split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        blocking_io::ConnectorBlockingIoSupervisor,
        profile_diagnostics::{ProfileSplitDiagnostic, ProfileSplitDiagnosticMissing},
    },
};
use novarocks_cluster_types::UniqueId;
use novarocks_coordination::split::{
    ScanNodeKey, SplitAssignmentScheduler,
    supply::{self, BoundSource, InitialScan, ProfileCallback, SourceLaunch},
};
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    task::Wake,
};
use tokio::sync::oneshot;
pub(crate) type SplitSupply = supply::SplitSupply<ConnectorBlockingIoSupervisor>;
pub(crate) fn prepare(
    execution: QueryExecutionId,
    mut plan: RoundSplitAssignmentPlan,
    tasks: BTreeMap<UniqueId, TaskIdentity>,
    runtime: &CoordinatorDataRuntime,
    published: Option<oneshot::Sender<ProfileSplitDiagnostic>>,
) -> SplitSupply {
    let (opened, deferred) = plan.take_sources();
    let targets = plan.take_targets();
    let encoders = opened
        .iter()
        .map(|source| (source.scan(), source.encoder()))
        .chain(
            deferred
                .iter()
                .map(|(scan, source)| (*scan, source.encoder())),
        )
        .collect();

    let scans = opened
        .into_iter()
        .map(|source| {
            let inquiry = source.inquiry();
            let feedback = inquiry.wait(source.feedback());
            (
                inquiry.scan(),
                InitialScan {
                    feedback,
                    unfiltered: inquiry.is_unfiltered(),
                    inquiry,
                    source: BoundSource::Opened(source),
                },
            )
        })
        .chain(deferred.into_iter().map(|(scan, source)| {
            let inquiry = source.inquiry();
            let feedback = inquiry.wait(source.feedback());
            (
                scan,
                InitialScan {
                    feedback,
                    unfiltered: inquiry.is_unfiltered(),
                    inquiry,
                    source: BoundSource::Deferred(source),
                },
            )
        }))
        .collect();
    let by_task = targets
        .values()
        .flatten()
        .map(|target| {
            let task = tasks
                .get(&target.task_key)
                .expect("every split target is a frozen Task");
            (*task, target.clone())
        })
        .collect();
    let scheduler = SplitAssignmentScheduler::new(
        &novarocks_coordinator_rpc::split::SplitEncoding,
        execution,
        targets,
        encoders,
    );
    #[cfg(novarocks_dev_controls)]
    let scheduler = {
        let mut scheduler = scheduler;
        scheduler.observe_windows(
            crate::query_execution::split_assignment::window::WindowProbe::granted(runtime),
        );
        scheduler
    };

    let published = published.map(|reader| -> ProfileCallback {
        Box::new(move |profile| {
            let observation = match profile {
                None => ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::Failed),
                Some(profile) => ProfileSplitDiagnostic::Available(profile),
            };
            let _ = reader.send(observation);
        })
    });
    SplitSupply::new(
        execution,
        scheduler,
        by_task,
        scans,
        plan.first_wait_cap(),
        runtime.connector_blocking_io().clone(),
        published,
    )
}
pub(in crate::coordination) fn start_jobs(
    supply: &mut SplitSupply,
    now: MonotonicInstant,
    jobs: &mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
    output: &mut VecDeque<Request>,
    sender: &Arc<Sender>,
) {
    supply.start_jobs(
        now,
        &mut Launch {
            jobs,
            output,
            sender,
        },
    );
}
struct Launch<'a> {
    jobs: &'a mut BTreeMap<SplitJobId, Running<SplitJobKind>>,
    output: &'a mut VecDeque<Request>,
    sender: &'a Arc<Sender>,
}
impl SourceLaunch<ConnectorBlockingIoSupervisor> for Launch<'_> {
    fn waker(&self, scan: ScanNodeKey, id: SplitJobId) -> std::task::Waker {
        Arc::new(SourceReady {
            sender: self.sender.clone(),
            scan,
            job: id,
        })
        .into()
    }
    fn launch(
        &mut self,
        id: SplitJobId,
        scan: ScanNodeKey,
        job: SplitJob,
        work: impl Future<Output = SplitJobResult> + Send + 'static,
    ) {
        self.jobs
            .insert(id, Running::new(SplitJobKind { scan, job }));
        let sender = self.sender.clone();
        self.output.push_back(Request {
            key: JobKey::Split(id),
            control: false,
            closing: matches!(job, SplitJob::Close(_)),
            work: Work::Future(Box::pin(async move {
                let result = work.await;
                sender.emit(Message::Split(id, Box::new(result)));
            })),
        });
    }
}
/// A connector may wake more than once and long after the source moved on.
struct SourceReady {
    sender: Arc<Sender>,
    scan: ScanNodeKey,
    job: SplitJobId,
}

impl Wake for SourceReady {
    fn wake(self: Arc<Self>) {
        self.sender.emit(Message::SplitWake(self.scan, self.job));
    }
}
