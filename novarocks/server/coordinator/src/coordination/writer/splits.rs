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

use crate::{
    query_execution::split_assignment_round::RoundSplitAssignmentPlan,
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        blocking_io::ConnectorBlockingIoSupervisor,
        profile_diagnostics::{ProfileSplitDiagnostic, ProfileSplitDiagnosticMissing},
    },
};
use novarocks_cluster_types::UniqueId;
use novarocks_coordination::split::{
    SplitAssignmentScheduler,
    supply::{self, BoundSource, InitialScan, ProfileCallback},
};
use novarocks_execution_types::{QueryExecutionId, TaskIdentity};
use std::collections::BTreeMap;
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

#[cfg(test)]
pub(crate) use novarocks_coordination::runtime::testing::start_jobs;
