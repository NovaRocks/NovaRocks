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

//! Transfer each opened or deferred source with its original encoder and targets.
use crate::{
    blocking_io::ConnectorBlockingIoSupervisor, split_assignment_round::RoundSplitAssignmentPlan,
};
use novarocks_cluster_types::UniqueId;
use novarocks_coordination::diagnostics::profile::{
    ProfileSplitDiagnostic, ProfileSplitDiagnosticMissing,
};
use novarocks_coordination::split::{
    SplitAffinityPolicy, SplitAssignmentScheduler, SplitDestination,
    supply::{self, BoundSource, InitialScan, ProfileCallback},
};
use novarocks_execution_types::QueryExecutionId;
use std::collections::BTreeMap;
use tokio::sync::oneshot;
pub type SplitSupply = supply::SplitSupply<ConnectorBlockingIoSupervisor>;
pub fn prepare(
    execution: QueryExecutionId,
    mut plan: RoundSplitAssignmentPlan,
    tasks: BTreeMap<UniqueId, SplitDestination>,
    policy: SplitAffinityPolicy,
    runtime: &impl super::activation::AttemptTransport,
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
    let by_task = novarocks_coordination::split::task_targets(&targets, &tasks);
    let scheduler = SplitAssignmentScheduler::new(
        runtime.split_codec(),
        execution,
        targets,
        encoders,
        policy,
        &tasks,
    );
    #[cfg(novarocks_dev_controls)]
    let scheduler = {
        let mut scheduler = scheduler;
        scheduler.observe_windows(runtime.window_observer());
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
        runtime.source_jobs(),
        published,
    )
}
