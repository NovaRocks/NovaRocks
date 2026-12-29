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

//! Sealed schedule-time submission handoff.
//!
//! The view exposes only a stable identity/key projection.  The attachment is
//! consuming and verifies that a mapper returns exactly one submission
//! for every sealed placement before any task descriptor is built from it.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{FragmentId, RootFetchMetadata, ValidatedSubmission};
use crate::preparation::contract::{DistributedQueryError, DistributedQueryErrorKind};
use crate::preparation::frozen::FragmentArtifact;
use crate::preparation::frozen::FragmentAttachment;
use crate::preparation::submission::SubmissionPlanFacts;
use novarocks_cluster_types::UniqueId;
use novarocks_coordination::placement::SchedulingPlan;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::query_options::QueryOptions;

fn contract_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

/// One frozen submission identity.  It intentionally contains no
/// mutable schedule, connector lease, or payload-construction capability.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SubmissionKey {
    worker_index: usize,
    fragment_id: FragmentId,
    task_key: UniqueId,
}

impl SubmissionKey {
    pub const fn new(worker_index: usize, fragment_id: FragmentId, task_key: UniqueId) -> Self {
        Self {
            worker_index,
            fragment_id,
            task_key,
        }
    }
}

/// Borrow-only facts for encoding one fully prepared, control-ready
/// submission.  It has no public constructor.
#[derive(Clone)]
pub struct SubmissionEncodingView<'a> {
    handoff_id: u64,
    execution_id: QueryExecutionId,
    keys: Vec<SubmissionKey>,
    root: SubmissionKey,
    plan: SubmissionPlanFacts,
    compiled_fragments: &'a FragmentAttachment,
    schedule: &'a SchedulingPlan,
    options: &'a QueryOptions,
    worker_cores: &'a BTreeMap<usize, u32>,
    root_fetch: RootFetchMetadata,
}

impl<'a> SubmissionEncodingView<'a> {
    pub fn new(
        handoff_id: u64,
        execution_id: QueryExecutionId,
        keys: Vec<SubmissionKey>,
        root: SubmissionKey,
        plan: SubmissionPlanFacts,
        compiled_fragments: &'a FragmentAttachment,
        schedule: &'a SchedulingPlan,
        options: &'a QueryOptions,
        worker_cores: &'a BTreeMap<usize, u32>,
        root_fetch: RootFetchMetadata,
    ) -> Result<Self, DistributedQueryError> {
        validate_keys(&keys, root)?;
        Ok(Self {
            handoff_id,
            execution_id,
            keys,
            root,
            plan,
            compiled_fragments,
            schedule,
            options,
            worker_cores,
            root_fetch,
        })
    }

    pub fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    /// One fragment's static plan, as the completed plan froze it.
    ///
    /// The attachment itself remains Core-owned; this narrow borrow gives the
    /// Coordinator no replacement, re-encoding, or fragment-set construction
    /// capability -- only a share of bytes that already exist.
    pub fn static_fragment(&self, fragment_id: FragmentId) -> Option<&'a Arc<FragmentArtifact>> {
        self.compiled_fragments.get(fragment_id)
    }

    /// The fragment the plan was frozen with as its root.
    pub fn root(&self) -> FragmentId {
        self.compiled_fragments.root()
    }

    /// Frozen schedule placements, including assigned scan splits and stream
    /// destinations.  The encoder receives no mutable scheduling capability.
    pub fn schedule(&self) -> &'a SchedulingPlan {
        self.schedule
    }

    pub fn query_options(&self) -> &'a QueryOptions {
        self.options
    }

    pub fn topological_fragment_order(&self) -> &[FragmentId] {
        self.plan.order()
    }

    pub fn seal(
        &self,
        submissions: Vec<ValidatedSubmission>,
    ) -> Result<SubmissionAttachment, DistributedQueryError> {
        let expected = self.keys.iter().copied().collect::<BTreeSet<_>>();
        let mut actual = BTreeSet::new();
        for submission in &submissions {
            if submission.execution_id() != self.execution_id {
                return Err(contract_error(
                    "submission attachment execution id differs from sealed view",
                ));
            }
            let key = SubmissionKey::new(
                submission.worker_index(),
                submission.fragment_id(),
                submission.task_key(),
            );
            if !actual.insert(key) {
                return Err(contract_error(format!(
                    "submission attachment repeats placement key {key:?}"
                )));
            }
        }
        if actual != expected {
            let missing = expected.difference(&actual).copied().collect::<Vec<_>>();
            let unknown = actual.difference(&expected).copied().collect::<Vec<_>>();
            return Err(contract_error(format!(
                "submission attachment placement set mismatch: missing={missing:?} unknown={unknown:?}"
            )));
        }
        let root = SubmissionKey::new(
            self.root_fetch.worker_index(),
            self.root_fetch.fragment_id(),
            self.root_fetch.task_key(),
        );
        if root != self.root {
            return Err(contract_error(
                "submission attachment root metadata differs from sealed view",
            ));
        }
        Ok(SubmissionAttachment {
            handoff_id: self.handoff_id,
            execution_id: self.execution_id,
            submissions,
            root_fetch: self.root_fetch.clone(),
        })
    }
}

fn validate_keys(keys: &[SubmissionKey], root: SubmissionKey) -> Result<(), DistributedQueryError> {
    let actual = keys.iter().copied().collect::<BTreeSet<_>>();
    if actual.len() != keys.len() {
        return Err(contract_error(
            "submission encoding view repeats a sealed placement key",
        ));
    }
    if !actual.contains(&root) {
        return Err(contract_error(
            "submission encoding view root is absent from sealed placement keys",
        ));
    }
    Ok(())
}

/// Consuming, artifact-bound submission payload.  Core validates this
/// attachment before it builds any task fragment plan from it.
pub struct SubmissionAttachment {
    handoff_id: u64,
    execution_id: QueryExecutionId,
    submissions: Vec<ValidatedSubmission>,
    root_fetch: RootFetchMetadata,
}

impl SubmissionAttachment {
    pub fn matches(&self, handoff_id: u64, execution_id: QueryExecutionId) -> bool {
        self.handoff_id == handoff_id && self.execution_id == execution_id
    }

    pub fn into_parts(self) -> (Vec<ValidatedSubmission>, RootFetchMetadata) {
        (self.submissions, self.root_fetch)
    }
}

use crate::preparation::contract::select_fragment_pipeline_dop;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

// Design: ADR-0450 (docs/adr/ADR-0450-install-scan-drivers-independently-of-computation.md)
fn position_sender_width(
    options: &QueryOptions,
    cores: &BTreeMap<usize, u32>,
    worker: usize,
    domain: novarocks_physical_plan::PipelineDopDomain,
) -> Result<i32, String> {
    let requested = match options
        .task_concurrency
        .or(options.coordinator_task_concurrency)
    {
        Some(width) => width,
        None => {
            let reported = cores
                .get(&worker)
                .ok_or_else(|| format!("missing placed sender {worker}"))?;
            i32::try_from((*reported).max(2))
                .map_err(|_| "sender core count exceeds task width representation")?
        }
    };
    select_fragment_pipeline_dop(domain, requested)
}

/// Maps one attempt's placements onto the plan's frozen fragments.
///
/// Nothing here encodes a static plan: each placement shares its fragment's
/// frozen bytes and contributes only its own assignment.
pub fn bind_task_placements(
    view: &SubmissionEncodingView<'_>,
) -> Result<SubmissionAttachment, String> {
    let schedule = view.schedule();
    if schedule.root_fragment_id != view.root() {
        return Err(format!(
            "schedule roots at fragment {} but the plan was frozen with root {}",
            schedule.root_fragment_id,
            view.root()
        ));
    }
    use novarocks_execution_types::descriptor::TaskWidth;
    let mut submissions_by_fragment = BTreeMap::new();
    for (&fragment_id, placements) in &schedule.by_fragment {
        let artifact = view
            .static_fragment(fragment_id)
            .ok_or_else(|| format!("fragment {fragment_id} is missing"))?;
        let bind_sender = artifact.facts().sink_targets().iter().any(|target| {
            matches!(
                target.role(),
                novarocks_physical_plan::OutputRole::PositionShards { .. }
            )
        });
        let fragment_submissions = placements
            .iter()
            .map(|placement| {
                let width = if bind_sender {
                    let selected = position_sender_width(
                        view.query_options(),
                        view.worker_cores,
                        placement.worker_index,
                        artifact.facts().dop_domain(),
                    )?;
                    TaskWidth::Bound(
                        NonZeroUsize::new(selected as usize).expect("selected positive width"),
                    )
                } else {
                    TaskWidth::WorkerLocal
                };
                Ok(ValidatedSubmission::new(
                    placement.worker_index,
                    placement.task_key,
                    view.execution_id(),
                    Arc::clone(artifact),
                    width,
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        submissions_by_fragment.insert(fragment_id, fragment_submissions);
    }

    let mut submissions = Vec::new();
    for &fragment_id in view.topological_fragment_order().iter().rev() {
        let mut fragment_submissions = submissions_by_fragment
            .remove(&fragment_id)
            .ok_or_else(|| format!("assembled fragment {fragment_id} is missing"))?;
        submissions.append(&mut fragment_submissions);
    }
    if !submissions_by_fragment.is_empty() {
        return Err("assembled submissions contain unknown fragments".to_string());
    }
    view.seal(submissions)
        .map_err(|error| error.message().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::AttemptId;
    use novarocks_execution_types::QueryId;

    #[allow(
        dead_code,
        reason = "Retained for staged query-execution contract and lifecycle integration."
    )]
    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(7, 9),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("valid execution id")
    }

    #[test]
    fn position_routes_bind_each_sender_to_its_own_reported_capacity() {
        let cores = BTreeMap::from([(7, 1), (11, 10)]);
        let domain = novarocks_physical_plan::PipelineDopDomain {
            min: 1,
            max: 64,
            requires_power_of_two: false,
        };
        let mut options = QueryOptions::default();
        let widths = |opts: &QueryOptions| {
            [7, 11].map(|worker| position_sender_width(opts, &cores, worker, domain).unwrap())
        };
        assert_eq!(widths(&options), [2, 10]);
        options.coordinator_task_concurrency = Some(4);
        assert_eq!(widths(&options), [4, 4]);
        options.task_concurrency = Some(8);
        assert_eq!(widths(&options), [8, 8]);
    }

    #[test]
    fn view_rejects_duplicate_placement_key() {
        let key = SubmissionKey::new(2, 3, UniqueId::new(5, 7));
        let error = validate_keys(&[key, key], key).expect_err("duplicate key must be rejected");
        assert!(error.message().contains("repeats a sealed placement key"));
    }
}
