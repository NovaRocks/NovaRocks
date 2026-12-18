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
use crate::query_execution::attempt_plan_facts::PlanOutputColumn;
use crate::query_execution::contract::{DistributedQueryError, DistributedQueryErrorKind};
use crate::query_execution::schedule::SchedulingPlan;
use crate::query_execution::static_fragment::FragmentAttachment;
use crate::rpc::fragment_encoder::frozen::FragmentArtifact;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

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
    pub(crate) const fn new(
        worker_index: usize,
        fragment_id: FragmentId,
        task_key: UniqueId,
    ) -> Self {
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
    root_fetch: RootFetchMetadata,
}

impl<'a> SubmissionEncodingView<'a> {
    pub(crate) fn new(
        handoff_id: u64,
        execution_id: QueryExecutionId,
        keys: Vec<SubmissionKey>,
        root: SubmissionKey,
        plan: SubmissionPlanFacts,
        compiled_fragments: &'a FragmentAttachment,
        schedule: &'a SchedulingPlan,
        options: &'a QueryOptions,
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
    pub(crate) fn static_fragment(
        &self,
        fragment_id: FragmentId,
    ) -> Option<&'a Arc<FragmentArtifact>> {
        self.compiled_fragments.get(fragment_id)
    }

    /// The fragment the plan was frozen with as its root.
    pub(crate) fn root(&self) -> FragmentId {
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
        &self.plan.order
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

/// One fragment, as submission encoding reads it.
#[derive(Clone)]
pub(crate) struct SubmissionFragmentFacts {
    fragment_id: FragmentId,
    role: SubmissionFragmentRole,
    /// What this fragment delivers. Only the root's is read -- to tell the
    /// fetch path what shape to expect -- but which fragment is the root is
    /// the schedule's answer, not the plan's, so every fragment carries its
    /// own rather than the plan guessing which one will be asked.
    output_columns: Vec<PlanOutputColumn>,
}

impl SubmissionFragmentFacts {
    /// One fragment of a completed plan.
    pub(crate) const fn for_completed_plan(
        fragment_id: FragmentId,
        role: SubmissionFragmentRole,
        output_columns: Vec<PlanOutputColumn>,
    ) -> Self {
        Self {
            fragment_id,
            role,
            output_columns,
        }
    }

    pub(crate) const fn role(&self) -> SubmissionFragmentRole {
        self.role
    }

    pub(crate) fn output_columns(&self) -> &[PlanOutputColumn] {
        &self.output_columns
    }
}

/// What submission encoding reads about a plan, as values.
///
/// A stream edge is read only for whether it exists, so submission carries
/// the set of fragments that have one beside their result role and columns.
#[derive(Clone)]
pub(crate) struct SubmissionPlanFacts {
    order: Vec<FragmentId>,
    fragments: Vec<SubmissionFragmentFacts>,
    stream_edge_sources: std::collections::BTreeSet<FragmentId>,
}

impl SubmissionPlanFacts {
    /// The completed plan supplies exact fragment roles and stream ownership.
    pub(crate) fn for_completed_plan(
        order: Vec<FragmentId>,
        fragments: Vec<SubmissionFragmentFacts>,
        stream_edge_sources: std::collections::BTreeSet<FragmentId>,
    ) -> Self {
        Self {
            order,
            fragments,
            stream_edge_sources,
        }
    }

    /// The fragments this plan has, as the set every other artifact is
    /// checked against.
    pub(crate) fn fragment_ids(&self) -> std::collections::BTreeSet<FragmentId> {
        self.fragments
            .iter()
            .map(|fragment| fragment.fragment_id)
            .collect()
    }

    pub(crate) fn fragment(&self, fragment_id: FragmentId) -> Option<&SubmissionFragmentFacts> {
        self.fragments
            .iter()
            .find(|fragment| fragment.fragment_id == fragment_id)
    }

    pub(crate) fn has_stream_edge_from(&self, fragment_id: FragmentId) -> bool {
        self.stream_edge_sources.contains(&fragment_id)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmissionFragmentRole {
    Result,
    NonTerminal,
}

impl SubmissionFragmentRole {
    pub const fn uses_result_buffer(self) -> bool {
        matches!(self, Self::Result)
    }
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
    pub(crate) fn matches(&self, handoff_id: u64, execution_id: QueryExecutionId) -> bool {
        self.handoff_id == handoff_id && self.execution_id == execution_id
    }

    pub(crate) fn into_parts(self) -> (Vec<ValidatedSubmission>, RootFetchMetadata) {
        (self.submissions, self.root_fetch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::QueryId;
    use novarocks_rpc_codec::lifecycle::AttemptId;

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
    fn view_rejects_duplicate_placement_key() {
        let key = SubmissionKey::new(2, 3, UniqueId::new(5, 7));
        let error = validate_keys(&[key, key], key).expect_err("duplicate key must be rejected");
        assert!(error.message().contains("repeats a sealed placement key"));
    }
}
