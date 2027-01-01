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

//! Freeze each fragment once before placement. Recovery and every placement
//! of the same plan share these bytes and keep their own assignment.

use novarocks_coordination::manifest::FragmentId;
use novarocks_physical_plan::{FragmentPackage, PhysicalPlan};
use novarocks_plan_codec::PhysicalEncodeError;
use novarocks_scalar_types::PureCompileControl;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::attempt_plan_facts::PlanOutputColumn;
use super::frozen::FragmentArtifact;
use super::package_freeze::CompiledPackageCarrier;

/// One fragment, as submission encoding reads it.
#[derive(Clone)]
pub struct SubmissionFragmentFacts {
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
    pub const fn for_completed_plan(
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

    pub const fn role(&self) -> SubmissionFragmentRole {
        self.role
    }

    pub fn output_columns(&self) -> &[PlanOutputColumn] {
        &self.output_columns
    }
}

/// What submission encoding reads about a plan, as values.
///
/// A stream edge is read only for whether it exists, so submission carries
/// the set of fragments that have one beside their result role and columns.
#[derive(Clone)]
pub struct SubmissionPlanFacts {
    order: Vec<FragmentId>,
    fragments: Vec<SubmissionFragmentFacts>,
    stream_edge_sources: std::collections::BTreeSet<FragmentId>,
}

impl SubmissionPlanFacts {
    pub fn order(&self) -> &[FragmentId] {
        &self.order
    }
    /// The completed plan supplies exact fragment roles and stream ownership.
    pub fn for_completed_plan(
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
    pub fn fragment_ids(&self) -> std::collections::BTreeSet<FragmentId> {
        self.fragments
            .iter()
            .map(|fragment| fragment.fragment_id)
            .collect()
    }

    pub fn fragment(&self, fragment_id: FragmentId) -> Option<&SubmissionFragmentFacts> {
        self.fragments
            .iter()
            .find(|fragment| fragment.fragment_id == fragment_id)
    }

    pub fn has_stream_edge_from(&self, fragment_id: FragmentId) -> bool {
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

/// Production encoding checks the original statement scope before freezing.
/// Pure semantic fixtures have no statement scope.
#[derive(Clone, Copy)]
pub enum EncodingAuthor<'a> {
    Statement(&'a super::physical_encoding::StatementEncoding),
    #[cfg(any(test, feature = "test-support"))]
    SemanticFixture,
}

impl EncodingAuthor<'_> {
    pub(super) fn execution_policy(self) -> crate::sql::session::ExecutionPolicy {
        match self {
            Self::Statement(statement) => statement.execution_policy(),
            #[cfg(any(test, feature = "test-support"))]
            Self::SemanticFixture => crate::sql::session::ExecutionPolicy::default(),
        }
    }
}

/// Validate the local sink against submission facts and freeze this target.
pub fn freeze_completed_package(
    package: &FragmentPackage,
    physical: &PhysicalPlan,
    plan: &SubmissionPlanFacts,
    root_fragment_id: FragmentId,
    carrier: &CompiledPackageCarrier,
    control: &dyn PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<Arc<FragmentArtifact>, PhysicalEncodeError> {
    let fragment_id = package.fragment().id().get();
    let facts = plan
        .fragment(fragment_id)
        .ok_or_else(|| format!("packaged fragment {fragment_id} is absent from the plan"))?;
    let is_root = fragment_id == root_fragment_id;
    let has_stream_edge = plan.has_stream_edge_from(fragment_id);
    validate_fragment_output_kind(fragment_id, is_root, has_stream_edge, facts.role())?;
    ensure_fragment_sink_supported(fragment_id, is_root, has_stream_edge)?;
    let artifact = match author {
        EncodingAuthor::Statement(statement) => FragmentArtifact::freeze_statement_package(
            statement.scope(),
            package,
            physical.edges(),
            carrier,
            control,
        )?,
        #[cfg(any(test, feature = "test-support"))]
        EncodingAuthor::SemanticFixture => {
            FragmentArtifact::freeze_package(package, physical.edges(), carrier, control)?
        }
    };
    Ok(artifact)
}

/// Publish metrics only for a complete set of successfully frozen targets.
pub fn finish_frozen_packages(
    plan: &SubmissionPlanFacts,
    frozen: BTreeMap<FragmentId, Arc<FragmentArtifact>>,
) -> Result<BTreeMap<FragmentId, Arc<FragmentArtifact>>, PhysicalEncodeError> {
    let expected = plan.fragment_ids();
    let actual = frozen.keys().copied().collect::<BTreeSet<_>>();
    if actual != expected {
        let missing = expected.difference(&actual).copied().collect::<Vec<_>>();
        let unknown = actual.difference(&expected).copied().collect::<Vec<_>>();
        return Err(format!(
            "completed plan packaged fragments {actual:?} for plan fragments {expected:?}: \
             missing={missing:?} unknown={unknown:?}"
        )
        .into());
    }
    crate::preparation::fragment_metrics::statement_static_fragments_frozen(
        frozen.values().map(|artifact| artifact.content().len()),
    );
    Ok(frozen)
}

fn validate_fragment_output_kind(
    fragment_id: FragmentId,
    is_root: bool,
    is_producer: bool,
    role: SubmissionFragmentRole,
) -> Result<(), String> {
    if is_root {
        return match role {
            SubmissionFragmentRole::Result => Ok(()),
            SubmissionFragmentRole::NonTerminal => Err(format!(
                "root fragment {fragment_id} must have Result output kind"
            )),
        };
    }
    if is_producer && role != SubmissionFragmentRole::NonTerminal {
        return Err(format!(
            "producer fragment {fragment_id} must have NonTerminal output kind, got {role:?}"
        ));
    }
    Ok(())
}
/// Validate the submitted fragment owns a supported static sink.
fn ensure_fragment_sink_supported(
    fragment_id: FragmentId,
    is_root: bool,
    has_stream_edge: bool,
) -> Result<(), String> {
    if is_root || has_stream_edge {
        return Ok(());
    }

    let dynamic_sink = "unowned fragment sink";
    Err(format!(
        "submission cannot encode {dynamic_sink} for fragment {fragment_id}; \
         the completed plan must declare a supported static sink"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_sink_and_output_roles() {
        ensure_fragment_sink_supported(7, false, true).expect("stream sink is supported");
        assert!(
            ensure_fragment_sink_supported(10, false, false)
                .expect_err("unowned dynamic sink must be rejected")
                .contains("unowned fragment sink")
        );
    }
}
