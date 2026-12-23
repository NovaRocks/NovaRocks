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

//! What a completed plan's scans need in order to go on the wire.
//!
//! The plan says which connector relation each scan reads and in what order its
//! columns come back. It deliberately does not say what those columns are
//! called, what the connector agreed to enforce, or how to address the relation
//! in a connector's own encoding - those are private to the freeze that produced
//! the scan, and the freeze kept them.
//!
//! This joins the two. Every scan in the plan must find its frozen read, and
//! every frozen read must belong to a scan; that is already guaranteed by the
//! pairing the plan was published with, so a miss here is a defect rather than
//! a case to handle.

// Design: ADR-0185 (docs/adr/ADR-0185-compiled-packages-are-the-sole-static-plan-path.md)

#[cfg(test)]
use crate::query_execution::completion_facts::test_support::FinalPlanCompletionDriverTestExt;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use novarocks_execution_types::ExchangeEdgeId;
use novarocks_physical_plan::PlanVersionId;
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, Distribution, FragmentId, FragmentSink, NodeId, NodeKind,
    PhysicalPlan, WriteTargetOrdinal,
};
use novarocks_query::preparation::CompletedPlanWithAccess;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

mod catalog_requirements;
mod statement_detail;

use crate::query_execution::artifact::submission::{
    SubmissionFragmentFacts, SubmissionFragmentRole, SubmissionPlanFacts,
};
use crate::query_execution::attempt_plan_facts::{
    AttemptEdgeFacts, AttemptPartitionKind, AttemptPlanFacts, AttemptScanFacts, PlanOutputColumn,
    WriteRootFacts,
};
use crate::query_execution::attempt_runtime_filter_facts::AttemptRuntimeFilterFacts;
use crate::query_execution::connector_read_facts::{FrozenConnectorReadAccess, FrozenReadEncoding};
use crate::query_execution::fragment_scheduling::{
    FragmentSchedulingFacts, SchedulingEdgeFacts, SchedulingFragmentFacts, SchedulingScanFacts,
    SchedulingStreamKind,
};
use crate::query_execution::package_freeze::{CompiledPackageCarrier, map_checked_packages};
use crate::query_execution::package_writes::{WriteRecipeSession, author_frozen_writes};
use crate::query_execution::post_compile::mint_encoding_provenance;
use crate::query_execution::preparation::attempt_access::{
    ConnectorAttemptAccessPlan, FrozenReadCapability, attempt_access_for_completed_plan,
};
use crate::query_execution::static_fragment::FragmentAttachment;
use crate::rpc::fragment_encoder::submission::{finish_frozen_packages, freeze_completed_package};

/// Production encoding checks the original statement scope before freezing.
/// Pure semantic fixtures have no statement scope.
#[derive(Clone, Copy)]
pub(crate) enum EncodingAuthor<'a> {
    Statement(&'a novarocks_workload_control::WorkScope),
    #[cfg(test)]
    SemanticFixture,
}

pub(crate) fn encoding_capacity(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> Result<
    &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    novarocks_plan_codec::PhysicalEncodeError,
> {
    execution.result_capacity().ok_or_else(|| {
        novarocks_plan_codec::PhysicalEncodeError::Control(
            novarocks_scalar_types::CompileControlError::Source(
                novarocks_failure_types::SharedFailureCause::new(
                    novarocks_workload_control::WorkError::NotReady,
                ),
            ),
        )
    })
}

/// A completed plan on the wire, the capabilities its reads will be performed
/// with, and what opening each of those reads takes.
/// One plan's version.
///
/// A version distinguishes one plan from every other, including two
/// compilations of the same text and two collections of the same table, so it
/// is minted per plan from a time-ordered unique identity rather than derived
/// from whatever the plan was built from.
pub(crate) fn mint_plan_version() -> PlanVersionId {
    PlanVersionId::try_new(*uuid::Uuid::now_v7().as_bytes())
        .expect("a v7 identity is never the reserved zero version")
}

pub(crate) struct EncodedCompletedPlan {
    /// The validated semantic candidate shared with the logical execution
    /// owner; projection consumes only a second reference to its plan.
    pub(crate) semantic_candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    /// Every fragment's static plan, frozen once for every attempt of this
    /// plan, keyed for submission and stamped so it cannot be paired with
    /// another encoding's artifacts. The generated messages it was frozen
    /// from are gone.
    pub(crate) compiled_fragments: FragmentAttachment,
    #[cfg(test)]
    pub(crate) topology: CompletedPlanTopology,
    /// Everything the attempt that runs this plan reads about it.
    pub(crate) plan_facts: AttemptPlanFacts,
    pub(crate) access: ConnectorAttemptAccessPlan,
}

impl EncodedCompletedPlan {
    pub(crate) fn into_attempt_template_with_candidate(
        self,
        version: PlanVersionId,
    ) -> (
        crate::query_execution::artifact::PreparedDistributedAttemptTemplate,
        novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    ) {
        let candidate = self.semantic_candidate.clone();
        (self.into_attempt_template(version), candidate)
    }

    /// Hand this encoding to the owner that runs attempts of it.
    ///
    /// Everything an attempt reads is already here and already keyed to this
    /// encoding; the template is where the plan facts, the encoded fragments
    /// and the read capabilities stop being separate values. Opening a read
    /// takes both, and the round that opens it asks the template for the
    /// pair, exactly as it does for a sealed plan.
    pub(crate) fn into_attempt_template(
        self,
        plan: PlanVersionId,
    ) -> crate::query_execution::artifact::PreparedDistributedAttemptTemplate {
        crate::query_execution::artifact::PreparedDistributedAttemptTemplate::for_completed_plan(
            novarocks_query::api::PlanSeal::Version(plan),
            self.plan_facts,
            self.compiled_fragments,
            self.access,
        )
    }
}

/// The exact session that authors the package's frozen writer recipes.
pub(crate) struct WriteTargetFacts<'a> {
    pub(crate) session: &'a dyn WriteRecipeSession,
}

/// Freeze one completed plan into compiled packages using the statement's
/// capacity binding and the carrier's frozen plan and wire limits.
// Design: ADR-0153 (docs/adr/ADR-0153-completed-physical-plan-is-the-static-execution-authority.md)
pub(crate) fn encode_completed_plan(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_plan_authored(
        paired,
        carrier,
        write_targets,
        control,
        EncodingAuthor::Statement(capacity.scope()),
    )
}

#[cfg(test)]
pub(crate) fn encode_completed_plan_for_test(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_plan_authored(
        paired,
        carrier,
        write_targets,
        control,
        EncodingAuthor::SemanticFixture,
    )
}

/// Explicit component input for the two-core scheduling fixture only. An
/// empty Values -> Exchange program has no SQL calls, Connector reads/writes
/// or constant values to reconstruct. Production SQL still requires its SAME
/// immutable source journal through map_checked_packages.
#[cfg(test)]
pub(crate) fn encode_empty_values_exchange_program_for_test(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    use novarocks_physical_plan as p;
    use novarocks_scalar_types::CompilePhase;
    let (candidate, reads) = paired.into_parts();
    let plan = candidate.plan();
    control.checkpoint(CompilePhase::Encode, 0)?;
    if !reads.is_empty()
        || plan.fragments().len() != 2
        || plan.edges().len() != 1
        || !plan.runtime_filters().is_empty()
        || !plan.constants().entries().is_empty()
        || !completed_plan_write_targets(plan).is_empty()
    {
        return Err("empty two-core fixture requires exactly one Values/Exchange edge and no runtime access".into());
    }
    let edge = plan.edges().values().next().expect("one checked edge");
    let source = &plan.fragments()[&edge.source.fragment];
    let destination = &plan.fragments()[&edge.destination.fragment];
    let source_empty = source.nodes().len() == 1
        && source
            .nodes()
            .values()
            .all(|node| matches!(&node.kind, NodeKind::Values { rows } if rows.is_empty()));
    let destination_exchange = destination.nodes().len() == 1
        && destination.nodes().values().all(|node| matches!(&node.kind, NodeKind::ExchangeSource { edge: original, .. } if *original == edge.id));
    if edge.kind != p::EdgeKind::Stream
        || edge.role != p::OutputRole::Relational
        || edge.delivery != p::DeliveryRequirement::DemandDriven
        || !source_empty
        || !destination_exchange
        || !matches!(source.sink(), p::FragmentSink::Stream { edge: original } if *original == edge.id)
        || !matches!(
            source.stage_placement(),
            p::StagePlacementPolicy::Spread {
                max_instances: None
            }
        )
        || !matches!(
            destination.stage_placement(),
            p::StagePlacementPolicy::Singleton
        )
        || !matches!(destination.sink(), p::FragmentSink::RootResult(root) if root.kind() == novarocks_result_types::RootOutputKind::CountOnly)
        || plan
            .result_port()
            .is_none_or(|port| port.fragment != destination.id())
        || plan.fragments().values().any(|fragment| {
            fragment
                .nodes()
                .values()
                .any(|node| node.expressions.is_some())
                || !fragment.summaries().is_empty()
                || !fragment.runtime_filters().is_empty()
        })
    {
        return Err("empty two-core fixture requires its original zero-expression Values -> CountOnly Exchange program".into());
    }
    let (encodings, capabilities) = split_frozen_reads(reads);
    if !encodings.is_empty() || !capabilities.is_empty() {
        return Err("empty two-core fixture retained unexpected Connector access".into());
    }
    let frozen = encode_static_packages(
        candidate,
        &encodings,
        carrier,
        None,
        control,
        EncodingAuthor::SemanticFixture,
    )?;
    control.checkpoint(CompilePhase::Encode, 0)?;
    frozen.bind_capabilities(capabilities)
}

fn encode_completed_plan_authored(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Encode, 0)?;
    let result = encode_completed_packages(paired, carrier, write_targets, control, author);
    if matches!(
        &result,
        Err(novarocks_plan_codec::PhysicalEncodeError::Control(_))
    ) || result
        .as_ref()
        .err()
        .is_some_and(crate::query_execution::package_freeze::is_receiver_refusal)
    {
        return result;
    }
    control.checkpoint(novarocks_scalar_types::CompilePhase::Encode, 0)?;
    result
}

/// What each frozen read leaves the encoding and what it leaves the attempt,
/// separated by occurrence.
///
/// The capability moves rather than copies, because a capability cannot be
/// copied; the encoding stays behind for whichever carrier reads it.
pub(crate) fn split_frozen_reads(
    reads: novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
) -> (
    BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    BTreeMap<ConnectorReadOccurrenceId, FrozenReadCapability>,
) {
    let mut encodings = BTreeMap::new();
    let mut capabilities = BTreeMap::new();
    for (occurrence, read) in reads.into_occurrences() {
        let FrozenConnectorReadAccess {
            content_target,
            #[cfg(novarocks_dev_controls)]
            scan_table,
            access,
            generation,
            catalog,
            encoding,
        } = read.access;
        encodings.insert(occurrence, encoding);
        capabilities.insert(
            occurrence,
            FrozenReadCapability {
                binding: read.binding,
                access,
                generation,
                catalog,
                content_target,
                #[cfg(novarocks_dev_controls)]
                scan_table,
            },
        );
    }
    (encodings, capabilities)
}

/// Freeze one completed plan as compiled packages, one per fragment.
///
/// Every fact here comes from the physical plan, the reads its scans froze,
/// the write session that sealed its targets and the packages authored from
/// them; no plan tree is built or consulted. What the package carrier cannot
/// express yet is refused before any package is authored.
fn encode_completed_packages(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    let (candidate, reads) = paired.into_parts();
    let (encodings, capabilities) = split_frozen_reads(reads);
    let parts = encode_static_packages(
        candidate,
        &encodings,
        carrier,
        write_targets,
        control,
        author,
    )?;
    parts.bind_capabilities(capabilities)
}

/// Render the original frozen plan for one authenticated development statement.
#[cfg(novarocks_dev_controls)]
pub(super) fn observe_frozen_limits(plan: &PhysicalPlan, token: &str) {
    use novarocks_physical_plan::LimitPhase;

    let plan_version = u128::from_be_bytes(*plan.version().as_bytes());
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Limit {
                limit,
                offset,
                phase,
            } = node.kind
            else {
                continue;
            };
            let (phase, sequence) = match phase {
                LimitPhase::Single => ("single", None),
                LimitPhase::Partial { sequence } => ("partial", Some(sequence.get())),
                LimitPhase::Final { sequence } => ("final", Some(sequence.get())),
            };
            let edge = node
                .inputs
                .first()
                .and_then(|input| fragment.nodes().get(input))
                .and_then(|input| match input.kind {
                    NodeKind::ExchangeSource { edge, .. } => Some(edge),
                    _ => None,
                })
                .filter(|_| phase != "partial")
                .or_else(|| match fragment.sink() {
                    novarocks_physical_plan::FragmentSink::Stream { edge }
                        if phase == "partial" =>
                    {
                        Some(*edge)
                    }
                    _ => None,
                })
                .and_then(|edge| plan.edges().get(&edge));
            eprintln!(
                "{} token={token} plan_version={plan_version:032x} fragment={} node_id={} root={} phase={phase} sequence={sequence:?} row_limit={limit:?} offset={offset} edge={:?} destination_fragment={:?} destination_node={:?} delivery={:?}",
                novarocks_observation_markers::COORDINATOR_FROZEN_LIMIT,
                fragment.id().get(),
                node.id.get(),
                fragment.root() == node.id,
                edge.map(|e| e.id.get()),
                edge.map(|e| e.destination.fragment.get()),
                edge.map(|e| e.destination.node.get()),
                edge.map(|e| e.delivery),
            );
        }
    }
}

/// Static output only. The original linear Connector access stays in its
/// caller's stable Source throughout the closed worker call and its unwind.
pub(crate) struct EncodedStaticPlan {
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    compiled_fragments: FragmentAttachment,
    #[cfg(test)]
    topology: CompletedPlanTopology,
    plan_facts: AttemptPlanFacts,
}
/// A neutral static plan with its exact linear-read mapping checked while the
/// original access still resides in the caller's stable source.
pub(crate) struct PreparedStaticPlan {
    encoded: EncodedStaticPlan,
    access: crate::query_execution::preparation::attempt_access::PreparedAttemptAccess,
}
impl PreparedStaticPlan {
    pub(crate) fn candidate(
        &self,
    ) -> &novarocks_query::preparation::CompletedPhysicalPlanCandidate {
        &self.encoded.candidate
    }
    pub(crate) fn scheduling_facts(
        &self,
        version: PlanVersionId,
    ) -> Result<novarocks_query::api::ExecutionSchedulingFacts, String> {
        self.encoded
            .plan_facts
            .scheduling()
            .attempt_scheduling_facts(novarocks_query::api::PlanSeal::Version(version))
    }
    pub(crate) fn bind_access(
        self,
        access: novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    ) -> EncodedCompletedPlan {
        let (_, capabilities) = split_frozen_reads(access);
        self.bind_capabilities(capabilities)
    }
    /// The original Source retired the encodings on its CPU turn and retains
    /// these same capabilities until that turn's actual exit. This checked
    /// receiving step performs no opaque encoding destructor.
    pub(crate) fn bind_capabilities(
        self,
        capabilities: BTreeMap<ConnectorReadOccurrenceId, FrozenReadCapability>,
    ) -> EncodedCompletedPlan {
        let access = self
            .access
            .bind(self.encoded.candidate.plan(), capabilities);
        EncodedCompletedPlan {
            semantic_candidate: self.encoded.candidate,
            compiled_fragments: self.encoded.compiled_fragments,
            #[cfg(test)]
            topology: self.encoded.topology,
            plan_facts: self.encoded.plan_facts,
            access,
        }
    }
}
impl EncodedStaticPlan {
    pub(crate) fn prepare_access(
        self,
        access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    ) -> Result<PreparedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
        let mapping =
            crate::query_execution::preparation::attempt_access::PreparedAttemptAccess::prepare(
                self.candidate.plan(),
                access,
            )?;
        Ok(PreparedStaticPlan {
            encoded: self,
            access: mapping,
        })
    }
    fn bind_capabilities(
        self,
        capabilities: BTreeMap<ConnectorReadOccurrenceId, FrozenReadCapability>,
    ) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
        let access = attempt_access_for_completed_plan(self.candidate.plan(), capabilities)?;
        Ok(EncodedCompletedPlan {
            semantic_candidate: self.candidate,
            compiled_fragments: self.compiled_fragments,
            #[cfg(test)]
            topology: self.topology,
            plan_facts: self.plan_facts,
            access,
        })
    }
}

/// The same encoder with borrowed original access. Only neutral encoding facts
/// are copied; no Connector access/generation owner moves onto the CPU stack.
pub(crate) fn encode_completed_plan_borrowed(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_plan_borrowed_authored(
        candidate,
        access,
        carrier,
        control,
        EncodingAuthor::Statement(capacity.scope()),
    )
}

fn encode_completed_plan_borrowed_authored(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_borrowed_original(candidate, access, carrier, None, control, author)
}

pub(crate) fn encode_completed_write_plan_borrowed(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    write_targets: &WriteTargetFacts<'_>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_write_plan_borrowed_authored(
        candidate,
        access,
        carrier,
        write_targets,
        control,
        EncodingAuthor::Statement(capacity.scope()),
    )
}

fn encode_completed_write_plan_borrowed_authored(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    write_targets: &WriteTargetFacts<'_>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_borrowed_original(
        candidate,
        access,
        carrier,
        Some(write_targets),
        control,
        author,
    )
}

fn encode_borrowed_original(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    access: &novarocks_query::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Encode, 0)?;
    let mut encodings = BTreeMap::new();
    for fragment in candidate.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan { occurrence, .. } = &node.kind {
                let read = access.get(*occurrence).ok_or_else(|| {
                    novarocks_plan_codec::PhysicalEncodeError::from(
                        "completed plan has no original read access".to_owned(),
                    )
                })?;
                encodings
                    .entry(*occurrence)
                    .or_insert_with(|| read.access.encoding.clone());
            }
        }
    }
    if encodings.len() != access.len() {
        return Err("completed plan has unused original read access"
            .to_owned()
            .into());
    }
    let result = encode_static_packages(
        candidate,
        &encodings,
        carrier,
        write_targets,
        control,
        author,
    );
    if matches!(
        &result,
        Err(novarocks_plan_codec::PhysicalEncodeError::Control(_))
    ) || result
        .as_ref()
        .err()
        .is_some_and(crate::query_execution::package_freeze::is_receiver_refusal)
    {
        return result;
    }
    control.checkpoint(novarocks_scalar_types::CompilePhase::Encode, 0)?;
    result
}

// Sole package/fact author for both consuming and borrowing callers.
fn encode_static_packages(
    candidate: novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    let plan = candidate.plan();
    let topology = completed_plan_topology(plan)?;
    // Each written target's frozen recipe comes from the session that sealed
    // it; a plan that writes with no sealing session has no recipe author.
    let written = completed_plan_write_targets(plan);
    let writes = match (written.first(), write_targets) {
        (None, _) => BTreeMap::new(),
        (Some(target), None) => {
            return Err(format!(
                "completed plan writes target {} with no sealed write session",
                target.get()
            )
            .into());
        }
        (Some(_), Some(facts)) => author_frozen_writes(plan, facts.session, control)?,
    };
    let submission = compiled_plan_submission_facts(&candidate, &topology)?;
    let provenance = mint_encoding_provenance();
    let mut catalogs = BTreeMap::new();
    let (artifacts, bindings) = map_checked_packages(
        &candidate,
        encodings,
        &writes,
        carrier.plan_limits(),
        control,
        |package| -> Result<_, novarocks_plan_codec::PhysicalEncodeError> {
            let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
            let required = catalog_requirements::required_catalogs(&package, &mut work)?;
            work.finish()?;
            catalogs.insert(package.fragment().id(), required);
            freeze_completed_package(
                &package,
                plan,
                &submission,
                topology.anchor,
                carrier,
                control,
                author,
            )
        },
    )?;
    let scheduling =
        completed_plan_scheduling_facts(plan, encodings, catalogs, &topology, provenance, control)?;
    let frozen = artifacts
        .into_iter()
        .map(|(id, artifact)| (id.get(), artifact))
        .collect();
    let compiled_fragments = FragmentAttachment::for_completed_plan(
        finish_frozen_packages(&submission, frozen)?,
        topology.anchor,
    )?;
    // The attempt's scan facts come from the plan and its original freezes.
    let plan_facts = AttemptPlanFacts::from_completed(
        scheduling,
        completed_plan_edge_facts(plan)?,
        completed_plan_scan_facts(plan, &bindings, encodings)?,
        submission,
        // The attempt deploys the plan's filters by the same plan-global
        // binding numbering each package's cuts carry.
        AttemptRuntimeFilterFacts::from_completed(plan, &bindings, control)?,
        // A plan that writes states which targets its root delivers, because
        // that is what the commit is taken over; a read plan says none.
        completed_plan_write_root_facts(plan, !written.is_empty())?,
    )
    .with_detail_nodes(statement_detail::project(plan, encodings));
    Ok(EncodedStaticPlan {
        candidate,
        compiled_fragments,
        #[cfg(test)]
        topology,
        plan_facts,
    })
}

/// How one completed plan's fragments relate to each other.
///
/// Every field is derived from the fragments and edges alone, so two
/// structurally identical plans produce identical topology - including the
/// order, which decides the order fragments are established in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CompletedPlanTopology {
    /// Fragments with producers before consumers. A plan whose fragments
    /// cannot be ordered this way has a cycle, and no order would let it run.
    pub(crate) order: Vec<u32>,
    /// Fragments that feed at least one other fragment.
    pub(crate) producers: Vec<u32>,
    /// Where the query's rows are delivered, absent for a plan that only
    /// writes.
    pub(crate) result: Option<u32>,
    /// The one fragment whose completion is the execution's completion.
    pub(crate) anchor: u32,
}

/// The per-fragment submission facts of one completed plan and the fragments
/// that feed a stream edge, both read from the plan alone.
fn completed_plan_submission_fragments(
    plan: &PhysicalPlan,
    public_result: Option<&novarocks_physical_plan::ResultPort>,
) -> Result<(Vec<SubmissionFragmentFacts>, BTreeSet<u32>), novarocks_plan_codec::PhysicalEncodeError>
{
    let stream_edge_sources = plan
        .edges()
        .values()
        .map(|edge| edge.source.fragment.get())
        .collect();
    let mut fragments = Vec::with_capacity(plan.fragments().len());
    for fragment in plan.fragments().values() {
        let role = match fragment.sink() {
            FragmentSink::Result | FragmentSink::RootResult(_) => SubmissionFragmentRole::Result,
            FragmentSink::Stream { .. }
            | FragmentSink::Multicast { .. }
            | FragmentSink::Router { .. } => SubmissionFragmentRole::NonTerminal,
            // Read-only ContentApply drains its inputs and emits only the
            // node-authored DeleteVerification edge to the result fragment.
            FragmentSink::Noop
                if matches!(fragment.summaries(), [summary]
                    if summary.kind() == novarocks_physical_plan::SummaryKind::DeleteVerification
                    && summary.author == novarocks_physical_plan::SummaryAuthor::Node(fragment.root())) =>
            {
                SubmissionFragmentRole::NonTerminal
            }
            other => {
                return Err(format!(
                    "completed plan fragment {} has sink {other:?}, which this path does not submit",
                    fragment.id().get()
                ).into());
            }
        };
        fragments.push(SubmissionFragmentFacts::for_completed_plan(
            fragment.id().get(),
            role,
            completed_fragment_output_columns(public_result, fragment.id()),
        ));
    }
    Ok((fragments, stream_edge_sources))
}

/// What submission encoding reads about a plan frozen into compiled packages.
///
/// It is derived from the physical plan alone. Every declared routed output
/// keeps its original producer; no placement or receiver is patched into the
/// shared package. Unsupported sinks retain their separate admission refusal.
fn compiled_plan_submission_facts(
    candidate: &novarocks_query::preparation::CompletedPhysicalPlanCandidate,
    topology: &CompletedPlanTopology,
) -> Result<SubmissionPlanFacts, novarocks_plan_codec::PhysicalEncodeError> {
    let plan = candidate.plan();
    let (fragments, stream_edge_sources) =
        completed_plan_submission_fragments(plan, candidate.original_public_result_port())?;
    Ok(SubmissionPlanFacts::for_completed_plan(
        topology.order.clone(),
        fragments,
        stream_edge_sources,
    ))
}

/// What one fragment of a completed plan delivers.
///
/// Only the result fragment delivers anything a consumer names: every other
/// fragment hands its rows to an exchange, which addresses them by position
/// and never by name. A fragment that is not the result port's therefore has
/// no output columns rather than an unnamed list of them.
///
/// The name is the alias where the statement gave one, which is the name the
/// client asked for and the same rule the wire encoder applies.
fn completed_fragment_output_columns(
    public_result: Option<&novarocks_physical_plan::ResultPort>,
    fragment_id: novarocks_physical_plan::FragmentId,
) -> Vec<PlanOutputColumn> {
    public_result
        .filter(|result| result.fragment == fragment_id)
        .map(|result| {
            result
                .fields
                .iter()
                .map(|field| PlanOutputColumn {
                    name: field.alias.as_deref().unwrap_or(&field.name).to_string(),
                    ty: field.ty.clone(),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Derive the topology of one completed plan.
pub(crate) fn completed_plan_topology(
    plan: &PhysicalPlan,
) -> Result<CompletedPlanTopology, String> {
    let mut in_degree = plan
        .fragments()
        .keys()
        .map(|id| (id.get(), 0_usize))
        .collect::<BTreeMap<_, _>>();
    let mut consumers_of = BTreeMap::<u32, Vec<u32>>::new();
    let mut producers = BTreeSet::new();
    for edge in plan.edges().values() {
        let source = edge.source.fragment.get();
        let destination = edge.destination.fragment.get();
        *in_degree.entry(destination).or_insert(0) += 1;
        consumers_of.entry(source).or_default().push(destination);
        producers.insert(source);
    }

    // Producers first, in ascending id order at every step, so the order is a
    // property of the plan rather than of how it was walked.
    let mut ready = in_degree
        .iter()
        .filter_map(|(id, degree)| (*degree == 0).then_some(*id))
        .collect::<VecDeque<_>>();
    let mut order = Vec::with_capacity(in_degree.len());
    while let Some(fragment) = ready.pop_front() {
        order.push(fragment);
        for consumer in consumers_of.get(&fragment).map_or(&[][..], Vec::as_slice) {
            let degree = in_degree
                .get_mut(consumer)
                .ok_or_else(|| format!("plan edge names absent fragment {consumer}"))?;
            *degree -= 1;
            if *degree == 0 {
                ready.push_back(*consumer);
            }
        }
    }
    if order.len() != in_degree.len() {
        return Err("completed plan fragments cannot be ordered: a cycle feeds itself".to_string());
    }

    // The anchor is the one fragment nothing consumes. Two of those would mean
    // two independent completions with no statement to bind them.
    let mut terminals = in_degree
        .keys()
        .copied()
        .filter(|id| !producers.contains(id))
        .collect::<Vec<_>>();
    let anchor = match terminals.len() {
        1 => terminals.remove(0),
        0 => return Err("completed plan has no fragment that ends it".to_string()),
        _ => {
            return Err(format!(
                "completed plan ends in more than one fragment: {terminals:?}"
            ));
        }
    };
    Ok(CompletedPlanTopology {
        order,
        producers: producers.into_iter().collect(),
        result: plan.result_port().map(|result| result.fragment.get()),
        anchor,
    })
}

/// What scheduling reads about one completed plan.
///
/// A connector read's work reaches a backend one of two ways, and only the
/// connector knows which, so that answer comes from the freeze. Nothing has
/// enumerated any splits yet - that belongs to the attempt - so every scan
/// starts with no ranges to spread. Each checked package names the exact
/// local catalog handles needed by its scan, writer and layout-key bindings.
fn completed_plan_scheduling_facts(
    plan: &PhysicalPlan,
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
    mut catalogs: BTreeMap<FragmentId, BTreeSet<novarocks_connector_types::CatalogHandle>>,
    topology: &CompletedPlanTopology,
    handoff_id: u64,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<FragmentSchedulingFacts, novarocks_plan_codec::PhysicalEncodeError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
    let mut fragments = BTreeMap::new();
    for fragment in plan.fragments().values() {
        work.step()?;
        let required_catalogs = catalogs.remove(&fragment.id()).ok_or_else(|| {
            format!(
                "completed plan has no checked package for fragment {}",
                fragment.id().get()
            )
        })?;
        let mut scans = Vec::new();
        for node in fragment.nodes().values() {
            work.step()?;
            let NodeKind::Scan { occurrence, .. } = &node.kind else {
                continue;
            };
            let encoding = encodings.get(occurrence).ok_or_else(|| {
                format!(
                    "completed plan scans connector read occurrence {} with no frozen read",
                    occurrence.get()
                )
            })?;
            scans.push(SchedulingScanFacts {
                node_id: wire_node_id(node.id)?,
                placement: encoding.placement,
            });
        }
        fragments.insert(
            fragment.id().get(),
            SchedulingFragmentFacts {
                placement: fragment.stage_placement().clone(),
                scans,
                required_catalogs,
            },
        );
    }
    work.finish()?;
    let edges = plan
        .edges()
        .values()
        .map(|edge| {
            let edge_id =
                ExchangeEdgeId::from_physical_ordinal(edge.id.get()).ok_or_else(|| {
                    format!(
                        "physical edge {} does not fit the exchange edge space",
                        edge.id.get()
                    )
                })?;
            Ok(SchedulingEdgeFacts {
                edge_id,
                source: edge.source.fragment.get(),
                target: edge.destination.fragment.get(),
                target_exchange_node_id: wire_node_id(edge.destination.node)?,
                hash_partitioned: matches!(
                    edge.partitioning.destination,
                    Distribution::Hash { .. } | Distribution::ConditionalKey { .. }
                ),
                stream_kind: match edge.partitioning.destination {
                    Distribution::Singleton => SchedulingStreamKind::Gather,
                    Distribution::Broadcast => SchedulingStreamKind::Broadcast,
                    Distribution::Hash { .. }
                    | Distribution::ConditionalKey { .. }
                    | Distribution::BucketShuffle { .. } => SchedulingStreamKind::Partitioned,
                    Distribution::Unconstrained | Distribution::RoundRobin => {
                        SchedulingStreamKind::Other
                    }
                },
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(FragmentSchedulingFacts {
        handoff_id,
        order: topology.order.clone(),
        anchor: topology.anchor,
        fragments,
        edges,
    })
}

/// Every connector read of one completed plan, as the attempt that runs them
/// reads them.
///
/// The freeze left each read's connector columns and the constraint the
/// connector was offered; the plan says which runtime filter constrains which
/// produced value. Resolving the two here, once, is what lets the attempt
/// carry already-matched pairs instead of names to be matched again later.
pub(super) fn completed_plan_scan_facts(
    plan: &PhysicalPlan,
    bindings: &[novarocks_physical_plan::RuntimeFilterBinding],
    encodings: &BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
) -> Result<Vec<AttemptScanFacts>, String> {
    // The physical plan owns the one global binding numbering. This FE
    // projection reads only scan consumers and imposes no carrier restrictions
    // on other endpoints (including ordered JoinBuildKey producers).
    let mut runtime_filters =
        BTreeMap::<(FragmentId, NodeId), Vec<(u32, novarocks_physical_plan::ValueId)>>::new();
    for binding in bindings {
        let novarocks_physical_plan::RuntimeFilterBindingRole::Consumer(index) = binding.role
        else {
            continue;
        };
        let consumer = &plan.runtime_filters()[&binding.filter].consumers[index];
        if !consumer.constrains_connector_scan_value() {
            continue;
        }
        let [value] = consumer.endpoint.values.as_ref() else {
            return Err(format!(
                "scan runtime filter endpoint at fragment {} node {} requires exactly one value",
                binding.fragment.get(),
                binding.node.get()
            ));
        };
        runtime_filters
            .entry((binding.fragment, binding.node))
            .or_default()
            .push((binding.binding_id.get(), *value));
    }
    let mut scans = Vec::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Scan {
                occurrence,
                connector_outputs,
                ..
            } = &node.kind
            else {
                continue;
            };
            let encoding = encodings.get(occurrence).ok_or_else(|| {
                format!(
                    "completed plan scans connector read occurrence {} with no frozen read",
                    occurrence.get()
                )
            })?;
            let node_id = wire_node_id(node.id)?;
            let fragment_id = fragment.id().get();
            let dynamic_filters = runtime_filters
                .get(&(fragment.id(), node.id))
                .map_or(&[][..], Vec::as_slice)
                .iter()
                .map(|(filter_id, value)| {
                    let ordinal = connector_outputs
                        .iter()
                        .position(|(_, output)| output == value)
                        .ok_or_else(|| {
                            format!(
                                "runtime filter {filter_id} constrains a value scan node {node_id} does not produce"
                            )
                        })?;
                    Ok((*filter_id, encoding.assignments[ordinal].column().clone()))
                })
                .collect::<Result<Vec<_>, String>>()?;
            scans.push(AttemptScanFacts {
                fragment_id,
                plan_node_id: node_id,
                assignments: encoding.assignments.clone(),
                dynamic_filters,
                constraint: encoding.offered_constraint.clone(),
            });
        }
    }
    Ok(scans)
}

/// The exchange edges of one completed plan, as placing and connecting tasks
/// reads them.
fn completed_plan_edge_facts(plan: &PhysicalPlan) -> Result<Vec<AttemptEdgeFacts>, String> {
    plan.edges()
        .values()
        .map(|edge| {
            Ok(AttemptEdgeFacts {
                source_fragment_id: edge.source.fragment.get(),
                target_fragment_id: edge.destination.fragment.get(),
                target_exchange_node_id: wire_node_id(edge.destination.node)?,
                partition_kind: completed_edge_partition_kind(&edge.partitioning.destination),
                delivery: match edge.delivery {
                    novarocks_physical_plan::DeliveryRequirement::DemandDriven => {
                        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
                    }
                    novarocks_physical_plan::DeliveryRequirement::MustDrain => {
                        novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
                    }
                },
            })
        })
        .collect()
}

/// How the destination of one completed-plan edge is partitioned, in the
/// vocabulary the wire stream type is named by.
///
/// A broadcast edge is unpartitioned: every destination receives every row,
/// which is a property of the stream rather than of the partitioning, and the
/// sealed plan says the same thing about its own broadcast edges.
const fn completed_edge_partition_kind(destination: &Distribution) -> AttemptPartitionKind {
    match destination {
        Distribution::Singleton | Distribution::Broadcast => AttemptPartitionKind::Unpartitioned,
        Distribution::Hash { .. }
        | Distribution::ConditionalKey { .. }
        | Distribution::BucketShuffle { .. } => AttemptPartitionKind::Hash,
        Distribution::Unconstrained | Distribution::RoundRobin => AttemptPartitionKind::Random,
    }
}

fn wire_node_id(node: NodeId) -> Result<i32, String> {
    i32::try_from(node.get())
        .map_err(|_| format!("scan node {} exceeds the wire node identity", node.get()))
}

/// Freeze Root obligations from the exact TableFinish that owns publication.
/// Writer membership authorizes recipes; it cannot infer a summary declaration.
fn completed_plan_write_root_facts(
    plan: &PhysicalPlan,
    writes: bool,
) -> Result<Option<WriteRootFacts>, String> {
    if !writes {
        return Ok(None);
    }
    let result = plan
        .result_port()
        .ok_or("completed write has no Root result port")?;
    let fragment = plan
        .fragments()
        .get(&result.fragment)
        .ok_or("completed write Root fragment is absent")?;
    let node = fragment
        .nodes()
        .get(&fragment.root())
        .ok_or("completed write Root node is absent")?;
    let NodeKind::TableFinish(finish) = &node.kind else {
        return Err("completed write Root is not its original TableFinish".into());
    };
    Ok(Some(WriteRootFacts::new(
        finish.expected_target_ordinals.clone(),
        finish.inputs.summaries.map(|_, _| ()),
    )))
}

/// The write targets one completed plan writes, in ordinal order.
fn completed_plan_write_targets(plan: &PhysicalPlan) -> Vec<WriteTargetOrdinal> {
    let mut targets = plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::TableWriter { target } => Some(target.write_target_ordinal),
            _ => None,
        })
        .collect::<Vec<_>>();
    targets.sort_unstable_by_key(|ordinal| ordinal.get());
    targets.dedup();
    targets
}

#[cfg(all(test, novarocks_dev_controls))]
pub(crate) use tests::original_mv_assembly;
#[cfg(test)]
mod tests {
    use crate::fixtures::functions::{
        Aggregate, Collection, Json, Numeric, Text, Value, bundle_metadata, identity_only,
        installed, scalar_subset,
    };
    use novarocks_functions::PureEngineFunctionCatalog;
    use std::sync::Arc;

    #[test]
    fn write_root_kinds_are_taken_from_the_original_finish_declaration() {
        let (plan, _session) = crate::query_execution::package_writes::tests::insert_values_plan();
        let root = completed_plan_write_root_facts(&plan, true)
            .unwrap()
            .unwrap();
        assert_eq!(root.targets(), [WriteTargetOrdinal::try_new(0).unwrap()]);
        assert!(
            root.summary_kinds().is_empty(),
            "ordinary INSERT does not acquire logical count or verification authorship"
        );
    }

    use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
    use novarocks_query::preparation::{
        FinalPlanCompletionDriver, ReadAccessSink, SqlCompletionFactSource,
    };
    use novarocks_sql::compiler::{
        DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl, SqlCompileIntent,
        SqlFactBatch, SqlFinalPlanCompileRequest, SqlNeedBatch, SqlPlanningEnvironment,
        SqlSessionContext, SqlStatementInput,
    };
    use novarocks_workload_control::{
        ResourceConfig, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
    };

    use super::*;

    fn query_ast(sql: &str) -> Box<novarocks_sql_parser::ast::Query> {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        Box::new(query)
    }

    struct NoFacts;

    #[async_trait::async_trait]
    impl SqlCompletionFactSource for NoFacts {
        type Access = FrozenConnectorReadAccess;

        async fn resolve(
            &self,
            _: &SqlNeedBatch,
            _: &ReadAccessSink<FrozenConnectorReadAccess>,
        ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError> {
            panic!("a VALUES statement asks for nothing")
        }
    }

    /// A statement over literal rows completes, encodes, and asks for no
    /// capability - which is the whole chain from SQL text to wire form with
    /// nothing in it that a connector had to answer.
    #[test]
    fn a_statement_over_literal_rows_reaches_the_wire_with_no_capability() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request(), &scope),
            )
            .unwrap_or_else(|error| panic!("VALUES completes without facts: {error}"));
        let plan_fragments = completed.candidate().plan().fragments().len();

        let freezes = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
        let encoded = encode_completed_plan_for_test(
            completed,
            &compiled_carrier(),
            None,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .expect("a completed plan encodes");
        // The shape is the distributed one - rows are produced somewhere and
        // gathered at the result - and nothing in it had to be frozen.
        assert!(plan_fragments >= 2);
        assert_eq!(
            crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread() - freezes,
            plan_fragments,
            "encoding freezes each fragment's static plan exactly once"
        );
        assert_eq!(encoded.access.iter().count(), 0);
        assert!(encoded.plan_facts.scans().is_empty());
        // Scheduling sees the same fragments, in the same order, and reads no
        // scan because there is none.
        assert_eq!(
            encoded.plan_facts.scheduling().fragments.len(),
            plan_fragments
        );
        assert_eq!(
            encoded.plan_facts.scheduling().order,
            encoded.topology.order
        );
        assert!(
            encoded
                .plan_facts
                .scheduling()
                .fragments
                .values()
                .all(|fragment| !fragment.has_scans())
        );
        // The submission bundle is the same fragment set, keyed.
        assert_eq!(
            encoded.compiled_fragments.fragment_ids().count(),
            plan_fragments
        );
    }

    /// The same completed statement freezes into one checked v2 package per
    /// fragment; the receiver reads each back through the original
    /// constructors and the sender reproduces the exact bytes.
    /// Complete a table-free statement and freeze its v2 package bytes,
    /// returning the plan's fragment ids beside them.
    fn frozen_packages(
        sql: &str,
        sealed: Arc<PureEngineFunctionCatalog>,
    ) -> (
        Vec<novarocks_physical_plan::FragmentId>,
        std::collections::BTreeMap<novarocks_physical_plan::FragmentId, Vec<u8>>,
    ) {
        frozen_packages_with_request(sql, request_for(sql, sealed))
    }

    fn frozen_packages_with_request(
        sql: &str,
        request: SqlFinalPlanCompileRequest,
    ) -> (
        Vec<novarocks_physical_plan::FragmentId>,
        std::collections::BTreeMap<novarocks_physical_plan::FragmentId, Vec<u8>>,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request, &scope),
            )
            .unwrap_or_else(|error| panic!("{sql}: completes without facts: {error}"));
        let control = SqlCompileControl::unbounded();
        let packages = crate::query_execution::package_freeze::freeze_fragment_packages(
            completed.candidate(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &test_package_admission(),
            &control,
        )
        .unwrap_or_else(|error| panic!("{sql}: checked v2 packages: {error}"));
        let fragments = completed
            .candidate()
            .plan()
            .fragments()
            .keys()
            .copied()
            .collect();
        (fragments, packages)
    }

    /// Independent frozen peers must agree on the complete value declaration,
    /// including required COUNT state roots. Local slot IDs and labels differ.
    #[test]
    fn count_shuffle_frozen_peers_share_exact_partial_state_declarations() {
        use novarocks_physical_plan::{AggregatePhase, Distribution, NodeKind};
        use novarocks_plan_codec::physical_package_v2::decode_fragment_package;
        use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;

        // Give the optimizer enough rows for a partial COUNT to reduce
        // the gather. Table-free series provide exact cardinalities without
        // requiring an external relation or executing the statement.
        let sql = "SELECT COUNT(*) AS row_count \
            FROM TABLE(sequence(1, 4096)) AS l(id) \
            JOIN TABLE(sequence(1, 4096)) AS r(id) ON l.id = r.id";
        let request = request_with_settings(
            sql,
            installed(&[&Value, &Aggregate]),
            SessionOptimizerSettings {
                join_distribution_type: Some(
                    novarocks_sql::compiler::JoinDistributionType::Partitioned,
                ),
                ..SessionOptimizerSettings::default()
            },
        );
        let (_, packages) = frozen_packages_with_request(sql, request);
        let control = SqlCompileControl::unbounded();
        let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
        let decoded = packages
            .iter()
            .map(|(id, bytes)| {
                let package = decode_fragment_package(bytes, &model, &decode_limits(), &control)
                    .unwrap_or_else(|error| panic!("fragment {id:?} receives: {error}"));
                (*id, package)
            })
            .collect::<BTreeMap<_, _>>();
        let mut hash_edges = 0;
        let mut partial_count_gathers = 0;
        for (source_id, source) in &decoded {
            for outbound in &source.cuts().outbound {
                let receiver = decoded
                    .get(&outbound.destination_fragment)
                    .expect("every frozen edge has its peer package");
                let inbound = receiver
                    .cuts()
                    .inbound
                    .iter()
                    .find(|cut| cut.edge == outbound.edge)
                    .expect("peer has the same exact edge");
                assert_eq!(inbound.source_fragment, *source_id);
                assert_eq!(inbound.destination_node, outbound.destination_node);
                assert_eq!(outbound.projection.len(), inbound.imports.len());
                assert_eq!(outbound.destination_imports, inbound.imports);
                if matches!(outbound.partitioning.source, Distribution::Hash { .. }) {
                    hash_edges += 1;
                }
                for (ordinal, (projected, imported)) in outbound
                    .projection
                    .iter()
                    .zip(inbound.imports.iter())
                    .enumerate()
                {
                    assert_eq!(projected.value, imported.source.value);
                    let sent = &source.fragment().values()[&projected.value].ty;
                    let received = &receiver.fragment().values()[&imported.destination].ty;
                    for (role, peer) in [
                        ("outbound cut", &projected.ty),
                        ("inbound source", &imported.source.ty),
                        ("receiver output", received),
                    ] {
                        assert!(
                            sent.exactly_equals_observed::<novarocks_scalar_types::ValueTypeError>(
                                peer,
                                || Ok(())
                            )
                            .unwrap(),
                            "edge {:?} ordinal {ordinal} {role} differs: sender={sent:?}, peer={peer:?}",
                            outbound.edge,
                        );
                    }
                    for node in source.fragment().nodes().values() {
                        let NodeKind::Aggregate { calls, .. } = &node.kind else {
                            continue;
                        };
                        for partial in calls.iter().filter(|call| {
                            call.output == projected.value
                                && call.binding.function.function_id.as_str()
                                    == "builtin.aggregate/count/v1"
                                && matches!(call.binding.phase, AggregatePhase::Partial)
                        }) {
                            assert!(!sent.nullable(), "COUNT partial state stays required");
                            assert!(matches!(
                                outbound.partitioning.source,
                                Distribution::Singleton
                            ));
                            assert!(matches!(
                                outbound.partitioning.destination,
                                Distribution::Singleton
                            ));
                            let final_count = receiver.fragment().nodes().values().any(|node| {
                                let NodeKind::Aggregate { calls, .. } = &node.kind else {
                                    return false;
                                };
                                calls.iter().any(|call| {
                                    call.binding.function.function_id
                                        == partial.binding.function.function_id
                                        && matches!(call.binding.phase, AggregatePhase::Final)
                                        && call.arguments.len() == 1
                                        && receiver
                                            .fragment()
                                            .root_expression(node.id, call.arguments[0])
                                            .and_then(|expr| expr.kind.input_value())
                                            == Some(imported.destination)
                                })
                            });
                            assert!(
                                final_count,
                                "the gathered original COUNT state feeds its final phase"
                            );
                            partial_count_gathers += 1;
                        }
                    }
                }
            }
        }
        assert!(hash_edges > 0, "the forced shuffle must survive planning");
        assert!(
            partial_count_gathers > 0,
            "the original partial COUNT -> gather -> final path must survive planning"
        );
    }

    /// The production FE completion and freeze authors must retain the hidden
    /// JSON key call through real optimization, not only logical-plan tests.
    /// Dynamic generated values keep that call demanded at execution time.
    #[test]
    fn json_mark_canonical_package_preserves_hash_join_and_json_key_call() {
        use novarocks_plan_codec::physical_package_v2::decode_fragment_package;
        use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;

        let sql = r#"
            SELECT p.id, json_parse(p.txt) IN (
                SELECT json_parse(CONCAT('{"key":', CAST(sequential_number AS VARCHAR), '}'))
                FROM TABLE(sequence(0, 1))
            ) AS present
            FROM (
                SELECT sequential_number AS id,
                    CASE WHEN sequential_number=2 THEN NULL
                         ELSE CONCAT('{"key":', CAST(sequential_number AS VARCHAR), '}') END AS txt
                FROM TABLE(sequence(1, 2))
            ) p
            ORDER BY p.id
        "#;
        let (_, packages) = frozen_packages(sql, installed(&[&Text, &Value, &Json]));
        let control = SqlCompileControl::unbounded();
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        let mut mark = false;
        let mut canonical = false;
        for bytes in packages.values() {
            let package = decode_fragment_package(bytes, &model, &decode_limits(), &control)
                .expect("JSON mark package decodes through the original receiver");
            mark |= package.fragment().nodes().values().any(|node| {
                matches!(
                    &node.kind,
                    NodeKind::HashJoin {
                        kind: novarocks_physical_plan::JoinKind::LeftMark,
                        ..
                    }
                )
            });
            canonical |= package
                .fragment()
                .nodes()
                .values()
                .filter_map(|node| node.expressions.as_deref())
                .flat_map(|unit| unit.definitions())
                .any(|expression| {
                    matches!(
                        &expression.kind,
                        novarocks_expression_types::ExprKind::FunctionCall { function, .. }
                            if function.function_id.as_str()
                                == "builtin.scalar/__json_canonical_key/v1"
                                && expression.ty.data_type() == &arrow::datatypes::DataType::Binary
                                && expression.ty.logical_type()
                                    == novarocks_scalar_types::ValueLogicalType::Physical
                    )
                });
        }
        assert!(mark, "the real FE packages retain the null-aware hash mark");
        assert!(canonical, "the real FE packages retain the JSON key call");
    }

    #[test]
    fn a_completed_statement_freezes_v2_packages_that_roundtrip_through_the_receiver() {
        use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
        use novarocks_plan_codec::physical_package_v2::{
            decode_fragment_package, encode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use prost::Message;

        let (fragments, packages) = frozen_packages("SELECT 1", identity_only());
        let control = SqlCompileControl::unbounded();
        assert_eq!(packages.keys().copied().collect::<Vec<_>>(), fragments);
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        for (id, bytes) in &packages {
            let decoded = decode_fragment_package(bytes, &model, &decode_limits(), &control)
                .unwrap_or_else(|error| panic!("fragment {id:?} receives: {error}"));
            assert_eq!(decoded.fragment().id(), *id);
            let again = encode_fragment_package(&decoded, &control)
                .expect("re-encode")
                .encode_to_vec();
            assert_eq!(&again, bytes, "fragment {id:?} roundtrips byte-identically");
        }
    }

    /// Explicit package extraction bounds for component fixtures.
    fn test_package_admission() -> novarocks_physical_plan::FragmentPackageAdmission {
        novarocks_physical_plan::FragmentPackageAdmission {
            plan_limits: novarocks_physical_plan::PlanLimits::FROZEN,
            source_retained_bytes: 64 << 20,
            property_projection_limits: novarocks_physical_plan::PropertyProofProjectionLimits {
                max_request_bytes: 16 << 20,
                max_coexisting_bytes: 256 << 20,
                max_projection_work: 16 << 20,
            },
        }
    }

    /// The compiled package carrier under test sizing.
    fn compiled_carrier() -> CompiledPackageCarrier {
        CompiledPackageCarrier::for_test(test_package_admission())
    }

    /// Complete one table-free statement with the production Coordinator
    /// constant evaluator.
    fn completed_for(
        sql: &str,
        sealed: Arc<PureEngineFunctionCatalog>,
    ) -> CompletedPlanWithAccess<FrozenConnectorReadAccess> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request_for(sql, sealed), &scope),
            )
            .unwrap_or_else(|error| panic!("{sql}: completes without facts: {error}"))
    }

    fn encode_with(
        sql: &str,
        sealed: Arc<PureEngineFunctionCatalog>,
        carrier: &CompiledPackageCarrier,
    ) -> (
        Arc<PhysicalPlan>,
        Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError>,
    ) {
        let completed = completed_for(sql, sealed);
        let plan = Arc::clone(completed.candidate().plan());
        let encoded = encode_completed_plan_for_test(
            completed,
            carrier,
            None,
            &SqlCompileControl::unbounded(),
        );
        (plan, encoded)
    }

    /// Each deployment shares the exact original package. Decode it through the
    /// production reader and compare retained facts with the physical plan.
    #[test]
    fn the_compiled_carrier_freezes_each_fragment_as_a_package_with_the_plans_facts() {
        use novarocks_plan_codec::physical_package_v2::decode_fragment_package;
        use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;

        let control = SqlCompileControl::unbounded();
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        for sql in [
            "SELECT 1",
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2) t ORDER BY a",
        ] {
            let freezes = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
            let (plan, encoded) = encode_with(sql, identity_only(), &compiled_carrier());
            let encoded = encoded
                .unwrap_or_else(|error| panic!("{sql}: the compiled carrier encodes: {error}"));
            assert_eq!(
                crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread() - freezes,
                plan.fragments().len(),
                "{sql}: each fragment is frozen exactly once"
            );
            assert_eq!(
                encoded
                    .compiled_fragments
                    .fragment_ids()
                    .collect::<Vec<_>>(),
                plan.fragments()
                    .keys()
                    .map(|id| id.get())
                    .collect::<Vec<_>>(),
                "{sql}: one artifact per fragment"
            );
            assert_eq!(
                encoded.topology,
                completed_plan_topology(&plan).expect("topology")
            );
            assert!(encoded.plan_facts.scans().is_empty());
            assert_eq!(encoded.access.iter().count(), 0);
            assert_eq!(
                encoded.plan_facts.scheduling().order,
                encoded.topology.order
            );
            let (_, packages) = frozen_packages(sql, identity_only());
            for fragment in plan.fragments().values() {
                let id = fragment.id().get();
                let artifact = encoded.compiled_fragments.get(id).expect("artifact");
                let facts = artifact.facts();
                assert_eq!(facts.fragment_id(), id);
                assert_eq!(facts.dop_domain(), fragment.dop_domain());
                assert_eq!(
                    facts.root_plan_node_id(),
                    i32::try_from(fragment.root().get()).unwrap()
                );
                assert!(!facts.declares_table_writer());
                let expected_targets = match fragment.sink() {
                    FragmentSink::Result | FragmentSink::RootResult(_) => Vec::new(),
                    FragmentSink::Stream { edge } => {
                        let edge = &plan.edges()[edge];
                        vec![(
                            edge.destination.fragment.get(),
                            i32::try_from(edge.destination.node.get()).unwrap(),
                        )]
                    }
                    other => panic!("{sql}: unexpected sink {other:?}"),
                };
                assert_eq!(
                    facts
                        .sink_targets()
                        .iter()
                        .map(|target| (
                            target.target_fragment_id(),
                            target.target_exchange_node_id()
                        ))
                        .collect::<Vec<_>>(),
                    expected_targets,
                    "{sql}: fragment {id} sink branches are the plan edges' destinations"
                );

                let carried = artifact.content().bytes();
                assert_eq!(
                    carried.as_ref(),
                    packages[&fragment.id()].as_slice(),
                    "{sql}: fragment {id} carries exactly its frozen package"
                );
                let decoded = decode_fragment_package(carried, &model, &decode_limits(), &control)
                    .unwrap_or_else(|error| {
                        panic!("{sql}: fragment {id} package receives: {error}")
                    });
                assert_eq!(decoded.fragment().id(), fragment.id());
                assert_eq!(decoded.fragment().root(), fragment.root());
                assert_eq!(decoded.fragment().sink(), fragment.sink());
                assert_eq!(decoded.fragment().dop_domain(), fragment.dop_domain());
            }
        }
    }

    #[test]
    fn a_multicast_plan_freezes_ordered_static_targets_and_schedules_the_original_edges() {
        use novarocks_physical_plan::EdgeKind;

        let sql = "WITH t AS (SELECT 1 AS a) SELECT a FROM t UNION ALL SELECT a FROM t";
        let (plan, encoded) = encode_with(sql, identity_only(), &compiled_carrier());
        let encoded = encoded.expect("compiled multicast carrier");
        let (source, branch_ids) = plan
            .fragments()
            .values()
            .find_map(|fragment| match fragment.sink() {
                FragmentSink::Multicast { edges } => Some((fragment.id(), edges)),
                _ => None,
            })
            .expect("shared CTE producer");
        assert_eq!(branch_ids.len(), 2);
        let artifact = encoded
            .compiled_fragments
            .get(source.get())
            .expect("producer package");
        let actual = artifact
            .facts()
            .sink_targets()
            .iter()
            .map(|target| target.edge())
            .collect::<Vec<_>>();
        assert_eq!(actual.as_slice(), branch_ids.as_ref());
        for id in branch_ids {
            let edge = &plan.edges()[id];
            assert_eq!(
                edge.kind,
                EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Coupled)
            );
            let id = ExchangeEdgeId::from_physical_ordinal(id.get()).unwrap();
            let scheduled = encoded
                .plan_facts
                .scheduling()
                .edges
                .iter()
                .find(|scheduled| scheduled.edge_id == id)
                .unwrap();
            assert_eq!(scheduled.source, source.get());
            assert_eq!(scheduled.target, edge.destination.fragment.get());
        }
        let (_, stream_sources) =
            completed_plan_submission_fragments(&plan, None).expect("submission facts");
        assert!(stream_sources.contains(&source.get()));
    }

    #[test]
    fn compiled_connector_read_requires_original_frozen_facts() {
        let plan = scan_plan();
        assert!(matches!(
            crate::query_execution::package_reads::author_frozen_reads(
                &plan,
                &BTreeMap::new(),
                &SqlCompileControl::unbounded(),
            ),
            Err(crate::query_execution::package_freeze::PackageFreezeError::Facts(reason))
                if reason.contains("no frozen read")
        ));
    }

    /// Decode the FE's own v2 bytes and compile every fragment with the
    /// independent local compiler, as a BE host would.
    fn ordered_filter_plan(
        second_c: bool,
        invalid_tail: bool,
    ) -> Result<PhysicalPlan, novarocks_physical_plan::BuildError> {
        use arrow::{
            array::{BooleanArray, Int32Array},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
        use novarocks_physical_plan as p;
        use novarocks_scalar_types::{EvaluationDemand, ValueTypeStorageLifetime};
        let fields = [
            Field::new("id", DataType::Int32, false),
            Field::new("a", DataType::Boolean, false),
            Field::new("b", DataType::Boolean, true),
            Field::new("c", DataType::Boolean, false),
        ]
        .map(Arc::new);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(fields.to_vec())),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(BooleanArray::from(vec![true, true, true, false])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    None,
                    Some(true),
                ])),
                Arc::new(BooleanArray::from(vec![true, second_c, true, true])),
            ],
        )
        .unwrap();
        let id = p::FragmentId::new(1);
        let mut builder = p::FragmentBuilder::new(id);
        let mut node = builder.reserve_node_id()?;
        let types = fields
            .each_ref()
            .map(|field| p::ValueType::new(field.data_type().clone(), field.is_nullable()));
        let values = types
            .iter()
            .enumerate()
            .map(|(i, ty)| {
                builder.add_value(
                    ty.clone(),
                    p::ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: u32::try_from(i).unwrap(),
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        builder.add_system_relation(
            node,
            values.clone().into(),
            fields.into(),
            p::SystemRelationData::Batches {
                batches: Arc::from([batch]),
                storage: ValueTypeStorageLifetime::pure(),
            },
        )?;
        let control = SqlCompileControl::unbounded();
        for (column, count) in [(1, 32_768), (2, 32_768), (3, 1)] {
            let input = node;
            node = builder.reserve_node_id()?;
            let draft = builder.unit(node)?;
            let definition = draft
                .add(None, types[column].clone(), ExprKind::input(values[column]))
                .unwrap();
            let mut predicates = (0..count)
                .map(|_| {
                    draft
                        .root(definition, EvaluationDemand::TruthOnly, RootScope::Port(0))
                        .unwrap()
                })
                .collect::<Box<[_]>>();
            if column == 3 && invalid_tail {
                predicates[0] = RootOrdinal::new(1);
            }
            builder.add_filter(node, input, predicates)?;
            let ports = builder.node_ports(node)?;
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
            let sealed = builder
                .take_unit_builder(node)?
                .seal(ports, &mut work)
                .unwrap();
            let unit = sealed.finish(BTreeMap::new(), &mut work).unwrap();
            work.finish().unwrap();
            builder.install_unit(node, Arc::new(unit))?;
        }
        let fragment = builder
            .finish_definition(
                node,
                FragmentSink::Result,
                PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                p::StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let mut plan = p::PlanBuilder::new(PlanVersionId::try_new([9; 16]).unwrap());
        plan.add_fragment(fragment)?;
        plan.set_result_port(p::ResultPort {
            fragment: id,
            output: p::OutputPort {
                node,
                columns: values.clone().into(),
            },
            fields: values
                .iter()
                .zip(types)
                .zip(["id", "a", "b", "c"])
                .map(|((&value, ty), name)| p::ResultField {
                    domain: p::ResultValueDomain::Plain,
                    name: name.into(),
                    alias: None,
                    value,
                    ty,
                })
                .collect(),
        })?;
        Ok(plan.finish_observed(&control).unwrap())
    }

    #[test]
    fn ordered_filters_execute_the_original_frozen_package_and_bind_the_tail() {
        use arrow::array::{BooleanArray, Int32Array};
        use novarocks_connector_api::PureConnectorProgramCatalog;
        use novarocks_expression::{
            CompiledFilterConjunctionInstance, EvaluationInput, testkit::PassThroughCallHost,
        };
        use novarocks_functions::{KernelEvaluationControl, KernelFailure, Selection};
        use novarocks_local_compiler::{
            LocalCompileOptions, compile_fragment, validate_fragment_connectors,
        };
        use novarocks_local_program::ProgramNodeKind;
        use novarocks_physical_plan::BuildError;
        use novarocks_plan_codec::physical_package_v2::{
            PackageDecodeLimits, decode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use novarocks_query::preparation::CompletedPhysicalPlanCandidate;
        use std::num::NonZeroUsize;
        struct Evaluation;
        impl KernelEvaluationControl for Evaluation {
            fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
                Ok(())
            }
            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                panic!("input references never wait")
            }
        }
        assert!(
            matches!(ordered_filter_plan(false,true),Err(BuildError::UndefinedRoot{root,..}) if root.get()==1)
        );
        let control = SqlCompileControl::unbounded();
        let connectors =
            PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &control).unwrap();
        let model = FragmentDecodeResourceModel::try_new(&control).unwrap();
        let functions = identity_only();
        for second_c in [false, true] {
            let plan = ordered_filter_plan(second_c, false).unwrap();
            let candidate = CompletedPhysicalPlanCandidate::for_program(plan, &control).unwrap();
            let encoded = encode_static_packages(
                candidate,
                &BTreeMap::new(),
                &compiled_carrier(),
                None,
                &control,
                EncodingAuthor::SemanticFixture,
            )
            .unwrap();
            let artifact = encoded.compiled_fragments.get(1).unwrap();
            let decoded = decode_fragment_package(
                artifact.content().bytes(),
                &model,
                &PackageDecodeLimits::FROZEN,
                &control,
            )
            .unwrap();
            let validated =
                validate_fragment_connectors(Arc::new(decoded), &connectors, &control).unwrap();
            let program = compile_fragment(
                validated,
                &functions,
                LocalCompileOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                    root_sink_dop: Some(NonZeroUsize::MIN),
                    kernel_abi: novarocks_local_program::KernelAbiVersion::CURRENT,
                    constants: crate::application::test_constant_policy(),
                },
                &control,
            )
            .unwrap();
            let nodes = program.graph().nodes();
            let mut batch = nodes
                .iter()
                .find_map(|node| match node.kind() {
                    ProgramNodeKind::SystemRelation { batches } => {
                        Some(batches.batches()[0].clone())
                    }
                    _ => None,
                })
                .unwrap();
            let mut filters = nodes.iter().filter_map(|node| match node.kind() {
                ProgramNodeKind::Filter { predicates, .. } => Some(predicates),
                _ => None,
            });
            let tail = if second_c { vec![1, 2] } else { vec![1] };
            for (count, expected) in [(32_768, vec![1, 2, 3]), (32_768, vec![1, 2]), (1, tail)] {
                let predicates = filters.next().unwrap();
                assert_eq!(predicates.len(), count);
                let sites = predicates
                    .iter()
                    .map(|site| (program.unit(site.unit).unwrap().clone(), site.root))
                    .collect::<Vec<_>>();
                let mut instance = CompiledFilterConjunctionInstance::try_new_with_allocator(
                    &sites,
                    &Evaluation,
                    None,
                )
                .unwrap();
                let mask = instance
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &batch,
                            source: None,
                        },
                        Selection::all(batch.num_rows()),
                        &Evaluation,
                        &mut PassThroughCallHost,
                    )
                    .unwrap();
                let mask = mask.as_any().downcast_ref::<BooleanArray>().unwrap();
                batch = arrow::compute::filter_record_batch(&batch, mask).unwrap();
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .as_ref(),
                    expected.as_slice()
                );
            }
            assert!(filters.next().is_none());
        }
    }

    fn compiled_programs(
        sql: &str,
        functions: Arc<PureEngineFunctionCatalog>,
    ) -> std::collections::BTreeMap<
        novarocks_physical_plan::FragmentId,
        novarocks_local_program::LocalProgram,
    > {
        use novarocks_connector_api::PureConnectorProgramCatalog;
        use novarocks_local_compiler::{
            LocalCompileOptions, compile_fragment, validate_fragment_connectors,
        };
        use novarocks_plan_codec::physical_package_v2::decode_fragment_package;
        use novarocks_plan_codec::physical_package_v2::testkit::decode_limits;
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use std::num::NonZeroUsize;

        let (_, packages) = frozen_packages(sql, functions.clone());
        let control = SqlCompileControl::unbounded();
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        let connectors =
            PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &control)
                .expect("empty connector catalog");
        packages
            .iter()
            .map(|(id, bytes)| {
                let decoded = decode_fragment_package(bytes, &model, &decode_limits(), &control)
                    .unwrap_or_else(|error| panic!("{sql}: fragment {id:?} receives: {error}"));
                let result_sink = decoded.result().is_some();
                let validated =
                    validate_fragment_connectors(Arc::new(decoded), &connectors, &control)
                        .unwrap_or_else(|error| {
                            panic!("{sql}: fragment {id:?} validates connectors: {error}")
                        });
                let options = LocalCompileOptions {
                    pipeline_dop: NonZeroUsize::new(1).unwrap(),
                    // The frozen profile places a result sink on one driver.
                    root_sink_dop: result_sink.then(|| NonZeroUsize::new(1).unwrap()),
                    kernel_abi: novarocks_local_program::KernelAbiVersion::CURRENT,
                    constants: crate::application::test_constant_policy(),
                };
                let program = compile_fragment(validated, &functions, options, &control)
                    .unwrap_or_else(|error| panic!("{sql}: fragment {id:?} compiles: {error}"));
                (*id, program)
            })
            .collect()
    }

    // The NULL-list refusal occurred after freezing, in the independent
    // LocalProgram type author. Exercise that same complete receiver chain.
    #[test]
    fn null_list_json_and_varchar_casts_compile_through_the_actual_package_receiver() {
        let functions = Arc::new(scalar_subset(
            &bundle_metadata(&[&Collection]),
            &["__array_literal"],
        ));
        for sql in [
            "SELECT CAST([] AS ARRAY<JSON>) AS json_values",
            "SELECT CAST([NULL,NULL] AS ARRAY<JSON>) AS json_values",
            "SELECT CAST([] AS ARRAY<VARCHAR>) AS string_values",
            "SELECT CAST([NULL,NULL] AS ARRAY<VARCHAR>) AS string_values",
            "SELECT CAST([] AS ARRAY<JSON>) AS json_values, CAST([] AS ARRAY<VARCHAR>) AS string_values",
        ] {
            let programs = compiled_programs(sql, functions.clone());
            assert_eq!(programs.len(), 2, "producer and gather both compile: {sql}");
        }
    }

    // The packages a real FE plan freezes compile into local programs whose
    // stream routing key is exactly the consumer's compiled receiver address.
    #[test]
    fn a_completed_statement_compiles_through_the_independent_local_compiler() {
        use novarocks_local_program::StaticSinkProgram;

        let programs = compiled_programs("SELECT 1", identity_only());
        assert_eq!(programs.len(), 2, "SELECT 1 plans a producer and a gather");
        let mut routes = Vec::new();
        let mut receivers = Vec::new();
        for program in programs.values() {
            match program.graph().sink() {
                Some(StaticSinkProgram::DataStream { branch, .. }) => {
                    routes.push(branch.dest_node_id())
                }
                Some(StaticSinkProgram::Result) => {
                    receivers.extend(
                        program
                            .exchange_inputs()
                            .values()
                            .map(|input| i32::try_from(input.receiver_node).unwrap()),
                    );
                }
                other => panic!("unexpected compiled sink {other:?}"),
            }
        }
        assert_eq!(routes.len(), 1);
        assert_eq!(
            routes, receivers,
            "producer routes to the compiled receiver"
        );
    }

    // Real FE plans over table-free relations compile end to end.
    #[test]
    fn table_free_statements_compile_from_their_real_fe_packages() {
        for sql in [
            "SELECT 1 + 1",
            "SELECT 'x'",
            "SELECT a FROM (SELECT 1 AS a) t WHERE a > 0",
            "SELECT a FROM (SELECT 1 AS a) t WHERE a > 0 AND a < 5 OR a IS NULL",
            "SELECT CASE WHEN a > 1 THEN a ELSE 0 END FROM (SELECT 2 AS a) t",
            "SELECT 1 AS a UNION ALL SELECT 2",
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2) t ORDER BY a",
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2) t LIMIT 1",
            "SELECT a + 1 FROM (SELECT 1 AS a UNION ALL SELECT 2) t",
            "SELECT 'x' AS b UNION ALL SELECT 'yy'",
            "SELECT b FROM (VALUES ('x'), ('yy')) AS t(b)",
        ] {
            assert_eq!(
                compiled_programs(sql, installed(&[&Numeric, &Value])).len(),
                2,
                "{sql}"
            );
        }
    }

    // A multi-row VALUES keeps each literal at its analyzed type and assigns
    // the common type through an explicit cast cell; the compiler lowers each
    // such cell as a runtime cell root rather than refusing it.
    #[test]
    fn values_with_common_type_cast_cells_compile_as_runtime_cells() {
        let sql = "SELECT a FROM (VALUES (1), (2), (3)) AS t(a)";
        assert_eq!(compiled_programs(sql, identity_only()).len(), 2, "{sql}");
    }

    // Every literal cell of a multi-row VALUES adds type roots to the sender's
    // cumulative source invoice, which starts at the declared source floor,
    // and each constant record's writer charges whole-source metadata scans
    // against that invoice. Seven three-column rows, the shape the initial candidate refused, take that charge past a fixed 1 GiB per-record
    // cap; record work is sized like its namespace's, so the statement
    // freezes under the compiled carrier and compiles on the receiver.
    #[test]
    fn multi_row_values_freeze_past_a_fixed_record_work_cap() {
        for sql in [
            "SELECT a, b, c FROM (VALUES (1, 10, 5), (2, 10, 7), (3, 20, 7), (4, 20, 8), \
             (5, 20, 1), (6, 3, 2), (7, 30, 9)) AS t(a, b, c)",
            "SELECT a, b FROM (VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), \
             (7, 7), (8, 8), (9, 9), (10, 10), (11, 11), (12, 12)) AS t(a, b)",
        ] {
            assert_eq!(compiled_programs(sql, identity_only()).len(), 2, "{sql}");
        }
    }

    // The statistics seed projects these exact 1024 additions before
    // its writer. Exercise the common SQL-to-package path with the production
    // policy and ceilings; small test-carrier limits are not its admission.
    // This source-only test does not claim to execute the INSERT or its writer.
    #[test]
    fn wide_statistics_source_freezes_with_production_limits() {
        use novarocks_plan_codec::physical_package_v2::{
            CONSTANT_POLICY_FIXTURE, PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits,
            decode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;

        let projection = (0..1024)
            .map(|index| format!("sequential_number + {}", index * 1_000_000))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {projection} FROM TABLE(sequence(1, 4))");
        let control = SqlCompileControl::unbounded();
        let sealed = installed(&[&Numeric]);
        let request = SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([19; 16]).expect("plan version"),
            SqlStatementInput::parsed_query(query_ast(&sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("statistics".into()),
                current_database: "statistics_db".into(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
            sealed,
            CONSTANT_POLICY_FIXTURE.into(),
            control.clone(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request, &scope),
            )
            .unwrap_or_else(|error| panic!("wide statistics source completion: {error:#?}"));
        let plan = completed.candidate().plan();
        assert_eq!(
            plan.result_port().expect("source result").fields.len(),
            1024
        );
        let fragment_ids = plan.fragments().keys().copied().collect::<Vec<_>>();
        let packages = crate::query_execution::package_freeze::freeze_fragment_packages(
            completed.candidate(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &PACKAGE_ADMISSION_FIXTURE,
            &control,
        )
        .unwrap_or_else(|error| panic!("wide statistics source package freeze: {error:#?}"));
        assert_eq!(packages.keys().copied().collect::<Vec<_>>(), fragment_ids);
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        for (id, bytes) in &packages {
            let decoded =
                decode_fragment_package(bytes, &model, &PackageDecodeLimits::FROZEN, &control)
                    .unwrap_or_else(|error| {
                        panic!("wide statistics source fragment {id:?} decode: {error:#?}")
                    });
            assert_eq!(decoded.fragment().id(), *id);
        }
    }

    #[test]
    fn completed_values_receiver_refusal_freezes_no_artifact_and_keeps_its_cause() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use novarocks_plan_codec::physical_package_v2::{
            PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits, encode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::{
            FragmentDecodeResourceModel, ResourceModelError,
        };
        use prost::Message;
        let control = SqlCompileControl::unbounded();
        let completed = completed_for(
            "SELECT a FROM (VALUES (1),(2),(3)) t(a) ORDER BY a",
            identity_only(),
        );
        let packages = crate::query_execution::package_freeze::extract_checked_packages(
            completed.candidate(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            &control,
        )
        .unwrap();
        let model = Arc::new(FragmentDecodeResourceModel::try_new(&control).unwrap());
        let first = packages.first_key_value().unwrap().1;
        let bytes = encode_fragment_package(first, &control)
            .unwrap()
            .encode_to_vec();
        let usage = model
            .preflight(&bytes, PackageDecodeLimits::FROZEN.wire, &control)
            .unwrap()
            .usage;
        // A complete genuine producer DTO is over this receiver's exact tag
        // budget. Bytes are within production limits; this is not a byte-only gate.
        let mut receiver = PackageDecodeLimits::FROZEN.wire;
        receiver.max_field_occurrences = usage.field_occurrences.checked_sub(1).unwrap();
        let expected = model.preflight(&bytes, receiver, &control).unwrap_err();
        assert!(matches!(expected, ResourceModelError::Limit(_)));
        let carrier =
            CompiledPackageCarrier::new(PACKAGE_ADMISSION_FIXTURE.plan_limits, model, receiver);
        struct TailRefusal {
            decoded: std::sync::atomic::AtomicBool,
        }
        impl novarocks_scalar_types::PureCompileControl for TailRefusal {
            fn checkpoint(
                &self,
                phase: novarocks_scalar_types::CompilePhase,
                _: u32,
            ) -> Result<(), novarocks_scalar_types::CompileControlError> {
                use std::sync::atomic::Ordering;
                if phase == novarocks_scalar_types::CompilePhase::Decode {
                    self.decoded.store(true, Ordering::SeqCst);
                }
                if phase == novarocks_scalar_types::CompilePhase::Encode
                    && self.decoded.load(Ordering::SeqCst)
                {
                    return Err(novarocks_scalar_types::CompileControlError::Cancelled);
                }
                Ok(())
            }
        }
        let tail = TailRefusal {
            decoded: std::sync::atomic::AtomicBool::new(false),
        };
        let before = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
        let error = match encode_completed_plan_for_test(completed, &carrier, None, &tail) {
            Err(error) => error,
            Ok(_) => panic!("receiver refusal must not produce a encoding"),
        };
        assert_eq!(error.failure_fact(), expected.failure_fact());
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        let novarocks_plan_codec::PhysicalEncodeError::Source(source) = error else {
            panic!("original resource author");
        };
        let freeze = source
            .downcast_ref::<crate::query_execution::package_freeze::PackageFreezeError>()
            .unwrap();
        assert!(
            matches!(freeze, crate::query_execution::package_freeze::PackageFreezeError::Receiver(actual) if actual == &expected)
        );
        // Without a frozen artifact or EncodedCompletedPlan the original
        // attempt/transport owner has no submission capability to dispatch.
        assert_eq!(
            crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread(),
            before
        );
    }

    #[test]
    fn final_package_preflight_keeps_every_original_fe_control_cause() {
        use novarocks_failure_types::SharedFailureCause;
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        struct Reject {
            cause: CompileControlError,
        }
        impl PureCompileControl for Reject {
            fn checkpoint(&self, phase: CompilePhase, _: u32) -> Result<(), CompileControlError> {
                if phase == CompilePhase::Decode {
                    Err(self.cause.clone())
                } else {
                    Ok(())
                }
            }
        }
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::Source(SharedFailureCause::new(
                novarocks_functions::ComparisonPrepareError::Unsupported,
            )),
        ] {
            let completed = completed_for("SELECT a FROM (VALUES (1),(2)) t(a)", identity_only());
            let before = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
            let error = match encode_completed_plan_for_test(
                completed,
                &compiled_carrier(),
                None,
                &Reject {
                    cause: cause.clone(),
                },
            ) {
                Err(error) => error,
                Ok(_) => panic!("original control must refuse encoding"),
            };
            assert_eq!(
                error,
                novarocks_plan_codec::PhysicalEncodeError::Control(cause)
            );
            assert_eq!(
                crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread(),
                before
            );
        }
    }

    #[test]
    fn original_information_schema_scale_values_freeze_under_the_production_receiver() {
        use novarocks_plan_codec::physical_package_v2::{
            CONSTANT_POLICY_FIXTURE, PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits,
            decode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        let rows = (0..32)
            .flat_map(|namespace| {
                (0..512).map(move |table| {
                    format!(
                        "('cl_normal','cl_ns_{namespace:04}','cl_table_{table:06}','BASE TABLE')"
                    )
                })
            })
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT COUNT(*) FROM (VALUES {rows}) t(table_catalog,table_schema,table_name,table_type) WHERE table_catalog='cl_normal' AND table_schema LIKE 'cl_ns_%'"
        );
        let control = SqlCompileControl::unbounded();
        let sealed = installed(&[&Text, &Value, &Aggregate]);
        let request = SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([23; 16]).unwrap(),
            SqlStatementInput::parsed_query(query_ast(&sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("iceberg".into()),
                current_database: "db".into(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
            sealed,
            CONSTANT_POLICY_FIXTURE.into(),
            control.clone(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request, &scope),
            )
            .unwrap();
        let packages = crate::query_execution::package_freeze::extract_checked_packages(
            completed.candidate(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            &control,
        )
        .unwrap();
        let model = Arc::new(FragmentDecodeResourceModel::try_new(&control).unwrap());
        let carrier = CompiledPackageCarrier::new(
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            Arc::clone(&model),
            PackageDecodeLimits::FROZEN.wire,
        );
        assert!(packages.values().any(|package| {
            package
                .fragment()
                .nodes()
                .values()
                .any(|node| matches!(&node.kind, NodeKind::Values { rows } if rows.len() == 16_384))
        }));
        for (id, package) in packages {
            let bytes = crate::query_execution::package_freeze::encode_checked_package(
                &package, &carrier, &control,
            )
            .unwrap_or_else(|error| panic!("original-scale fragment {id:?}: {error}"));
            let projection = model
                .preflight(&bytes, PackageDecodeLimits::FROZEN.wire, &control)
                .unwrap();
            assert_eq!(projection.usage.input_bytes, bytes.len());
            let decoded =
                decode_fragment_package(&bytes, &model, &PackageDecodeLimits::FROZEN, &control)
                    .unwrap();
            assert_eq!(decoded.fragment().id(), id);
        }
    }

    #[test]
    fn four_column_values_at_original_scale_preserve_frozen_field_resource_boundary() {
        use crate::query_execution::package_freeze::PackageFreezeError;
        use crate::rpc::fragment_encoder::frozen::FragmentArtifact;
        use novarocks_failure_types::{FailureClass, FailureProjection};
        use novarocks_plan_codec::physical_package_v2::{
            CONSTANT_POLICY_FIXTURE, PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits,
            decode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::{
            FragmentDecodeResourceModel, ResourceModelError,
        };
        use std::error::Error;
        // The separate COUNT/LIKE regression above keeps the original query
        // shape. Here every output and every column varies, so ordinary column
        // pruning or constant lifting cannot turn the scale check into a
        // narrower VALUES package. Production accepts this legal package;
        // an explicit caller field budget must still preserve the original
        // resource failure through artifact freezing without creating one.
        let rows = (0..16_384)
            .map(|row| {
                format!("('catalog_{row:05}','schema_{row:05}','table_{row:05}','type_{row:05}')")
            })
            .collect::<Vec<_>>()
            .join(",");
        // VALUES exposes all four columns without adding projection roots to
        // the existing 65,536 expression-use boundary.
        let sql = format!("VALUES {rows}");
        let control = SqlCompileControl::unbounded();
        let sealed = identity_only();
        let request = SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([24; 16]).unwrap(),
            SqlStatementInput::parsed_query(query_ast(&sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("iceberg".into()),
                current_database: "db".into(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
            sealed,
            CONSTANT_POLICY_FIXTURE.into(),
            control.clone(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request, &scope),
            )
            .unwrap();
        assert_eq!(
            completed
                .candidate()
                .plan()
                .result_port()
                .unwrap()
                .fields
                .len(),
            4
        );
        let packages = crate::query_execution::package_freeze::extract_checked_packages(
            completed.candidate(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            &control,
        )
        .unwrap();
        let model = Arc::new(FragmentDecodeResourceModel::try_new(&control).unwrap());
        let carrier = CompiledPackageCarrier::new(
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            Arc::clone(&model),
            PackageDecodeLimits::FROZEN.wire,
        );
        let mut values_nodes = 0;
        let mut expression_positions = 0;
        for package in packages.values() {
            for node in package.fragment().nodes().values() {
                let NodeKind::Values { rows } = &node.kind else {
                    continue;
                };
                values_nodes += 1;
                assert_eq!(rows.len(), 16_384);
                for row in rows {
                    assert_eq!(row.len(), 4);
                    expression_positions += row.len();
                }
            }
        }
        assert_eq!(values_nodes, 1);
        assert_eq!(expression_positions, 65_536);
        let mut limited_values_packages = 0;
        for (id, package) in packages {
            let contains_values = package
                .fragment()
                .nodes()
                .values()
                .any(|node| matches!(&node.kind, NodeKind::Values { .. }));
            let bytes = crate::query_execution::package_freeze::encode_checked_package(
                &package, &carrier, &control,
            )
            .unwrap_or_else(|error| panic!("four-column original-scale fragment {id:?}: {error}"));
            let production = model
                .preflight(&bytes, PackageDecodeLimits::FROZEN.wire, &control)
                .expect("production accepts the complete legal four-column package");
            assert_eq!(production.usage.input_bytes, bytes.len());
            if contains_values {
                limited_values_packages += 1;
                // Use the checked production bytes to set the caller's
                // field budget one below the package's actual usage.
                let mut receiver = PackageDecodeLimits::FROZEN.wire;
                receiver.max_field_occurrences =
                    production.usage.field_occurrences.checked_sub(1).unwrap();
                let limited_carrier = CompiledPackageCarrier::new(
                    PACKAGE_ADMISSION_FIXTURE.plan_limits,
                    Arc::clone(&model),
                    receiver,
                );
                let original = model
                    .preflight(&bytes, receiver, &control)
                    .expect_err("the explicit caller field limit must reject the full package");
                assert_eq!(
                    original,
                    ResourceModelError::Limit("protobuf field occurrences exceed caller limit")
                );
                assert_eq!(original.failure_fact().class(), FailureClass::Resource);
                let before = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
                let error = match FragmentArtifact::freeze_package(
                    &package,
                    completed.candidate().plan().edges(),
                    &limited_carrier,
                    &control,
                ) {
                    Err(error) => error,
                    Ok(_) => panic!("an over-limit package must not produce its artifact"),
                };
                assert_eq!(error.failure_fact(), original.failure_fact());
                let PackageFreezeError::Receiver(actual) = &error else {
                    panic!("the original receiver resource author must survive artifact freezing");
                };
                assert_eq!(actual, &original);
                let source = error
                    .source()
                    .unwrap()
                    .downcast_ref::<ResourceModelError>()
                    .unwrap();
                assert!(std::ptr::eq(actual, source));
                assert_eq!(
                    crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread(),
                    before,
                    "the refused Values fragment creates no artifact"
                );
            }
            let decoded =
                decode_fragment_package(&bytes, &model, &PackageDecodeLimits::FROZEN, &control)
                    .unwrap();
            assert_eq!(decoded.fragment().id(), id);
        }
        assert_eq!(
            limited_values_packages, 1,
            "the caller-limited check uses the one actual full Values package"
        );
    }

    fn insert_candidate(
        columns: &[novarocks_catalog_types::schema::ColumnDef],
        token: impl Fn(usize) -> novarocks_connector_types::ConnectorWriteFieldToken,
        handle: novarocks_connector_types::ConnectorEncodedPayload,
        catalog: &str,
    ) -> novarocks_query::preparation::CompletedPhysicalPlanCandidate {
        use novarocks_plan_codec::physical_package_v2::CONSTANT_POLICY_FIXTURE;
        use novarocks_query::preparation::CompletedPhysicalPlanCandidate;
        use novarocks_sql::binding::SqlTableBindingAllocator;
        use novarocks_sql::compiler::{
            RootDistributionRequirement, SqlAnalyzeRequest, SqlCompiler, SqlOptimizeRequest,
            SqlPlannerTableSnapshot,
        };
        use novarocks_sql::planning::catalog::PlannerMemoryCatalog;
        use novarocks_sql::planning::dml::{
            ConnectorWriteInputBinding, DmlFinalPlanContext, DmlFinalWritePlanContext,
            DmlFinalizedConnectorReadSet, DmlFinalizedWriteTarget, DmlFinalizedWriteTargetSet,
            DmlStatisticsSnapshot, DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget,
            DmlWriteTargetField, compile_final_connector_write_plan,
        };

        let projection = (0..columns.len())
            .map(|index| format!("sequential_number + {}", index * 1_000_000))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {projection} FROM TABLE(sequence(1, 4))");
        let control = SqlCompileControl::unbounded();
        let settings = SessionOptimizerSettings::default();
        let planner_catalog = PlannerMemoryCatalog::default();
        let snapshot = SqlPlannerTableSnapshot::new(&planner_catalog);
        let sealed = installed(&[&Numeric]);
        let semantics = novarocks_sql::sql_mode::SqlSemanticSettings::default();
        let decimal = semantics.sql_mode().decimal_overflow_policy();
        let analyzed = SqlCompiler::analyze(SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(query_ast(&sql)),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
            SqlSessionContext {
                sql_semantics: semantics,
                current_catalog: Some(catalog.into()),
                current_database: "statistics_db".into(),
                optimizer_settings: settings.clone(),
            },
            SqlPlanningEnvironment::Distributed,
            &snapshot,
            sealed.metadata(),
            sealed.clone(),
            None,
            CONSTANT_POLICY_FIXTURE.into(),
            control.clone(),
        ))
        .unwrap_or_else(|error| panic!("wide INSERT source analysis: {error:#?}"))
        .into_pending()
        .expect("pending DML source");
        let mut allocator = SqlTableBindingAllocator::new_unique().expect("binding allocator");
        let sink = DmlWritePlanInput::try_new(
            DmlWriteSinkMode::Data,
            DmlWriteTarget {
                binding: allocator.allocate().expect("admitted test target"),
                catalog: catalog.into(),
                namespace: "statistics_db".into(),
                table: "statistics_wide_source".into(),
                fields: columns
                    .iter()
                    .enumerate()
                    .map(|(index, column)| DmlWriteTargetField {
                        storage_type: None,
                        token: token(index),
                        column: column.clone(),
                        is_hidden: false,
                    })
                    .collect(),
            },
            columns.to_vec(),
            ConnectorWriteInputBinding::RootOutputByOrdinal,
        )
        .expect("exact column write contract");
        let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
        let statistics = DmlStatisticsSnapshot::empty();
        // The original failing seed disables collect-on-write, so there are
        // no auxiliary statistics requirements, exactly as in this fixture.
        let owner = compile_final_connector_write_plan(
            SqlOptimizeRequest::new(analyzed, &statistics, control.clone()),
            sink,
            ordinal,
            &[],
            &settings,
            DmlFinalWritePlanContext::new(
                DmlFinalPlanContext::new(
                    PlanVersionId::try_new([21; 16]).unwrap(),
                    PipelineDopDomain {
                        min: 1,
                        max: 8,
                        requires_power_of_two: true,
                    },
                    DmlFinalizedConnectorReadSet::empty(),
                ),
                DmlFinalizedWriteTargetSet::try_new([DmlFinalizedWriteTarget {
                    ordinal,
                    handle: handle.clone(),
                }])
                .unwrap(),
            ),
            decimal,
        )
        .unwrap_or_else(|error| panic!("wide INSERT writer planning: {error:#?}"));
        let widths = owner
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter_map(|node| match &node.kind {
                NodeKind::TableWriter { target } => Some(target.target_fields.len()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            widths,
            vec![columns.len()],
            "the real planner retains one writer"
        );
        CompletedPhysicalPlanCandidate::for_sql_program(owner, &control)
            .and_then(|candidate| {
                candidate.freeze_root_output(
                    novarocks_result_types::FrozenRootOutput::InternalFacts(
                        novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
                    ),
                )
            })
            .unwrap_or_else(|error| panic!("wide INSERT completed candidate: {error:#?}"))
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn original_mv_assembly(
        session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
    ) -> crate::query_execution::mv_write::PreparedMvWriteAssembly {
        use novarocks_connector_types::ConnectorWriteFieldToken;
        use novarocks_query::preparation::ReadAccessSink;
        let column = novarocks_catalog_types::schema::ColumnDef {
            name: "v".into(),
            data_type: arrow::datatypes::DataType::Int64,
            nullable: true,
            write_default: None,
            logical_type: None,
        };
        let target = &session.targets()[0];
        let handle = session
            .encode_writer_handle_payload(target.handle())
            .unwrap();
        let candidate = insert_candidate(
            &[column],
            |_| ConnectorWriteFieldToken::from_bytes([1; 32]),
            handle,
            "write_session_unit",
        );
        let version = candidate.plan().version();
        let access = ReadAccessSink::<FrozenConnectorReadAccess>::new()
            .try_into_access()
            .unwrap_or_else(|(error, _)| panic!("unexpected MV fixture access: {error}"));
        let encoded = encode_static_packages(
            candidate,
            &BTreeMap::new(),
            &compiled_carrier(),
            Some(&WriteTargetFacts {
                session: session.as_ref(),
            }),
            &SqlCompileControl::unbounded(),
            EncodingAuthor::SemanticFixture,
        )
        .unwrap();
        let prepared = encoded.prepare_access(&access).unwrap();
        crate::query_execution::mv_write::PreparedMvWriteParts::try_new(prepared, version, None)
            .unwrap()
            .bind_access(access, session)
    }

    // Compile the original 1024-column statistics seed through the public
    // DML writer planner and production package ceilings. The marker handle
    // is a test-owned write declaration, not an Iceberg execution capability.
    #[test]
    fn wide_statistics_insert_plan_freezes_with_production_limits() {
        use arrow::datatypes::{DataType, Field};
        use novarocks_catalog_types::schema::ColumnDef;
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
            ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName,
            ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
        };
        use novarocks_connector_types::{ConnectorWriteBinding, ConnectorWriteRecipeDraft};
        use novarocks_plan_codec::physical_package_v2::{
            PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits, decode_fragment_package,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use novarocks_scalar_types::FunctionValueType;
        let control = SqlCompileControl::unbounded();
        let columns = (0..1024)
            .map(|index| ColumnDef {
                name: format!("v{index}"),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect::<Vec<_>>();
        let token = |index: usize| {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&u32::try_from(index + 1).unwrap().to_be_bytes());
            ConnectorWriteFieldToken::from_bytes(bytes)
        };
        let connector = ConnectorName::parse("statistics_test").unwrap();
        let selected_catalog_name = CatalogName::parse("statistics").unwrap();
        let catalog = CatalogHandle::new(
            selected_catalog_name.clone(),
            CatalogVersion::from_bytes([21; 32]),
        );
        let binding = ConnectorWriteBinding::new(catalog.clone(), connector.clone());
        let handle = ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(connector, catalog, ConnectorCodecCategory::WriteHandle),
            bytes::Bytes::from_static(b"wide-statistics-owned-test-handle"),
        );
        let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
        let candidate = insert_candidate(&columns, token, handle.clone(), "statistics");
        let recipe = ConnectorWriteRecipeDraft::try_new(
            binding,
            handle,
            ConnectorWriteInputShape::Data {
                fields: columns
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        ConnectorWriteFieldBinding::try_new_typed(
                            token(index),
                            Field::new(&column.name, DataType::Int64, true),
                            FunctionValueType::new(DataType::Int64, true),
                        )
                        .expect("owned connector field declaration")
                    })
                    .collect(),
            },
        )
        .unwrap_or_else(|error| panic!("wide INSERT test writer recipe: {error:#?}"));
        let packages = crate::query_execution::package_freeze::extract_checked_packages(
            &candidate,
            &BTreeMap::new(),
            &BTreeMap::from([(ordinal, recipe)]),
            PACKAGE_ADMISSION_FIXTURE.plan_limits,
            &control,
        )
        .unwrap_or_else(|error| panic!("wide INSERT checked package extraction: {error:#?}"));
        assert_eq!(packages.len(), candidate.plan().fragments().len());
        let topology = completed_plan_topology(candidate.plan()).unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let catalogs = packages
            .iter()
            .map(|(&id, package)| {
                (
                    id,
                    catalog_requirements::required_catalogs(package, &mut work).unwrap(),
                )
            })
            .collect();
        work.finish().unwrap();
        let scheduling = completed_plan_scheduling_facts(
            candidate.plan(),
            &BTreeMap::new(),
            catalogs,
            &topology,
            1,
            &control,
        )
        .unwrap();
        let mut writer_fragments = 0;
        for (id, package) in &packages {
            let actual = &scheduling.fragments[&id.get()].required_catalogs;
            if let Some(writer) = package.writes().values().next() {
                writer_fragments += 1;
                assert_eq!(
                    actual,
                    &BTreeSet::from([writer.binding().catalog_handle().clone()])
                );
            } else {
                assert!(
                    actual.is_empty(),
                    "compute-only fragment adds no catalog requirement"
                );
            }
        }
        assert_eq!(writer_fragments, 1);
        let model = FragmentDecodeResourceModel::try_new(&control).expect("decode model");
        for (id, package) in &packages {
            let bytes = crate::query_execution::package_freeze::encode_checked_package(
                package,
                &CompiledPackageCarrier::for_test(PACKAGE_ADMISSION_FIXTURE),
                &control,
            )
            .unwrap_or_else(|error| panic!("wide INSERT fragment {id:?} encode: {error:#?}"));
            let decoded =
                decode_fragment_package(&bytes, &model, &PackageDecodeLimits::FROZEN, &control)
                    .unwrap_or_else(|error| {
                        panic!("wide INSERT fragment {id:?} decode: {error:#?}")
                    });
            assert_eq!(decoded.fragment().id(), *id);
        }
    }

    // A VALUES cell keeps its analyzed type until final lowering assigns its
    // column's, so a NULL cell is a NULL of its column's type. Lowered in its
    // own type first and then replaced, it left a definition no operator
    // read, which final validation refused before package encoding.
    #[test]
    fn values_with_null_cells_complete_and_encode_as_compiled_packages() {
        for sql in [
            "SELECT a, b FROM (VALUES (1, NULL), (2, 3)) t(a, b) ORDER BY a",
            "SELECT a, b, c FROM (VALUES (1, 10, 'x'), (2, NULL, 'y'), (3, 20, NULL), \
             (NULL, 20, 'z'), (5, 20, 'w'), (6, NULL, NULL), (7, 30, 'v')) AS t(a, b, c)",
            "SELECT a, b, c, d FROM (VALUES (1, NULL, 'x', 1.5), (2, 3, NULL, NULL), \
             (NULL, 4, 'y', 2.5)) AS t(a, b, c, d)",
        ] {
            let (plan, encoded) = encode_with(sql, identity_only(), &compiled_carrier());
            encoded.unwrap_or_else(|error| panic!("{sql}: the compiled package encodes: {error}"));
            assert_eq!(
                compiled_programs(sql, identity_only()).len(),
                plan.fragments().len(),
                "{sql}"
            );
        }
    }

    #[test]
    fn between_keeps_its_comparisons_when_project_cse_sees_the_same_predicate() {
        let sql = "WITH t(v) AS (SELECT CAST(120.00 AS DECIMAL(7,2)) \
            UNION ALL SELECT CAST(90.00 AS DECIMAL(7,2))) \
            SELECT v, v >= CAST(100 AS DECIMAL(5,0)), \
                v <= CAST(150.000 AS DECIMAL(9,3)), \
                v BETWEEN CAST(100.0 AS DECIMAL(6,1)) AND CAST(150 AS DECIMAL(4,0)), \
                v NOT BETWEEN CAST(100.0 AS DECIMAL(6,1)) AND CAST(150 AS DECIMAL(4,0)) \
            FROM t ORDER BY v";
        let (_, encoded) = encode_with(sql, installed(&[&Text, &Value]), &compiled_carrier());
        encoded.unwrap_or_else(|error| panic!("decimal comparison and BETWEEN package: {error}"));
    }

    #[test]
    fn floating_membership_preserves_grouping_while_join_on_keeps_ieee_equality() {
        use novarocks_physical_plan::JoinKind;
        use novarocks_scalar_types::JoinKeyMatch;

        let source = "WITH l(x) AS (VALUES DOUBLE 'NaN', CAST(NULL AS DOUBLE)), \
            r(y) AS (VALUES DOUBLE 'NaN', CAST(NULL AS DOUBLE))";
        let has_key = |sql: &str, kind, relation| {
            let (plan, encoded) = encode_with(
                &format!("{source} {sql}"),
                installed(&[&Value]),
                &compiled_carrier(),
            );
            encoded.unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert!(
                plan.fragments().values().any(|fragment| {
                    fragment.nodes().values().any(|node| {
                        let NodeKind::HashJoin {
                            kind: actual,
                            condition,
                            ..
                        } = &node.kind
                        else {
                            return false;
                        };
                        *actual == kind
                            && condition
                                .keys()
                                .iter()
                                .any(|key| key.match_relation == relation)
                    })
                }),
                "{sql}: expected {kind:?} with {relation:?}"
            );
        };
        has_key(
            "SELECT x FROM l WHERE x IN (SELECT y FROM r)",
            JoinKind::LeftSemi,
            JoinKeyMatch::Grouping,
        );
        has_key(
            "SELECT x FROM l WHERE x NOT IN (SELECT y FROM r)",
            JoinKind::NullAwareLeftAnti,
            JoinKeyMatch::Grouping,
        );
        has_key(
            "SELECT x FROM l JOIN r ON x = y",
            JoinKind::Inner,
            JoinKeyMatch::IeeeFloat,
        );
    }

    #[test]
    fn completed_encoding_observes_tail_after_freezing_and_preserves_first_control_failure() {
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CompletedTailControl {
            encode_checkpoints: AtomicUsize,
            checkpoints: Mutex<Vec<(CompilePhase, u32)>>,
            /// The Encode checkpoint that refuses; `None` only observes.
            tail_at: Option<usize>,
            tail_error: CompileControlError,
            earlier_error: Option<CompileControlError>,
        }
        impl PureCompileControl for CompletedTailControl {
            fn checkpoint(
                &self,
                phase: CompilePhase,
                units: u32,
            ) -> Result<(), CompileControlError> {
                self.checkpoints.lock().unwrap().push((phase, units));
                // The last Encode checkpoint is the FE exit, after the actual
                // fragment freezes and attempt-fact projection.
                if phase == CompilePhase::Encode
                    && Some(self.encode_checkpoints.fetch_add(1, Ordering::SeqCst)) == self.tail_at
                {
                    return Err(self.tail_error.clone());
                }
                if phase == CompilePhase::Validate
                    && let Some(error) = self.earlier_error.clone()
                {
                    return Err(error);
                }
                Ok(())
            }
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let (_root, scope) = query_scope();
            let completed = runtime
                .block_on(
                    FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                        .complete_for_test(request(), &scope),
                )
                .expect("the actual admitted VALUES plan completes");
            let fragments = completed.candidate().plan().fragments().len();
            // Observe the actual Encode checkpoint sequence once, so the
            // refusal lands on its true tail rather than a counted guess.
            let observed = CompletedTailControl {
                encode_checkpoints: AtomicUsize::new(0),
                checkpoints: Mutex::new(Vec::new()),
                tail_at: None,
                tail_error: error.clone(),
                earlier_error: None,
            };
            encode_completed_plan_for_test(completed, &compiled_carrier(), None, &observed)
                .expect("the observed encoding succeeds");
            let encode_checkpoints = observed.encode_checkpoints.load(Ordering::SeqCst);
            assert!(encode_checkpoints >= 4, "FE and codec entry/exit at least");
            let observed_checkpoints = observed.checkpoints.into_inner().unwrap();
            assert_eq!(
                observed_checkpoints.first(),
                Some(&(CompilePhase::Encode, 0))
            );
            let first_validate = observed_checkpoints
                .iter()
                .position(|(phase, _)| *phase == CompilePhase::Validate)
                .expect("the actual package author validates its semantic facts");
            // Package read authoring has its own completed Encode scope before
            // semantic validation. Keep that legitimate prefix, rather than
            // assuming validation immediately follows the outer FE entry.
            let before_validate = &observed_checkpoints[..first_validate];
            assert!(
                before_validate
                    .iter()
                    .all(|(phase, _)| *phase == CompilePhase::Encode)
            );
            let completed = runtime
                .block_on(
                    FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                        .complete_for_test(request(), &scope),
                )
                .expect("the actual admitted VALUES plan completes");
            let freezes = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
            let control = CompletedTailControl {
                encode_checkpoints: AtomicUsize::new(0),
                checkpoints: Mutex::new(Vec::new()),
                tail_at: Some(encode_checkpoints - 1),
                tail_error: error.clone(),
                earlier_error: None,
            };
            assert!(matches!(
                encode_completed_plan_for_test(
                    completed,
                    &compiled_carrier(),
                    None,
                    &control,
                ),
                Err(novarocks_plan_codec::PhysicalEncodeError::Control(actual)) if actual == error,
            ));
            assert_eq!(
                control.encode_checkpoints.load(Ordering::SeqCst),
                encode_checkpoints
            );
            assert_eq!(
                crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread() - freezes,
                fragments,
                "tail refusal must occur after actual plan freezing, rather than at entry",
            );

            let completed = runtime
                .block_on(
                    FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                        .complete_for_test(request(), &scope),
                )
                .unwrap();
            let freezes_before_refusal =
                crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
            let first_failure = CompletedTailControl {
                encode_checkpoints: AtomicUsize::new(0),
                checkpoints: Mutex::new(Vec::new()),
                tail_at: Some(encode_checkpoints - 1),
                tail_error: if error == CompileControlError::ResourceExhausted {
                    CompileControlError::Cancelled
                } else {
                    CompileControlError::ResourceExhausted
                },
                earlier_error: Some(error.clone()),
            };
            assert!(matches!(
                encode_completed_plan_for_test(
                    completed,
                    &compiled_carrier(),
                    None,
                    &first_failure,
                ),
                Err(novarocks_plan_codec::PhysicalEncodeError::Control(actual)) if actual == error,
            ));
            assert_eq!(
                first_failure.encode_checkpoints.load(Ordering::SeqCst),
                before_validate.len(),
                "the first Validate refusal preserves completed author scopes without an outer Encode footer",
            );
            assert_eq!(
                first_failure.checkpoints.lock().unwrap().as_slice(),
                &observed_checkpoints[..=first_validate],
                "the first Validate refusal stops at its exact checkpoint with no subsequent checkpoint",
            );
            assert_eq!(
                crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread(),
                freezes_before_refusal,
                "the first Validate refusal precedes any fragment freezing",
            );
        }
    }

    /// A static plan is frozen once per plan, not once per attempt: every
    /// attempt of one template - a recovery included - is handed the very
    /// bytes the encoding froze, and making an attempt freezes nothing.
    #[test]
    fn task_projections_share_the_fragments_frozen_at_encoding() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request(), &scope),
            )
            .unwrap_or_else(|error| panic!("VALUES completes without facts: {error}"));
        let version = completed.candidate().plan().version();
        let encoded = encode_completed_plan_for_test(
            completed,
            &compiled_carrier(),
            None,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .expect("a completed plan encodes");
        let template = encoded.into_attempt_template(version);

        let freezes = crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread();
        let first = template.instantiate_static_fragment_fixture();
        let repeated = template.instantiate_static_fragment_fixture();
        assert_eq!(
            crate::rpc::fragment_encoder::frozen::tests::freezes_on_this_thread(),
            freezes,
            "making an attempt freezes no static plan"
        );
        assert!(
            first.shares_fragments_with(&repeated),
            "repeated projections must preserve the same frozen bytes"
        );
    }

    /// Rows are produced somewhere and gathered where the query reads them, so
    /// the producer comes first, one fragment ends the execution, and that
    /// fragment is where the result is.
    #[test]
    fn a_distributed_statement_orders_its_producers_before_its_result() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_root, scope) = query_scope();
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request(), &scope),
            )
            .unwrap_or_else(|error| panic!("VALUES completes without facts: {error}"));
        let topology = completed_plan_topology(completed.candidate().plan())
            .expect("a completed plan has a topology");

        assert_eq!(
            topology.order.len(),
            completed.candidate().plan().fragments().len()
        );
        assert_eq!(topology.result, Some(topology.anchor));
        assert!(!topology.producers.contains(&topology.anchor));
        assert_eq!(
            topology.order.last().copied(),
            Some(topology.anchor),
            "the fragment that ends the execution is ordered last"
        );
    }

    fn fixture_payload(
        category: novarocks_connector_types::ConnectorCodecCategory,
        byte: u8,
    ) -> novarocks_connector_types::ConnectorEncodedPayload {
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, ConnectorEnvelopeHeader, ConnectorName,
        };
        novarocks_connector_types::ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                ConnectorName::parse("iceberg").expect("connector name"),
                CatalogHandle::new(
                    CatalogName::parse("fixture").expect("catalog name"),
                    CatalogVersion::from_bytes([3; 32]),
                ),
                category,
            ),
            vec![byte].into(),
        )
    }

    /// One validated single-scan program with no freeze behind it.
    fn scan_plan() -> PhysicalPlan {
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorName,
            ConnectorReadBinding, ConnectorReadRelationKind, ConnectorReadRelationPayload,
        };
        use novarocks_physical_plan::{
            ConnectorColumnReference, ExactInputVersion, FragmentBuilder, MetadataRelation,
            MetadataRelationKind, PhysicalProperties, PlanBuilder, Relation, RelationField,
            RowMultiplicity, ValueOrigin, ValueType,
        };

        let binding = ConnectorReadBinding::new(
            CatalogHandle::new(
                CatalogName::parse("fixture").expect("catalog name"),
                CatalogVersion::from_bytes([3; 32]),
            ),
            ConnectorName::parse("iceberg").expect("connector name"),
        );
        let field = ConnectorColumnReference {
            column_payload: fixture_payload(ConnectorCodecCategory::ReadColumn, 33),
        };
        let relation = Relation::Metadata(MetadataRelation {
            kind: MetadataRelationKind::try_new("iceberg.manifest.entries").expect("kind"),
            read: novarocks_physical_plan::ConnectorReadReference {
                binding,
                input_version: ExactInputVersion::try_new(vec![9]).expect("input version"),
                relation: ConnectorReadRelationPayload::new(
                    ConnectorReadRelationKind::SystemTable,
                    fixture_payload(ConnectorCodecCategory::ReadTable, 1),
                    fixture_payload(ConnectorCodecCategory::ReadView, 2),
                ),
            },
            selection_digest: [8; 32],
            schema: Box::from([RelationField {
                column: field.clone(),
                ty: ValueType::new(arrow::datatypes::DataType::Int64, false),
            }]),
            predicate_guarantees: Box::default(),
            provided_properties: PhysicalProperties {
                distribution: Distribution::Unconstrained,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            coverage_evidence: Box::from([4]),
        });
        let mut fragment = FragmentBuilder::new(FragmentId::new(1));
        let root = fragment.reserve_node_id().expect("scan node id");
        let value = fragment
            .add_value(
                ValueType::new(arrow::datatypes::DataType::Int64, false),
                ValueOrigin::ConnectorField {
                    scan_node: root,
                    field: field.clone(),
                },
            )
            .expect("scan output");
        fragment
            .add_scan(
                root,
                NodeKind::Scan {
                    occurrence: ConnectorReadOccurrenceId::new(0),
                    relation: Box::new(relation),
                    connector_outputs: Box::from([(field, value)]),
                    residuals: Box::default(),
                },
                Box::from([value]),
            )
            .expect("scan node");
        let fragment = fragment
            .finish_definition(
                root,
                FragmentSink::Noop,
                PipelineDopDomain {
                    min: 1,
                    max: 8,
                    requires_power_of_two: true,
                },
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .expect("scan fragment");
        let mut builder = PlanBuilder::new(PlanVersionId::try_new([11; 16]).expect("version"));
        builder.add_fragment(fragment).expect("one fragment");
        builder.finish().expect("validated scan plan")
    }

    fn query_scope() -> (
        novarocks_workload_control::RootWork,
        novarocks_workload_control::WorkScope,
    ) {
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1024,
                control_bytes: 128,
                per_scope_bytes: 896,
            },
        )
        .expect("workload control");
        control.mark_ready().expect("workload control ready");
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("query root");
        let scope = root.owner.scope();
        (root, scope)
    }

    #[test]
    fn m07_completed_result_occurrences_supply_exact_attempt_domains() {
        use novarocks_scalar_types::ValueLogicalType as D;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_root, scope) = query_scope();
        let sql = "SELECT CAST(NULL AS UUID) AS u, CAST(JSON '7' AS VARCHAR(8)) AS text_value, \
                    json_parse('{}') AS j, CAST(NULL AS VARBINARY) AS raw";
        let completed = runtime
            .block_on(
                FinalPlanCompletionDriver::new(Arc::new(NoFacts))
                    .complete_for_test(request_for(sql, installed(&[&Json])), &scope),
            )
            .unwrap();
        let plan = completed.candidate().plan();
        let result = plan.result_port().unwrap();
        let outputs = completed_fragment_output_columns(
            completed.candidate().original_public_result_port(),
            result.fragment,
        );
        assert_eq!(
            outputs
                .iter()
                .map(|column| column.logical_type())
                .collect::<Vec<_>>(),
            vec![D::Uuid, D::Physical, D::Json, D::Physical]
        );
        assert_eq!(
            outputs
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["u", "text_value", "j", "raw"]
        );
        for (output, original) in outputs.iter().zip(result.fields.iter()) {
            assert_eq!(output.ty, original.ty);
        }
        assert_eq!(outputs[3].logical_type(), D::Physical);
    }

    fn request() -> SqlFinalPlanCompileRequest {
        request_with_settings(
            "SELECT 1",
            identity_only(),
            SessionOptimizerSettings {
                disabled_rules: vec!["FoldConstant".into()],
                ..Default::default()
            },
        )
    }

    fn request_for(
        sql: &str,
        sealed: Arc<PureEngineFunctionCatalog>,
    ) -> SqlFinalPlanCompileRequest {
        request_with_settings(sql, sealed, SessionOptimizerSettings::default())
    }

    fn request_with_settings(
        sql: &str,
        sealed: Arc<PureEngineFunctionCatalog>,
        optimizer_settings: SessionOptimizerSettings,
    ) -> SqlFinalPlanCompileRequest {
        SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([9; 16]).expect("plan version"),
            SqlStatementInput::parsed_query(query_ast(sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("iceberg".to_string()),
                current_database: "db".to_string(),
                optimizer_settings,
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
            sealed,
            crate::application::test_constant_policy(),
            SqlCompileControl::unbounded(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        )
    }
}
