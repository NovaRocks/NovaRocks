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

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::preparation::CompletedPlanWithAccess;
use novarocks_execution_types::ExchangeEdgeId;
use novarocks_physical_plan::PlanVersionId;
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, Distribution, FragmentId, FragmentSink, NodeId, NodeKind,
    PhysicalPlan, WriteTargetOrdinal,
};
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};
use novarocks_sql::compiler::{FragmentNumbers, SqlCompileError};

pub mod catalog_requirements;
mod statement_detail;

use crate::preparation::attempt_access::FrozenConnectorReadAccess;
use crate::preparation::attempt_access::{
    ConnectorAttemptAccessPlan, FrozenReadCapability, attempt_access_for_completed_plan,
};
use crate::preparation::attempt_plan_facts::{
    AttemptEdgeFacts, AttemptPartitionKind, AttemptPlanFacts, AttemptScanFacts, PlanOutputColumn,
    StatementDetailNodes, WriteRootFacts,
};
use crate::preparation::attempt_runtime_filter_facts::AttemptRuntimeFilterFacts;
use crate::preparation::fragment_scheduling::{
    FragmentSchedulingFacts, SchedulingEdgeFacts, SchedulingFragmentFacts, SchedulingScanFacts,
    SchedulingStreamKind,
};
use crate::preparation::frozen::FragmentAttachment;
use crate::preparation::package_freeze::{CompiledPackageCarrier, map_checked_packages};
use crate::preparation::package_reads::FrozenReadEncoding;
use crate::preparation::package_writes::{WriteRecipeSession, author_frozen_writes};
use crate::preparation::post_compile::mint_encoding_provenance;
use crate::preparation::submission::{
    EncodingAuthor, finish_frozen_packages, freeze_completed_package,
};
use crate::preparation::submission::{
    SubmissionFragmentFacts, SubmissionFragmentRole, SubmissionPlanFacts,
};
use crate::sql::session::ExecutionPolicy;

/// What a statement fixed before any of its plans is encoded.
#[derive(Clone)]
pub struct StatementEncoding {
    capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    execution_policy: ExecutionPolicy,
}

impl StatementEncoding {
    pub const fn new(
        capacity: crate::admitted_query_context::QueryResultCapacityBinding,
        execution_policy: ExecutionPolicy,
    ) -> Self {
        Self {
            capacity,
            execution_policy,
        }
    }

    pub fn of(
        execution: &crate::admitted_query_context::QueryExecutionContext,
    ) -> Result<Self, novarocks_plan_codec::PhysicalEncodeError> {
        let capacity = execution.result_capacity().cloned().ok_or_else(|| {
            novarocks_plan_codec::PhysicalEncodeError::Control(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(
                        crate::statement_error::StatementError::NotReady,
                    ),
                ),
            )
        })?;
        Ok(Self::new(capacity, execution.execution_policy()))
    }

    pub(super) fn scope(&self) -> &crate::cancellation::deadlines::StatementContext {
        self.capacity.scope()
    }

    pub(super) const fn execution_policy(&self) -> ExecutionPolicy {
        self.execution_policy
    }
}

/// A completed plan on the wire, the capabilities its reads will be performed
/// with, and what opening each of those reads takes.
/// One plan's version.
///
/// A version distinguishes one plan from every other, including two
/// compilations of the same text and two collections of the same table, so it
/// is minted per plan from a time-ordered unique identity rather than derived
/// from whatever the plan was built from.
pub fn mint_plan_version() -> PlanVersionId {
    PlanVersionId::try_new(*uuid::Uuid::now_v7().as_bytes())
        .expect("a v7 identity is never the reserved zero version")
}

pub struct EncodedCompletedPlan {
    /// The validated semantic candidate shared with the logical execution
    /// owner; projection consumes only a second reference to its plan.
    pub semantic_candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    /// Every fragment's static plan, frozen once for every attempt of this
    /// plan, keyed for submission and stamped so it cannot be paired with
    /// another encoding's artifacts. The generated messages it was frozen
    /// from are gone.
    pub compiled_fragments: FragmentAttachment,
    #[cfg(any(test, feature = "test-support"))]
    pub topology: CompletedPlanTopology,
    /// Everything the attempt that runs this plan reads about it.
    pub plan_facts: AttemptPlanFacts,
    pub access: ConnectorAttemptAccessPlan,
}

/// The exact session that authors the package's frozen writer recipes.
pub struct WriteTargetFacts<'a> {
    pub session: &'a dyn WriteRecipeSession,
}

/// Freeze one completed plan into compiled packages using the statement's
/// capacity binding and the carrier's frozen plan and wire limits.
// Design: ADR-0153 (docs/adr/ADR-0153-completed-physical-plan-is-the-static-execution-authority.md)
pub fn encode_completed_plan(
    paired: CompletedPlanWithAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,

    write_targets: Option<&WriteTargetFacts<'_>>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    statement: &StatementEncoding,
) -> Result<EncodedCompletedPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_plan_authored(
        paired,
        carrier,
        write_targets,
        control,
        EncodingAuthor::Statement(statement),
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn encode_completed_plan_for_test(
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
#[cfg(any(test, feature = "test-support"))]
pub fn encode_empty_values_exchange_program_for_test(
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
        .is_some_and(novarocks_plan_codec::physical_package_v2::is_receiver_refusal)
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
pub fn split_frozen_reads(
    reads: crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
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
pub fn observe_frozen_limits(plan: &PhysicalPlan, token: &str) {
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
                LimitPhase::OrderedFinal => ("ordered_final", None),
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
pub struct EncodedStaticPlan {
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    pub compiled_fragments: FragmentAttachment,
    #[cfg(any(test, feature = "test-support"))]
    topology: CompletedPlanTopology,
    plan_facts: AttemptPlanFacts,
}
/// A neutral static plan with its exact linear-read mapping checked while the
/// original access still resides in the caller's stable source.
pub struct PreparedStaticPlan {
    encoded: EncodedStaticPlan,
    access: crate::preparation::attempt_access::PreparedAttemptAccess,
}
impl PreparedStaticPlan {
    pub fn candidate(&self) -> &crate::preparation::CompletedPhysicalPlanCandidate {
        &self.encoded.candidate
    }
    pub fn scheduling_facts(
        &self,
        version: PlanVersionId,
    ) -> Result<novarocks_coordination::ExecutionSchedulingFacts, String> {
        self.encoded
            .plan_facts
            .scheduling()
            .attempt_scheduling_facts(novarocks_coordination::PlanSeal::Version(version))
    }
    pub fn bind_access(
        self,
        access: crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    ) -> EncodedCompletedPlan {
        let (_, capabilities) = split_frozen_reads(access);
        self.bind_capabilities(capabilities)
    }
    /// The original Source retired the encodings on its CPU turn and retains
    /// these same capabilities until that turn's actual exit. This checked
    /// receiving step performs no opaque encoding destructor.
    pub fn bind_capabilities(
        self,
        capabilities: BTreeMap<ConnectorReadOccurrenceId, FrozenReadCapability>,
    ) -> EncodedCompletedPlan {
        let access = self
            .access
            .bind(self.encoded.candidate.plan(), capabilities);
        EncodedCompletedPlan {
            semantic_candidate: self.encoded.candidate,
            compiled_fragments: self.encoded.compiled_fragments,
            #[cfg(any(test, feature = "test-support"))]
            topology: self.encoded.topology,
            plan_facts: self.encoded.plan_facts,
            access,
        }
    }
}
impl EncodedStaticPlan {
    pub fn prepare_access(
        self,
        access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    ) -> Result<PreparedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
        let mapping = crate::preparation::attempt_access::PreparedAttemptAccess::prepare(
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
            #[cfg(any(test, feature = "test-support"))]
            topology: self.topology,
            plan_facts: self.plan_facts,
            access,
        })
    }
}

/// The same encoder with borrowed original access. Only neutral encoding facts
/// are copied; no Connector access/generation owner moves onto the CPU stack.
pub fn encode_completed_plan_borrowed(
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    statement: &StatementEncoding,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_plan_borrowed_authored(
        candidate,
        access,
        carrier,
        control,
        EncodingAuthor::Statement(statement),
    )
}

fn encode_completed_plan_borrowed_authored(
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    author: EncodingAuthor<'_>,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_borrowed_original(candidate, access, carrier, None, control, author)
}

pub fn encode_completed_write_plan_borrowed(
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
    carrier: &CompiledPackageCarrier,
    write_targets: &WriteTargetFacts<'_>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    statement: &StatementEncoding,
) -> Result<EncodedStaticPlan, novarocks_plan_codec::PhysicalEncodeError> {
    encode_completed_write_plan_borrowed_authored(
        candidate,
        access,
        carrier,
        write_targets,
        control,
        EncodingAuthor::Statement(statement),
    )
}

fn encode_completed_write_plan_borrowed_authored(
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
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
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
    access: &crate::preparation::FinalPlanRuntimeAccess<FrozenConnectorReadAccess>,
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
        .is_some_and(novarocks_plan_codec::physical_package_v2::is_receiver_refusal)
    {
        return result;
    }
    control.checkpoint(novarocks_scalar_types::CompilePhase::Encode, 0)?;
    result
}

// Sole package/fact author for both consuming and borrowing callers.
pub fn encode_static_packages(
    candidate: crate::preparation::CompletedPhysicalPlanCandidate,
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
        AttemptRuntimeFilterFacts::from_completed(
            plan,
            &bindings,
            author.execution_policy(),
            control,
        )?,
        // A plan that writes states which targets its root delivers, because
        // that is what the commit is taken over; a read plan says none.
        completed_plan_write_root_facts(plan, !written.is_empty())?,
        FragmentNumbers::new(plan, control).map_err(numbering_error)?,
    )
    .with_detail_nodes(Some(StatementDetailNodes {
        nodes: statement_detail::project(plan, encodings).unwrap_or_default(),
        display: candidate.display().cloned(),
    }));
    Ok(EncodedStaticPlan {
        candidate,
        compiled_fragments,
        #[cfg(any(test, feature = "test-support"))]
        topology,
        plan_facts,
    })
}

fn numbering_error(error: SqlCompileError) -> novarocks_plan_codec::PhysicalEncodeError {
    use novarocks_plan_codec::PhysicalEncodeError::{Control, Invalid};
    match error {
        SqlCompileError::Cancelled => Control(CompileControlError::Cancelled),
        SqlCompileError::DeadlineExceeded => Control(CompileControlError::DeadlineExceeded),
        SqlCompileError::ResourceExhausted => Control(CompileControlError::ResourceExhausted),
        SqlCompileError::CompilationSource(cause) => Control(CompileControlError::Source(cause)),
        error => Invalid(error.to_string()),
    }
}

/// How one completed plan's fragments relate to each other.
///
/// Every field is derived from the fragments and edges alone, so two
/// structurally identical plans produce identical topology - including the
/// order, which decides the order fragments are established in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompletedPlanTopology {
    /// Fragments with producers before consumers. A plan whose fragments
    /// cannot be ordered this way has a cycle, and no order would let it run.
    pub order: Vec<u32>,
    /// Fragments that feed at least one other fragment.
    pub producers: Vec<u32>,
    /// Where the query's rows are delivered, absent for a plan that only
    /// writes.
    pub result: Option<u32>,
    /// The one fragment whose completion is the execution's completion.
    pub anchor: u32,
}

/// The per-fragment submission facts of one completed plan and the fragments
/// that feed a stream edge, both read from the plan alone.
pub fn completed_plan_submission_fragments(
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
    candidate: &crate::preparation::CompletedPhysicalPlanCandidate,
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
pub fn completed_fragment_output_columns(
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
pub fn completed_plan_topology(plan: &PhysicalPlan) -> Result<CompletedPlanTopology, String> {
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
pub fn completed_plan_scheduling_facts(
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
pub fn completed_plan_scan_facts(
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
                .filter(|_|encoding.allow_dynamic_filters)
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
                split_samples: encoding.split_samples.clone(),
                session: encoding.session.clone(),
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
pub fn completed_plan_write_root_facts(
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
