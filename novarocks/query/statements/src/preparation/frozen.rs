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

//! One fragment's static plan, frozen exactly once.
//!
//! Every task of a fragment is created from the same static plan, and every
//! resend of a create repeats it. So the coordinator encodes it once, here, into
//! immutable bytes that every task and every resend share, and the generated
//! message is dropped as soon as those bytes exist.
//!
//! The few typed facts the coordinator needs afterwards -- which edges the sink
//! branches bind to, what the sink does, the root node an operator profile is
//! keyed by, whether the fragment writes -- are read from the very plan this
//! call encodes, in the same call. That is what makes it impossible to pair
//! these bytes with facts describing some other plan, and it is why nothing
//! later ever parses the bytes or reaches back into a generated message: the
//! plan leaves this module as bytes and facts only.
//!
//! A compiled-package carrier is frozen the same way: the checked package is
//! encoded here, and its facts are read from the package's own physical
//! fragment and the plan edges its sink names. No plan tree exists for it.
// Design: ADR-0158 (docs/adr/ADR-0158-task-creation-is-frozen-once-and-replayed-by-identity.md)

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::cancellation::deadlines::StatementContext;
use crate::preparation::package_freeze::CompiledPackageCarrier;
use novarocks_execution_types::FrozenBytes;
use novarocks_physical_plan::{
    Edge, EdgeId, Fragment, FragmentPackage, FragmentSink, NodeId, NodeKind, PipelineDopDomain,
    WriteTargetOrdinal,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

use super::fragment_metrics::static_fragment_frozen;
use novarocks_coordination::manifest::FragmentId;
use novarocks_plan_codec::physical_package_v2::{PackageFreezeError, freeze_fragment_package};

use novarocks_coordination::graph::StaticSinkTarget;

impl novarocks_coordination::graph::FrozenFragment for FragmentArtifact {
    fn fragment_id(&self) -> FragmentId {
        self.facts().fragment_id()
    }
    fn content(&self) -> &FrozenBytes {
        self.content()
    }
    fn sink_targets(&self) -> &[StaticSinkTarget] {
        self.facts().sink_targets()
    }
}

/// A writer occurrence in the same checked package as its target recipe.
/// This declares a Task writer cohort, not its BE-local drivers or objects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StaticTableWriter {
    node: NodeId,
    target: WriteTargetOrdinal,
}
impl StaticTableWriter {
    pub const fn node(self) -> NodeId {
        self.node
    }
    pub const fn target(self) -> WriteTargetOrdinal {
        self.target
    }
}

/// The typed facts of one frozen fragment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FragmentFacts {
    fragment_id: FragmentId,
    dop_domain: PipelineDopDomain,
    sink_targets: Box<[StaticSinkTarget]>,
    summary_outputs: novarocks_physical_plan::PerKind<StaticSinkTarget>,
    #[cfg(any(test, feature = "test-support"))]
    root_plan_node_id: i32,
    table_writers: Box<[StaticTableWriter]>,
    #[cfg(novarocks_dev_controls)]
    has_left_mark_join: bool,
}

impl FragmentFacts {
    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    pub const fn dop_domain(&self) -> PipelineDopDomain {
        self.dop_domain
    }

    /// The static sink branches, in declared order.
    pub fn sink_targets(&self) -> &[StaticSinkTarget] {
        &self.sink_targets
    }

    /// The independent summary output declared by this exact checked package.
    /// This never grants connector writer membership.
    pub const fn summary_outputs(&self) -> &novarocks_physical_plan::PerKind<StaticSinkTarget> {
        &self.summary_outputs
    }

    /// The plan-node id of this fragment's root (output) node.
    ///
    /// It is the identity EXPLAIN ANALYZE keys a fragment by: the renderer
    /// looks each `PLAN FRAGMENT` up by its sealed root node id, and the
    /// encoder copied that id onto the frozen plan unchanged.
    #[cfg(any(test, feature = "test-support"))]
    pub const fn root_plan_node_id(&self) -> i32 {
        self.root_plan_node_id
    }

    /// Whether this fragment's plan contains a connector table writer.
    ///
    /// Read off the frozen plan rather than inferred from the intent: a
    /// distributed write's writer set is what decides whether the write
    /// completed, and an exchange or scan fragment of a write plan is not a
    /// writer.
    #[cfg(any(test, feature = "test-support"))]
    pub fn declares_table_writer(&self) -> bool {
        !self.table_writers.is_empty()
    }

    #[cfg(novarocks_dev_controls)]
    pub const fn has_left_mark_join(&self) -> bool {
        self.has_left_mark_join
    }

    pub fn table_writers(&self) -> &[StaticTableWriter] {
        &self.table_writers
    }
}

/// One fragment's static plan as immutable bytes, with its typed facts.
///
/// Its constructor [`FragmentArtifact::freeze_package`] freezes a checked package, so the bytes
/// and the facts always come from one plan. Tasks and resends hold it by
/// `Arc` and clone the bytes' shared backing; nothing re-encodes it.
#[derive(Debug)]
pub struct FragmentArtifact {
    content: FrozenBytes,
    facts: FragmentFacts,
}

impl FragmentArtifact {
    pub fn freeze_statement_package(
        root: &StatementContext,
        package: &FragmentPackage,
        edges: &BTreeMap<EdgeId, Edge>,
        carrier: &CompiledPackageCarrier,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, PackageFreezeError> {
        root.check().map_err(|error| {
            PackageFreezeError::Control(CompileControlError::Source(
                novarocks_failure_types::SharedFailureCause::new(error),
            ))
        })?;
        control
            .checkpoint(CompilePhase::Validate, 0)
            .map_err(PackageFreezeError::Control)?;
        Self::freeze_package(package, edges, carrier, control)
    }

    /// Freeze one original package. Retain the branch facts in physical plan
    /// order alongside the same allocation used by every deployment and replay.
    pub fn freeze_package(
        package: &FragmentPackage,
        edges: &BTreeMap<EdgeId, Edge>,
        carrier: &CompiledPackageCarrier,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, PackageFreezeError> {
        // Design: ADR-0276 (docs/adr/ADR-0276-plan-freezing-uses-frontend-planning-memory.md)
        control
            .checkpoint(CompilePhase::LowerProgram, 0)
            .map_err(PackageFreezeError::Control)?;
        let fragment = package.fragment();
        let fragment_id = fragment.id().get();
        // Validate the signed RPC representation in every build. Only tests
        // retain an additional copy of this already encoded package fact.
        let _validated_root_plan_node_id = i32::try_from(fragment.root().get()).map_err(|_| {
            PackageFreezeError::Facts(format!(
                "fragment {fragment_id} root node {} exceeds the wire node identity",
                fragment.root().get()
            ))
        })?;
        let sink_targets = package_sink_targets(fragment, edges)?;
        let mut summary_outputs = novarocks_physical_plan::PerKind::empty();
        for summary in fragment.summaries() {
            let kind = summary.kind();
            let target = sink_targets
                .iter()
                .copied()
                .find(|target| {
                    target.edge() == summary.edge
                        && target.role() == novarocks_physical_plan::OutputRole::Summary(kind)
                })
                .ok_or_else(|| {
                    PackageFreezeError::Facts(format!(
                        "fragment {fragment_id} has no exact frozen {kind} summary output"
                    ))
                })?;
            if summary_outputs.insert(kind, target).is_some() {
                return Err(PackageFreezeError::Facts(format!(
                    "fragment {fragment_id} repeats {kind} summary output"
                )));
            }
        }
        let facts = FragmentFacts {
            fragment_id,
            dop_domain: fragment.dop_domain(),
            sink_targets,
            summary_outputs,
            #[cfg(any(test, feature = "test-support"))]
            root_plan_node_id: _validated_root_plan_node_id,
            #[cfg(novarocks_dev_controls)]
            has_left_mark_join: fragment.nodes().values().any(|node| {
                matches!(
                    &node.kind,
                    NodeKind::HashJoin {
                        kind: novarocks_physical_plan::JoinKind::LeftMark,
                        ..
                    }
                )
            }),
            table_writers: fragment
                .nodes()
                .values()
                .filter_map(|node| match &node.kind {
                    NodeKind::TableWriter { target } => Some(StaticTableWriter {
                        node: node.id,
                        target: target.write_target_ordinal,
                    }),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        };
        let encoded = freeze_fragment_package(
            package,
            carrier.receiver_model(),
            carrier.receiver_limits(),
            control,
        )?;
        let retained = static_fragment_frozen(encoded.len());
        let content = FrozenBytes::freeze_encoded_with_custody(encoded, retained);
        #[cfg(any(test, feature = "test-support"))]
        test_support::record_freeze();
        Ok(Arc::new(Self { content, facts }))
    }

    /// The frozen bytes every task of this fragment is created from.
    pub const fn content(&self) -> &FrozenBytes {
        &self.content
    }

    pub const fn facts(&self) -> &FragmentFacts {
        &self.facts
    }
}

/// A physical fragment's static sink branches, in the order its sink declares
/// them, each addressed by the destination of the plan edge it feeds.
fn package_sink_targets(
    fragment: &Fragment,
    edges: &BTreeMap<EdgeId, Edge>,
) -> Result<Box<[StaticSinkTarget]>, PackageFreezeError> {
    let fragment_id = fragment.id();
    let mut branches = match fragment.sink() {
        FragmentSink::Result | FragmentSink::RootResult(_) | FragmentSink::Noop => Vec::new(),
        FragmentSink::Stream { edge } => vec![(*edge, None)],
        FragmentSink::Multicast { edges } => edges.iter().map(|edge| (*edge, None)).collect(),
        FragmentSink::Router { routes, .. } => routes
            .iter()
            .map(|route| {
                (
                    route.edge,
                    Some(novarocks_physical_plan::OutputRole::ConnectorRoute {
                        target: route.write_target_ordinal,
                    }),
                )
            })
            .collect(),
    };
    branches.extend(fragment.summaries().iter().map(|summary| {
        (
            summary.edge,
            Some(novarocks_physical_plan::OutputRole::Summary(summary.kind())),
        )
    }));
    branches
        .into_iter()
        .map(|(edge_id, expected_role)| {
            let edge = edges.get(&edge_id).ok_or_else(|| {
                PackageFreezeError::Facts(format!(
                    "fragment {} sinks into absent edge {}",
                    fragment_id.get(),
                    edge_id.get()
                ))
            })?;
            if edge.id != edge_id || edge.source.fragment != fragment_id {
                return Err(PackageFreezeError::Facts(format!(
                    "fragment {} sinks into edge {} produced by fragment {}",
                    fragment_id.get(),
                    edge_id.get(),
                    edge.source.fragment.get()
                )));
            }
            if let Some(expected_role) = expected_role {
                let expected_port = match expected_role {
                    novarocks_physical_plan::OutputRole::Summary(kind) => {
                        novarocks_physical_plan::FragmentOutputPort::Summary(kind)
                    }
                    _ => novarocks_physical_plan::FragmentOutputPort::Root,
                };
                let exact_summary_projection = match expected_role {
                    novarocks_physical_plan::OutputRole::Summary(kind) => {
                        fragment.summaries().iter().any(|summary| {
                            summary.kind() == kind
                                && summary.edge == edge_id
                                && edge.source.projection.as_ref() == summary.columns.values()
                        })
                    }
                    _ => true,
                };
                if edge.role != expected_role
                    || edge.source.port != expected_port
                    || edge.delivery != novarocks_physical_plan::DeliveryRequirement::MustDrain
                    || !exact_summary_projection
                {
                    return Err(PackageFreezeError::Facts(format!(
                        "Router edge {} does not match its exact output role, port, or delivery",
                        edge_id.get()
                    )));
                }
            }
            let target_exchange_node_id =
                i32::try_from(edge.destination.node.get()).map_err(|_| {
                    PackageFreezeError::Facts(format!(
                        "edge {} destination node {} exceeds the wire node identity",
                        edge_id.get(),
                        edge.destination.node.get()
                    ))
                })?;
            Ok(StaticSinkTarget {
                edge: edge_id,
                role: edge.role,
                target_fragment_id: edge.destination.fragment.get(),
                target_exchange_node_id,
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

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use std::cell::Cell;

    use super::*;

    thread_local! {
        static FREEZES: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn record_freeze() {
        FREEZES.with(|count| count.set(count.get() + 1));
    }

    /// Inspect the production sink-fact author using a completed physical plan.
    /// This exercises no package bytes or RPC execution capability.
    pub fn sink_targets_for_completed_fragment(
        fragment: &Fragment,
        edges: &BTreeMap<EdgeId, Edge>,
    ) -> Result<Box<[StaticSinkTarget]>, PackageFreezeError> {
        package_sink_targets(fragment, edges)
    }

    /// How many static plans this thread has frozen. Tests read the delta
    /// around the call they measure, so parallel tests cannot interfere.
    pub fn freezes_on_this_thread() -> usize {
        FREEZES.with(Cell::get)
    }
}
/// Static plans frozen once during encoding and shared by every placement.
#[derive(Clone, Debug)]
pub struct FragmentAttachment {
    by_fragment: BTreeMap<FragmentId, Arc<FragmentArtifact>>,
    root: FragmentId,
}

impl FragmentAttachment {
    /// Seal the fragments one completed plan was frozen to.
    ///
    /// There is no second listing to cross-check against: the encoder froze
    /// these from the plan itself, so what can be wrong is a fragment filed
    /// under another fragment's id or a root that was never frozen, and both
    /// are checked.
    pub fn for_completed_plan(
        by_fragment: BTreeMap<FragmentId, Arc<FragmentArtifact>>,
        root: FragmentId,
    ) -> Result<Self, String> {
        Self::sealed(by_fragment, root)
    }

    fn sealed(
        by_fragment: BTreeMap<FragmentId, Arc<FragmentArtifact>>,
        root: FragmentId,
    ) -> Result<Self, String> {
        for (&fragment_id, fragment) in &by_fragment {
            if fragment.facts().fragment_id() != fragment_id {
                return Err(format!(
                    "fragment filed under {fragment_id} encodes fragment {}",
                    fragment.facts().fragment_id()
                ));
            }
        }
        if !by_fragment.contains_key(&root) {
            return Err(format!(
                "completed plan root fragment {root} has no frozen compiled plan"
            ));
        }
        Ok(Self { by_fragment, root })
    }

    pub fn fragment_ids(&self) -> impl ExactSizeIterator<Item = FragmentId> + '_ {
        self.by_fragment.keys().copied()
    }

    pub fn get(&self, fragment_id: FragmentId) -> Option<&Arc<FragmentArtifact>> {
        self.by_fragment.get(&fragment_id)
    }

    /// The fragment frozen as the plan's root: the one whose completion is
    /// the execution's completion, and the only one a schedule may root at.
    pub const fn root(&self) -> FragmentId {
        self.root
    }
}
