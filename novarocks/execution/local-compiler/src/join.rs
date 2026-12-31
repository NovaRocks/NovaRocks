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

//! Lower one admitted physical HashJoin or NestLoopJoin into the local join
//! owner.
//!
//! Orientation: the local `left` input is always the probe child and the
//! local `right` input the build child. A physical join whose build side is
//! Left swaps its children and mirrors its kind, so a physical RightSemi or
//! RightAnti becomes the probe-preserving local LeftSemi or LeftAnti. Key
//! ordinals are kept, so key `k` is `probe_keys[k]` and `build_keys[k]`.
//!
//! Sources: a join-owned value read resolves per actual use. A key root reads
//! its own side's layout; a residual or nested-loop predicate reads the join
//! scope, which is the probe slots followed by the build slots with the
//! children's own slot identities.
//!
//! Output: hash joins bind each requested slot to an oriented source and
//! materialize it directly. Nested-loop joins publish a canonical layout
//! followed by a selection Project when needed. Both use fresh output slots
//! and the frozen NULL extension of each source.
//!
//! Local build-preserving kinds use their shared match bitmap and independent
//! tail. Membership joins retain their comparison separately from eligibility.
//! Partitioned membership requires complete groups on the scope keys.
//!
//! Runtime filters: a hash join owns the build-key membership producers the
//! runtime-filter plan admitted for it. Producer `k` observes `build_keys[k]`,
//! whose `JoinBuildKey` root is already the producer's key root.

use crate::{
    assert_rows::reserve_vec,
    channels::{ResolvedInput, UnionChannelBranch, UnionChannelSource},
    lowering::FragmentCompileError,
};

use novarocks_local_program::SlotId;
use novarocks_local_program::{
    DiagnosticSourceNodeId, FilterConsumerAtJoinKey, FilterProducerAtExpr, JoinDistributionMode,
    JoinOutputSource, JoinType, LocalOperatorId, LocalOperatorOrigin, LocalOperatorProvenance,
    MetricAggregation, NestedLoopJoinType, OperatorMetricAggregation, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramJoinCondition, ProgramJoinKey, ProgramNode, ProgramNodeId,
    ProgramNodeKind, ProgramRootRef, StaticFilterProducer, StaticLayout,
};
use novarocks_physical_plan::{
    Distribution, EdgeKind, Fragment, FragmentPackage, JoinDistribution, JoinKind, JoinSide,
    JsonJoinKeySource, NestLoopJoinDistribution, NodeId, NodeKind, PhysicalNode, RowMultiplicity,
    ValueId, ValueOrigin, expression_value, json_join_key_source,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, JoinKeyMatch,
    PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};

/// The local join family and kind after orientation normalization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LocalJoinKind {
    Hash(JoinType),
    NestLoop(NestedLoopJoinType),
}

/// Which physical input is the local probe (`left`) child and the local kind
/// in that orientation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JoinOrientation {
    /// Physical input ordinal of the probe child; the build is the other one.
    pub probe_input: usize,
    pub kind: LocalJoinKind,
}

impl JoinOrientation {
    /// The canonical output is the probe side alone.
    const fn probe_only(self) -> bool {
        matches!(
            self.kind,
            LocalJoinKind::Hash(
                JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::NullAwareLeftAnti
                    | JoinType::LeftMark
            ) | LocalJoinKind::NestLoop(
                NestedLoopJoinType::LeftSemi
                    | NestedLoopJoinType::LeftAnti
                    | NestedLoopJoinType::NullAwareLeftAnti
                    | NestedLoopJoinType::LeftMark
            )
        )
    }
    const fn build_only(self) -> bool {
        matches!(
            self.kind,
            LocalJoinKind::Hash(JoinType::RightSemi | JoinType::RightAnti)
        )
    }
    const fn null_extends_probe(self) -> bool {
        matches!(
            self.kind,
            LocalJoinKind::Hash(JoinType::RightOuter | JoinType::FullOuter)
                | LocalJoinKind::NestLoop(
                    NestedLoopJoinType::RightOuter | NestedLoopJoinType::FullOuter
                )
        )
    }
    /// The build side is NULL-extended for unmatched probe rows.
    const fn null_extends_build(self) -> bool {
        matches!(
            self.kind,
            LocalJoinKind::Hash(JoinType::LeftOuter | JoinType::FullOuter)
                | LocalJoinKind::NestLoop(
                    NestedLoopJoinType::LeftOuter | NestedLoopJoinType::FullOuter
                )
        )
    }
}

fn unsupported(node: &PhysicalNode, feature: &'static str) -> FragmentCompileError {
    FragmentCompileError::Unsupported {
        node: Some(node.id),
        feature,
    }
}

/// Admit one physical join and normalize its orientation. Every refusal is
/// explicit; nothing is approximated by another kind.
pub(crate) fn orient_join(node: &PhysicalNode) -> Result<JoinOrientation, FragmentCompileError> {
    if node.inputs.len() != 2 {
        return Err(FragmentCompileError::Invalid(
            "join requires exactly two inputs",
        ));
    }
    match &node.kind {
        NodeKind::HashJoin {
            kind,
            build_side,
            distribution,
            condition,
            ..
        } => {
            let (probe_input, local) = match build_side {
                JoinSide::Right => (
                    0,
                    match kind {
                        JoinKind::Inner => JoinType::Inner,
                        JoinKind::LeftOuter => JoinType::LeftOuter,
                        JoinKind::LeftSemi => JoinType::LeftSemi,
                        JoinKind::LeftAnti => JoinType::LeftAnti,
                        JoinKind::NullAwareLeftAnti => JoinType::NullAwareLeftAnti,
                        JoinKind::RightOuter => JoinType::RightOuter,
                        JoinKind::FullOuter => JoinType::FullOuter,
                        JoinKind::RightSemi => JoinType::RightSemi,
                        JoinKind::RightAnti => JoinType::RightAnti,
                        JoinKind::LeftMark => JoinType::LeftMark,
                        JoinKind::Cross => {
                            return Err(FragmentCompileError::Invalid(
                                "cross join cannot use the hash-join node",
                            ));
                        }
                    },
                ),
                // Mirror physical sides while retaining the exact preservation role.
                JoinSide::Left => (
                    1,
                    match kind {
                        JoinKind::Inner => JoinType::Inner,
                        JoinKind::RightOuter => JoinType::LeftOuter,
                        JoinKind::RightSemi => JoinType::LeftSemi,
                        JoinKind::RightAnti => JoinType::LeftAnti,
                        JoinKind::NullAwareLeftAnti => {
                            return Err(unsupported(
                                node,
                                "null-aware anti join with a left build side has no mirror",
                            ));
                        }
                        JoinKind::LeftOuter => JoinType::RightOuter,
                        JoinKind::FullOuter => JoinType::FullOuter,
                        JoinKind::LeftSemi => JoinType::RightSemi,
                        JoinKind::LeftAnti => JoinType::RightAnti,
                        JoinKind::LeftMark => {
                            return Err(FragmentCompileError::Invalid(
                                "left mark join requires its probe on the left",
                            ));
                        }
                        JoinKind::Cross => {
                            return Err(FragmentCompileError::Invalid(
                                "cross join cannot use the hash-join node",
                            ));
                        }
                    },
                ),
            };
            if *distribution == JoinDistribution::BroadcastBuild
                && matches!(
                    local,
                    JoinType::RightOuter
                        | JoinType::FullOuter
                        | JoinType::RightSemi
                        | JoinType::RightAnti
                )
            {
                return Err(unsupported(
                    node,
                    "replicated build cannot publish preserved build rows",
                ));
            }
            // Without a scope key, every probe needs the complete build.
            if condition.partition_keys().is_empty()
                && matches!(
                    distribution,
                    JoinDistribution::Partitioned | JoinDistribution::Colocated
                )
            {
                return Err(unsupported(
                    node,
                    "partitioned membership join without a scope key",
                ));
            }
            Ok(JoinOrientation {
                probe_input,
                kind: LocalJoinKind::Hash(local),
            })
        }
        NodeKind::NestLoopJoin {
            kind, distribution, ..
        } => {
            let (probe_input, local) = match kind {
                JoinKind::Cross => (0, NestedLoopJoinType::Cross),
                JoinKind::Inner => (0, NestedLoopJoinType::Inner),
                JoinKind::LeftOuter => (0, NestedLoopJoinType::LeftOuter),
                JoinKind::LeftSemi => (0, NestedLoopJoinType::LeftSemi),
                JoinKind::LeftAnti => (0, NestedLoopJoinType::LeftAnti),
                // The original complete predicate owns NAA guard/demand;
                // the runtime never reconstructs C/E from its shape.
                JoinKind::NullAwareLeftAnti => (0, NestedLoopJoinType::NullAwareLeftAnti),
                JoinKind::LeftMark => (0, NestedLoopJoinType::LeftMark),
                // Only a singleton placement may swap: a broadcast right side
                // would become the preserved side and duplicate its rows.
                JoinKind::RightSemi | JoinKind::RightAnti
                    if *distribution == NestLoopJoinDistribution::Singleton =>
                {
                    (
                        1,
                        if *kind == JoinKind::RightSemi {
                            NestedLoopJoinType::LeftSemi
                        } else {
                            NestedLoopJoinType::LeftAnti
                        },
                    )
                }
                JoinKind::RightSemi | JoinKind::RightAnti => {
                    return Err(unsupported(
                        node,
                        "nested-loop right semi or anti join over a broadcast right side",
                    ));
                }
                JoinKind::RightOuter | JoinKind::FullOuter
                    if *distribution == NestLoopJoinDistribution::BroadcastRight =>
                {
                    return Err(unsupported(
                        node,
                        "replicated right input cannot publish preserved build rows",
                    ));
                }
                JoinKind::RightOuter => (0, NestedLoopJoinType::RightOuter),
                JoinKind::FullOuter => (0, NestedLoopJoinType::FullOuter),
            };
            Ok(JoinOrientation {
                probe_input,
                kind: LocalJoinKind::NestLoop(local),
            })
        }
        _ => Err(FragmentCompileError::Invalid("node is not a join")),
    }
}

/// Match the complete replicated build input of a broadcast join. Only
/// nodes with a checked broadcast-equivalence proof and a transparent chain
/// to a broadcast receiver can use their instance's copy. The caller's
/// single-owner tree walk rejects shared use of any part of the chain.
pub(crate) fn replicated_build_inputs(
    fragment: &Fragment,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeMap<NodeId, bool>, FragmentCompileError> {
    let mut inputs = BTreeMap::new();
    let mut region = Vec::new();
    for node in fragment.nodes().values() {
        work.step()?;
        let build = match &node.kind {
            NodeKind::HashJoin {
                distribution: JoinDistribution::BroadcastBuild,
                build_side,
                ..
            } => node.inputs.get(build_side.input_ordinal() as usize),
            NodeKind::NestLoopJoin {
                distribution: NestLoopJoinDistribution::BroadcastRight,
                ..
            } => node.inputs.get(1),
            _ => None,
        };
        let Some(&initial) = build else {
            continue;
        };
        let mut input_id = initial;
        let complete = loop {
            work.step()?;
            if let Some(&complete) = inputs.get(&input_id) {
                break complete;
            }
            let Some(input) = fragment.nodes().get(&input_id) else {
                break false;
            };
            if input.output_properties.distribution != Distribution::Broadcast
                || input.output_properties.row_multiplicity != RowMultiplicity::Replicated
            {
                break false;
            }
            if !matches!(
                (&input.kind, input.inputs.as_ref()),
                (NodeKind::ExchangeSource { .. }, [])
                    | (
                        NodeKind::Project { .. }
                            | NodeKind::Filter { .. }
                            | NodeKind::TableFunction { .. },
                        [_],
                    )
            ) {
                break false;
            }
            region
                .try_reserve(1)
                .map_err(|_| CompileControlError::ResourceExhausted)?;
            region.push(input_id);
            let Some(&parent) = input.inputs.first() else {
                break true;
            };
            input_id = parent;
        };
        for input in region.drain(..) {
            work.step()?;
            inputs.insert(input, complete);
        }
    }
    Ok(inputs)
}

/// Both join families need side and scope channels. Only a nested-loop
/// join can also need a selection Project above its canonical layout.
pub(crate) fn resource_bound(
    fragment: &Fragment,
    node: &PhysicalNode,
) -> Result<Option<(usize, usize)>, FragmentCompileError> {
    if !matches!(
        node.kind,
        NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. }
    ) {
        return Ok(None);
    }
    let mut sides = 0usize;
    for input in node.inputs.iter() {
        let width = fragment
            .nodes()
            .get(input)
            .ok_or(FragmentCompileError::Invalid("missing join input"))?
            .output
            .columns
            .len();
        sides = sides
            .checked_add(width)
            .ok_or(CompileControlError::ResourceExhausted)?;
    }
    let selection = usize::from(matches!(node.kind, NodeKind::NestLoopJoin { .. }));
    let channels = sides
        .checked_mul(2 + selection)
        .and_then(|channels| {
            channels.checked_add(usize::from(matches!(
                node.kind,
                NodeKind::NestLoopJoin {
                    kind: JoinKind::LeftMark,
                    ..
                }
            )))
        })
        .ok_or(CompileControlError::ResourceExhausted)?;
    Ok(Some((selection, channels)))
}

enum JoinOutput {
    Hash(Arc<[JoinOutputSource]>),
    NestedLoop { selection: Option<Vec<u32>> },
}

impl JoinOutput {
    fn selection(&self) -> Option<&[u32]> {
        match self {
            Self::NestedLoop { selection } => selection.as_deref(),
            Self::Hash(_) => None,
        }
    }
}

/// One join's planned channels. `join` is the local join node; when a
/// selection Project is emitted it is the physical node's published local.
pub(crate) struct PlannedJoin {
    pub orientation: JoinOrientation,
    pub join: ProgramNodeId,
    pub probe: NodeId,
    pub build: NodeId,
    result_slots: Arc<[SlotId]>,
    result_types: Vec<FunctionValueType>,
    output: JoinOutput,
    probe_slots: Arc<[SlotId]>,
    build_slots: Arc<[SlotId]>,
}

/// The join's result layout and how it produces the requested occurrences.
pub(crate) struct JoinShape {
    orientation: JoinOrientation,
    probe: NodeId,
    build: NodeId,
    result_types: Vec<FunctionValueType>,
    output: JoinOutput,
}

impl JoinShape {
    pub(crate) fn selection(&self) -> bool {
        self.output.selection().is_some()
    }
    /// The physical probe and build children.
    pub(crate) const fn children(&self) -> (NodeId, NodeId) {
        (self.probe, self.build)
    }
}

/// Map every physical output occurrence to its canonical ordinal. `ports`
/// gives each child's value-to-ordinal representatives.
pub(crate) fn shape_join_with_creation<H>(
    fragment: &Fragment,
    node: &PhysicalNode,
    ports: &BTreeMap<NodeId, BTreeMap<ValueId, usize>>,
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<JoinShape, crate::FragmentCreationError<H>> {
    let orientation = orient_join(node)?;
    let probe = node.inputs[orientation.probe_input];
    let build = node.inputs[1 - orientation.probe_input];
    let probe_port = ports
        .get(&probe)
        .ok_or(FragmentCompileError::Invalid("join probe port is missing"))?;
    let build_port = ports
        .get(&build)
        .ok_or(FragmentCompileError::Invalid("join build port is missing"))?;
    let values = fragment.values();
    let child_types = |child: NodeId,
                       nullable: bool,
                       types: &mut Vec<(ValueId, bool)>,
                       work: &mut CompileCheckpoints<'_>|
     -> Result<usize, FragmentCompileError> {
        let columns = &fragment
            .nodes()
            .get(&child)
            .ok_or(FragmentCompileError::Invalid("missing join input"))?
            .output
            .columns;
        for value in columns.iter() {
            let ty = &values
                .get(value)
                .ok_or(FragmentCompileError::Invalid("missing join input value"))?
                .ty;
            types.push((*value, ty.nullable() || nullable));
            work.step()?;
        }
        Ok(columns.len())
    };
    let mut canonical_types = Vec::new();
    let probe_width = if orientation.build_only() {
        0
    } else {
        child_types(
            probe,
            orientation.null_extends_probe(),
            &mut canonical_types,
            work,
        )?
    };
    if !orientation.probe_only() {
        child_types(
            build,
            orientation.null_extends_build(),
            &mut canonical_types,
            work,
        )?;
    }
    let mark = if matches!(
        orientation.kind,
        LocalJoinKind::Hash(JoinType::LeftMark)
            | LocalJoinKind::NestLoop(NestedLoopJoinType::LeftMark)
    ) {
        let mark = node.output.columns.iter().copied().find(|value| values.get(value).is_some_and(|definition| matches!(definition.origin, ValueOrigin::JoinMark { node: owner } if owner == node.id)))
            .ok_or(FragmentCompileError::Invalid("left mark join has no original mark output"))?;
        canonical_types.push((mark, values[&mark].ty.nullable()));
        Some(mark)
    } else {
        None
    };
    let hash = matches!(orientation.kind, LocalJoinKind::Hash(_));
    let width = if hash {
        node.output.columns.len()
    } else {
        canonical_types.len()
    };
    let mut mapped = Vec::new();
    let mut selection = Vec::new();
    if hash {
        reserve_vec(&mut mapped, width, work)?;
    } else {
        reserve_vec(&mut selection, node.output.columns.len(), work)?;
    }
    let mut result_types = Vec::new();
    reserve_vec(&mut result_types, width, work)?;
    let mut author = |ty: &FunctionValueType,
                      nullable: bool,
                      work: &mut CompileCheckpoints<'_>|
     -> Result<(), crate::FragmentCreationError<H>> {
        work.flush()?;
        let storage = creation.storage_lifetime();
        let authored = ty.with_nullable_observed::<crate::FragmentCreationError<H>>(
            nullable,
            storage,
            |layout| {
                creation
                    .request_layout(layout)
                    .map_err(crate::FragmentCreationError::Creator)
            },
            |units| {
                for _ in 0..units {
                    work.step()?;
                }
                Ok(())
            },
        )?;
        result_types.push(authored);
        Ok(())
    };
    for value in node.output.columns.iter() {
        let definition = values
            .get(value)
            .ok_or(FragmentCompileError::Invalid("missing join output value"))?;
        let canonical = match definition.origin {
            ValueOrigin::JoinMark { node: owner } if owner == node.id && mark == Some(*value) => {
                probe_width
            }
            ValueOrigin::NullExtended { node: owner, of } if owner == node.id => {
                match (probe_port.get(&of), build_port.get(&of)) {
                    (Some(&ordinal), None) if orientation.null_extends_probe() => ordinal,
                    (None, Some(&ordinal)) if orientation.null_extends_build() => probe_width
                        .checked_add(ordinal)
                        .ok_or(CompileControlError::ResourceExhausted)?,
                    _ => {
                        return Err(FragmentCompileError::Invalid(
                            "NULL extension source is not on the join's extended side",
                        )
                        .into());
                    }
                }
            }
            _ => match (probe_port.get(value), build_port.get(value)) {
                (Some(&ordinal), None)
                    if !orientation.build_only() && !orientation.null_extends_probe() =>
                {
                    ordinal
                }
                (None, Some(&ordinal))
                    if !orientation.probe_only() && !orientation.null_extends_build() =>
                {
                    probe_width
                        .checked_add(ordinal)
                        .ok_or(CompileControlError::ResourceExhausted)?
                }
                _ => {
                    return Err(FragmentCompileError::Invalid(
                        "join output value is not valid for its local join kind",
                    )
                    .into());
                }
            },
        };
        let expected = canonical_types
            .get(canonical)
            .ok_or(FragmentCompileError::Invalid(
                "join output maps outside its canonical output",
            ))?;
        work.flush()?;
        let expected_type = &values
            .get(&expected.0)
            .ok_or(FragmentCompileError::Invalid("missing join input value"))?
            .ty;
        let same = definition.ty.nullable() == expected.1
            && definition
                .ty
                .same_physical_binding_ignoring_root_nullability_observed(expected_type, || {
                    work.step().map_err(FragmentCompileError::from)
                })?;
        if !same {
            return Err((unsupported(
                node,
                "join output type differs from its canonical source type",
            ))
            .into());
        }
        if hash {
            mapped.push(if canonical < probe_width {
                JoinOutputSource::Probe(canonical)
            } else if mark.is_some() {
                JoinOutputSource::Mark
            } else {
                // For a build-only join the probe segment has width zero.
                JoinOutputSource::Build(canonical - probe_width)
            });
            author(&definition.ty, expected.1, work)?;
        } else {
            selection.push(
                u32::try_from(canonical).map_err(|_| CompileControlError::ResourceExhausted)?,
            );
        }
        work.step()?;
    }
    let output = if hash {
        work.flush()?;
        JoinOutput::Hash(mapped.into())
    } else {
        let mut identity = selection.len() == canonical_types.len();
        for (ordinal, (source, nullable)) in canonical_types.into_iter().enumerate() {
            identity &= selection
                .get(ordinal)
                .is_some_and(|index| *index as usize == ordinal);
            let ty = &values
                .get(&source)
                .ok_or(FragmentCompileError::Invalid("missing join input value"))?
                .ty;
            author(ty, nullable, work)?;
            work.step()?;
        }
        JoinOutput::NestedLoop {
            selection: (!identity).then_some(selection),
        }
    };
    Ok(JoinShape {
        orientation,
        probe,
        build,
        result_types,
        output,
    })
}

/// The planned channels of one join node, plus the selection branch whose
/// slot reads the expression author materializes like a union normalizer.
pub(crate) struct JoinChannels {
    pub planned: PlannedJoin,
    pub slots: Arc<[SlotId]>,
    pub port: BTreeMap<ValueId, usize>,
    pub selection: Option<UnionChannelBranch>,
}

/// Assign fresh join result (and selection) slots. `local` is the physical
/// node's published local node; the join itself is `local - 1` when a
/// selection Project follows it.
pub(crate) fn plan_join_channels(
    node: &PhysicalNode,
    shape: JoinShape,
    local: ProgramNodeId,
    probe_slots: Arc<[SlotId]>,
    build_slots: Arc<[SlotId]>,
    next_slot: &mut u64,
    work: &mut CompileCheckpoints<'_>,
) -> Result<JoinChannels, FragmentCompileError> {
    let join = if shape.selection() {
        ProgramNodeId::new(
            local
                .index()
                .checked_sub(1)
                .ok_or(FragmentCompileError::Invalid("join selection has no join"))?,
        )
    } else {
        local
    };
    let mut fresh = |count: usize,
                     work: &mut CompileCheckpoints<'_>|
     -> Result<Arc<[SlotId]>, FragmentCompileError> {
        let mut slots = Vec::new();
        reserve_vec(&mut slots, count, work)?;
        for _ in 0..count {
            let slot = u32::try_from(*next_slot)
                .map_err(|_| FragmentCompileError::Invalid("slot identity exhausted"))?;
            *next_slot = next_slot
                .checked_add(1)
                .ok_or(FragmentCompileError::Invalid("slot identity exhausted"))?;
            slots.push(SlotId::new(slot));
            work.step()?;
        }
        work.flush()?;
        Ok(Arc::from(slots))
    };
    let result_slots = fresh(shape.result_types.len(), work)?;
    let mut port = BTreeMap::new();
    for (ordinal, value) in node.output.columns.iter().enumerate() {
        port.entry(*value).or_insert(ordinal);
        work.step()?;
    }
    let (slots, branch) = if let Some(ordinals) = shape.output.selection() {
        let slots = fresh(node.output.columns.len(), work)?;
        let mut sources = Vec::new();
        reserve_vec(&mut sources, ordinals.len(), work)?;
        for &canonical_ordinal in ordinals {
            let index = canonical_ordinal as usize;
            sources.push(UnionChannelSource {
                input: ResolvedInput {
                    slot: result_slots[index],
                    source: ProgramChannelSite::Layout {
                        node: join,
                        role: ProgramChannelLayoutRole::NodeOutput,
                        ordinal: canonical_ordinal,
                    },
                },
                ty: shape.result_types[index].clone(),
            });
            work.step()?;
        }
        let branch = UnionChannelBranch {
            normalizer: local,
            input: join,
            sources,
        };
        (slots, Some(branch))
    } else {
        (Arc::clone(&result_slots), None)
    };
    Ok(JoinChannels {
        planned: PlannedJoin {
            orientation: shape.orientation,
            join,
            probe: shape.probe,
            build: shape.build,
            result_slots,
            result_types: shape.result_types,
            output: shape.output,
            probe_slots,
            build_slots,
        },
        slots,
        port,
        selection: branch,
    })
}

/// The nodes, channels, provenance and selection roots of one lowered join.
pub(crate) struct LoweredJoin {
    pub nodes: Vec<ProgramNode>,
    pub channels: Vec<(ProgramChannelSite, FunctionValueType)>,
    pub operators: Vec<LocalOperatorProvenance>,
}

/// One lowered join input: its local node and published layout.
pub(crate) struct JoinInput<'a> {
    pub node: ProgramNodeId,
    pub layout: &'a StaticLayout,
}

/// `runtime_filters` are the join's admitted membership producers in binding
/// order, each with the build-key ordinal it observes.
#[expect(
    clippy::too_many_arguments,
    reason = "The planned join, its two lowered inputs, the derived selection reads and its runtime-filter producers are independent inputs"
)]
pub(crate) fn lower_join_with_creation<
    H,
    F: novarocks_scalar_types::ValueSchemaCreationFactory<H>,
>(
    package: &FragmentPackage,
    node: &PhysicalNode,
    planned: &PlannedJoin,
    published: &[SlotId],
    probe: JoinInput<'_>,
    build: JoinInput<'_>,
    expression_units: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_functions::ConstantValidation,
    mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
    runtime_filters: Vec<(usize, StaticFilterProducer)>,
    runtime_filter_build_presence: Option<StaticFilterProducer>,
    runtime_filter_consumers: Vec<(
        usize,
        ProgramRootRef,
        novarocks_local_program::StaticFilterConsumer,
    )>,
    control: &dyn PureCompileControl,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<LoweredJoin, crate::FragmentCreationError<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = lower_core_with_creation(
        package,
        node,
        planned,
        published,
        probe,
        build,
        expression_units,
        functions,
        policy,
        crate::creation::borrow_scope(&mut temporary),
        factory,
        runtime_filters,
        runtime_filter_build_presence,
        runtime_filter_consumers,
        &mut work,
        creation,
    );
    crate::creation::finish_attempt(result, work)
}

pub(crate) fn layout_role_channels(
    node: ProgramNodeId,
    role: ProgramChannelLayoutRole,
    types: impl IntoIterator<Item = FunctionValueType>,
    channels: &mut Vec<(ProgramChannelSite, FunctionValueType)>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FragmentCompileError> {
    for (ordinal, ty) in types.into_iter().enumerate() {
        channels.push((
            ProgramChannelSite::Layout {
                node,
                role,
                ordinal: u32::try_from(ordinal)
                    .map_err(|_| CompileControlError::ResourceExhausted)?,
            },
            ty,
        ));
        work.step()?;
    }
    Ok(())
}

fn named_layout_with_creation<H>(
    package: &FragmentPackage,
    node: &PhysicalNode,
    local: ProgramNodeId,
    types: &[FunctionValueType],
    slots: &[SlotId],
    labels: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<StaticLayout, crate::FragmentCreationError<H>> {
    // Full result labels are authoritative only when the entire ordered
    // physical output is the result port's, whichever node publishes it.
    let result = package
        .result()
        .filter(|result| labels && result.output.columns == node.output.columns);
    let mut typed_layout =
        crate::typed_layout::TypedLayoutBuilder::new_with_creation(types.len(), work, creation)?;
    for (ordinal, ty) in types.iter().enumerate() {
        let name = match result {
            Some(result) => {
                let field = result
                    .fields
                    .get(ordinal)
                    .ok_or(FragmentCompileError::Invalid("missing join result label"))?;
                crate::typed_layout::copy_name_with_creation(
                    field.alias.as_deref().unwrap_or(&field.name),
                    work,
                    creation,
                )?
            }
            None => crate::typed_layout::local_name_with_creation(
                "local",
                local.index(),
                ordinal,
                work,
                creation,
            )?,
        };
        work.flush()?;
        typed_layout.push_with_creation(ty, name, work, creation)?;
        work.step()?;
    }
    work.flush()?;
    let layout = typed_layout.finish_with_creation(slots, work, creation)?;
    work.flush()?;
    Ok(layout)
}

fn channel_types(
    package: &FragmentPackage,
    child: NodeId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<FunctionValueType>, FragmentCompileError> {
    let columns = &package
        .fragment()
        .nodes()
        .get(&child)
        .ok_or(FragmentCompileError::Invalid("missing join input"))?
        .output
        .columns;
    let mut types = Vec::new();
    reserve_vec(&mut types, columns.len(), work)?;
    for value in columns.iter() {
        types.push(
            package
                .fragment()
                .values()
                .get(value)
                .ok_or(FragmentCompileError::Invalid("missing join input value"))?
                .ty
                .clone(),
        );
        work.step()?;
    }
    Ok(types)
}

fn lowered(
    expressions: &crate::expressions::RootMap,
    expression: novarocks_expression_types::RootOrdinal,
) -> Result<ProgramRootRef, FragmentCompileError> {
    expressions
        .get(&expression)
        .copied()
        .ok_or(FragmentCompileError::Invalid(
            "missing lowered join expression",
        ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors lower_join with the caller's checkpoint scope"
)]
fn lower_core_with_creation<H, F: novarocks_scalar_types::ValueSchemaCreationFactory<H>>(
    package: &FragmentPackage,
    node: &PhysicalNode,
    planned: &PlannedJoin,
    published: &[SlotId],
    probe: JoinInput<'_>,
    build: JoinInput<'_>,
    expression_units: &mut crate::expressions::LoweredExpressions,
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    policy: novarocks_functions::ConstantValidation,
    mut temporary: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    factory: Option<&F>,
    runtime_filters: Vec<(usize, StaticFilterProducer)>,
    runtime_filter_build_presence: Option<StaticFilterProducer>,
    runtime_filter_consumers: Vec<(
        usize,
        ProgramRootRef,
        novarocks_local_program::StaticFilterConsumer,
    )>,
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<LoweredJoin, crate::FragmentCreationError<H>> {
    let fragment = package.fragment();
    let probe_types = channel_types(package, planned.probe, work)?;
    let build_types = channel_types(package, planned.build, work)?;
    if probe.layout.slots() != planned.probe_slots.as_ref()
        || build.layout.slots() != planned.build_slots.as_ref()
        || probe_types.len() != probe.layout.slots().len()
        || build_types.len() != build.layout.slots().len()
    {
        return Err((FragmentCompileError::Invalid(
            "join input layouts differ from their planned channels",
        ))
        .into());
    }
    // The scope is the probe occurrences followed by the build occurrences,
    // with the children's own fields and slot identities.
    let width = probe
        .layout
        .slots()
        .len()
        .checked_add(build.layout.slots().len())
        .ok_or(CompileControlError::ResourceExhausted)?;
    let mut scope_builder =
        crate::typed_layout::TypedLayoutBuilder::new_with_creation(width, work, creation)?;
    let mut scope_slots = Vec::new();
    reserve_vec(&mut scope_slots, width, work)?;
    for layout in [probe.layout, build.layout] {
        for (ordinal, (field, slot)) in layout
            .schema()
            .fields()
            .iter()
            .zip(layout.slots())
            .enumerate()
        {
            let binding = layout
                .value_binding_at(ordinal)
                .ok_or(FragmentCompileError::Invalid(
                    "join child layout has no complete value binding",
                ))?;
            scope_builder.push_binding_with_creation(
                binding,
                crate::typed_layout::copy_name_with_creation(field.name(), work, creation)?,
                work,
                creation,
            )?;
            scope_slots.push(*slot);
            work.step()?;
        }
    }
    let scope = scope_builder.finish_with_creation(&scope_slots, work, creation)?;
    work.flush()?;
    let join = planned.join;
    let result_layout = named_layout_with_creation(
        package,
        node,
        join,
        &planned.result_types,
        &planned.result_slots,
        planned.output.selection().is_none(),
        work,
        creation,
    )?;
    let input_layouts = if planned.orientation.probe_input == 0 {
        [probe.layout, build.layout]
    } else {
        [build.layout, probe.layout]
    };
    let probe_values = &fragment.nodes()[&planned.probe].output.columns;
    let build_values = &fragment.nodes()[&planned.build].output.columns;
    let mut scope_values = Vec::new();
    crate::creation::reserve_vec(
        &mut scope_values,
        scope_slots.len(),
        crate::creation::borrow_scope(&mut temporary),
        work,
    )?;
    for value in probe_values.iter().chain(build_values.iter()) {
        work.step()?;
        scope_values.push(*value);
    }
    crate::expressions::compile_node_unit(
        package,
        node,
        &input_layouts,
        Some((&scope_values, &scope)),
        expression_units,
        functions,
        policy,
        creation,
        crate::creation::borrow_scope(&mut temporary),
        factory,
        work,
    )?;
    let selection_definitions = if let Some(ordinals) = planned.output.selection() {
        let canonical_values = if planned.orientation.probe_only() {
            probe_values.as_ref()
        } else if planned.orientation.build_only() {
            build_values.as_ref()
        } else {
            scope_values.as_slice()
        };
        let mut columns = Vec::new();
        crate::creation::reserve_vec(
            &mut columns,
            planned.result_types.len(),
            crate::creation::borrow_scope(&mut temporary),
            work,
        )?;
        for (value, ty) in canonical_values.iter().zip(planned.result_types.iter()) {
            work.step()?;
            columns.push((*value, ty.clone()));
        }
        if columns.len() != planned.result_types.len() {
            // The probe may already carry marks from earlier joins.
            let mark = node
                .output
                .columns
                .iter()
                .find(|value| {
                    matches!(
                        fragment.values()[value].origin,
                        ValueOrigin::JoinMark { node: owner } if owner == node.id
                    )
                })
                .ok_or(FragmentCompileError::Invalid(
                    "join mark canonical input is absent",
                ))?;
            columns.push((*mark, planned.result_types[columns.len()].clone()));
        }
        let mut reads = Vec::new();
        crate::creation::reserve_vec(
            &mut reads,
            ordinals.len(),
            crate::creation::borrow_scope(&mut temporary),
            work,
        )?;
        for ordinal in ordinals {
            work.step()?;
            reads.push((
                *ordinal as usize,
                novarocks_scalar_types::EvaluationDemand::Value,
            ));
        }
        Some(crate::union_flow::compile_reads(
            package,
            expression_units,
            functions,
            policy,
            &result_layout,
            &columns,
            &reads,
            creation,
            crate::creation::borrow_scope(&mut temporary),
            factory,
            work,
        )?)
    } else {
        None
    };
    let expressions = expression_units.roots(node.id)?;
    let kind = match (&node.kind, planned.orientation.kind, &planned.output) {
        (
            NodeKind::HashJoin { condition, .. },
            LocalJoinKind::Hash(join_type),
            JoinOutput::Hash(output_sources),
        ) => {
            let lower_keys = |source_keys: &[novarocks_physical_plan::JoinKey],
                              member: bool,
                              work: &mut CompileCheckpoints<'_>|
             -> Result<Vec<ProgramJoinKey>, FragmentCompileError> {
                let mut keys = Vec::new();
                reserve_vec(&mut keys, source_keys.len(), work)?;
                for key in source_keys {
                    let (probe_key, build_key) = if planned.orientation.probe_input == 0 {
                        (key.left, key.right)
                    } else {
                        (key.right, key.left)
                    };
                    let probe_type =
                        &crate::expressions::bound_root(package, node.id, probe_key)?.ty;
                    let build_type =
                        &crate::expressions::bound_root(package, node.id, build_key)?.ty;
                    // The hash table compares exact carriers; a key pair whose
                    // carriers differ would need a BE cast, which is refused.
                    work.flush()?;
                    let same = probe_type
                        .same_physical_binding_ignoring_root_nullability_observed(
                            build_type,
                            || work.step().map_err(FragmentCompileError::from),
                        )?;
                    if !same {
                        return Err(unsupported(node, "join key carriers differ"));
                    }
                    let supported = if member {
                        key.match_relation.supports_hash_mark(probe_type)
                    } else {
                        key.match_relation.supports_typed(probe_type, key.null_safe)
                    };
                    if !supported {
                        return Err(unsupported(
                            node,
                            "join key match relation differs from its actual type or NULL mode",
                        ));
                    }
                    if key.match_relation == JoinKeyMatch::JsonCanonical {
                        let fragment = package.fragment();
                        for root in [key.left, key.right] {
                            let position = expression_value(fragment, node.id, root);
                            let exact_position = position.is_some_and(|value| {
                                match json_join_key_source(fragment, value) {
                                    Some(JsonJoinKeySource::Project { .. }) => true,
                                    Some(JsonJoinKeySource::Exchange { edge, source }) => package
                                        .cuts()
                                        .inbound
                                        .iter()
                                        .filter(|cut| {
                                            cut.edge == edge && cut.kind == EdgeKind::Stream
                                        })
                                        .any(|cut| {
                                            cut.imports.iter().any(|item| {
                                                item.destination == value
                                                    && item.source.value == source
                                                    && fragment.values().get(&value).is_some_and(
                                                        |local| local.ty == item.source.ty,
                                                    )
                                            })
                                        }),
                                    None => false,
                                }
                            });
                            if condition.is_null_aware() || !exact_position {
                                return Err(unsupported(
                                    node,
                                    "JSON join key has no exact prepared projection or stream input",
                                ));
                            }
                            work.step()?;
                        }
                    }
                    keys.push(ProgramJoinKey {
                        probe: lowered(expressions, probe_key)?,
                        build: lowered(expressions, build_key)?,
                        null_safe: key.null_safe,
                        match_relation: key.match_relation,
                    });
                    work.step()?;
                }
                Ok(keys)
            };
            let keys = lower_keys(condition.keys(), condition.is_null_aware(), work)?;
            if condition.is_null_aware() {
                for key in &keys {
                    if !key.match_relation.supports_null_aware() {
                        return Err(unsupported(
                            node,
                            "NULL-aware membership value keys require a supported match relation",
                        )
                        .into());
                    }
                    work.step()?;
                }
            }
            let scope_keys = lower_keys(
                condition.scope_keys().map_or(&[][..], |keys| keys.as_ref()),
                false,
                work,
            )?;
            // Each producer observes the build key its witness names.
            let mut producers = Vec::new();
            reserve_vec(&mut producers, runtime_filters.len(), work)?;
            for (key_ordinal, producer) in runtime_filters {
                let expr_id = keys.get(key_ordinal).map(|key| key.build).ok_or(
                    FragmentCompileError::Invalid(
                        "runtime-filter producer names an absent build key",
                    ),
                )?;
                producers.push(FilterProducerAtExpr {
                    expr_id,
                    key_ordinal,
                    producer,
                });
                work.step()?;
            }
            let mut consumers = Vec::new();
            reserve_vec(&mut consumers, runtime_filter_consumers.len(), work)?;
            for (key_ordinal, expr_id, consumer) in runtime_filter_consumers {
                if keys.get(key_ordinal).map(|key| key.probe) != Some(expr_id) {
                    return Err((FragmentCompileError::Invalid(
                        "probe consumer differs from its exact key ordinal",
                    ))
                    .into());
                }
                consumers.push(FilterConsumerAtJoinKey {
                    key_ordinal,
                    expr_id,
                    consumer,
                });
                work.step()?;
            }
            ProgramNodeKind::Join {
                left: probe.node,
                right: build.node,
                join_type,
                distribution_mode: JoinDistributionMode::SharedBuild,
                left_layout: probe.layout.clone(),
                right_layout: build.layout.clone(),
                join_scope_layout: scope,
                output_sources: Arc::clone(output_sources),
                condition: match condition {
                    novarocks_physical_plan::HashJoinCondition::Ordinary { residual, .. } => {
                        ProgramJoinCondition::Ordinary {
                            keys,
                            residual_predicate: residual
                                .map(|id| lowered(expressions, id))
                                .transpose()?,
                        }
                    }
                    novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                        member_relation,
                        eligibility,
                        ..
                    } => ProgramJoinCondition::NullAwareEqual {
                        member_relation: *member_relation,
                        value_equal_keys: keys,
                        scope_keys,
                        eligibility: eligibility.map(|id| lowered(expressions, id)).transpose()?,
                    },
                },
                runtime_filters: producers,
                runtime_filter_consumers: consumers,
                runtime_filter_build_presence,
            }
        }
        (
            NodeKind::NestLoopJoin { .. },
            LocalJoinKind::NestLoop(_),
            JoinOutput::NestedLoop { .. },
        ) if !runtime_filters.is_empty()
            || !runtime_filter_consumers.is_empty()
            || runtime_filter_build_presence.is_some() =>
        {
            return Err((FragmentCompileError::Invalid(
                "nested-loop join has runtime-filter producers",
            ))
            .into());
        }
        (
            NodeKind::NestLoopJoin {
                predicate, member, ..
            },
            LocalJoinKind::NestLoop(join_type),
            JoinOutput::NestedLoop { .. },
        ) => ProgramNodeKind::NestedLoopJoin {
            left: probe.node,
            right: build.node,
            join_type,
            member: match member {
                Some(member) => Some(novarocks_local_program::ProgramNestLoopMember {
                    probe: lowered(expressions, member.probe)?,
                    build: lowered(expressions, member.build)?,
                    member_relation: member.member_relation,
                }),
                None => None,
            },
            join_conjunct: predicate.map(|id| lowered(expressions, id)).transpose()?,
            left_layout: probe.layout.clone(),
            right_layout: build.layout.clone(),
            join_scope_layout: scope,
        },
        _ => {
            return Err((FragmentCompileError::Invalid(
                "join family differs from its orientation",
            ))
            .into());
        }
    };
    let pieces = if planned.output.selection().is_some() {
        2
    } else {
        1
    };
    let mut channels = Vec::new();
    let channel_count = planned
        .result_types
        .len()
        .checked_add(
            width
                .checked_mul(2)
                .ok_or(CompileControlError::ResourceExhausted)?,
        )
        .and_then(|count| count.checked_add(planned.output.selection().map_or(0, <[u32]>::len)))
        .ok_or(CompileControlError::ResourceExhausted)?;
    reserve_vec(&mut channels, channel_count, work)?;
    layout_role_channels(
        join,
        ProgramChannelLayoutRole::NodeOutput,
        planned.result_types.iter().cloned(),
        &mut channels,
        work,
    )?;
    layout_role_channels(
        join,
        ProgramChannelLayoutRole::JoinLeft,
        probe_types.iter().cloned(),
        &mut channels,
        work,
    )?;
    layout_role_channels(
        join,
        ProgramChannelLayoutRole::JoinRight,
        build_types.iter().cloned(),
        &mut channels,
        work,
    )?;
    layout_role_channels(
        join,
        ProgramChannelLayoutRole::JoinScope,
        probe_types.into_iter().chain(build_types),
        &mut channels,
        work,
    )?;
    let source = DiagnosticSourceNodeId::new(node.id.get());
    let owner = LocalOperatorId::new(
        u32::try_from(join.index()).map_err(|_| CompileControlError::ResourceExhausted)?,
    );
    let metrics = OperatorMetricAggregation {
        cpu_time: MetricAggregation::Sum,
        wall_time: MetricAggregation::Maximum,
        peak_retained_bytes: MetricAggregation::Maximum,
    };
    let mut nodes = Vec::new();
    reserve_vec(&mut nodes, pieces, work)?;
    let mut operators = Vec::new();
    reserve_vec(&mut operators, pieces, work)?;
    nodes.push(ProgramNode::new_local(
        join,
        vec![source],
        kind,
        result_layout,
    ));
    operators.push(LocalOperatorProvenance {
        id: owner,
        lowered_nodes: Box::from([join]),
        sources: Box::from([source]),
        origin: if pieces == 1 {
            LocalOperatorOrigin::Direct
        } else {
            LocalOperatorOrigin::Split { piece: 0 }
        },
        cost_owner: owner,
        metrics,
    });
    if let Some(sources) = planned.output.selection() {
        let definitions = selection_definitions
            .as_deref()
            .ok_or(FragmentCompileError::Invalid(
                "missing join selection definitions",
            ))?;
        if definitions.len() != sources.len()
            || published.len() != sources.len()
            || node.output.columns.len() != sources.len()
        {
            return Err((FragmentCompileError::Invalid(
                "join selection width differs from its physical output",
            ))
            .into());
        }
        let local = ProgramNodeId::new(
            join.index()
                .checked_add(1)
                .ok_or(CompileControlError::ResourceExhausted)?,
        );
        let mut types = Vec::new();
        reserve_vec(&mut types, sources.len(), work)?;
        for &canonical_ordinal in sources {
            types.push(planned.result_types[canonical_ordinal as usize].clone());
            work.step()?;
        }
        let layout = named_layout_with_creation(
            package, node, local, &types, published, true, work, creation,
        )?;
        layout_role_channels(
            local,
            ProgramChannelLayoutRole::NodeOutput,
            types,
            &mut channels,
            work,
        )?;
        nodes.push(ProgramNode::new_local(
            local,
            vec![source],
            ProgramNodeKind::Project {
                input: join,
                is_subordinate: true,
                validate_final_result_input: false,
                exprs: definitions.to_vec(),
                expr_slot_ids: published.to_vec(),
                expr_slot_schemas: None,
                output_indices: None,
            },
            layout,
        ));
        operators.push(LocalOperatorProvenance {
            id: LocalOperatorId::new(
                u32::try_from(local.index()).map_err(|_| CompileControlError::ResourceExhausted)?,
            ),
            lowered_nodes: Box::from([local]),
            sources: Box::from([source]),
            origin: LocalOperatorOrigin::Split { piece: 1 },
            cost_owner: owner,
            metrics,
        });
    } else if published != planned.result_slots.as_ref() {
        return Err((FragmentCompileError::Invalid(
            "join publishes slots other than its planned output",
        ))
        .into());
    }
    Ok(LoweredJoin {
        nodes,
        channels,
        operators,
    })
}
