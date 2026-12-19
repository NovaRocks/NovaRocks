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

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, JoinKeyMatch};

use crate::{
    EdgeId, EdgeKind, Fragment, FragmentId, FragmentOutputPort, FragmentSink, HashJoinCondition,
    InboundFragmentCut, JoinDistribution, JoinKind, JoinSide, NodeId, NodeKind,
    OutboundFragmentCut, PhysicalNode, PhysicalPlan, RuntimeFilter, RuntimeFilterApplyPoint,
    RuntimeFilterArtifactCapability, RuntimeFilterCompletion, RuntimeFilterConsumer,
    RuntimeFilterConsumerActivation, RuntimeFilterConsumerTarget, RuntimeFilterContributionKind,
    RuntimeFilterCoverage, RuntimeFilterCoverageNode, RuntimeFilterDomain, RuntimeFilterKind,
    RuntimeFilterLifecycle, RuntimeFilterNullSemantics, RuntimeFilterProducer,
    RuntimeFilterProducerTarget, RuntimeFilterReduction, RuntimeFilterWitnessId,
    StagePlacementPolicy, ValueType,
};

use super::{RuntimeFilterIndexes, ValidationContext, ValidationError, node_has_exact_parent};

pub(super) fn mentions_required_scope(filter: &RuntimeFilter) -> bool {
    filter
        .producers
        .iter()
        .any(|producer| producer.target == RuntimeFilterProducerTarget::JoinBuildPresence)
        || filter.consumers.iter().any(|consumer| {
            matches!(
                consumer.target,
                RuntimeFilterConsumerTarget::RequiredScopeScan { .. }
            )
        })
}

fn endpoints(filter: &RuntimeFilter) -> Option<(&RuntimeFilterProducer, &[RuntimeFilterConsumer])> {
    let [producer] = filter.producers.as_ref() else {
        return None;
    };
    (producer.target == RuntimeFilterProducerTarget::JoinBuildPresence
        && !filter.consumers.is_empty())
    .then_some((producer, filter.consumers.as_ref()))
}

fn exact_consumer(consumer: &RuntimeFilterConsumer, witness: RuntimeFilterWitnessId) -> bool {
    consumer.target == (RuntimeFilterConsumerTarget::RequiredScopeScan { producer: witness })
        && consumer.endpoint.values.is_empty()
        && consumer.apply_point == RuntimeFilterApplyPoint::ScanSource
        && consumer.activation == RuntimeFilterConsumerActivation::BlockingSnapshot
        && consumer.capabilities.as_ref()
            == [
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]
}

fn exact_all_of(coverage: &RuntimeFilterCoverage, witness: RuntimeFilterWitnessId) -> bool {
    matches!(coverage.nodes.as_ref(), [RuntimeFilterCoverageNode::Witness(id), RuntimeFilterCoverageNode::AllOf { children }]
        if *id == witness && children.as_ref() == [0] && coverage.root == 1)
}

pub(super) fn validate_matrix(filter: &RuntimeFilter, path: &str, errors: &mut ValidationContext) {
    let valid = endpoints(filter).is_some_and(|(producer, consumers)| {
        filter.kind == RuntimeFilterKind::InList
            && filter.domain
                == (RuntimeFilterDomain::Membership {
                    ty: ValueType::new(DataType::Boolean, false),
                    null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
                })
            && filter.lifecycle == RuntimeFilterLifecycle::CompleteOnce
            && filter.reduction == RuntimeFilterReduction::SetUnion
            && filter.equality_witnesses.is_empty()
            && exact_all_of(&filter.availability_coverage, producer.witness)
            && exact_all_of(&filter.terminal_coverage, producer.witness)
            && producer.endpoint.values.is_empty()
            && producer.apply_point == (RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 })
            && producer.completion == RuntimeFilterCompletion::ProducerClosed
            && producer.contribution_kinds.as_ref()
                == [
                    RuntimeFilterContributionKind::ValueDomainDelta,
                    RuntimeFilterContributionKind::ProducerClosed,
                ]
            && consumers
                .iter()
                .all(|consumer| exact_consumer(consumer, producer.witness))
    });
    if !valid {
        errors.push(ValidationError::new(path, "required scope needs one fieldless Boolean presence producer and mandatory scans with identical complete AllOf coverage"));
    }
}

pub(super) fn exact_build_owner<'a>(
    fragment: &'a Fragment,
    producer: &RuntimeFilterProducer,
) -> Option<&'a PhysicalNode> {
    let node = fragment.nodes().get(&producer.endpoint.node)?;
    if producer.endpoint.fragment != fragment.id()
        || *fragment.stage_placement() != StagePlacementPolicy::Singleton
        || node.inputs.len() != 2
        || node.inputs[0] == node.inputs[1]
    {
        return None;
    }
    matches!(&node.kind, NodeKind::HashJoin {
        kind: JoinKind::LeftSemi,
        build_side: JoinSide::Right,
        distribution: JoinDistribution::Singleton,
        condition: HashJoinCondition::Ordinary {keys, residual: None},
        ..
    } if !keys.is_empty())
    .then_some(node)
}

fn checked_build<'a>(
    fragment: &'a Fragment,
    producer: &RuntimeFilterProducer,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<&'a PhysicalNode>, CompileControlError> {
    let Some(join) = exact_build_owner(fragment, producer) else {
        return Ok(None);
    };
    let NodeKind::HashJoin { condition, .. } = &join.kind else {
        return Ok(None);
    };
    for key in condition.keys() {
        work.step()?;
        if !key.null_safe || key.match_relation != JoinKeyMatch::Grouping {
            return Ok(None);
        }
    }
    Ok(Some(join))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProbeEnd {
    Scan(NodeId),
    Exchange { edge: EdgeId, node: NodeId },
}

enum ProofError {
    Invalid,
    Control(CompileControlError),
}

impl From<CompileControlError> for ProofError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

type Proof<T> = Result<T, ProofError>;

/// Visit the exclusive probe subtree inside one fragment. Every input must
/// belong only to its recorded parent. Adjacent exchange cuts are proved by
/// the caller before the remote scan can be named as a leaf.
fn probe_ends(
    fragment: &Fragment,
    start: NodeId,
    parent: Option<NodeId>,
    indexes: &mut RuntimeFilterIndexes,
    work: &mut CompileCheckpoints<'_>,
) -> Proof<Vec<ProbeEnd>> {
    let mut summary_authors = BTreeSet::new();
    for summary in fragment.summaries() {
        work.step()?;
        if let crate::SummaryAuthor::Node(node) = summary.author {
            summary_authors.insert(node);
        }
    }
    let mut pending = vec![(start, parent)];
    let mut visited = BTreeSet::new();
    let mut leaves = Vec::new();
    while let Some((current, parent)) = pending.pop() {
        work.step()?;
        if !visited.insert(current)
            || summary_authors.contains(&current)
            || match parent {
                Some(parent) => {
                    current == fragment.root()
                        || !node_has_exact_parent(
                            &mut indexes.parents,
                            fragment,
                            current,
                            parent,
                            work,
                        )?
                }
                None => current != fragment.root(),
            }
        {
            return Err(ProofError::Invalid);
        }
        let node = fragment.nodes().get(&current).ok_or(ProofError::Invalid)?;
        match (&node.kind, node.inputs.as_ref()) {
            (NodeKind::Scan { relation, .. }, [])
                if matches!(relation.as_ref(), crate::Relation::Data(_)) =>
            {
                leaves.push(ProbeEnd::Scan(current));
            }
            (NodeKind::ExchangeSource { edge, .. }, []) => {
                leaves.push(ProbeEnd::Exchange {
                    edge: *edge,
                    node: current,
                });
            }
            (
                NodeKind::Filter { .. }
                | NodeKind::Project { .. }
                | NodeKind::Sort { .. }
                | NodeKind::PersistentGroupingHash { .. },
                [input],
            ) => pending.push((*input, Some(current))),
            (
                NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    condition: HashJoinCondition::Ordinary { .. },
                    null_extended,
                    ..
                }
                | NodeKind::NestLoopJoin {
                    kind: JoinKind::Inner,
                    null_extended,
                    ..
                }
                | NodeKind::NestLoopJoin {
                    kind: JoinKind::Cross,
                    predicate: None,
                    null_extended,
                    ..
                },
                [left, right],
            ) if null_extended.is_empty() => {
                pending.push((*right, Some(current)));
                pending.push((*left, Some(current)));
            }
            _ => return Err(ProofError::Invalid),
        }
    }
    Ok(leaves)
}

struct AdjacentScan {
    fragment: FragmentId,
    node: NodeId,
    edge: EdgeId,
}

fn probe_coverage(
    fragment: &Fragment,
    producer: &RuntimeFilterProducer,
    consumers: &[RuntimeFilterConsumer],
    indexes: &mut RuntimeFilterIndexes,
    work: &mut CompileCheckpoints<'_>,
    mut stream_source: impl FnMut(EdgeId, NodeId) -> Option<FragmentId>,
) -> Proof<Vec<AdjacentScan>> {
    let join = checked_build(fragment, producer, work)?.ok_or(ProofError::Invalid)?;
    let mut local = BTreeSet::new();
    let mut remote = BTreeMap::new();
    for consumer in consumers {
        work.step()?;
        let endpoint = &consumer.endpoint;
        let unique = if endpoint.fragment == fragment.id() {
            local.insert(endpoint.node)
        } else {
            remote.insert(endpoint.fragment, endpoint.node).is_none()
        };
        if !unique {
            return Err(ProofError::Invalid);
        }
    }
    let leaves = probe_ends(fragment, join.inputs[0], Some(join.id), indexes, work)?;
    let mut adjacent = Vec::new();
    for leaf in leaves {
        work.step()?;
        match leaf {
            ProbeEnd::Scan(node) => {
                if !local.remove(&node) {
                    return Err(ProofError::Invalid);
                }
            }
            ProbeEnd::Exchange { edge, node } => {
                let fragment = stream_source(edge, node).ok_or(ProofError::Invalid)?;
                let node = remote.remove(&fragment).ok_or(ProofError::Invalid)?;
                adjacent.push(AdjacentScan {
                    fragment,
                    node,
                    edge,
                });
            }
        }
    }
    if !local.is_empty() || !remote.is_empty() {
        return Err(ProofError::Invalid);
    }
    Ok(adjacent)
}

fn source_scan(
    fragment: &Fragment,
    scan: NodeId,
    indexes: &mut RuntimeFilterIndexes,
    work: &mut CompileCheckpoints<'_>,
) -> Proof<()> {
    if !fragment.summaries().is_empty()
        || probe_ends(fragment, fragment.root(), None, indexes, work)?.as_slice()
            != [ProbeEnd::Scan(scan)]
    {
        return Err(ProofError::Invalid);
    }
    Ok(())
}

pub(crate) fn validate_plan(
    plan: &PhysicalPlan,
    filter: &RuntimeFilter,
    scans: &mut BTreeSet<(FragmentId, NodeId)>,
    indexes: &mut RuntimeFilterIndexes,
    work: &mut CompileCheckpoints<'_>,
    path: &str,
    errors: &mut ValidationContext,
) -> Result<(), CompileControlError> {
    let Some((producer, consumers)) = endpoints(filter) else {
        return Ok(());
    };
    let result = (|| {
        let probe = plan
            .fragments()
            .get(&producer.endpoint.fragment)
            .ok_or(ProofError::Invalid)?;
        let adjacent = probe_coverage(probe, producer, consumers, indexes, work, |edge, node| {
            let cut = plan.edges().get(&edge)?;
            (cut.kind == EdgeKind::Stream
                && cut.source.port == FragmentOutputPort::Root
                && cut.destination.fragment == probe.id()
                && cut.destination.node == node)
                .then_some(cut.source.fragment)
        })?;
        for AdjacentScan {
            fragment,
            node,
            edge,
        } in adjacent
        {
            work.step()?;
            let source = plan.fragments().get(&fragment).ok_or(ProofError::Invalid)?;
            if !matches!(source.sink(), FragmentSink::Stream { edge: original } if *original == edge)
            {
                return Err(ProofError::Invalid);
            }
            source_scan(source, node, indexes, work)?;
        }
        Ok(())
    })();
    match result {
        Err(ProofError::Control(error)) => return Err(error),
        Err(ProofError::Invalid) => {
            errors.push(ValidationError::new(path, "required scope scans do not exactly cover the exclusive local or adjacent probe of their complete LeftSemi build"));
            return Ok(());
        }
        Ok(()) => {}
    }
    for consumer in consumers {
        work.step()?;
        if !scans.insert((consumer.endpoint.fragment, consumer.endpoint.node)) {
            errors.push(ValidationError::new(
                path,
                "required scope scan belongs to more than one gate",
            ));
            break;
        }
    }
    Ok(())
}

/// The FE selected the exclusive probe. Here the producer and scan validators
/// check each local endpoint. Only the adjacent stream remains to be checked.
pub(crate) fn validate_local(
    fragment: &Fragment,
    filter: &RuntimeFilter,
    inbound: &BTreeMap<EdgeId, &InboundFragmentCut>,
    outbound: &BTreeMap<EdgeId, &OutboundFragmentCut>,
    work: &mut CompileCheckpoints<'_>,
    path: &str,
    errors: &mut ValidationContext,
) -> Result<(), CompileControlError> {
    let Some((producer, consumers)) = endpoints(filter) else {
        return Ok(());
    };
    let invalid = || {
        ValidationError::new(
            path,
            "required scope scan must use its adjacent root stream to the presence producer",
        )
    };
    if fragment.id() != producer.endpoint.fragment {
        let FragmentSink::Stream { edge } = *fragment.sink() else {
            errors.push(invalid());
            return Ok(());
        };
        if !fragment.summaries().is_empty()
            || !outbound.get(&edge).is_some_and(|cut| {
                cut.kind == EdgeKind::Stream
                    && cut.source_port == FragmentOutputPort::Root
                    && cut.destination_fragment == producer.endpoint.fragment
                    && producer
                        .progress
                        .non_build_edges
                        .binary_search(&edge)
                        .is_ok()
            })
        {
            errors.push(invalid());
            return Ok(());
        }
        let mut local = 0usize;
        for consumer in consumers {
            work.step()?;
            if consumer.endpoint.fragment == fragment.id() {
                local += 1;
            }
        }
        if local != 1 {
            errors.push(invalid());
        }
        return Ok(());
    }
    if checked_build(fragment, producer, work)?.is_none() {
        errors.push(ValidationError::new(
            path,
            "required scope producer needs a singleton right build with null-safe grouping keys",
        ));
        return Ok(());
    }
    let mut remote = BTreeMap::new();
    for consumer in consumers {
        work.step()?;
        let source = consumer.endpoint.fragment;
        if source != fragment.id() && remote.insert(source, false).is_some() {
            errors.push(invalid());
            return Ok(());
        }
    }
    if remote.is_empty() {
        return Ok(());
    }
    let mut remaining = remote.len();
    for edge in &producer.progress.non_build_edges {
        work.step()?;
        let Some(cut) = inbound.get(edge) else {
            errors.push(invalid());
            return Ok(());
        };
        let Some(seen) = remote.get_mut(&cut.source_fragment) else {
            continue;
        };
        if *seen
            || cut.kind != EdgeKind::Stream
            || cut.source_port != FragmentOutputPort::Root
            || !matches!(fragment.nodes().get(&cut.destination_node).map(|node| &node.kind),
                Some(NodeKind::ExchangeSource { edge: input, .. }) if input == edge)
        {
            errors.push(invalid());
            return Ok(());
        }
        *seen = true;
        remaining -= 1;
    }
    if remaining != 0 {
        errors.push(invalid());
    }
    Ok(())
}
