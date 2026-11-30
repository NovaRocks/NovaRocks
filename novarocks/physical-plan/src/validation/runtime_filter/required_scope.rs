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
use novarocks_type_contract::JoinKeyMatch;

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

use super::{
    RuntimeFilterLineageIndexes, SemanticTraceWorkBudget, ValidationContext, ValidationError,
    node_has_exact_parent,
};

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

fn endpoints(filter: &RuntimeFilter) -> Option<(&RuntimeFilterProducer, &RuntimeFilterConsumer)> {
    let [producer] = filter.producers.as_ref() else {
        return None;
    };
    let [consumer] = filter.consumers.as_ref() else {
        return None;
    };
    (producer.target == RuntimeFilterProducerTarget::JoinBuildPresence
        && consumer.target
            == (RuntimeFilterConsumerTarget::RequiredScopeScan {
                producer: producer.witness,
            }))
    .then_some((producer, consumer))
}

fn exact_all_of(coverage: &RuntimeFilterCoverage, witness: RuntimeFilterWitnessId) -> bool {
    matches!(coverage.nodes.as_ref(), [RuntimeFilterCoverageNode::Witness(id), RuntimeFilterCoverageNode::AllOf { children }]
        if *id == witness && children.as_ref() == [0] && coverage.root == 1)
}

pub(super) fn validate_matrix(filter: &RuntimeFilter, path: &str, errors: &mut ValidationContext) {
    let valid = endpoints(filter).is_some_and(|(producer, consumer)| {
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
            && consumer.endpoint.values.is_empty()
            && consumer.apply_point == RuntimeFilterApplyPoint::ScanSource
            && consumer.activation == RuntimeFilterConsumerActivation::BlockingSnapshot
            && consumer.capabilities.as_ref()
                == [
                    RuntimeFilterArtifactCapability::Membership,
                    RuntimeFilterArtifactCapability::EmptyDomain,
                ]
    });
    if !valid {
        errors.push(ValidationError::new(path, "required scope needs one fieldless Boolean presence producer and one mandatory scan with identical complete AllOf coverage"));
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
    {
        return None;
    }
    matches!(&node.kind, NodeKind::HashJoin {
        kind: JoinKind::LeftSemi,
        build_side: JoinSide::Right,
        distribution: JoinDistribution::Singleton,
        condition: HashJoinCondition::Ordinary {keys, residual: None},
        ..
    } if !keys.is_empty() && keys.iter().all(|key| key.null_safe && key.match_relation == JoinKeyMatch::Grouping))
        .then_some(node)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProbeEnd {
    Scan(NodeId),
    Exchange { edge: EdgeId, node: NodeId },
}

#[derive(Clone, Copy)]
enum ProofError {
    Invalid,
    Exhausted,
}

type Proof<T> = Result<T, ProofError>;

/// Replay the physically live probe chain. A repeated local edge, a second
/// parent, a branch, or any independently emitted output forfeits exclusivity.
fn probe_end(
    fragment: &Fragment,
    start: NodeId,
    parent: Option<NodeId>,
    indexes: &mut RuntimeFilterLineageIndexes,
    budget: &mut SemanticTraceWorkBudget,
) -> Proof<ProbeEnd> {
    let mut current = start;
    let mut parent = parent;
    let mut visited = BTreeSet::new();
    if !indexes.parents.contains_key(&fragment.id()) && !budget.charge(fragment.nodes().len()) {
        return Err(ProofError::Exhausted);
    }
    loop {
        if !budget.charge(1) {
            return Err(ProofError::Exhausted);
        }
        if !visited.insert(current)
            || match parent {
                Some(parent) => {
                    current == fragment.root()
                        || !node_has_exact_parent(&mut indexes.parents, fragment, current, parent)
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
                return Ok(ProbeEnd::Scan(current));
            }
            (NodeKind::ExchangeSource { edge, .. }, []) => {
                return Ok(ProbeEnd::Exchange {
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
            ) => {
                parent = Some(current);
                current = *input;
            }
            _ => return Err(ProofError::Invalid),
        }
    }
}

fn producer_end(
    fragment: &Fragment,
    producer: &RuntimeFilterProducer,
    indexes: &mut RuntimeFilterLineageIndexes,
    budget: &mut SemanticTraceWorkBudget,
) -> Proof<ProbeEnd> {
    let join = exact_build_owner(fragment, producer).ok_or(ProofError::Invalid)?;
    probe_end(fragment, join.inputs[0], Some(join.id), indexes, budget)
}

fn source_scan(
    fragment: &Fragment,
    consumer: &RuntimeFilterConsumer,
    indexes: &mut RuntimeFilterLineageIndexes,
    budget: &mut SemanticTraceWorkBudget,
) -> Proof<()> {
    if !fragment.summaries().is_empty()
        || probe_end(fragment, fragment.root(), None, indexes, budget)?
            != ProbeEnd::Scan(consumer.endpoint.node)
    {
        return Err(ProofError::Invalid);
    }
    Ok(())
}

fn record(result: Proof<()>, path: &str, errors: &mut ValidationContext) {
    match result {
        Ok(()) => {}
        Err(ProofError::Exhausted) => errors.push(ValidationError::resource_limit(path, "required scope probe lineage exceeds the semantic trace work budget")),
        Err(ProofError::Invalid) => errors.push(ValidationError::new(path, "required scope scan lacks an exclusive probe chain from its exact complete LeftSemi build")),
    }
}

pub(crate) fn validate_plan(
    plan: &PhysicalPlan,
    filter: &RuntimeFilter,
    scans: &mut BTreeSet<(FragmentId, NodeId)>,
    indexes: &mut RuntimeFilterLineageIndexes,
    budget: &mut SemanticTraceWorkBudget,
    path: &str,
    errors: &mut ValidationContext,
) {
    let Some((producer, consumer)) = endpoints(filter) else {
        return;
    };
    let result = (|| {
        let probe = plan
            .fragments()
            .get(&producer.endpoint.fragment)
            .ok_or(ProofError::Invalid)?;
        let source = plan
            .fragments()
            .get(&consumer.endpoint.fragment)
            .ok_or(ProofError::Invalid)?;
        let end = producer_end(probe, producer, indexes, budget)?;
        if source.id() == probe.id() {
            return (end == ProbeEnd::Scan(consumer.endpoint.node))
                .then_some(())
                .ok_or(ProofError::Invalid);
        }
        let ProbeEnd::Exchange { edge, node } = end else {
            return Err(ProofError::Invalid);
        };
        let cut = plan.edges().get(&edge).ok_or(ProofError::Invalid)?;
        if cut.kind != EdgeKind::Stream
            || cut.source.fragment != source.id()
            || cut.source.port != FragmentOutputPort::Root
            || cut.destination.fragment != probe.id()
            || cut.destination.node != node
            || !matches!(source.sink(), FragmentSink::Stream { edge: original } if *original == edge)
        {
            return Err(ProofError::Invalid);
        }
        source_scan(source, consumer, indexes, budget)
    })();
    record(result, path, errors);
    if !scans.insert((consumer.endpoint.fragment, consumer.endpoint.node)) {
        errors.push(ValidationError::new(
            path,
            "required scope scan belongs to more than one gate",
        ));
    }
}

pub(crate) fn validate_local(
    fragment: &Fragment,
    filter: &RuntimeFilter,
    inbound: &BTreeMap<EdgeId, &InboundFragmentCut>,
    outbound: &BTreeMap<EdgeId, &OutboundFragmentCut>,
    indexes: &mut RuntimeFilterLineageIndexes,
    budget: &mut SemanticTraceWorkBudget,
    path: &str,
    errors: &mut ValidationContext,
) {
    let Some((producer, consumer)) = endpoints(filter) else {
        return;
    };
    let result = (|| {
        if fragment.id() == producer.endpoint.fragment {
            let end = producer_end(fragment, producer, indexes, budget)?;
            if fragment.id() == consumer.endpoint.fragment {
                return (end == ProbeEnd::Scan(consumer.endpoint.node))
                    .then_some(())
                    .ok_or(ProofError::Invalid);
            }
            let ProbeEnd::Exchange { edge, node } = end else {
                return Err(ProofError::Invalid);
            };
            return inbound
                .get(&edge)
                .filter(|cut| {
                    cut.kind == EdgeKind::Stream
                        && cut.source_port == FragmentOutputPort::Root
                        && cut.source_fragment == consumer.endpoint.fragment
                        && cut.destination_node == node
                })
                .map(|_| ())
                .ok_or(ProofError::Invalid);
        }
        if fragment.id() == consumer.endpoint.fragment {
            let FragmentSink::Stream { edge } = *fragment.sink() else {
                return Err(ProofError::Invalid);
            };
            let cut = outbound.get(&edge).ok_or(ProofError::Invalid)?;
            if cut.kind != EdgeKind::Stream
                || cut.source_port != FragmentOutputPort::Root
                || cut.destination_fragment != producer.endpoint.fragment
            {
                return Err(ProofError::Invalid);
            }
            return source_scan(fragment, consumer, indexes, budget);
        }
        Ok(())
    })();
    record(result, path, errors);
}
