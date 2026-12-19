// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Author the required presence channel from one replayed build and its exact scan roster.

use super::*;
use crate::planner::physical::required_repair_scope::ValidatedRepairScope;

type NodeAddress = (FragmentId, NodeId);

pub(super) struct RequiredRepairEmission<'p> {
    proof: ValidatedRepairScope<'p>,
    join: Option<NodeAddress>,
    scans: BTreeMap<usize, NodeAddress>,
    scan_by_occurrence: BTreeMap<ConnectorReadOccurrenceId, usize>,
    scan_by_node: BTreeMap<usize, usize>,
    filter: Option<RuntimeFilterId>,
}

impl<'p> RequiredRepairEmission<'p> {
    pub(super) fn new(proof: ValidatedRepairScope<'p>) -> Self {
        let mut scan_by_occurrence = BTreeMap::new();
        let mut scan_by_node = BTreeMap::new();
        for (ordinal, scan) in proof.scans.iter().enumerate() {
            scan_by_occurrence.insert(scan.scan_occurrence, ordinal);
            scan_by_node.insert(std::ptr::from_ref(scan.scan).addr(), ordinal);
        }
        Self {
            proof,
            join: None,
            scans: BTreeMap::new(),
            scan_by_occurrence,
            scan_by_node,
            filter: None,
        }
    }

    pub(super) fn owns_cte_input(&self, kind: &PhysicalPlanKind) -> bool {
        match kind {
            PhysicalPlanKind::CTEAnchor(anchor) => anchor.cte_id == self.proof.cte,
            PhysicalPlanKind::CTEConsume(consume) => consume.cte_id == self.proof.cte,
            _ => false,
        }
    }

    pub(super) fn visit_join(
        &mut self,
        physical: &PhysicalPlanNode,
        address: NodeAddress,
    ) -> Result<bool, ContractLoweringError> {
        if !std::ptr::eq(physical, self.proof.join) {
            return Ok(false);
        }
        if self.join.replace(address).is_some() {
            return Err(invalid_write(
                "Required scope join was lowered more than once".into(),
            ));
        }
        Ok(true)
    }

    pub(super) fn visit_scan(
        &mut self,
        physical: &PhysicalPlanNode,
        occurrence: ConnectorReadOccurrenceId,
        address: NodeAddress,
    ) -> Result<(), ContractLoweringError> {
        let selected = self.scan_by_node.get(&std::ptr::from_ref(physical).addr());
        if selected != self.scan_by_occurrence.get(&occurrence) {
            return Err(invalid_write(
                "Required scope To read identity changed during lowering".into(),
            ));
        }
        if let Some(&ordinal) = selected
            && self.scans.insert(ordinal, address).is_some()
        {
            return Err(invalid_write(
                "Required scope scan was lowered more than once".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn attach(
        &mut self,
        id: RuntimeFilterId,
        attachments: &mut BTreeSet<(FragmentId, RuntimeFilterId)>,
    ) -> Result<(), ContractLoweringError> {
        if self.filter.is_some() {
            return Err(invalid_write(
                "Required scope already has a physical channel".into(),
            ));
        }
        let (join, scans) = self.addresses()?;
        attachments.insert((join.0, id));
        attachments.extend(scans.values().map(|(fragment, _)| (*fragment, id)));
        self.filter = Some(id);
        Ok(())
    }

    fn addresses(
        &self,
    ) -> Result<(NodeAddress, &BTreeMap<usize, NodeAddress>), ContractLoweringError> {
        let join = self
            .join
            .ok_or_else(|| invalid_write("Required scope failed to emit its exact join".into()))?;
        let count = self.proof.scans.len();
        if count == 0
            || self.scan_by_occurrence.len() != count
            || self.scan_by_node.len() != count
            || self.scans.len() != count
            || self.scans.values().collect::<BTreeSet<_>>().len() != count
        {
            return Err(invalid_write(
                "Required scope failed to emit every distinct To scan".into(),
            ));
        }
        Ok((join, &self.scans))
    }

    pub(super) fn materialize(
        &self,
        fragments: &BTreeMap<FragmentId, Fragment>,
    ) -> Result<RuntimeFilter, ContractLoweringError> {
        let ((join_fragment, join_node), scans) = self.addresses()?;
        let id = self
            .filter
            .ok_or_else(|| invalid_write("Required scope has no attached channel".into()))?;
        let producer = fragments
            .get(&join_fragment)
            .ok_or_else(|| invalid_write("Required scope join fragment is absent".into()))?;
        let join = producer
            .nodes()
            .get(&join_node)
            .ok_or_else(|| invalid_write("Required scope join node is absent".into()))?;
        let [_, build] = join.inputs.as_ref() else {
            return Err(invalid_write("Required scope lost its right input".into()));
        };
        let build_edges = subtree_inbound_edges(producer, *build);
        let non_build_edges = fragment_inbound_edges(producer)
            .difference(&build_edges)
            .copied()
            .collect();
        let witness = RuntimeFilterWitnessId::new(id.get());
        let coverage = all_of_runtime_filter_witness(witness);
        Ok(RuntimeFilter {
            id,
            kind: RuntimeFilterKind::InList,
            domain: RuntimeFilterDomain::Membership {
                ty: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
                null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
            },
            lifecycle: RuntimeFilterLifecycle::CompleteOnce,
            reduction: RuntimeFilterReduction::SetUnion,
            availability_coverage: coverage.clone(),
            terminal_coverage: coverage,
            equality_witnesses: Box::default(),
            producers: Box::new([RuntimeFilterProducer {
                witness,
                endpoint: RuntimeFilterEndpoint {
                    fragment: join_fragment,
                    node: join_node,
                    values: Box::default(),
                },
                apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                    input_ordinal: 1,
                },
                contribution_kinds: Box::new([
                    RuntimeFilterContributionKind::ValueDomainDelta,
                    RuntimeFilterContributionKind::ProducerClosed,
                ]),
                completion: RuntimeFilterCompletion::ProducerClosed,
                progress: RuntimeFilterProducerProgress {
                    build_edges: build_edges.into_iter().collect(),
                    non_build_edges,
                },
                target: RuntimeFilterProducerTarget::JoinBuildPresence,
            }]),
            consumers: scans
                .values()
                .map(|&(scan_fragment, scan_node)| RuntimeFilterConsumer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: scan_fragment,
                        node: scan_node,
                        values: Box::default(),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
                    capabilities: Box::new([
                        RuntimeFilterArtifactCapability::Membership,
                        RuntimeFilterArtifactCapability::EmptyDomain,
                    ]),
                    activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
                    target: RuntimeFilterConsumerTarget::RequiredScopeScan { producer: witness },
                })
                .collect(),
            policy: RuntimeFilterPolicy {
                max_contribution_bytes: 1024,
                max_artifact_bytes: crate::planner::distributed::RUNTIME_FILTER_ARTIFACT_BYTES,
                deadline_ms: 30_000,
                max_retries: 3,
            },
        })
    }
}
