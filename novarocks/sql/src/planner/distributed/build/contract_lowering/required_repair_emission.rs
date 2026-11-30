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

//! Author the required presence channel from two replayed physical nodes.

use super::*;
use crate::planner::physical::required_repair_scope::ValidatedRepairScope;

type NodeAddress = (FragmentId, NodeId);

pub(super) struct RequiredRepairEmission<'p> {
    proof: ValidatedRepairScope<'p>,
    join: Option<NodeAddress>,
    scan: Option<NodeAddress>,
    filter: Option<RuntimeFilterId>,
}

impl<'p> RequiredRepairEmission<'p> {
    pub(super) fn new(proof: ValidatedRepairScope<'p>) -> Self {
        Self {
            proof,
            join: None,
            scan: None,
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
        occurrence: ProviderReadOccurrenceId,
        address: NodeAddress,
    ) -> Result<(), ContractLoweringError> {
        let selected = std::ptr::eq(physical, self.proof.scan);
        if selected != (occurrence == self.proof.scan_occurrence) {
            return Err(invalid_write(
                "Required scope To read identity changed during lowering".into(),
            ));
        }
        if selected && self.scan.replace(address).is_some() {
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
        let ((join, _), (scan, _)) = self.addresses()?;
        if self.filter.replace(id).is_some() {
            return Err(invalid_write(
                "Required scope already has a physical channel".into(),
            ));
        }
        attachments.extend([(join, id), (scan, id)]);
        Ok(())
    }

    fn addresses(&self) -> Result<(NodeAddress, NodeAddress), ContractLoweringError> {
        match (self.join, self.scan) {
            (Some(join), Some(scan)) => Ok((join, scan)),
            _ => Err(invalid_write(
                "Required scope failed to emit both exact endpoints".into(),
            )),
        }
    }

    pub(super) fn materialize(
        &self,
        fragments: &BTreeMap<FragmentId, Fragment>,
    ) -> Result<RuntimeFilter, ContractLoweringError> {
        let ((join_fragment, join_node), (scan_fragment, scan_node)) = self.addresses()?;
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
                ty: novarocks_type_contract::FunctionValueType::new(DataType::Boolean, false),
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
            consumers: Box::new([RuntimeFilterConsumer {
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
            }]),
            policy: RuntimeFilterPolicy {
                max_contribution_bytes: 1024,
                max_artifact_bytes: crate::planner::distributed::RUNTIME_FILTER_ARTIFACT_BYTES,
                deadline_ms: 30_000,
                max_retries: 3,
            },
        })
    }
}
