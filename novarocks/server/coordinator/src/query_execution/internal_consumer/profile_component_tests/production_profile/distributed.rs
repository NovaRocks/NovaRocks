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

//! Explicit empty component program; no SQL/BE execution capability is claimed.
//! Its original frozen Spread leaf is scheduled by the production owner.

pub(super) fn description(
    carrier: &crate::query_execution::package_freeze::CompiledPackageCarrier,
) -> (
    novarocks_query::preparation::FrozenExecutionDescription,
    novarocks_query::api::PlanSeal,
    crate::query_execution::physical_encoding::EncodedCompletedPlan,
) {
    use novarocks_physical_plan as p;
    use novarocks_query::preparation::{
        CompletedPhysicalPlanCandidate, CompletedPlanWithAccess, ExecutionResourceRequirements,
        FrozenCostEstimate, FrozenEstimateUnknownReason, FrozenExecutionDescription,
        OutputContract, ReadAccessSink,
    };
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let version = p::PlanVersionId::try_new([0xa4; 16]).unwrap();
    let mut plan = p::PlanBuilder::new(version);
    let edge = plan.reserve_edge_id().unwrap();
    let leaf_id = p::FragmentId::new(1);
    let root_id = p::FragmentId::new(2);
    let dop = p::PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    let mut leaf = p::FragmentBuilder::new(leaf_id);
    let values = leaf.reserve_node_id().unwrap();
    // An empty Read still declares its actual output value. No expression
    // or row is invented to supply that declaration.
    let value_type = p::ValueType::new(arrow::datatypes::DataType::Int64, false);
    let sent_value = leaf
        .add_value(
            value_type.clone(),
            p::ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    leaf.add_values(values, Box::default(), Box::from([sent_value]))
        .unwrap();
    let leaf = leaf
        .finish_definition(
            values,
            p::FragmentSink::Stream { edge },
            dop,
            p::StagePlacementPolicy::Spread {
                max_instances: None,
            },
        )
        .unwrap();
    let mut root = p::FragmentBuilder::new(root_id);
    let receiving = root.reserve_node_id().unwrap();
    let received_value = root
        .add_value(
            value_type.clone(),
            p::ValueOrigin::ExchangeImport {
                edge,
                source_value: sent_value,
            },
        )
        .unwrap();
    root.add_exchange_source(
        receiving,
        edge,
        Box::from([(sent_value, received_value)]),
        Box::from([received_value]),
        p::Distribution::Singleton,
        p::RowMultiplicity::SingleCopy,
    )
    .unwrap();
    let root = root
        .finish_definition(
            receiving,
            p::FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            ))),
            dop,
            p::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    plan.add_fragment(leaf).unwrap();
    plan.add_fragment(root).unwrap();
    plan.add_edge(p::Edge {
        id: edge,
        role: p::OutputRole::Relational,
        delivery: p::DeliveryRequirement::DemandDriven,
        kind: p::EdgeKind::Stream,
        source: p::EdgeSource {
            fragment: leaf_id,
            port: p::FragmentOutputPort::Root,
            projection: Box::from([sent_value]),
        },
        destination: p::EdgeDestination {
            fragment: root_id,
            node: receiving,
            receive_mapping: Box::from([(sent_value, received_value)]),
        },
        partitioning: p::EdgePartitioning {
            source: p::Distribution::Singleton,
            source_multiplicity: p::RowMultiplicity::SingleCopy,
            destination: p::Distribution::Singleton,
            destination_multiplicity: p::RowMultiplicity::SingleCopy,
            routing_only: Box::new([]),
        },
    })
    .unwrap();
    plan.set_result_port(p::ResultPort {
        fragment: root_id,
        output: p::OutputPort {
            node: receiving,
            columns: Box::from([received_value]),
        },
        fields: Box::from([p::ResultField {
            domain: p::ResultValueDomain::Plain,
            name: "empty_value".into(),
            alias: None,
            value: received_value,
            ty: value_type,
        }]),
    })
    .unwrap();
    let candidate =
        CompletedPhysicalPlanCandidate::for_program(plan.finish().unwrap(), &control).unwrap();
    let kind = novarocks_query::api::QueryExecutionKind::Read;
    let output = OutputContract::from_completed_candidate(kind, &candidate).unwrap();
    let description = FrozenExecutionDescription::for_completed_plan(
        kind,
        candidate.clone(),
        Vec::new(),
        output,
        novarocks_coordination_types::ExecutionEffect::None,
        novarocks_coordination_types::RecoveryMode::NoRecovery,
        Vec::new(),
        FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
        ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
    )
    .unwrap()
    .into_internal_computation()
    .unwrap();
    // An empty original sidecar is exact: this program declares no scan.
    let access =
        ReadAccessSink::<crate::query_execution::provider_read_facts::FrozenProviderRead>::new()
            .try_into_access()
            .unwrap_or_else(|(error, _)| panic!("empty component access: {error}"));
    let paired = CompletedPlanWithAccess::try_pair(candidate, access)
        .unwrap_or_else(|(error, _)| panic!("pair the original empty component: {error}"));
    let encoded =
        crate::query_execution::physical_encoding::encode_empty_values_exchange_program_for_test(
            paired, carrier, &control,
        )
        .unwrap();
    let seal = novarocks_query::api::PlanSeal::Version(version);
    assert!(description.matches_plan_seal(seal));
    (description, seal, encoded)
}
use super::*;

pub(super) async fn complete(
    original: &mut OriginalProfileRun,
    probe: &Arc<OriginalInstallProbe>,
    metadata: &Arc<MetadataIoAdmission>,
    first: &Arc<crate::query_execution::backend_execution_adapter::original_install_fixture::OriginalInstallRow>,
    descriptors: &[WorkerProcessDescriptor],
) {
    assert_eq!(first.participations.len(), descriptors.len());
    let root_peer = descriptors
        .iter()
        .position(|descriptor| descriptor.process_id() == first.root.worker_process_id())
        .unwrap();
    for (index, peer) in original.peers.iter().enumerate() {
        let descriptor = &descriptors[index];
        let local_tasks = first
            .tasks
            .iter()
            .copied()
            .filter(|task| task.worker_process_id() == descriptor.process_id())
            .collect::<Vec<_>>();
        assert!(!local_tasks.is_empty());
        if index == root_peer {
            configure_original_peer(peer, first.root, &local_tasks);
            peer.defer_single_root_terminal().unwrap();
        } else {
            let participation = first
                .participations
                .iter()
                .copied()
                .find(|part| part.worker_process_id() == descriptor.process_id())
                .unwrap();
            peer.enable_original_participation_lifecycle(descriptor, participation, &local_tasks)
                .unwrap();
            for task in local_tasks {
                peer.enable_original_final_task_info(task, Vec::new(), false)
                    .unwrap();
            }
        }
    }
    let credentials = first.credentials.upgrade().unwrap();
    first.release();
    let peers = &original.peers;
    let original_statuses = drive(
        "original Creates and leaf Finished before Root terminal",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        false,
        async {
            loop {
                let statuses = peers
                    .iter()
                    .flat_map(Loopback::original_created_task_statuses)
                    .collect::<Vec<_>>();
                if statuses.len() == first.tasks.len()
                    && statuses.iter().all(|status| {
                        first.tasks.contains(&status.identity())
                            && status.state()
                                == if status.identity() == first.root {
                                    novarocks_execution_types::TaskState::Running
                                } else {
                                    novarocks_execution_types::TaskState::Finished
                                }
                    })
                {
                    break statuses;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert_eq!(original_statuses.len(), first.tasks.len());
    original.peers[root_peer]
        .publish_single_root_terminal(None)
        .unwrap();
    let ready_future = original.start.ready.take().unwrap();
    original.receiving = Some(
        drive(
            "original computation Ready",
            Some(probe),
            None,
            &mut original.bootstrap,
            metadata,
            false,
            ready_future,
        )
        .await
        .unwrap(),
    );
    let receiving = original.receiving.as_mut().unwrap();
    let token = *receiving
        .ready_token()
        .expect("SAME production Relay/Internal consumer accepted the original result");
    original.ready = Some(original.output.as_mut().unwrap().take_ready(token).unwrap());
    assert!(original.output.as_mut().unwrap().take_ready(token).is_err());
    let received = original.ready.as_mut().unwrap();
    assert_eq!(token.activation(), first.activation);
    assert_eq!(token.root(), first.root);
    assert_eq!(
        token.diagnostic_deadline(),
        token.cut().saturating_add(Duration::from_secs(1))
    );
    assert_eq!(
        token.convergence_deadline(),
        token.cut().saturating_add(Duration::from_secs(5))
    );
    assert_eq!(received.output_rows(), 0);
    assert_eq!(received.expected_tasks(), first.tasks.as_slice());
    assert!(Arc::ptr_eq(
        received.original_credentials().unwrap(),
        &credentials
    ));
    let snapshot = drive(
        "original immutable diagnostics",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        false,
        received.wait_diagnostics(),
    )
    .await
    .unwrap();
    assert!(snapshot.complete());
    assert_eq!(snapshot.ready, token);
    assert_eq!(snapshot.tasks.len(), first.tasks.len());
    assert!(
        snapshot
            .tasks
            .iter()
            .all(|(task, info)| first.tasks.contains(task)
                && matches!(info, ProfileTaskDiagnostic::Available(_)))
    );
    let actual_reads = original
        .peers
        .iter()
        .flat_map(Loopback::original_final_task_info_reads)
        .collect::<Vec<_>>();
    assert_eq!(actual_reads.len(), first.tasks.len());
    assert_eq!(
        actual_reads
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        first.tasks.iter().copied().collect()
    );
    let mut exit = receiving
        .take_exit_observer()
        .or_else(|| original.start.exit.take())
        .unwrap();
    drop(original.ready.take());
    drop(original.receiving.take());
    drop(original.output.take());
    drop(credentials);
    let receipt = drive(
        "same logical actual exit receipt",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        true,
        std::future::poll_fn(|cx| exit.poll_exit(cx)),
    )
    .await
    .unwrap();
    assert!(first.actual_exit_observed());
    assert!(
        original.peers[root_peer].single_root_release_observed()
            && first.participations.iter().all(|part| {
                let index = descriptors
                    .iter()
                    .position(|descriptor| descriptor.process_id() == part.worker_process_id())
                    .unwrap();
                index == root_peer
                    || original.peers[index].original_participation_release_observed(*part)
            })
    );
    assert!(probe.candidate(1).is_none() && probe.row(1).is_none());
    assert!(!receipt.view().role_failed());
    assert!(matches!(
        receipt.view().runtime_actor_result(),
        Some(novarocks_query::api::logical_runtime::LogicalExit::Completed)
    ));
}

#[tokio::test]
async fn two_participants_publish_original_diagnostics_once_and_release_both_peers() {
    run_original(Scenario::Distributed).await;
}
