//! Deterministic identities for original protocol assertions.
#[cfg(test)]
pub(crate) fn backend(value: u64) -> novarocks_cluster_types::WorkerProcessId {
    let raw = (7u128 << 76) | (2u128 << 62) | u128::from(value);
    novarocks_cluster_types::WorkerProcessId::try_from_bytes(raw.to_be_bytes())
        .expect("test UUIDv7")
}

#[cfg(test)]
pub(crate) fn remote(value: u32) -> crate::remote_task::RemoteTask {
    remote_with_scans(value, Box::new([]))
}

#[cfg(test)]
pub(crate) fn remote_with_scans(
    value: u32,
    split_plan_nodes: Box<[novarocks_execution_types::PlanNodeId]>,
) -> crate::remote_task::RemoteTask {
    use crate::start::{FrozenCreation, FrozenTask, FrozenTaskGraph, PayloadRef};
    use novarocks_cluster_types::CoordinatorProcessId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
    use std::{collections::BTreeMap, num::NonZeroU64};
    let execution =
        QueryExecutionId::new(QueryId::new(71, 72), AttemptId::new(1).unwrap()).unwrap();
    let stage = StageId::new(1).unwrap();
    let id = TaskId::new(value).unwrap();
    let identity = TaskIdentity::new(execution, stage, id, backend(u64::from(value)));
    let node_execution = NodeExecutionRef::new(
        execution,
        CoordinatorProcessId::try_from_bytes(backend(700).to_bytes()).unwrap(),
        identity.worker_process_id(),
    );
    let creation = FrozenCreation {
        resource: PayloadRef(NonZeroU64::new(u64::from(value)).unwrap()),
        size: crate::start::OperationSize {
            request: 256,
            reply: 256,
        },
    };
    let graph = crate::graph::TaskGraph::from_frozen(FrozenTaskGraph {
        root: identity,
        tasks: BTreeMap::from([(
            id,
            FrozenTask {
                identity,
                node_execution,
                fragment_id: 1,
                split_plan_nodes,
                creation,
            },
        )]),
        stages: BTreeMap::from([(stage, vec![identity].into_boxed_slice())]),
        edges: BTreeMap::new(),
    })
    .unwrap();
    crate::remote_task::RemoteTask::new(
        graph.task(id).unwrap(),
        creation,
        novarocks_execution_types::OperationWaitCaps::DEFAULT,
        vec![],
        &mut crate::ids::OperationIds::new(crate::ids::IdSeed::new(1, 100)),
        vec![],
    )
    .unwrap()
}

use crate::graph::TaskGraph;
use crate::start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, FrozenTaskGraph, PayloadRef};
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::descriptor::FragmentNodeId;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef, TaskIdentity,
};
use std::{collections::BTreeMap, num::NonZeroU64};
pub(crate) fn graph_with_strict_input(
    extra_leaf_on_producer: bool,
) -> (TaskGraph, AttemptActivationIdentity) {
    let (graph, activation) = frozen_graph_with_strict_input(extra_leaf_on_producer);
    (TaskGraph::from_frozen(graph).unwrap(), activation)
}

pub(crate) fn frozen_graph_with_strict_input(
    extra_leaf_on_producer: bool,
) -> (FrozenTaskGraph, AttemptActivationIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(71, 72), AttemptId::new(1).unwrap()).unwrap();
    let coordinator =
        CoordinatorProcessId::try_from_bytes(crate::test_support::backend(700).to_bytes()).unwrap();
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::new();
    let mut identities = Vec::new();
    for index in 1..=if extra_leaf_on_producer { 4 } else { 3 } {
        let id = TaskId::new(index).unwrap();
        let stage = StageId::new(index).unwrap();
        let backend = crate::test_support::backend(if index == 4 { 2 } else { u64::from(index) });
        let identity = TaskIdentity::new(execution, stage, id, backend);
        identities.push(identity);
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(execution, coordinator, backend),
                fragment_id: index,
                split_plan_nodes: Box::new([]),
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(index)).unwrap()),
                    size: crate::start::OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            },
        );
        stages.insert(stage, Box::from([identity]));
    }
    let mut edges = BTreeMap::new();
    for (n, producer, destination, delivery) in [
        (
            1,
            identities[1],
            identities[0],
            ExchangeDeliveryRequirement::DemandDriven,
        ),
        (
            2,
            identities[2],
            identities[1],
            ExchangeDeliveryRequirement::MustDrain,
        ),
    ] {
        let edge = ExchangeEdgeId::new(n).unwrap();
        edges.insert(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: producer.stage_id(),
                consumer_stage: destination.stage_id(),
                destination_node: FragmentNodeId::new(n as i32),
                delivery,
                producers: Box::from([producer]),
                destinations: Box::from([destination]),
            },
        );
    }
    let graph = FrozenTaskGraph {
        root: identities[0],
        tasks,
        stages,
        edges,
    };
    (
        graph,
        AttemptActivationIdentity::from_parts(1, execution, 1),
    )
}

pub(crate) fn execution_with_strict_input() -> crate::execution::QueryTaskExecution {
    let (graph, _) = crate::test_support::graph_with_strict_input(false);
    execution_with_graph(graph)
}
pub(crate) fn execution_with_graph(graph: TaskGraph) -> crate::execution::QueryTaskExecution {
    crate::execution::QueryTaskExecution::new(
        graph,
        novarocks_coordination_types::MonotonicInstant::ORIGIN,
        crate::ids::OperationIds::new(crate::ids::IdSeed::new(100, 1)),
        novarocks_execution_types::OperationWaitCaps::DEFAULT,
        None,
        15 * 1024 * 1024 + 5,
    )
    .unwrap()
}

/// A complete logical refusal authored before it enters the attempt core.
pub(crate) fn logical_failure(detail: &str) -> novarocks_coordination_types::ExecutionFailure {
    novarocks_coordination_types::ExecutionFailure::from_input(
        crate::port_projection::failure_input(
            novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
            detail,
            novarocks_coordination_types::ExecutionFailureSite::Coordinator,
        ),
    )
}

/// Project an actual pure failure used by a fixture, refusing missing rich facts.
pub(crate) fn passive_failure(
    failure: &crate::failure::AttemptFailure,
) -> novarocks_coordination_types::ExecutionFailure {
    crate::port_projection::project_failure(failure, &mut |_| {
        panic!("fixture must supply the original passive failure, not a HostRef")
    })
    .unwrap()
}

pub(crate) fn installed_queue(
    node: novarocks_execution_types::PlanNodeId,
    closed: bool,
) -> novarocks_execution_types::SplitProgressSnapshot {
    std::sync::Arc::from([novarocks_execution_types::SplitProgress {
        plan_node_id: node,
        received_through: None,
        dequeued_through: None,
        queued_items: 0,
        queued_bytes: 0,
        window_bytes: 64 << 20,
        closed,
    }])
}

pub(crate) fn test_budget() -> crate::dispatch::TaskBatchLimits {
    crate::dispatch::TaskBatchLimits {
        price: |_| {
            Ok(crate::start::OperationSize {
                request: 256,
                reply: 256,
            })
        },
        limits: crate::config::FrozenTransportLimits {
            ordinary_request_max_bytes: 1 << 20,
            ordinary_response_max_bytes: 1 << 20,
            control_request_max_bytes: 1 << 20,
            control_response_max_bytes: 1 << 20,
            ordinary_response_limit_field_bytes: 5,
            control_response_limit_field_bytes: 5,
        },
    }
}
