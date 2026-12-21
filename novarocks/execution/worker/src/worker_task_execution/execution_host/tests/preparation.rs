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

use super::*;

#[test]
fn a_prepared_task_opens_only_the_edges_its_descriptor_froze() {
    let facts = Arc::new(StubNodeExecutionFacts::default());
    let host = Arc::new(host(Arc::clone(&facts)));
    let producer = identity(21, 1, 1);
    let consumer = identity(21, 2, 1);
    let edge = ExchangeEdgeId::new(1).expect("nonzero edge");
    let descriptor = descriptor_with(producer, 1, outbound_topology(edge, consumer));
    let body = Body::with_sink(1, stream_sink(DataStreamPartitionType::Unpartitioned));

    let prepared_host = host.clone();
    let prepared_descriptor = descriptor.clone();
    let prepared_facts = facts.clone();
    inspect_rpc_receiver(
        &host,
        facts,
        descriptor.clone(),
        body.input(),
        None,
        move |result| {
            let host = &prepared_host;
            let descriptor = &prepared_descriptor;
            let facts = &prepared_facts;
            let prepared = result
                .as_ref()
                .expect("the actual consistent Receiver prepares");
            assert_eq!(
                prepared.facts().sink_kind(),
                FragmentSinkKind::DataStream,
                "the prepared facts report the validated static sink"
            );
            assert_eq!(facts.compiled_filter_bindings.lock().unwrap().len(), 1);

            // An edge the descriptor never froze has no gate, so granting it would
            // be inventing a destination.
            let unknown = host
                .apply_task_domain(
                    descriptor,
                    &TaskDomainUpdate::OpenExchangeEdges {
                        version: EdgeOpenVersion::FIRST,
                        edges: vec![ExchangeEdgeId::new(9).expect("nonzero edge")],
                    },
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect_err("an unfrozen edge cannot be opened");
            use novarocks_execution_types::{
                DomainConflict,
                failure::{FailureClass, domain},
            };
            let conflict = assert_host_refusal_source::<DomainConflict>(
                &unknown,
                TaskFailureCategory::Protocol,
                expected_refusal_fact(FailureClass::Invariant, domain::PROTOCOL, 1013),
                "Invariant failure (reason 15:1013)",
            );
            assert_eq!(conflict, &DomainConflict::UnknownMember);
            assert_eq!(
                conflict.to_string(),
                "domain member is not part of the frozen descriptor"
            );

            host.apply_task_domain(
                descriptor,
                &TaskDomainUpdate::OpenExchangeEdges {
                    version: EdgeOpenVersion::FIRST,
                    edges: vec![edge],
                },
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect("a frozen edge opens at version one");
        },
    );
    assert!(host.task_runtime(producer).is_none());
    host.remove_receiver(&descriptor);
    host.remove_receiver(&descriptor);
    host.root_producer_pool.shutdown().unwrap();
}

#[test]
fn a_prepared_task_closes_only_its_exact_frozen_destination() {
    let facts = Arc::new(StubNodeExecutionFacts::default());
    let host = Arc::new(host(Arc::clone(&facts)));
    let producer = identity(121, 1, 1);
    let consumer = identity(121, 2, 1);
    let edge = ExchangeEdgeId::new(1).expect("edge");
    let descriptor = descriptor_with(producer, 1, outbound_topology(edge, consumer));
    let body = Body::with_sink(1, stream_sink(DataStreamPartitionType::Unpartitioned));
    let prepared_host = host.clone();
    let prepared_descriptor = descriptor.clone();
    let prepared_facts = facts.clone();
    inspect_rpc_receiver(
        &host,
        facts,
        descriptor.clone(),
        body.input(),
        None,
        move |result| {
            let host = &prepared_host;
            let descriptor = &prepared_descriptor;
            let _facts = &prepared_facts;
            let _prepared = result
                .as_ref()
                .expect("the actual consistent Receiver prepares");
            let replacement_process = TaskIdentity::new(
                consumer.query_execution_id(),
                consumer.stage_id(),
                consumer.task_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            );
            let close = |destination| TaskDomainUpdate::CloseExchangeDestination {
                version: DomainVersion::FIRST,
                edge,
                destination,
            };
            assert!(
                host.apply_task_domain(
                    descriptor,
                    &close(replacement_process),
                    novarocks_execution_types::testkit::task_operation_id()
                )
                .is_err()
            );
            let gate = host
                .task_runtime(producer)
                .expect("runtime")
                .edges
                .gate_for_destination(ExchangeDestinationKey::new(consumer, 11))
                .expect("gate")
                .clone();
            assert!(!gate.is_normally_canceled());

            host.apply_task_domain(
                descriptor,
                &close(consumer),
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect("exact destination closes");
            assert!(gate.is_normally_canceled());
            host.apply_task_domain(
                descriptor,
                &close(consumer),
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect("repeat close is harmless");
            host.apply_task_domain(
                descriptor,
                &TaskDomainUpdate::OpenExchangeEdges {
                    version: EdgeOpenVersion::FIRST,
                    edges: vec![edge],
                },
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect("edge grant after close is recorded");
            assert!(
                gate.is_normally_canceled(),
                "opening the edge cannot revive a closed destination"
            );
        },
    );
    assert!(host.task_runtime(producer).is_none());
    host.remove_receiver(&descriptor);
    host.remove_receiver(&descriptor);
    host.root_producer_pool.shutdown().unwrap();
}
