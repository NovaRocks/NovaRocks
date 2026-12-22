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
fn a_static_sink_that_disagrees_with_its_assigned_edge_is_refused_before_receivers_register() {
    let facts = Arc::new(StubNodeExecutionFacts::default());
    let host = Arc::new(host(Arc::clone(&facts)));
    let edge = ExchangeEdgeId::new(1).expect("nonzero edge");
    let descriptor = descriptor_with(
        identity(48, 1, 1),
        1,
        outbound_topology(edge, identity(48, 2, 1)),
    );
    // The frozen edge is unpartitioned; the static sink hashes. Binding
    // the one to the other would send rows to destinations the coordinator
    // never planned for that partitioning.
    let body = Body::with_sink(1, stream_sink(DataStreamPartitionType::HashPartitioned));

    inspect_rpc_receiver(
        &host,
        facts.clone(),
        descriptor.clone(),
        body.input(),
        None,
        move |result| {
            let rejection = result
                .as_ref()
                .expect_err("the original Receiver refuses this input");
            assert_protocol_refusal(
                rejection,
                TaskFailureCategory::Protocol,
                6,
                novarocks_rpc_codec::error::ProtocolErrorKind::InconsistentFields,
                FieldPath::root("fragment_package").field("sink"),
                "static sink branch partitioning disagrees with its assigned edge",
            );
        },
    );
    assert_nothing_prepared(&host, &facts);
}

#[test]
fn multicast_binds_equal_node_and_partition_to_exact_physical_edges() {
    let query = 49;
    let producer = identity(query, 1, 1);
    let edge = |id, stage| {
        let destination = identity(query, stage, 1);
        let node = FragmentNodeId::new(11);
        ExchangeEdge::try_new(
            ExchangeEdgeId::new(id).unwrap(),
            node,
            DataStreamPartitionType::Unpartitioned,
            vec![ExchangeDestination::new(
                destination,
                RuntimeEndpoint::new("127.0.0.1", 9060).unwrap(),
                node,
            )],
            0,
            NonZeroU32::MIN,
        )
        .unwrap()
    };
    for missing in [true, false] {
        let topology = ExchangeTopology::try_new(
            vec![edge(3, 3), edge(if missing { 9 } else { 10 }, 2)],
            vec![],
        )
        .unwrap();
        let descriptor = descriptor_with(producer, 1, topology);
        let body = Body::multicast();
        let facts = Arc::new(StubNodeExecutionFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            body.input(),
            None,
            move |result| {
                if missing {
                    let refusal = result
                        .as_ref()
                        .expect_err("the original package order disambiguates the routes");
                    assert_protocol_refusal(
                        refusal,
                        TaskFailureCategory::Protocol,
                        6,
                        novarocks_rpc_codec::error::ProtocolErrorKind::InconsistentFields,
                        FieldPath::root("fragment_package").field("sink").index(0),
                        "sink edge id is absent from the task topology",
                    );
                } else {
                    assert_eq!(
                        result
                            .as_ref()
                            .expect("correct edges install")
                            .facts()
                            .sink_kind(),
                        FragmentSinkKind::MultiCastDataStream
                    );
                }
            },
        );
        if missing {
            assert_nothing_prepared(&host, &facts);
        }
    }
}
