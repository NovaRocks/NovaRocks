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

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution::runtime::task::{
    ExchangeInputAssignments, TaskInstanceSpec, TaskKey, TaskRuntimeOptions, TaskSinkAssignment,
};
use novarocks_execution_types::{
    AttemptId, ExchangeDeliveryRequirement, ExchangeInbound, ExchangeSource, ExchangeTopology,
    FragmentContractVersion, FragmentNodeId, QueryExecutionId, QueryId, StageId, TaskId,
    TaskIdentity,
};
use std::num::NonZeroUsize;

#[test]
fn task_key_round_trips_unique_id() {
    let raw = UniqueId::new(7, 11);
    assert_eq!(TaskKey::new(raw).get(), raw);
}

#[test]
fn sink_assignment_variants_preserve_explicit_placement() {
    assert!(matches!(TaskSinkAssignment::None, TaskSinkAssignment::None));
    assert!(matches!(
        TaskSinkAssignment::StreamDestinations {
            destinations: Vec::new(),
        },
        TaskSinkAssignment::StreamDestinations {
            destinations,
        } if destinations.is_empty()
    ));
    assert!(matches!(
        TaskSinkAssignment::DestinationGroups {
            groups: vec![Vec::new()],
        },
        TaskSinkAssignment::DestinationGroups {
            groups,
        } if groups.len() == 1
    ));
    assert!(matches!(
        TaskSinkAssignment::DestinationGroups {
            groups: vec![Vec::new()],
        },
        TaskSinkAssignment::DestinationGroups {
            groups,
        } if groups.len() == 1
    ));
}

#[test]
fn instance_spec_exposes_immutable_domain_parts() {
    let exchange_node = FragmentNodeId::new(5);
    let execution =
        QueryExecutionId::new(QueryId::new(13, 17), AttemptId::new(1).unwrap()).unwrap();
    let sources = [1, 2].map(|task| {
        let sender = TaskIdentity::new(
            execution,
            StageId::new(2).unwrap(),
            TaskId::new(task).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        ExchangeSource::new(sender, task - 1)
    });
    let inbound = ExchangeInbound::try_new(
        exchange_node,
        sources.to_vec(),
        ExchangeDeliveryRequirement::DemandDriven,
    )
    .unwrap();
    let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound]).unwrap();
    let exchanges = ExchangeInputAssignments::new(topology.inbound_index().clone());
    let runtime_options = TaskRuntimeOptions::new(QueryOptions::default());
    let spec = TaskInstanceSpec::new(
        FragmentContractVersion::CURRENT,
        QueryId::new(13, 17),
        TaskKey::new(UniqueId::new(19, 23)),
        exchanges,
        TaskSinkAssignment::StreamDestinations {
            destinations: Vec::new(),
        },
        runtime_options,
        NonZeroUsize::new(4).expect("pipeline DOP"),
    );

    assert_eq!(spec.contract_version(), FragmentContractVersion::CURRENT);
    assert_eq!(spec.query_id(), QueryId::new(13, 17));
    assert_eq!(spec.task_key().get(), UniqueId::new(19, 23));
    let (input, _) = spec
        .exchange_inputs()
        .inbound()
        .find(exchange_node)
        .unwrap();
    assert_eq!(input.sources(), sources);
    assert!(matches!(
        spec.sink_assignment(),
        TaskSinkAssignment::StreamDestinations {
            destinations,
        } if destinations.is_empty()
    ));
    assert!(
        spec.runtime_options()
            .query_options()
            .eq(&QueryOptions::default())
    );
    assert_eq!(spec.pipeline_dop().get(), 4);
}
