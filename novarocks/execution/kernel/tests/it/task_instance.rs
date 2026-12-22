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
    ExchangeInputAssignment, ExchangeInputAssignments, TaskInstanceSpec, TaskKey,
    TaskRuntimeOptions, TaskSinkAssignment,
};
use novarocks_execution_types::{FragmentContractVersion, FragmentNodeId, QueryId};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

#[test]
fn task_key_round_trips_unique_id() {
    let raw = UniqueId::new(7, 11);
    assert_eq!(TaskKey::new(raw).get(), raw);
}

#[test]
fn assignment_collections_use_typed_ordered_node_ids_and_nonzero_senders() {
    assert!(NonZeroUsize::new(0).is_none());
    let exchange_node = FragmentNodeId::new(5);
    let exchange_assignment =
        ExchangeInputAssignment::new(NonZeroUsize::new(2).expect("non-zero sender count"));
    let exchanges =
        ExchangeInputAssignments::new(BTreeMap::from([(exchange_node, exchange_assignment)]));
    assert_eq!(exchanges.len(), 1);
    assert!(!exchanges.is_empty());
    assert_eq!(
        exchanges
            .get(&exchange_node)
            .expect("exchange assignment")
            .sender_count()
            .get(),
        2
    );
    assert_eq!(
        exchanges
            .iter()
            .map(|(node_id, _)| node_id.get())
            .collect::<Vec<_>>(),
        vec![5]
    );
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
    let exchanges = ExchangeInputAssignments::new(BTreeMap::from([(
        exchange_node,
        ExchangeInputAssignment::new(NonZeroUsize::new(2).expect("sender count")),
    )]));
    let runtime_options = TaskRuntimeOptions::new(QueryOptions::default(), true);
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
    assert_eq!(
        spec.exchange_inputs()
            .get(&exchange_node)
            .expect("exchange assignment")
            .sender_count()
            .get(),
        2
    );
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
    assert!(spec.runtime_options().typed_result_sink());
    assert_eq!(spec.pipeline_dop().get(), 4);
}
