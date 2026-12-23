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

//! Inspect the internal coverage matrix and change attachment order in private plan parts.

use crate::testkit::runtime_filter_binding::legacy_v1_numbering;
use crate::testkit::runtime_filter_binding::{
    BROADCAST_FILTER, BROADCAST_FRAGMENT, PARTITIONED_CONSUMER_FRAGMENT, PARTITIONED_FILTER,
    PARTITIONED_PRODUCER_FRAGMENT, binding, numbered_plan, scan_node,
};
use crate::*;
use std::collections::BTreeMap;

#[test]
fn content_demand_binding_rejects_any_producer_coverage() {
    let (_, mut filter) = crate::testkit::content_apply::runtime_filter_content_apply_fixture();
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_runtime_filter_matrix(&filter, true, "content demand", &mut errors);
    assert!(errors.into_vec().is_empty());
    filter.availability_coverage.nodes[1] = RuntimeFilterCoverageNode::AnyOf {
        children: Box::new([0]),
    };
    filter.terminal_coverage = filter.availability_coverage.clone();
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_runtime_filter_matrix(&filter, true, "content demand", &mut errors);
    assert!(
        errors
            .into_vec()
            .iter()
            .any(|error| error.message().contains("AllOf coverage"))
    );
}

#[test]
fn plan_numbering_follows_each_fragments_own_attachment_order_and_endpoint_indexes() {
    use RuntimeFilterBindingRole::{Consumer, Producer};
    let checked = numbered_plan();
    // A second filter whose endpoints interleave with the checked ones. The
    // owner is a pure numbering over the plan, so this unchecked plan pins
    // the order alone: fragment attachments in their own (unsorted) order,
    // producers before consumers, each role at its exact endpoint index.
    let extra_id = RuntimeFilterId::new(7);
    let mut extra = checked.runtime_filters()[&RuntimeFilterId::new(BROADCAST_FILTER)].clone();
    extra.id = extra_id;
    let endpoint = |fragment: u32| RuntimeFilterEndpoint {
        fragment: FragmentId::new(fragment),
        node: checked.fragments()[&FragmentId::new(fragment)].root(),
        values: Box::default(),
    };
    let producer = extra.producers[0].clone();
    extra.producers = Box::from([
        RuntimeFilterProducer {
            endpoint: endpoint(BROADCAST_FRAGMENT),
            ..producer.clone()
        },
        RuntimeFilterProducer {
            endpoint: endpoint(PARTITIONED_CONSUMER_FRAGMENT),
            ..producer
        },
    ]);
    let consumer = extra.consumers[0].clone();
    extra.consumers = Box::from([
        RuntimeFilterConsumer {
            endpoint: endpoint(PARTITIONED_PRODUCER_FRAGMENT),
            ..consumer.clone()
        },
        RuntimeFilterConsumer {
            endpoint: endpoint(BROADCAST_FRAGMENT),
            ..consumer
        },
    ]);
    let attachments: BTreeMap<u32, Vec<u32>> = BTreeMap::from([
        (PARTITIONED_PRODUCER_FRAGMENT, vec![7, PARTITIONED_FILTER]),
        (BROADCAST_FRAGMENT, vec![7, BROADCAST_FILTER]),
        (PARTITIONED_CONSUMER_FRAGMENT, vec![PARTITIONED_FILTER, 7]),
    ]);
    let mut fragments = checked.fragments().clone();
    for (id, attached) in &attachments {
        let source = &checked.fragments()[&FragmentId::new(*id)];
        let parts = crate::plan::FragmentParts {
            summaries: Box::default(),
            stage_placement: crate::StagePlacementPolicy::Singleton,
            input_completion: crate::FragmentInputCompletion::MayShortCircuit,
            id: source.id(),
            root: source.root(),
            values: source.values().clone(),

            nodes: source.nodes().clone(),
            sink: source.sink().clone(),
            dop_domain: source.dop_domain(),
            runtime_filters: attached
                .iter()
                .copied()
                .map(RuntimeFilterId::new)
                .collect::<Box<[_]>>(),
            call_requests: source.call_requests().clone(),
            calls: source.calls().clone(),
        };
        fragments.insert(source.id(), Fragment::from(parts));
    }
    let mut runtime_filters = checked.runtime_filters().clone();
    runtime_filters.insert(extra_id, extra);
    let unchecked =
        |fragments: BTreeMap<FragmentId, Fragment>,
         runtime_filters: BTreeMap<RuntimeFilterId, RuntimeFilter>| {
            PhysicalPlan::from(crate::PhysicalPlanParts {
                constants: crate::ConstantPools::empty(),
                parameters: novarocks_scalar_types::SemanticParameters::default(),

                version: checked.version(),
                fragments,
                edges: checked.edges().clone(),
                runtime_filters,
                result_port: checked.result_port().cloned(),
                annotations: Box::default(),
                write_layouts: Default::default(),
            })
        };
    let plan = unchecked(fragments.clone(), runtime_filters.clone());
    let node = |fragment: u32| checked.fragments()[&FragmentId::new(fragment)].root();
    let partitioned_scan = scan_node(&checked.fragments()[&FragmentId::new(900)]);

    let numbered = runtime_filter_bindings(&plan).unwrap();
    assert_eq!(
        numbered,
        [
            binding(1, 7, 101, node(101), Consumer(0)),
            binding(2, 101, 101, node(101), Producer(0)),
            binding(3, 7, 412, node(412), Producer(0)),
            binding(4, 7, 412, node(412), Consumer(1)),
            binding(5, 410, 412, node(412), Producer(0)),
            binding(6, 410, 412, node(412), Consumer(0)),
            binding(7, 101, 900, partitioned_scan, Consumer(0)),
            binding(8, 7, 900, node(900), Producer(1)),
        ]
    );
    assert_eq!(legacy_v1_numbering(&plan).unwrap(), numbered);

    // An endpoint in a fragment that does not attach its filter is never
    // numbered, exactly as before.
    let mut detached = fragments.clone();
    let source = &fragments[&FragmentId::new(PARTITIONED_CONSUMER_FRAGMENT)];
    detached.insert(
        source.id(),
        Fragment::from(crate::plan::FragmentParts {
            summaries: Box::default(),
            stage_placement: crate::StagePlacementPolicy::Singleton,
            input_completion: crate::FragmentInputCompletion::MayShortCircuit,
            id: source.id(),
            root: source.root(),
            values: source.values().clone(),

            nodes: source.nodes().clone(),
            sink: source.sink().clone(),
            dop_domain: source.dop_domain(),
            runtime_filters: Box::from([RuntimeFilterId::new(PARTITIONED_FILTER)]),
            call_requests: source.call_requests().clone(),
            calls: source.calls().clone(),
        }),
    );
    let plan = unchecked(detached, runtime_filters.clone());
    let numbered = runtime_filter_bindings(&plan).unwrap();
    assert_eq!(numbered.len(), 7);
    assert_eq!(legacy_v1_numbering(&plan).unwrap(), numbered);

    // An attachment the plan does not define is an error, never a skip.
    let mut absent = runtime_filters;
    absent.remove(&extra_id);
    let plan = unchecked(fragments, absent);
    assert_eq!(
        runtime_filter_bindings(&plan).unwrap_err(),
        RuntimeFilterBindingError::AbsentRuntimeFilter {
            fragment: FragmentId::new(PARTITIONED_PRODUCER_FRAGMENT),
            filter: extra_id,
        }
    );
    assert!(legacy_v1_numbering(&plan).is_err());
    assert!(
        matches!(FragmentCutDerivation::try_new_observed(&plan,&mut crate::validation::plain_validation_work()),Err(FragmentCutDerivationError::Binding(RuntimeFilterBindingError::AbsentRuntimeFilter{fragment,filter})) if filter==extra_id && fragment==FragmentId::new(PARTITIONED_PRODUCER_FRAGMENT))
    );
}

#[test]
fn runtime_filter_numbering_uses_the_last_identity_before_exhaustion() {
    use crate::runtime_filter_binding::next_binding;
    let mut last = u32::MAX - 1;
    assert_eq!(next_binding(&mut last).unwrap().get(), u32::MAX);
    assert_eq!(
        next_binding(&mut last),
        Err(crate::RuntimeFilterBindingError::IdentitySpaceExhausted)
    );
    assert_eq!(last, u32::MAX);
}
