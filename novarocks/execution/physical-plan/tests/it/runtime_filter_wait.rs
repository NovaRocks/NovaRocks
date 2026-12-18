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

use crate::fixtures::Control;
use novarocks_physical_plan::testkit::plan::{dop, version};
use novarocks_physical_plan::testkit::runtime_filter_wait::{
    EdgeEndpoints, acyclic_cross_fragment_fixture, add_edge, add_edge_with_kind,
    append_broadcast_join, append_cte_exchange, append_exchange, append_single_copy_literal,
    blocking_consumer, broadcast, equality, filter, producer,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::wait_graph::{WaitGraph, WaitGraphError};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

use std::collections::BTreeMap;

#[test]
fn content_demand_waits_only_on_the_weighted_input() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (apply, mut filter) =
        novarocks_physical_plan::testkit::content_apply::runtime_filter_content_apply_fixture();
    let application = &apply.nodes()[&filter.producers[0].endpoint.node];
    let mut fragments = BTreeMap::new();
    let mut edges = BTreeMap::new();
    let mut sources = Vec::new();
    for (index, &destination_node) in application.inputs.iter().enumerate() {
        let mut source = FragmentBuilder::new(FragmentId::new((20 + index) as u32));
        let (root, value) = append_single_copy_literal(&mut source, &mut constants);
        let NodeKind::ExchangeSource { edge, .. } = &apply.nodes()[&destination_node].kind else {
            unreachable!()
        };
        let source = source
            .finish_fixture_definition(
                root,
                FragmentSink::Stream { edge: *edge },
                dop(),
                StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let destination_value = apply.nodes()[&destination_node].output.columns[0];
        edges.insert(
            *edge,
            Edge {
                id: *edge,
                kind: EdgeKind::Stream,
                role: OutputRole::Relational,
                delivery: DeliveryRequirement::MustDrain,
                source: EdgeSource {
                    port: FragmentOutputPort::Root,
                    fragment: source.id(),
                    projection: Box::new([value]),
                },
                destination: EdgeDestination {
                    fragment: apply.id(),
                    node: destination_node,
                    receive_mapping: Box::new([(value, destination_value)]),
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Singleton,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            },
        );
        sources.push((source.id(), root));
        fragments.insert(source.id(), source);
    }
    fragments.insert(apply.id(), apply);
    for (index, (fragment, node)) in sources.into_iter().enumerate() {
        filter.consumers[0].endpoint.fragment = fragment;
        filter.consumers[0].endpoint.node = node;
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
        let graph =
            WaitGraph::build_observed(&fragments, &edges, std::slice::from_ref(&filter), &mut work);
        let mut graph = work.finish_result(graph, WaitGraphError::Control).unwrap();
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
        let resolution = graph.resolve_observed(&mut work);
        let resolution = work
            .finish_result(resolution, WaitGraphError::Control)
            .unwrap();
        assert!(resolution.is_acyclic());
        assert_eq!(
            resolution.filter_downgrades.len(),
            if index == 0 { 1 } else { 0 }
        );
    }
}

#[test]
fn blocking_runtime_filter_rejects_multicast_backpressure_cycle() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let source_fragment_id = FragmentId::new(420);
    let build_fragment_id = FragmentId::new(421);
    let probe_fragment_id = FragmentId::new(422);
    let build_branch = EdgeId::new(420);
    let probe_branch = EdgeId::new(421);
    let join_build_edge = EdgeId::new(422);
    let filter_id = RuntimeFilterId::new(420);

    let mut source_builder = FragmentBuilder::new(source_fragment_id);
    let (source_root, source_value) =
        append_single_copy_literal(&mut source_builder, &mut fixture_constants);
    let source_fragment = source_builder
        .finish_fixture_definition(
            source_root,
            FragmentSink::Multicast {
                edges: Box::from([build_branch, probe_branch]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut build_builder = FragmentBuilder::new(build_fragment_id);
    let (build_root, build_value) = append_cte_exchange(
        &mut build_builder,
        build_branch,
        source_fragment_id,
        source_value,
    );
    let build_fragment = build_builder
        .finish_fixture_definition(
            build_root,
            FragmentSink::Stream {
                edge: join_build_edge,
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut probe_builder = FragmentBuilder::new(probe_fragment_id);
    let probe = append_cte_exchange(
        &mut probe_builder,
        probe_branch,
        source_fragment_id,
        source_value,
    );
    let build = append_exchange(
        &mut probe_builder,
        join_build_edge,
        build_value,
        broadcast(),
    );
    let join = append_broadcast_join(&mut probe_builder, probe, build);
    probe_builder.attach_runtime_filter(filter_id).unwrap();
    let probe_fragment = probe_builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut filter = filter(
        filter_id,
        Box::from([equality(420, probe_fragment_id, join)]),
        Box::from([producer(
            420,
            420,
            probe_fragment_id,
            join,
            build.1,
            Box::from([join_build_edge]),
        )]),
        Box::from([blocking_consumer(420, probe_fragment_id, join, probe.1)]),
    );
    filter.producers[0].progress.non_build_edges = Box::from([probe_branch]);

    let finish = |filter: RuntimeFilter, retained: Option<EdgeId>| {
        let mut plan = PlanBuilder::new(version());
        for fragment in [
            source_fragment.clone(),
            build_fragment.clone(),
            probe_fragment.clone(),
        ] {
            plan.add_fragment(fragment).unwrap();
        }
        for (id, destination_fragment, destination_node, destination_value) in [
            (build_branch, build_fragment_id, build_root, build_value),
            (probe_branch, probe_fragment_id, probe.0, probe.1),
        ] {
            add_edge_with_kind(
                &mut plan,
                id,
                EdgeEndpoints {
                    source_fragment: source_fragment_id,
                    source_value,
                    destination_fragment,
                    destination_node,
                    destination_value,
                },
                false,
                EdgeKind::CteMulticast(if retained == Some(id) {
                    CteDeliveryMode::Retained
                } else {
                    CteDeliveryMode::Coupled
                }),
            );
        }
        add_edge(
            &mut plan,
            join_build_edge,
            EdgeEndpoints {
                source_fragment: build_fragment_id,
                source_value: build_value,
                destination_fragment: probe_fragment_id,
                destination_node: build.0,
                destination_value: build.1,
            },
            true,
        );
        plan.add_runtime_filter(filter).unwrap();
        novarocks_physical_plan::testkit::constant_fixture::publish_plan(plan, &fixture_constants)
    };

    let mut non_blocking = filter.clone();
    non_blocking.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        };
    // Both direct branches still feed opposite ordered join inputs. Removing
    // the optional RF wait cannot remove that mandatory shared-data cycle.
    for retained in [None, Some(build_branch)] {
        let data_cycle = finish(non_blocking.clone(), retained)
            .expect_err("the coupled probe still prevents the shared producer from finishing");
        assert!(
            data_cycle
                .errors()
                .iter()
                .any(|error| error.path() == "fragments.wait_graph")
        );
    }
    finish(non_blocking, Some(probe_branch)).unwrap();

    let error = finish(filter, None).unwrap_err().to_string();
    assert!(error.contains(
        "blocking runtime-filter waits form a cycle with physical execution dependencies"
    ));
}

#[derive(Clone, Copy)]
struct NestedJoinFacts {
    equality: u32,
    fragment: FragmentId,
    join: NodeId,
    probe: ValueId,
    build: ValueId,
    build_edge: EdgeId,
}

fn nested_unicast_plan(
    make_filters: impl FnOnce(NestedJoinFacts, NestedJoinFacts) -> Vec<RuntimeFilter>,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, ValidationErrors> {
    let build_fragment_id = FragmentId::new(400);
    let inner_fragment_id = FragmentId::new(401);
    let outer_fragment_id = FragmentId::new(402);
    let build_edge = EdgeId::new(400);
    let nested_build_edge = EdgeId::new(401);

    let mut build_builder = FragmentBuilder::new(build_fragment_id);
    let (build_root, build_value) =
        append_single_copy_literal(&mut build_builder, fixture_constants);
    let build_fragment = build_builder
        .finish_fixture_definition(
            build_root,
            FragmentSink::Stream { edge: build_edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut inner_builder = FragmentBuilder::new(inner_fragment_id);
    let inner_probe = append_single_copy_literal(&mut inner_builder, fixture_constants);
    let inner_build = append_exchange(&mut inner_builder, build_edge, build_value, broadcast());
    let inner_join = append_broadcast_join(&mut inner_builder, inner_probe, inner_build);

    let mut outer_builder = FragmentBuilder::new(outer_fragment_id);
    let outer_probe = append_single_copy_literal(&mut outer_builder, fixture_constants);
    let outer_build = append_exchange(
        &mut outer_builder,
        nested_build_edge,
        inner_build.1,
        broadcast(),
    );
    let outer_join = append_broadcast_join(&mut outer_builder, outer_probe, outer_build);
    let filters = make_filters(
        NestedJoinFacts {
            equality: 400,
            fragment: inner_fragment_id,
            join: inner_join,
            probe: inner_probe.1,
            build: inner_build.1,
            build_edge,
        },
        NestedJoinFacts {
            equality: 401,
            fragment: outer_fragment_id,
            join: outer_join,
            probe: outer_probe.1,
            build: outer_build.1,
            build_edge: nested_build_edge,
        },
    );
    for filter in &filters {
        for (fragment, builder) in [
            (inner_fragment_id, &mut inner_builder),
            (outer_fragment_id, &mut outer_builder),
        ] {
            if filter
                .producers
                .iter()
                .any(|producer| producer.endpoint.fragment == fragment)
                || filter
                    .consumers
                    .iter()
                    .any(|consumer| consumer.endpoint.fragment == fragment)
            {
                builder.attach_runtime_filter(filter.id).unwrap();
            }
        }
    }
    let inner_fragment = inner_builder
        .finish_fixture_definition(
            inner_join,
            FragmentSink::Stream {
                edge: nested_build_edge,
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let outer_fragment = outer_builder
        .finish_fixture_definition(
            outer_join,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(build_fragment).unwrap();
    plan.add_fragment(inner_fragment).unwrap();
    plan.add_fragment(outer_fragment).unwrap();
    add_edge(
        &mut plan,
        build_edge,
        EdgeEndpoints {
            source_fragment: build_fragment_id,
            source_value: build_value,
            destination_fragment: inner_fragment_id,
            destination_node: inner_build.0,
            destination_value: inner_build.1,
        },
        true,
    );
    add_edge(
        &mut plan,
        nested_build_edge,
        EdgeEndpoints {
            source_fragment: inner_fragment_id,
            source_value: inner_build.1,
            destination_fragment: outer_fragment_id,
            destination_node: outer_build.0,
            destination_value: outer_build.1,
        },
        true,
    );
    for filter in filters {
        plan.add_runtime_filter(filter).unwrap();
    }
    novarocks_physical_plan::testkit::constant_fixture::publish_plan(plan, fixture_constants)
}

#[test]
fn nested_runtime_filter_consumer_cannot_borrow_another_joins_equality_witness() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error = nested_unicast_plan(
        |inner, outer| {
            let mut filter = filter(
                RuntimeFilterId::new(400),
                Box::from([
                    equality(inner.equality, inner.fragment, inner.join),
                    equality(outer.equality, outer.fragment, outer.join),
                ]),
                Box::from([producer(
                    outer.equality,
                    outer.equality,
                    outer.fragment,
                    outer.join,
                    outer.build,
                    Box::from([outer.build_edge]),
                )]),
                Box::from([blocking_consumer(
                    inner.equality,
                    inner.fragment,
                    inner.join,
                    inner.probe,
                )]),
            );
            // This is a same-key contract negative, not an executable RF cycle.
            // Disable the optional wait so no dependency diagnostic can mask it.
            filter.consumers[0].activation =
                RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                    late_apply: LateApplyGranularity::Batch,
                };
            vec![filter]
        },
        &mut fixture_constants,
    )
    .expect_err("an outer producer cannot authorize an inner join's consumer equality");
    assert_eq!(error.errors().len(), 1, "{error:?}");
    let diagnostic = &error.errors()[0];
    assert_eq!(
        diagnostic.category(),
        ValidationErrorCategory::StructuralInvariant
    );
    assert_eq!(diagnostic.path(), "runtime_filters[400]");
    assert_eq!(
        diagnostic.message(),
        "runtime filter consumer equality witness has no producer for the same join key"
    );
}

#[test]
fn nested_unicast_joins_keep_their_own_blocking_or_late_runtime_filter_contracts() {
    let make = |activation| {
        let mut fixture_constants =
            novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
        nested_unicast_plan(
            |inner, outer| {
                [inner, outer]
                    .into_iter()
                    .map(|join| {
                        let mut filter = filter(
                            RuntimeFilterId::new(join.equality),
                            Box::from([equality(join.equality, join.fragment, join.join)]),
                            Box::from([producer(
                                join.equality,
                                join.equality,
                                join.fragment,
                                join.join,
                                join.build,
                                Box::from([join.build_edge]),
                            )]),
                            Box::from([blocking_consumer(
                                join.equality,
                                join.fragment,
                                join.join,
                                join.probe,
                            )]),
                        );
                        filter.consumers[0].activation = activation;
                        filter
                    })
                    .collect()
            },
            &mut fixture_constants,
        )
        .expect("each nested join owns one exact producer, consumer, and coverage witness")
    };
    let blocking = make(RuntimeFilterConsumerActivation::BlockingSnapshot);
    let late = make(
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        },
    );
    assert_eq!(blocking.fragments(), late.fragments());
    assert_eq!(blocking.edges(), late.edges());
    assert_eq!(blocking.runtime_filters().len(), 2);
    for plan in [&blocking, &late] {
        validate_plan(plan).unwrap();
        for fragment in plan.fragments().values() {
            let cuts = fragment_cuts(plan, fragment.id()).unwrap();
            validate_fragment(fragment, &cuts).unwrap();
        }
        for filter in plan.runtime_filters().values() {
            assert_eq!(filter.producers.len(), 1);
            assert_eq!(filter.consumers.len(), 1);
            let producer = &filter.producers[0];
            let consumer = &filter.consumers[0];
            assert_eq!(producer.endpoint.fragment, consumer.endpoint.fragment);
            assert_eq!(producer.endpoint.node, consumer.endpoint.node);
            assert_eq!(filter.equality_witnesses.len(), 1);
            let witness = filter.equality_witnesses[0];
            assert_eq!(witness.fragment, producer.endpoint.fragment);
            assert_eq!(witness.join, producer.endpoint.node);
            assert_eq!(
                producer.target,
                RuntimeFilterProducerTarget::JoinBuildKey {
                    equality: witness.id,
                }
            );
            assert_eq!(
                consumer.target,
                RuntimeFilterConsumerTarget::JoinProbeKey {
                    equality: witness.id,
                }
            );
        }
    }
    assert!(
        blocking
            .runtime_filters()
            .values()
            .all(|filter| filter.consumers[0].activation
                == RuntimeFilterConsumerActivation::BlockingSnapshot)
    );
    assert!(
        late.runtime_filters()
            .values()
            .all(|filter| filter.consumers[0].activation
                == RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                    late_apply: LateApplyGranularity::Batch,
                })
    );
}

#[test]
fn blocking_runtime_filter_accepts_an_acyclic_recursive_build_dependency() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    let target = &fixture.plan.fragments()[&fixture.target_fragment];
    let cuts = fragment_cuts(&fixture.plan, fixture.target_fragment).unwrap();
    validate_fragment(target, &cuts).unwrap();
}

#[test]
fn local_validation_rejects_an_unattached_runtime_filter() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    let mut cuts = fragment_cuts(&fixture.plan, fixture.target_fragment).unwrap();
    cuts.runtime_filters = Box::default();
    let error = validate_fragment(&fixture.plan.fragments()[&fixture.target_fragment], &cuts)
        .unwrap_err()
        .to_string();
    assert!(error.contains("differ from fragment attachments"));
}

#[test]
fn observed_complete_plan_validation_retains_acyclic_frozen_blocking_activations() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_scalar_types::{CompileControlError, PureCompileControl};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ObserveWork(AtomicUsize);
    impl PureCompileControl for ObserveWork {
        fn checkpoint(&self, _phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            self.0.fetch_add(units as usize, Ordering::Relaxed);
            Ok(())
        }
    }
    let fixture = acyclic_cross_fragment_fixture(&mut fixture_constants);
    let owner = ObserveWork(AtomicUsize::new(0));
    validate_plan_observed(&fixture.plan, &owner).unwrap();
    assert!(owner.0.load(Ordering::Relaxed) > 1);
    assert!(fixture.plan.runtime_filters().values().all(|filter| {
        filter.consumers.iter().all(|consumer| {
            consumer.activation == RuntimeFilterConsumerActivation::BlockingSnapshot
        })
    }));
}
