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

use arrow_schema::DataType;
use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteFieldToken};
use novarocks_physical_plan::testkit::plan::{dop, ty, write_route_id, write_target_ordinal};
use novarocks_physical_plan::testkit::router_writer::{
    AssignmentShape, RouterWriterShape, add_router_summary, change_event_root,
    change_event_root_with_assignment, finish_router_writer_fixture, finish_router_writer_plan,
    literal_root,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

#[test]
fn change_event_assignments_reject_the_generated_effect_output() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (builder, root, _, _) =
        change_event_root_with_assignment(AssignmentShape::EffectTarget, &mut fixture_constants);
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("the generated effect output cannot be assigned by an event");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("assignment targets the generated effect output")
    }));
}

#[test]
fn change_event_assignments_reject_outputs_absent_from_the_node_port() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (builder, root, _, _) =
        change_event_root_with_assignment(AssignmentShape::OffPortTarget, &mut fixture_constants);
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("an event assignment must target the node output port");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("assignment output is absent from the node output port")
    }));
}

#[test]
fn change_event_assignments_reject_duplicate_outputs() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (builder, root, _, _) =
        change_event_root_with_assignment(AssignmentShape::DuplicateTarget, &mut fixture_constants);
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("one event cannot assign one output twice");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("event contains a duplicate assignment output")
    }));
}

fn route(
    route_id: ConnectorWriteRouteId,
    write_target_ordinal: WriteTargetOrdinal,
    edge: EdgeId,
    input: ValueId,
) -> ChangeStreamRoute {
    ChangeStreamRoute {
        when_true: None,
        route_id,
        write_target_ordinal,
        accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
        input_mapping: Box::from([(ConnectorWriteFieldToken::from_bytes([3; 32]), input)]),
        requirements: novarocks_physical_plan::WriteRouteRequirements {
            colocation: novarocks_physical_plan::WriteColocation::ByKey(Box::from([input])),
            layout: novarocks_physical_plan::WriteLayoutPreference::None,
        },
        edge,
    }
}

#[test]
fn router_edge_closes_its_exact_destination_writer_contract() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants)
        .expect("the exact route, edge and writer contract must validate");
}

#[test]
fn writer_union_preserves_each_finish_field_occurrence() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    finish_router_writer_plan(RouterWriterShape::UnionValid, &mut fixture_constants)
        .expect("UnionAll may merge exact writer relation occurrences");
}

#[test]
fn writer_union_rejects_same_typed_auxiliary_field_swaps() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let errors = finish_router_writer_plan(
        RouterWriterShape::UnionAuxiliarySwap,
        &mut fixture_constants,
    )
    .expect_err("UnionAll cannot swap same-typed writer field roles");
    assert!(
        errors.errors().iter().any(|error| {
            error
                .message()
                .contains("stream source fields do not map exactly to its table finish input roles")
        }),
        "{errors:?}"
    );
}

#[test]
fn independent_finish_rechecks_writer_union_field_occurrences() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let valid =
        finish_router_writer_plan(RouterWriterShape::UnionValid, &mut fixture_constants).unwrap();
    let valid_finish = valid.fragments().get(&FragmentId::new(723)).unwrap();
    let cuts = fragment_cuts(&valid, valid_finish.id()).unwrap();
    validate_fragment(valid_finish, &cuts).expect("exact UnionAll writer lineage must validate");

    let (swapped_finish, _) = finish_router_writer_fixture(
        RouterWriterShape::UnionAuxiliarySwap,
        &mut fixture_constants,
    );
    let errors = validate_fragment(&swapped_finish, &cuts)
        .expect_err("independent validation must reject a same-typed field swap");
    assert!(errors.errors().iter().any(|error| {
        error.message().contains(
            "upstream writer result fields do not map exactly to its table finish input roles",
        )
    }));
}

#[test]
fn router_edge_rejects_a_destination_writer_ordinal_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let errors = finish_router_writer_plan(RouterWriterShape::OrdinalDrift, &mut fixture_constants)
        .expect_err("a route cannot select another writer target ordinal");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("write target ordinal differs from its destination table writer")
    }));
}

#[test]
fn router_edge_rejects_a_destination_writer_field_token_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let errors = finish_router_writer_plan(RouterWriterShape::TokenDrift, &mut fixture_constants)
        .expect_err("a route field token must reach the same destination writer field");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("field mapping differs from its destination table writer contract")
    }));
}

#[test]
fn router_edge_rejects_partition_authority_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let errors =
        finish_router_writer_plan(RouterWriterShape::PartitionDrift, &mut fixture_constants)
            .expect_err("an empty route partition must freeze one singleton edge");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("partition values differ from its exact edge distribution")
    }));
}

#[test]
fn independent_router_source_rejects_a_drifted_destination_writer_proof() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let source = plan.fragments().get(&FragmentId::new(721)).unwrap();
    let mut cuts = fragment_cuts(&plan, source.id()).unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::ConnectorRoute(proof) =
        &mut cuts.outbound[0].payload
    else {
        panic!("expected connector route")
    };
    proof.write_target_ordinal = write_target_ordinal(1);
    let errors = validate_fragment(source, &cuts)
        .expect_err("the source fragment must recheck its peer writer proof");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("outbound cut lacks its exact destination writer proof")
    }));
}

#[test]
fn position_contribution_cannot_replace_a_direct_router_writer_proof() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let writer = plan.fragments().get(&FragmentId::new(722)).unwrap();
    let mut cuts = fragment_cuts(&plan, writer.id()).unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::ConnectorRoute(route) =
        &cuts.inbound[0].payload
    else {
        panic!("expected connector route");
    };
    cuts.inbound[0].payload =
        novarocks_physical_plan::ExchangePayloadContract::PositionContribution {
            group: novarocks_connector_types::ConnectorMutationContributionGroupId::from_bytes(
                [7; 32],
            ),
            route: route.clone(),
        };
    let errors = validate_fragment(writer, &cuts)
        .expect_err("a direct writer cannot aggregate position routes");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("inbound cut differs from its position contribution")
    }));
}

#[test]
fn position_shard_cut_requires_a_stream_and_exact_writer_input() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let writer = plan.fragments().get(&FragmentId::new(722)).unwrap();
    let mut cuts = fragment_cuts(&plan, writer.id()).unwrap();
    cuts.inbound[0].payload = novarocks_physical_plan::ExchangePayloadContract::PositionShards {
        group: novarocks_connector_types::ConnectorMutationContributionGroupId::from_bytes([7; 32]),
        target: write_target_ordinal(0),
    };
    let errors = validate_fragment(writer, &cuts)
        .expect_err("a routed scalar is not an authenticated shard stream");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("position shards require their exact direct singleton writer at DOP 1")
    }));
    assert!(errors.errors().iter().any(|error| {
        error.message() == "inbound cut order differs from its consumer contract"
    }));

    let mut cuts = fragment_cuts(&plan, writer.id()).unwrap();
    cuts.inbound[0].order = novarocks_physical_plan::ExchangeInputOrder::OrderedPerStream;
    let errors = validate_fragment(writer, &cuts)
        .expect_err("an ordinary routed writer has unordered input");
    assert!(errors.errors().iter().any(|error| {
        error.message() == "inbound cut order differs from its consumer contract"
    }));
}

#[test]
fn independent_router_writer_rejects_a_drifted_source_route_proof() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let writer = plan.fragments().get(&FragmentId::new(722)).unwrap();
    let mut cuts = fragment_cuts(&plan, writer.id()).unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::ConnectorRoute(proof) =
        &mut cuts.inbound[0].payload
    else {
        panic!("expected connector route")
    };
    proof.fields[0].token = ConnectorWriteFieldToken::from_bytes([33; 32]);
    let errors = validate_fragment(writer, &cuts)
        .expect_err("the writer fragment must recheck its source route proof");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("inbound cut proof differs from its exact table writer contract")
    }));
}

#[test]
fn independent_writer_rejects_a_drifted_writer_result_proof() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let writer = plan.fragments().get(&FragmentId::new(722)).unwrap();
    let mut cuts = fragment_cuts(&plan, writer.id()).unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::WriterResults(proof) =
        &mut cuts.outbound[0].payload
    else {
        panic!("expected writer results")
    };
    proof.fields[0].name = "wrong_kind".into();
    let errors = validate_fragment(writer, &cuts)
        .expect_err("the writer fragment must recheck its writer result proof");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("outbound writer result proof differs from its exact table writer schema")
    }));
}

#[test]
fn independent_finish_rejects_a_drifted_writer_result_proof() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let finish = plan.fragments().get(&FragmentId::new(723)).unwrap();
    let mut cuts = fragment_cuts(&plan, finish.id()).unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::WriterResults(proof) =
        &mut cuts.inbound[0].payload
    else {
        panic!("expected writer results")
    };
    proof.write_target_ordinal = write_target_ordinal(1);
    let errors = validate_fragment(finish, &cuts)
        .expect_err("the finish fragment must recheck the exact upstream writer target");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("expected targets differ from its fragment cut writer proofs")
    }));
}

#[test]
fn router_data_inputs_exclude_the_generated_effect_value() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let edge = EdgeId::new(902);
    let (mut builder, root, effect, _) = change_event_root(&mut fixture_constants);
    add_router_summary(&mut builder, EdgeId::new(907));
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect,
                routes: Box::from([route(
                    write_route_id(10),
                    write_target_ordinal(0),
                    edge,
                    effect,
                )]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("the effect discriminator cannot enter connector data fields");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("data input cannot contain its generated effect value")
    }));
}

#[test]
fn router_allows_two_target_fields_to_read_one_value_identity() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let edge = EdgeId::new(903);
    let (mut builder, root, effect, input) = change_event_root(&mut fixture_constants);
    add_router_summary(&mut builder, EdgeId::new(907));
    builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect,
                routes: Box::from([ChangeStreamRoute {
                    when_true: None,
                    route_id: write_route_id(11),
                    write_target_ordinal: write_target_ordinal(0),
                    accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
                    input_mapping: Box::from([
                        (ConnectorWriteFieldToken::from_bytes([12; 32]), input),
                        (ConnectorWriteFieldToken::from_bytes([13; 32]), input),
                    ]),
                    requirements: novarocks_physical_plan::WriteRouteRequirements {
                        colocation: novarocks_physical_plan::WriteColocation::Singleton,
                        layout: novarocks_physical_plan::WriteLayoutPreference::None,
                    },
                    edge,
                }]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("output occurrences may reuse one semantic value identity");
}

#[test]
fn independent_fragment_rejects_duplicate_multicast_destinations() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (builder, root, _, _) = literal_root(&mut fixture_constants);
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Multicast {
                edges: Box::from([EdgeId::new(721), EdgeId::new(721)]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("one edge cannot occur twice in a multicast sink");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("sink contains a duplicate edge destination")
    }));
}

#[test]
fn independent_fragment_rejects_invalid_router_identity_and_layout() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (mut builder, root, _, input) = literal_root(&mut fixture_constants);
    add_router_summary(&mut builder, EdgeId::new(907));
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect: ValueId::new(999_721),
                routes: Box::from([ChangeStreamRoute {
                    when_true: None,
                    route_id: write_route_id(0),
                    write_target_ordinal: write_target_ordinal(1),
                    accepted_effects: Box::default(),
                    input_mapping: Box::default(),
                    requirements: novarocks_physical_plan::WriteRouteRequirements {
                        colocation: novarocks_physical_plan::WriteColocation::ByKey(Box::from([
                            input,
                        ])),
                        layout: novarocks_physical_plan::WriteLayoutPreference::None,
                    },
                    edge: EdgeId::new(721),
                }]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("a router must be complete before fragment publication");
    let messages = errors
        .errors()
        .iter()
        .map(|error| error.message())
        .collect::<Vec<_>>();
    assert!(
        messages
            .iter()
            .any(|message| message.contains("router effect is absent"))
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("unique identities and dense target ordinals"))
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("unique accepted effects"))
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("unique input tokens and root-output values"))
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("requirements must name nonempty exact route inputs"))
    );
}

#[test]
fn independent_fragment_rejects_duplicate_router_identity() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (mut builder, root, effect, input) = change_event_root(&mut fixture_constants);
    add_router_summary(&mut builder, EdgeId::new(907));
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect,
                routes: Box::from([
                    route(
                        write_route_id(7),
                        write_target_ordinal(0),
                        EdgeId::new(721),
                        input,
                    ),
                    route(
                        write_route_id(7),
                        write_target_ordinal(1),
                        EdgeId::new(722),
                        input,
                    ),
                ]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect_err("route identities must be unique");
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("unique identities and dense target ordinals")
    }));
}

#[test]
fn independent_fragment_rejects_router_cut_projection_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let fragment = plan.fragments().get(&FragmentId::new(721)).unwrap();
    let FragmentSink::Router { effect, .. } = fragment.sink() else {
        panic!("expected router")
    };
    let effect = *effect;
    let effect_type = fragment.values().get(&effect).unwrap().ty.clone();
    let mut cuts = fragment_cuts(&plan, fragment.id()).unwrap();
    let route = cuts
        .outbound
        .iter_mut()
        .find(|cut| {
            matches!(
                cut.payload,
                novarocks_physical_plan::ExchangePayloadContract::ConnectorRoute(_)
            )
        })
        .unwrap();
    route.projection[0] = CutValue {
        value: effect,
        ty: effect_type.clone(),
    };
    route.destination_imports[0].source = CutValue {
        value: effect,
        ty: effect_type,
    };
    let errors = validate_fragment(fragment, &cuts)
        .expect_err("the edge projection must match the route input sequence");
    assert!(
        errors.errors().iter().any(|error| {
            error
                .message()
                .contains("router edge projection differs from its exact route input sequence")
        }),
        "{errors:?}"
    );
}

#[test]
fn logical_summary_origin_requires_nonnull_int64_and_its_exact_counter_role() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for (data_type, nullable) in [
        (DataType::Int64, true),
        (DataType::UInt64, false),
        (DataType::Float64, false),
    ] {
        let (mut builder, root, effect, input) = change_event_root(&mut fixture_constants);
        let inserted = builder
            .add_value(
                ty(data_type, nullable),
                ValueOrigin::Summary {
                    field: novarocks_physical_plan::SummaryField::Inserted,
                },
            )
            .unwrap();
        let replaced = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Summary {
                    field: novarocks_physical_plan::SummaryField::Replaced,
                },
            )
            .unwrap();
        let deleted = builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::Summary {
                    field: novarocks_physical_plan::SummaryField::Deleted,
                },
            )
            .unwrap();
        builder.set_summaries(Box::new([novarocks_physical_plan::SummaryOutput {
            edge: EdgeId::new(907),
            columns: novarocks_physical_plan::SummaryColumns::write_counts(
                inserted, replaced, deleted,
            ),
            author: novarocks_physical_plan::SummaryAuthor::RouterSink,
        }]));
        let errors = builder
            .finish_fixture_definition(
                root,
                FragmentSink::Router {
                    effect,
                    routes: Box::from([ChangeStreamRoute {
                        when_true: None,
                        route_id: write_route_id(9),
                        write_target_ordinal: write_target_ordinal(0),
                        accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
                        input_mapping: Box::from([(
                            ConnectorWriteFieldToken::from_bytes([3; 32]),
                            input,
                        )]),
                        requirements: novarocks_physical_plan::WriteRouteRequirements {
                            colocation: novarocks_physical_plan::WriteColocation::Singleton,
                            layout: novarocks_physical_plan::WriteLayoutPreference::None,
                        },
                        edge: EdgeId::new(901),
                    }]),
                },
                dop(),
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap_err();
        assert!(errors.errors().iter().any(|error| {
            error
                .message()
                .contains("summary origin requires its exact declared non-null field type")
        }));
    }
}

#[test]
fn placement_rejects_absent_scan_and_ambiguous_source_sets_before_scheduling() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let self_id = FragmentId::new(721);
    for policy in [
        novarocks_physical_plan::StagePlacementPolicy::ScanWork,
        novarocks_physical_plan::StagePlacementPolicy::FollowSources {
            sources: Box::default(),
        },
        novarocks_physical_plan::StagePlacementPolicy::FollowSources {
            sources: Box::from([self_id]),
        },
        novarocks_physical_plan::StagePlacementPolicy::FollowSources {
            sources: Box::from([FragmentId::new(2), FragmentId::new(2)]),
        },
    ] {
        let (builder, root, _, _) = literal_root(&mut fixture_constants);
        let errors = builder
            .finish_fixture_definition(root, FragmentSink::Noop, dop(), policy)
            .unwrap_err();
        assert!(
            errors
                .errors()
                .iter()
                .any(|error| error.path().contains("stage_placement"))
        );
    }
}

#[test]
fn independently_validated_router_cannot_replace_or_downgrade_its_summary_cut() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = finish_router_writer_plan(RouterWriterShape::Valid, &mut fixture_constants).unwrap();
    let source = plan.fragments().get(&FragmentId::new(721)).unwrap();
    let summary = source
        .summaries()
        .iter()
        .find(|summary| summary.kind() == novarocks_physical_plan::SummaryKind::WriteCounts)
        .unwrap();
    let data = source.nodes()[&source.root()]
        .output
        .columns
        .iter()
        .copied()
        .find(|id| source.values()[id].ty.data_type() == &DataType::Int64)
        .unwrap();
    let mut forged = fragment_cuts(&plan, source.id()).unwrap();
    let cut = forged
        .outbound
        .iter_mut()
        .find(|cut| cut.edge == summary.edge)
        .unwrap();
    let novarocks_physical_plan::ExchangePayloadContract::Summary(proof) = &mut cut.payload else {
        unreachable!()
    };
    let novarocks_physical_plan::SummaryColumns::WriteCounts(fields) = &mut proof.source else {
        unreachable!()
    };
    fields[0] = data;
    cut.projection[0].value = data;
    cut.destination_imports[0].source.value = data;
    let errors = validate_fragment(source, &forged).unwrap_err();
    assert!(
        errors
            .errors()
            .iter()
            .any(|error| error.message().contains("summary cut differs"))
    );

    let mut downgraded = fragment_cuts(&plan, source.id()).unwrap();
    let cut = downgraded
        .outbound
        .iter_mut()
        .find(|cut| cut.edge == summary.edge)
        .unwrap();
    cut.payload = novarocks_physical_plan::ExchangePayloadContract::Relational;
    cut.source_port = novarocks_physical_plan::FragmentOutputPort::Root;
    cut.delivery = novarocks_physical_plan::DeliveryRequirement::DemandDriven;
    let destinations = cut
        .destination_imports
        .iter()
        .map(|import| import.destination)
        .collect::<Vec<_>>();
    cut.projection = source.nodes()[&source.root()]
        .output
        .columns
        .iter()
        .map(|value| CutValue {
            value: *value,
            ty: source.values()[value].ty.clone(),
        })
        .collect();
    cut.destination_imports = cut
        .projection
        .iter()
        .cloned()
        .zip(destinations)
        .map(|(source, destination)| CutImport {
            source,
            destination,
        })
        .collect();
    let errors = validate_fragment(source, &downgraded).unwrap_err();
    assert!(
        errors
            .errors()
            .iter()
            .any(|error| error.message().contains("summary cut differs"))
    );
}

#[test]
fn summary_authors_are_closed_facts_and_kinds_cannot_borrow_a_router() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for (kind, node_author, router_sink) in [
        (
            novarocks_physical_plan::SummaryKind::WriteCounts,
            true,
            true,
        ),
        (
            novarocks_physical_plan::SummaryKind::DeleteVerification,
            true,
            true,
        ),
        (
            novarocks_physical_plan::SummaryKind::DeleteVerification,
            false,
            true,
        ),
        (
            novarocks_physical_plan::SummaryKind::WriteCounts,
            false,
            false,
        ),
    ] {
        let (mut builder, root, effect, input) = change_event_root(&mut fixture_constants);
        let mut values = Vec::new();
        for &field in kind.fields() {
            let data_type = match field.wire_type() {
                novarocks_physical_plan::SummaryWireType::Int64 => DataType::Int64,
                novarocks_physical_plan::SummaryWireType::FixedSizeBinary(width) => {
                    DataType::FixedSizeBinary(i32::from(width))
                }
            };
            values.push(
                builder
                    .add_value(ty(data_type, false), ValueOrigin::Summary { field })
                    .unwrap(),
            );
        }
        let columns = match kind {
            novarocks_physical_plan::SummaryKind::WriteCounts => {
                novarocks_physical_plan::SummaryColumns::write_counts(
                    values[0], values[1], values[2],
                )
            }
            novarocks_physical_plan::SummaryKind::DeleteVerification => {
                novarocks_physical_plan::SummaryColumns::delete_verification(
                    values[0], values[1], values[2], values[3],
                )
            }
        };
        builder.set_summaries(Box::new([novarocks_physical_plan::SummaryOutput {
            edge: EdgeId::new(907),
            columns,
            author: if node_author {
                novarocks_physical_plan::SummaryAuthor::Node(root)
            } else {
                novarocks_physical_plan::SummaryAuthor::RouterSink
            },
        }]));
        let sink = if router_sink {
            FragmentSink::Router {
                effect,
                routes: Box::new([route(
                    write_route_id(9),
                    write_target_ordinal(0),
                    EdgeId::new(901),
                    input,
                )]),
            }
        } else {
            FragmentSink::Noop
        };
        let errors = builder
            .finish_fixture_definition(
                root,
                sink,
                dop(),
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap_err();
        assert!(errors.errors().iter().any(
            |error| error.message() == "summary kind has no exact legal author in its fragment"
        ));
    }
}

#[test]
fn a_fragment_cannot_declare_two_outputs_of_the_same_summary_kind() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (mut builder, root, effect, input) = change_event_root(&mut fixture_constants);
    let summary = add_router_summary(&mut builder, EdgeId::new(907));
    builder.set_summaries(Box::new([
        summary,
        novarocks_physical_plan::SummaryOutput {
            edge: EdgeId::new(908),
            ..summary
        },
    ]));
    let errors = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect,
                routes: Box::new([route(
                    write_route_id(9),
                    write_target_ordinal(0),
                    EdgeId::new(901),
                    input,
                )]),
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap_err();
    assert!(
        errors
            .errors()
            .iter()
            .any(|error| error.message() == "fragment declares a summary kind more than once")
    );
}
