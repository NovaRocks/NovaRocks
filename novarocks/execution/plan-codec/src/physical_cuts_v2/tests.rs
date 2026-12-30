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
use super::*;
use crate::physical_type_v2::{TypeProjectionLimits, decode_type_table, encode_type_table_sources};
use arrow::datatypes::{DataType, Field};
use novarocks_scalar_types::{CompilePhase, OrderedComparisonAlgorithm, PureCompileControl};
use std::{alloc::Layout, sync::Mutex};
const B: usize = 1 << 20;

#[test]
fn content_demand_keeps_its_zero_ordinal() {
    let producer = p::RuntimeFilterProducerTarget::ContentDemand { content_ordinal: 0 };
    assert_eq!(
        read_producer_target(&encode_producer_target(&producer)).unwrap(),
        producer
    );
}
#[test]
fn filter_wire_preserves_the_fieldless_targets() {
    use prost::Message;
    let producer = p::RuntimeFilterProducerTarget::JoinBuildPresence;
    let bytes = encode_producer_target(&producer).encode_to_vec();
    let restored = wire::RuntimeFilterProducerTarget::decode(bytes.as_slice()).unwrap();
    assert_eq!(read_producer_target(&restored).unwrap(), producer);

    // An empty message still selects its case, so none of these reads back
    // as an absent target or as another one.
    for consumer in [
        p::RuntimeFilterConsumerTarget::RequiredScopeScan,
        p::RuntimeFilterConsumerTarget::AggregateTopNScan,
        p::RuntimeFilterConsumerTarget::ContentDemandScan,
    ] {
        let bytes = encode_consumer_target(&consumer).encode_to_vec();
        let restored = wire::RuntimeFilterConsumerTarget::decode(bytes.as_slice()).unwrap();
        assert_eq!(decode_consumer_target(&restored).unwrap(), consumer);
    }
}
const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    stop: Mutex<Option<(usize, CompileControlError)>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, u: u32) -> Result<(), CompileControlError> {
        assert!(u <= 256);
        let mut t = self.trace.lock().unwrap();
        let at = t.len();
        let stop = self.stop.lock().unwrap().clone();
        if let Some((s, _)) = stop {
            assert!(at <= s, "callback after refusal");
        }
        t.push(u);
        match stop {
            Some((s, c)) if s == at => Err(c),
            _ => Ok(()),
        }
    }
}
impl Control {
    fn reset(&self, s: Option<(usize, CompileControlError)>) {
        self.trace.lock().unwrap().clear();
        *self.stop.lock().unwrap() = s;
    }
    fn events(&self) -> Vec<u32> {
        self.trace.lock().unwrap().clone()
    }
}
fn tl() -> TypeProjectionLimits {
    TypeProjectionLimits {
        max_definitions: 10000,
        max_expanded_nodes: 10000,
        max_string_bytes: B,
    }
}
fn limits() -> CutsProjectionLimits {
    CutsProjectionLimits {
        node: Some(NodeProjectionLimits {
            max_input_nodes: 10000,
            max_value_references: 10000,
            max_list_items: 10000,
            max_allocation_requests: 10000,
            max_allocation_request_bytes: 16 * B,
            max_coexisting_source_and_request_bytes: 32 * B,
            max_work: usize::MAX / 8,
            properties: props::PhysicalPropertyProjectionLimits {
                max_value_references: 10000,
                max_allocation_requests: 10000,
                max_allocation_request_bytes: 16 * B,
                max_coexisting_source_and_request_bytes: 32 * B,
                max_work: usize::MAX / 8,
            },
        }),
        binding: Some(BindingProjectionLimits {
            max_definitions: 10000,
            max_type_references: 10000,
            max_allocation_requests: 10000,
            max_request_bytes: 16 * B,
            max_coexisting_source_and_request_bytes: 32 * B,
            max_work: usize::MAX / 8,
        }),
    }
}
fn ty() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, true)
}
fn partition() -> p::EdgePartitioning {
    p::EdgePartitioning {
        source: p::Distribution::Singleton,
        source_multiplicity: p::RowMultiplicity::SingleCopy,
        destination: p::Distribution::Unconstrained,
        destination_multiplicity: p::RowMultiplicity::Replicated,
        routing_only: Box::default(),
    }
}
// Representation-only sparse declarations. Connector-route and writer-result
// payloads occupy separate cuts. The writer cut has no import type occurrence,
// so the independent source order remains route import -> writer field -> the
// two outbound type occurrences. This fixture does not certify a complete graph.
fn cut() -> p::FragmentCuts {
    p::FragmentCuts {
        inbound: Box::from([
            p::InboundFragmentCut {
                merge_keys: Box::default(),
                order: p::ExchangeInputOrder::Unordered,
                edge: p::EdgeId::new(0),
                kind: p::EdgeKind::Stream,
                source_fragment: p::FragmentId::new(u32::MAX),
                destination_node: p::NodeId::new(0),
                imports: Box::from([p::CutImport {
                    source: p::CutValue {
                        value: p::ValueId::new(u32::MAX),
                        ty: ty(),
                    },
                    destination: p::ValueId::new(0),
                }]),
                partitioning: partition(),
                source_port: p::FragmentOutputPort::Root,
                delivery: p::DeliveryRequirement::MustDrain,
                payload: p::ExchangePayloadContract::ConnectorRoute(p::ChangeStreamWriterCut {
                    route_id: ConnectorWriteRouteId::from_bytes([7; 32]),
                    write_target_ordinal: WriteTargetOrdinal::try_new(4095).unwrap(),
                    fields: Box::from([p::ChangeStreamWriterCutField {
                        token: ConnectorWriteFieldToken::from_bytes([9; 32]),
                        source: p::ValueId::new(0),
                        destination: p::ValueId::new(u32::MAX),
                    }]),
                }),
            },
            p::InboundFragmentCut {
                merge_keys: Box::default(),
                order: p::ExchangeInputOrder::Unordered,
                edge: p::EdgeId::new(1),
                kind: p::EdgeKind::Stream,
                source_fragment: p::FragmentId::new(2),
                destination_node: p::NodeId::new(1),
                imports: Box::default(),
                partitioning: partition(),
                source_port: p::FragmentOutputPort::Root,
                delivery: p::DeliveryRequirement::MustDrain,
                payload: p::ExchangePayloadContract::WriterResults(p::WriterResultCut {
                    write_target_ordinal: WriteTargetOrdinal::try_new(0).unwrap(),
                    schema_revision: u32::MAX,
                    fields: Box::from([p::WriterResultCutField {
                        source: p::ValueId::new(u32::MAX),
                        destination: p::ValueId::new(0),
                        name: "雪\0".into(),
                        ty: ty(),
                        role: p::WriterRelationFieldRole::Auxiliary,
                    }]),
                }),
            },
        ]),
        outbound: Box::from([p::OutboundFragmentCut {
            merge_keys: Box::default(),
            order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
            edge: p::EdgeId::new(u32::MAX),
            kind: p::EdgeKind::CteMulticast(p::CteDeliveryMode::Coupled),
            destination_fragment: p::FragmentId::new(0),
            destination_node: p::NodeId::new(u32::MAX),
            projection: Box::from([p::CutValue {
                value: p::ValueId::new(0),
                ty: ty(),
            }]),
            destination_imports: Box::from([p::CutImport {
                source: p::CutValue {
                    value: p::ValueId::new(0),
                    ty: ty(),
                },
                destination: p::ValueId::new(u32::MAX),
            }]),
            partitioning: partition(),
            source_port: p::FragmentOutputPort::Root,
            delivery: p::DeliveryRequirement::DemandDriven,
            payload: p::ExchangePayloadContract::Relational,
        }]),
        runtime_filters: Box::default(),
    }
}
fn raw_route(cut: &wire::InboundFragmentCut) -> &wire::ChangeStreamWriterCut {
    match cut.payload.as_ref().expect("explicit cut payload") {
        wire::inbound_fragment_cut::Payload::ChangeStreamWriter(route) => route,
        _ => panic!("expected connector route payload"),
    }
}
fn raw_route_mut(cut: &mut wire::InboundFragmentCut) -> &mut wire::ChangeStreamWriterCut {
    match cut.payload.as_mut().expect("explicit cut payload") {
        wire::inbound_fragment_cut::Payload::ChangeStreamWriter(route) => route,
        _ => panic!("expected connector route payload"),
    }
}
fn raw_writer(cut: &wire::InboundFragmentCut) -> &wire::WriterResultCut {
    match cut.payload.as_ref().expect("explicit cut payload") {
        wire::inbound_fragment_cut::Payload::WriterResult(writer) => writer,
        _ => panic!("expected writer result payload"),
    }
}
fn raw_writer_mut(cut: &mut wire::InboundFragmentCut) -> &mut wire::WriterResultCut {
    match cut.payload.as_mut().expect("explicit cut payload") {
        wire::inbound_fragment_cut::Payload::WriterResult(writer) => writer,
        _ => panic!("expected writer result payload"),
    }
}
fn run<T>(
    control: &Control,
    phase: CompilePhase,
    f: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let mut w = CompileCheckpoints::try_new(control, phase)?;
    let r = f(&mut w);
    if matches!(&r, Err(E::Control(_))) {
        return r;
    }
    w.finish()?;
    r
}
fn encode(
    p: &p::FragmentCuts,
    c: &Control,
    l: CutsProjectionLimits,
) -> Result<(wire::FragmentCuts, NodeProjectionFacts), E> {
    let roots = [(0, ty())];
    c.reset(None);
    let t = encode_type_table_sources(&roots, &[], tl(), c).unwrap();
    c.reset(None);
    let mut n = 0;
    types_physical(p, |_| {
        n += 1;
        Ok(())
    })
    .unwrap();
    let ids = vec![0; n];
    run(c, CompilePhase::Encode, |w| {
        encode_fragment_cuts_observed(
            p,
            EncodedCutsContext {
                types: &t,
                type_ids: &CutsTypeIds::new(p, &ids),
                source_retained_bytes: B,
                limits: l,
            },
            &mut |_| Ok(()),
            w,
        )
    })
}
fn decode(
    p: &wire::FragmentCuts,
    c: &Control,
    l: CutsProjectionLimits,
) -> Result<(p::FragmentCuts, NodeProjectionFacts), E> {
    let roots = [(0, ty())];
    c.reset(None);
    let t = encode_type_table_sources(&roots, &[], tl(), c).unwrap();
    let d = decode_type_table(t.as_wire(), tl(), c).unwrap();
    c.reset(None);
    run(c, CompilePhase::Decode, |w| {
        decode_fragment_cuts_observed(p, &d, B, l, &mut |_| Ok(()), w)
    })
}
#[test]
fn full_cut_fields_have_independent_sparse_wire_oracle() {
    let c = Control::default();
    let src = cut();
    let (raw, _) = encode(&src, &c, limits()).unwrap();
    let x = &raw.inbound[0];
    assert_eq!(
        (x.edge_id, x.source_fragment_id, x.destination_node_id),
        (Some(0), Some(u32::MAX), Some(0))
    );
    assert_eq!(
        x.imports[0],
        wire::CutImport {
            source: Some(wire::CutValue {
                value_id: Some(u32::MAX),
                value_type_id: Some(0)
            }),
            destination_value_id: Some(0)
        }
    );
    assert_eq!(raw_route(x).route_id, [7; 32]);
    assert_eq!(raw_route(x).fields[0].field_token, [9; 32]);
    assert_eq!(raw_route(x).write_target_ordinal, 4095);
    assert_eq!(raw_writer(&raw.inbound[1]).schema_revision, u32::MAX);
    assert_eq!(raw_writer(&raw.inbound[1]).fields[0].name, "雪\0");
    assert_eq!(
        raw_writer(&raw.inbound[1]).fields[0].role,
        wire::WriterRelationFieldRole::Auxiliary as i32
    );
    assert_eq!(raw.outbound[0].kind, wire::EdgeKind::CteMulticast as i32);
    assert_eq!(
        raw.outbound[0].order,
        wire::ExchangeInputOrder::Unordered as i32
    );
    assert!(raw.outbound[0].merge_keys.is_empty());
    assert_eq!(
        raw.outbound[0].cte_delivery_mode,
        Some(wire::CteDeliveryMode::Coupled as i32)
    );
    let (owned, _) = decode(&raw, &c, limits()).unwrap();
    assert_eq!(owned, src);
}
#[test]
fn cte_delivery_mode_survives_protobuf_and_preflight_refuses_invalid_presence() {
    use prost::Message;

    let control = Control::default();
    let mut input = cut();
    let outbound = &mut input.outbound[0];
    outbound.kind = p::EdgeKind::CteMulticast(p::CteDeliveryMode::Retained);
    input.inbound[0] = p::InboundFragmentCut {
        merge_keys: Box::default(),
        order: p::ExchangeInputOrder::Unordered,
        edge: outbound.edge,
        kind: outbound.kind,
        source_fragment: p::FragmentId::new(1),
        destination_node: outbound.destination_node,
        imports: outbound.destination_imports.clone(),
        partitioning: outbound.partitioning.clone(),
        source_port: outbound.source_port,
        payload: outbound.payload.clone(),
        delivery: outbound.delivery,
    };
    let (wire, _) = encode(&input, &control, limits()).unwrap();
    let wire = wire::FragmentCuts::decode(wire.encode_to_vec().as_slice()).unwrap();
    assert_eq!(
        wire.inbound[0].cte_delivery_mode,
        Some(wire::CteDeliveryMode::Retained as i32)
    );
    assert_eq!(
        wire.outbound[0].cte_delivery_mode,
        wire.inbound[0].cte_delivery_mode
    );
    assert_eq!(wire.inbound[1].cte_delivery_mode, None);
    assert_eq!(decode(&wire, &control, limits()).unwrap().0, input);

    for invalid in [None, Some(0), Some(i32::MAX)] {
        let mut bad_inbound = wire.clone();
        bad_inbound.inbound[0].cte_delivery_mode = invalid;
        assert!(decode(&bad_inbound, &control, limits()).is_err());

        let mut bad_outbound = wire.clone();
        bad_outbound.outbound[0].cte_delivery_mode = invalid;
        assert!(decode(&bad_outbound, &control, limits()).is_err());
    }
    let mut wrong_kind = wire;
    wrong_kind.inbound[0].kind = wire::EdgeKind::Stream as i32;
    assert!(decode(&wrong_kind, &control, limits()).is_err());
}

fn endpoint() -> p::RuntimeFilterEndpoint {
    p::RuntimeFilterEndpoint {
        fragment: p::FragmentId::new(u32::MAX),
        node: p::NodeId::new(0),
        values: Box::from([
            p::ValueId::new(0),
            p::ValueId::new(u32::MAX),
            p::ValueId::new(0),
        ]),
    }
}
fn filter() -> p::FragmentRuntimeFilter {
    p::FragmentRuntimeFilter {
        id: p::RuntimeFilterId::new(u32::MAX),
        domain: p::RuntimeFilterDomain::Ordered {
            key: p::RuntimeFilterOrderKey {
                ty: ty(),
                direction: p::SortDirection::Descending,
                null_ordering: p::NullOrdering::Last,
            },
            inclusive: false,
            comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        producer: Some(p::FragmentRuntimeFilterProducer {
            endpoint: endpoint(),
            apply_point: p::RuntimeFilterApplyPoint::NodeInput { input_ordinal: 5 },
            binding_id: std::num::NonZeroU32::new(u32::MAX).unwrap(),
            target: p::RuntimeFilterProducerTarget::AggregateTopNKey {
                group_key_ordinal: 4,
                topn: p::NodeId::new(u32::MAX),
                phase: p::TopNPhase::Final,
                order_key_ordinal: 9,
                limit: u64::MAX,
                offset: u64::MAX - 1,
                direction: p::SortDirection::Ascending,
                null_ordering: p::NullOrdering::First,
            },
        }),
        consumers: Box::from([p::FragmentRuntimeFilterConsumer {
            binding_id: std::num::NonZeroU32::new(1 << 31).unwrap(),
            consumer: p::RuntimeFilterConsumer {
                endpoint: endpoint(),
                apply_point: p::RuntimeFilterApplyPoint::ScanSource,
                capabilities: Box::from([
                    p::RuntimeFilterArtifactCapability::Membership,
                    p::RuntimeFilterArtifactCapability::OrderedRange,
                    p::RuntimeFilterArtifactCapability::EmptyDomain,
                ]),
                activation: p::RuntimeFilterConsumerActivation::NonBlockingLive {
                    late_apply: p::LateApplyGranularity::File,
                },
                target: p::RuntimeFilterConsumerTarget::AggregateTopNScan,
            },
        }]),
    }
}
#[test]
fn runtime_filter_endpoints_preserve_sparse_unsigned_binding_ids_and_targets() {
    let c = Control::default();
    let src = p::FragmentCuts {
        runtime_filters: Box::from([filter()]),
        ..Default::default()
    };
    let (raw, _) = encode(&src, &c, limits()).unwrap();
    let f = &raw.runtime_filters[0];
    assert_eq!(f.producer.as_ref().unwrap().binding_id, Some(u32::MAX));
    assert_eq!(f.consumers[0].binding_id, Some(1 << 31));
    assert_eq!(
        f.consumers[0].endpoint.as_ref().unwrap().value_ids,
        [0, u32::MAX, 0]
    );
    assert!(matches!(
        f.consumers[0].target.as_ref().unwrap().kind,
        Some(wire::runtime_filter_consumer_target::Kind::AggregateTopnScan(_))
    ));
    let Some(wire::runtime_filter_producer_target::Kind::AggregateTopnKey(t)) =
        &f.producer.as_ref().unwrap().target.as_ref().unwrap().kind
    else {
        panic!("wrong producer")
    };
    assert_eq!((t.limit, t.offset), (u64::MAX, u64::MAX - 1));
    assert_eq!(decode(&raw, &c, limits()).unwrap().0, src);

    // A fragment that only consumes the filter has no producer on the wire.
    let mut consumed = src;
    consumed.runtime_filters[0].producer = None;
    let (raw, _) = encode(&consumed, &c, limits()).unwrap();
    assert!(raw.runtime_filters[0].producer.is_none());
    assert_eq!(decode(&raw, &c, limits()).unwrap().0, consumed);
}
#[test]
fn remaining_closed_options_preserve_authored_phase_and_activation() {
    let c = Control::default();
    let mut f = filter();
    f.domain = p::RuntimeFilterDomain::Membership {
        ty: ty(),
        null_semantics: p::RuntimeFilterNullSemantics::NullSafeEqual,
    };
    let producer = f.producer.as_mut().unwrap();
    producer.target = p::RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal: 7 };
    producer.apply_point = p::RuntimeFilterApplyPoint::NodeOutput;
    let base = f.consumers[0].consumer.clone();
    f.consumers = [
        p::RuntimeFilterConsumer {
            activation: p::RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: p::RuntimeFilterConsumerTarget::JoinProbeKey,
            ..base.clone()
        },
        p::RuntimeFilterConsumer {
            activation: p::RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                late_apply: p::LateApplyGranularity::Row,
            },
            target: p::RuntimeFilterConsumerTarget::ScanField,
            ..base.clone()
        },
        p::RuntimeFilterConsumer {
            activation: p::RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: p::LateApplyGranularity::Batch,
            },
            ..base.clone()
        },
        p::RuntimeFilterConsumer {
            activation: p::RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: p::LateApplyGranularity::RowGroup,
            },
            ..base.clone()
        },
        p::RuntimeFilterConsumer {
            activation: p::RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: p::LateApplyGranularity::Split,
            },
            ..base
        },
    ]
    .into_iter()
    .enumerate()
    .map(|(i, consumer)| p::FragmentRuntimeFilterConsumer {
        binding_id: std::num::NonZeroU32::new(i as u32 + 1).unwrap(),
        consumer,
    })
    .collect();
    let source = p::FragmentCuts {
        runtime_filters: Box::from([f]),
        ..Default::default()
    };
    let (raw, _) = encode(&source, &c, limits()).unwrap();
    let f = &raw.runtime_filters[0];
    assert!(matches!(
        f.consumers[0].activation.as_ref().unwrap().kind,
        Some(wire::runtime_filter_consumer_activation::Kind::BlockingSnapshot(_))
    ));
    assert!(matches!(
        f.consumers[1].target.as_ref().unwrap().kind,
        Some(wire::runtime_filter_consumer_target::Kind::JoinKeyScan(_))
    ));
    assert_eq!(decode(&raw, &c, limits()).unwrap().0, source);
    for phase in [
        p::TopNPhase::Single,
        p::TopNPhase::Partial,
        p::TopNPhase::Final,
    ] {
        let x = p::RuntimeFilterProducerTarget::AggregateTopNKey {
            group_key_ordinal: 0,
            topn: p::NodeId::new(0),
            phase,
            order_key_ordinal: 0,
            limit: 0,
            offset: u64::MAX,
            direction: p::SortDirection::Ascending,
            null_ordering: p::NullOrdering::First,
        };
        assert_eq!(
            read_producer_target(&encode_producer_target(&x)).unwrap(),
            x
        );
    }
    let mut source = source;
    source.runtime_filters[0].domain = p::RuntimeFilterDomain::Membership {
        ty: ty(),
        null_semantics: p::RuntimeFilterNullSemantics::NeverMatches,
    };
    source.inbound = cut().inbound;
    source.inbound[0].kind = p::EdgeKind::ChangeStreamRouter;
    assert_eq!(
        decode(&encode(&source, &c, limits()).unwrap().0, &c, limits())
            .unwrap()
            .0,
        source
    );
}
#[test]
fn missing_closed_headers_and_remote_reference_presence_refuse_without_local_lookup() {
    let c = Control::default();
    let mut src = cut();
    src.runtime_filters = Box::from([filter()]);
    let (raw, _) = encode(&src, &c, limits()).unwrap();
    for case in 0..22 {
        let mut x = raw.clone();
        match case {
            0 => x.inbound[0].edge_id = None,
            1 => x.inbound[0].source_fragment_id = None,
            2 => x.inbound[0].destination_node_id = None,
            3 => x.inbound[0].imports[0].source = None,
            4 => x.inbound[0].imports[0].destination_value_id = None,
            5 => x.inbound[0].partitioning = None,
            6 => x.inbound[0].kind = 0,
            7 => raw_route_mut(&mut x.inbound[0])
                .route_id
                .pop()
                .map(|_| ())
                .unwrap(),
            8 => raw_route_mut(&mut x.inbound[0]).fields[0]
                .field_token
                .push(0),
            9 => raw_route_mut(&mut x.inbound[0]).write_target_ordinal = i32::MAX as u32 + 1,
            10 => raw_writer_mut(&mut x.inbound[1]).fields[0].role = i32::MAX,
            11 => x.runtime_filters[0].domain = None,
            12 => x.runtime_filters[0].producer.as_mut().unwrap().binding_id = None,
            13 => x.runtime_filters[0].consumers[0].binding_id = None,
            14 => {
                x.runtime_filters[0].consumers[0]
                    .activation
                    .as_mut()
                    .unwrap()
                    .kind = None
            }
            15 => x.runtime_filters[0].consumers[0].capabilities[0] = 0,
            16 => x.inbound[0].payload = None,
            17 => x.inbound[0].source_port = 0,
            18 => x.inbound[0].source_port = i32::MAX,
            19 => x.inbound[0].delivery = 0,
            20 => x.inbound[0].delivery = i32::MAX,
            _ => x.outbound[0].payload = None,
        }
        assert!(
            matches!(
                decode(&x, &c, limits()),
                Err(E::InvalidShape(_)) | Err(E::Properties(_))
            ),
            "case {case}"
        );
    }
    let mut wrong = raw.clone();
    wrong.inbound[0].imports[0]
        .source
        .as_mut()
        .unwrap()
        .value_type_id = Some(77);
    assert!(matches!(
        decode(&wrong, &c, limits()),
        Err(E::InvalidShape("cut value type is unknown"))
    ));
}
#[test]
fn independent_container_layout_and_all_seven_exact_under_envelopes() {
    let c = Control::default();
    let source = p::FragmentCuts {
        inbound: Box::from([p::InboundFragmentCut {
            merge_keys: Box::default(),
            order: p::ExchangeInputOrder::Unordered,
            edge: p::EdgeId::new(0),
            kind: p::EdgeKind::Stream,
            source_fragment: p::FragmentId::new(u32::MAX),
            destination_node: p::NodeId::new(0),
            imports: Box::from([p::CutImport {
                source: p::CutValue {
                    value: p::ValueId::new(0),
                    ty: ty(),
                },
                destination: p::ValueId::new(0),
            }]),
            partitioning: partition(),
            source_port: p::FragmentOutputPort::Root,
            delivery: p::DeliveryRequirement::DemandDriven,
            payload: p::ExchangePayloadContract::Relational,
        }]),
        ..Default::default()
    };
    let (raw, ef) = encode(&source, &c, limits()).unwrap();
    let (_, df) = decode(&raw, &c, limits()).unwrap();
    let eb = Layout::array::<wire::InboundFragmentCut>(1).unwrap().size()
        + Layout::array::<wire::CutImport>(1).unwrap().size();
    let db = 2
        * (Layout::array::<p::InboundFragmentCut>(1).unwrap().size()
            + Layout::array::<p::CutImport>(1).unwrap().size());
    assert_eq!(
        (
            ef.allocation_requests_upper_bound,
            ef.allocation_request_bytes_upper_bound
        ),
        (2, eb)
    );
    assert_eq!(
        (
            df.allocation_requests_upper_bound,
            df.allocation_request_bytes_upper_bound
        ),
        (4, db)
    );
    for receiving in [false, true] {
        let f = if receiving { df } else { ef };
        let mut exact = limits();
        exact.node.as_mut().unwrap().max_input_nodes = f.input_node_count;
        exact.node.as_mut().unwrap().max_value_references = f.value_reference_count;
        exact.node.as_mut().unwrap().max_list_items = f.list_item_count;
        exact.node.as_mut().unwrap().max_allocation_requests = f.allocation_requests_upper_bound;
        exact.node.as_mut().unwrap().max_allocation_request_bytes =
            f.allocation_request_bytes_upper_bound;
        exact
            .node
            .as_mut()
            .unwrap()
            .max_coexisting_source_and_request_bytes =
            f.coexisting_source_and_request_bytes_upper_bound;
        exact.node.as_mut().unwrap().max_work = f.cumulative_work_upper_bound;
        if receiving {
            decode(&raw, &c, exact).unwrap();
        } else {
            encode(&source, &c, exact).unwrap();
        }
        for axis in 0..7 {
            let mut l = exact;
            let v = match axis {
                0 => &mut l.node.as_mut().unwrap().max_input_nodes,
                1 => &mut l.node.as_mut().unwrap().max_value_references,
                2 => &mut l.node.as_mut().unwrap().max_list_items,
                3 => &mut l.node.as_mut().unwrap().max_allocation_requests,
                4 => &mut l.node.as_mut().unwrap().max_allocation_request_bytes,
                5 => {
                    &mut l
                        .node
                        .as_mut()
                        .unwrap()
                        .max_coexisting_source_and_request_bytes
                }
                _ => &mut l.node.as_mut().unwrap().max_work,
            };
            assert!(*v > 0);
            *v -= 1;
            let error = if receiving {
                decode(&raw, &c, l).unwrap_err()
            } else {
                encode(&source, &c, l).unwrap_err()
            };
            assert!(
                matches!(error, E::Control(CompileControlError::ResourceExhausted)),
                "axis {axis}"
            );
        }
    }
}
#[test]
fn normalized_occurrence_copies_share_complete_binding_and_count_only_cut_containers() {
    use std::{collections::HashMap, sync::Arc};
    let c = Control::default();
    let field = Arc::new(
        Field::new("雪", DataType::Int64, false)
            .with_metadata(HashMap::from([("tag".into(), "exact".into())])),
    );
    let full = FunctionValueType::new(
        DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Struct(vec![Arc::clone(&field)].into())),
        ),
        true,
    );
    let mut source = cut();
    source.outbound = Box::default();
    // This test isolates one relational import owner; the separate writer cut
    // is outside its source and cannot consume another type occurrence.
    source.inbound = Box::from([source.inbound[0].clone()]);
    source.inbound[0].payload = p::ExchangePayloadContract::Relational;
    source.inbound[0].delivery = p::DeliveryRequirement::DemandDriven;
    source.inbound[0].imports[0].source.ty = full;
    let roots = [(u32::MAX, source.inbound[0].imports[0].source.ty.clone())];
    let encoded = encode_type_table_sources(&roots, &[], tl(), &c).unwrap();
    let decoded = decode_type_table(encoded.as_wire(), tl(), &c).unwrap();
    c.reset(None);
    let (raw, _) = run(&c, CompilePhase::Encode, |w| {
        encode_fragment_cuts_observed(
            &source,
            EncodedCutsContext {
                types: &encoded,
                type_ids: &CutsTypeIds::new(&source, &[u32::MAX]),
                source_retained_bytes: B,
                limits: limits(),
            },
            &mut |_| Ok(()),
            w,
        )
    })
    .unwrap();
    c.reset(None);
    let (out, facts) = run(&c, CompilePhase::Decode, |w| {
        decode_fragment_cuts_observed(&raw, &decoded, B, limits(), &mut |_| Ok(()), w)
    })
    .unwrap();
    assert_eq!(out, source);
    let expected = 2
        * (Layout::array::<p::InboundFragmentCut>(1).unwrap().size()
            + Layout::array::<p::CutImport>(1).unwrap().size());
    assert_eq!(facts.allocation_requests_upper_bound, 4);
    assert_eq!(facts.allocation_request_bytes_upper_bound, expected);
    let actual = &out.inbound[0].imports[0].source.ty;
    let original = decoded.value_type(u32::MAX).unwrap();
    assert!(std::ptr::eq(actual.data_type(), original.data_type()));
    let DataType::Struct(fields) = actual.data_type() else {
        panic!("normalized Struct")
    };
    assert_eq!(fields[0].name(), "雪");
    assert!(fields[0].metadata().as_arc().is_none());
    assert_eq!(field.metadata()["tag"], "exact");
}

#[test]
fn every_actual_success_and_ordinary_tail_callback_preserves_three_primary_causes() {
    let c = Control::default();
    let source = cut();
    let roots = [(0, ty())];
    let t = encode_type_table_sources(&roots, &[], tl(), &c).unwrap();
    let d = decode_type_table(t.as_wire(), tl(), &c).unwrap();
    let ids = [0; 4];
    c.reset(None);
    let raw = run(&c, CompilePhase::Encode, |w| {
        encode_fragment_cuts_observed(
            &source,
            EncodedCutsContext {
                types: &t,
                type_ids: &CutsTypeIds::new(&source, &ids),
                source_retained_bytes: B,
                limits: limits(),
            },
            &mut |_| Ok(()),
            w,
        )
    })
    .unwrap()
    .0;
    for receiving in [false, true] {
        for ordinary in [false, true] {
            let mut raw = raw.clone();
            if ordinary {
                raw.inbound[0].imports[0].source = None;
            }
            let bad_ids = [0; 3];
            let chosen = if ordinary { &bad_ids[..] } else { &ids[..] };
            let call = |w: &mut CompileCheckpoints<'_>| {
                if receiving {
                    decode_fragment_cuts_observed(&raw, &d, B, limits(), &mut |_| Ok(()), w)
                        .map(|_| ())
                } else {
                    encode_fragment_cuts_observed(
                        &source,
                        EncodedCutsContext {
                            types: &t,
                            type_ids: &CutsTypeIds::new(&source, chosen),
                            source_retained_bytes: B,
                            limits: limits(),
                        },
                        &mut |_| Ok(()),
                        w,
                    )
                    .map(|_| ())
                }
            };
            c.reset(None);
            let result = run(
                &c,
                if receiving {
                    CompilePhase::Decode
                } else {
                    CompilePhase::Encode
                },
                call,
            );
            assert_eq!(result.is_err(), ordinary);
            let baseline = c.events();
            assert!(!baseline.is_empty());
            for at in 0..baseline.len() {
                for cause in CAUSES {
                    c.reset(Some((at, cause.clone())));
                    assert!(
                        matches!(run(&c,if receiving{CompilePhase::Decode}else{CompilePhase::Encode},call),Err(E::Control(e)) if e==cause)
                    );
                    assert_eq!(c.events(), baseline[..=at]);
                }
            }
        }
    }
}
#[test]
fn source_namespace_loans_and_known_numeric_refusal_precede_late_control() {
    let c = Control::default();
    let source = cut();
    let roots = [(0, ty())];
    let t = encode_type_table_sources(&roots, &[], tl(), &c).unwrap();
    let d = decode_type_table(t.as_wire(), tl(), &c).unwrap();
    let ids = [0; 4];
    let equal = source.clone();
    c.reset(None);
    assert!(matches!(
        run(&c, CompilePhase::Encode, |w| encode_fragment_cuts_observed(
            &source,
            EncodedCutsContext {
                types: &t,
                type_ids: &CutsTypeIds::new(&equal, &ids),
                source_retained_bytes: B,
                limits: limits()
            },
            &mut |_| Ok(()),
            w
        )),
        Err(E::InvalidShape(
            "cut type view belongs to a different source"
        ))
    ));
    let raw = encode(&source, &c, limits()).unwrap().0;
    for receiving in [false, true] {
        for cause in CAUSES {
            c.reset(Some((1, cause)));
            let mut l = limits();
            l.node.as_mut().unwrap().max_allocation_requests = 0;
            let error = run(
                &c,
                if receiving {
                    CompilePhase::Decode
                } else {
                    CompilePhase::Encode
                },
                |w| {
                    for _ in 0..255 {
                        w.step()?;
                    }
                    if receiving {
                        decode_fragment_cuts_observed(&raw, &d, B, l, &mut |_| Ok(()), w)
                            .map(|_| ())
                    } else {
                        encode_fragment_cuts_observed(
                            &source,
                            EncodedCutsContext {
                                types: &t,
                                type_ids: &CutsTypeIds::new(&source, &ids),
                                source_retained_bytes: B,
                                limits: l,
                            },
                            &mut |_| Ok(()),
                            w,
                        )
                        .map(|_| ())
                    }
                },
            )
            .unwrap_err();
            assert!(matches!(
                error,
                E::Control(CompileControlError::ResourceExhausted)
            ));
            assert_eq!(c.events(), [0]);
        }
    }
    let mut too_big = raw.clone();
    too_big.inbound.reserve_exact(10000);
    c.reset(None);
    let source_floor = size_of::<wire::FragmentCuts>()
        + Layout::array::<wire::InboundFragmentCut>(too_big.inbound.capacity())
            .unwrap()
            .size();
    assert!(matches!(
        run(&c, CompilePhase::Decode, |w| decode_fragment_cuts_observed(
            &too_big,
            &d,
            source_floor - 1,
            limits(),
            &mut |_| Ok(()),
            w
        )),
        Err(E::InvalidShape("cuts source invoice omits retained source"))
    ));
}
#[test]
fn actual_wide_imports_preserve_order_and_sample_real_quantum() {
    let c = Control::default();
    let mut source = cut();
    source.outbound = Box::default();
    // This test isolates one relational import owner; the separate writer cut
    // is outside its source and cannot consume another type occurrence.
    source.inbound = Box::from([source.inbound[0].clone()]);
    source.inbound[0].payload = p::ExchangePayloadContract::Relational;
    source.inbound[0].delivery = p::DeliveryRequirement::DemandDriven;
    source.inbound[0].imports = (0..320)
        .map(|i| p::CutImport {
            source: p::CutValue {
                value: p::ValueId::new(if i % 2 == 0 { u32::MAX } else { i }),
                ty: ty(),
            },
            destination: p::ValueId::new(i),
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let roots = [(0, ty())];
    let t = encode_type_table_sources(&roots, &[], tl(), &c).unwrap();
    let d = decode_type_table(t.as_wire(), tl(), &c).unwrap();
    let ids = vec![0; 320];
    c.reset(None);
    let (raw, _) = run(&c, CompilePhase::Encode, |w| {
        encode_fragment_cuts_observed(
            &source,
            EncodedCutsContext {
                types: &t,
                type_ids: &CutsTypeIds::new(&source, &ids),
                source_retained_bytes: B,
                limits: limits(),
            },
            &mut |_| Ok(()),
            w,
        )
    })
    .unwrap();
    for (i, x) in raw.inbound[0].imports.iter().enumerate() {
        assert_eq!(x.destination_value_id, Some(i as u32));
        assert_eq!(x.source.as_ref().unwrap().value_type_id, Some(0));
        assert_eq!(
            x.source.as_ref().unwrap().value_id,
            Some(if i % 2 == 0 { u32::MAX } else { i as u32 })
        );
    }
    for receiving in [false, true] {
        let call = |w: &mut CompileCheckpoints<'_>| {
            if receiving {
                decode_fragment_cuts_observed(&raw, &d, B, limits(), &mut |_| Ok(()), w).map(|x| {
                    assert_eq!(x.0.inbound[0].imports.len(), 320);
                    assert_eq!(x.0.inbound[0].imports[319].destination.get(), 319);
                })
            } else {
                encode_fragment_cuts_observed(
                    &source,
                    EncodedCutsContext {
                        types: &t,
                        type_ids: &CutsTypeIds::new(&source, &ids),
                        source_retained_bytes: B,
                        limits: limits(),
                    },
                    &mut |_| Ok(()),
                    w,
                )
                .map(|_| ())
            }
        };
        c.reset(None);
        run(
            &c,
            if receiving {
                CompilePhase::Decode
            } else {
                CompilePhase::Encode
            },
            call,
        )
        .unwrap();
        let baseline = c.events();
        let quantum = baseline
            .iter()
            .position(|u| *u == 256)
            .expect("real owned source loops reach quantum");
        for at in [0, quantum, baseline.len() - 1] {
            for cause in CAUSES {
                c.reset(Some((at, cause.clone())));
                assert!(
                    matches!(run(&c,if receiving{CompilePhase::Decode}else{CompilePhase::Encode},call),Err(E::Control(e)) if e==cause)
                );
                assert_eq!(c.events(), baseline[..=at]);
            }
        }
    }
}
#[test]
fn lawful_original_checked_package_cuts_project_without_fake_topology() {
    use novarocks_connector_types as c;
    let selected_catalog_name = c::CatalogName::try_from_canonical("lake").unwrap();
    let catalog = c::CatalogHandle::new(
        selected_catalog_name.clone(),
        c::CatalogVersion::from_bytes([7; 32]),
    );
    let connector = c::ConnectorName::parse("iceberg").unwrap();
    let binding = c::ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let payload = c::ConnectorEncodedPayload::new(
        c::ConnectorEnvelopeHeader::new(connector, catalog, c::ConnectorCodecCategory::WriteHandle),
        vec![7u8].into(),
    );
    let recipe = c::ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        c::ConnectorWriteInputShape::Data {
            fields: vec![c::ConnectorWriteFieldBinding::new(
                c::ConnectorWriteFieldToken::from_bytes([0; 32]),
                Field::new("x", DataType::Int64, false),
            )],
        },
    )
    .unwrap();
    let package = crate::physical_type_v2::tests::sender::checked_writer_package(recipe);
    assert!(!package.cuts().outbound.is_empty() || !package.cuts().inbound.is_empty());
    let cuts = package.cuts();
    let mut roots = Vec::new();
    types_physical(cuts, |t| {
        roots.push((roots.len() as u32, t.clone()));
        Ok(())
    })
    .unwrap();
    let ids = (0..roots.len() as u32).collect::<Vec<_>>();
    let c = Control::default();
    let t = encode_type_table_sources(&roots, &[], tl(), &c).unwrap();
    let d = decode_type_table(t.as_wire(), tl(), &c).unwrap();
    c.reset(None);
    let (raw, _) = run(&c, CompilePhase::Encode, |w| {
        encode_fragment_cuts_observed(
            cuts,
            EncodedCutsContext {
                types: &t,
                type_ids: &CutsTypeIds::new(cuts, &ids),
                source_retained_bytes: B,
                limits: limits(),
            },
            &mut |_| Ok(()),
            w,
        )
    })
    .unwrap();
    let expected = &cuts.outbound[0];
    assert_eq!(raw.outbound[0].edge_id, Some(expected.edge.get()));
    assert_eq!(
        raw.outbound[0].destination_fragment_id,
        Some(expected.destination_fragment.get())
    );
    assert_eq!(
        raw.outbound[0]
            .projection
            .iter()
            .map(|v| v.value_id.unwrap())
            .collect::<Vec<_>>(),
        expected
            .projection
            .iter()
            .map(|v| v.value.get())
            .collect::<Vec<_>>()
    );
    c.reset(None);
    let (decoded, _) = run(&c, CompilePhase::Decode, |w| {
        decode_fragment_cuts_observed(&raw, &d, B, limits(), &mut |_| Ok(()), w)
    })
    .unwrap();
    assert_eq!(&decoded, cuts);
    let mut original_input = package.into_input();
    original_input.cuts = decoded;
    let admitted = p::FragmentPackage::try_new(
        original_input,
        p::FragmentPackageAdmission {
            source_retained_bytes: 128 * B,
            property_projection_limits: p::PropertyProofProjectionLimits {
                max_request_bytes: 64 * B,
                max_coexisting_bytes: 512 * B,
                max_projection_work: 128 * B,
            },
        },
        &c,
    );
    assert!(admitted.is_ok());
}
#[test]
fn position_contributions_and_final_shards_roundtrip_as_distinct_cut_roles() {
    use prost::Message;

    let control = Control::default();
    let mut physical = cut();
    let group = ConnectorMutationContributionGroupId::from_bytes([11; 32]);
    let p::ExchangePayloadContract::ConnectorRoute(route) = &physical.inbound[0].payload else {
        panic!("expected connector route");
    };
    let route = route.clone();
    let target = route.write_target_ordinal;
    physical.inbound[0].payload = p::ExchangePayloadContract::PositionContribution { group, route };
    physical.inbound[1].payload = p::ExchangePayloadContract::PositionShards { group, target };
    physical.inbound[1].order = p::ExchangeInputOrder::OrderedPerStream;
    physical.outbound[0].payload = p::ExchangePayloadContract::PositionShards { group, target };
    physical.outbound[0].order = p::ExchangeInputOrder::OrderedPerStream;
    let (encoded, _) = encode(&physical, &control, limits()).unwrap();
    let mut encoded = wire::FragmentCuts::decode(encoded.encode_to_vec().as_slice()).unwrap();
    assert_eq!(
        encoded.inbound[0].order,
        wire::ExchangeInputOrder::Unordered as i32
    );
    assert_eq!(
        encoded.inbound[1].order,
        wire::ExchangeInputOrder::OrderedPerStream as i32
    );
    assert_eq!(decode(&encoded, &control, limits()).unwrap().0, physical);
    for invalid in [0, i32::MAX] {
        let mut invalid_order = encoded.clone();
        invalid_order.inbound[1].order = invalid;
        assert!(decode(&invalid_order, &control, limits()).is_err());
    }
    let Some(wire::outbound_fragment_cut::Payload::PositionShards(payload)) =
        &mut encoded.outbound[0].payload
    else {
        panic!("expected position shard cut");
    };
    assert_eq!(payload.contribution_group_id, [11; 32]);
    assert_eq!(payload.write_target_ordinal, 4095);
    payload.contribution_group_id = vec![0; 32];
    assert!(decode(&encoded, &control, limits()).is_err());
}

mod summary_contract;

#[test]
fn merge_keys_charge_their_own_lists_and_require_every_wire_field() {
    use prost::Message;
    let c = Control::default();
    let mut source = cut();
    let key = |id| p::OrderingKey {
        value: p::ValueId::new(id),
        direction: p::SortDirection::Descending,
        null_ordering: p::NullOrdering::First,
    };
    source.inbound[0].order = p::ExchangeInputOrder::MergeSorted;
    source.inbound[0].payload = p::ExchangePayloadContract::Relational;
    source.outbound[0].order = p::ExchangeInputOrder::MergeSorted;
    source.outbound[0].kind = p::EdgeKind::Stream;
    source.outbound[0].payload = p::ExchangePayloadContract::Relational;
    let (raw, empty_encode) = encode(&source, &c, limits()).unwrap();
    let (_, empty_decode) = decode(&raw, &c, limits()).unwrap();
    source.inbound[0].merge_keys = Box::new([key(0)]);
    source.outbound[0].merge_keys = Box::new([key(u32::MAX)]);
    let (raw, ef) = encode(&source, &c, limits()).unwrap();
    let raw = wire::FragmentCuts::decode(raw.encode_to_vec().as_slice()).unwrap();
    let (owned, df) = decode(&raw, &c, limits()).unwrap();
    assert_eq!(owned, source);
    for (order, keys, id) in [
        (raw.inbound[0].order, &raw.inbound[0].merge_keys, 0),
        (raw.outbound[0].order, &raw.outbound[0].merge_keys, u32::MAX),
    ] {
        assert_eq!(order, wire::ExchangeInputOrder::MergeSorted as i32);
        assert_eq!(
            keys.as_slice(),
            &[wire::OrderingKey {
                value_id: Some(id),
                direction: wire::SortDirection::Descending as i32,
                null_ordering: wire::NullOrdering::First as i32
            }]
        );
    }
    for (before, now) in [(empty_encode, ef), (empty_decode, df)] {
        assert_eq!(now.list_item_count, before.list_item_count + 2);
        assert_eq!(now.value_reference_count, before.value_reference_count + 2);
        assert!(
            now.allocation_request_bytes_upper_bound > before.allocation_request_bytes_upper_bound
        );
    }
    for mutation in 0..6 {
        let mut invalid = raw.clone();
        match mutation {
            0 => invalid.outbound[0].order = 0,
            1 => invalid.outbound[0].order = i32::MAX,
            2 => invalid.inbound[0].merge_keys[0].value_id = None,
            3 => invalid.outbound[0].merge_keys[0].direction = 0,
            4 => invalid.inbound[0].merge_keys[0].null_ordering = i32::MAX,
            _ => invalid.outbound[0].destination_node_id = None,
        }
        assert!(decode(&invalid, &c, limits()).is_err());
    }
}
