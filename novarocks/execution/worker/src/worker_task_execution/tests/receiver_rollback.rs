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

use super::super::execution_host::tests::receiver_probe;
use crate::execution_fixture::creation_body;
use novarocks_physical_plan::*;

#[test]
fn receiver_rollback_retires_a_complete_dormant_batch_when_the_second_binding_fails() {
    let mut builder = FragmentBuilder::new(FragmentId::new(7));
    let nodes = [10, 11];
    let ty = novarocks_functions::FunctionValueType::new(arrow::datatypes::DataType::Int64, false);
    let mut cuts = Vec::new();
    let inputs = nodes.map(|id| {
        let receiver = NodeId::new(id as u32);
        let edge = EdgeId::new(id as u32);
        let source = ValueId::new(0);
        let key = builder
            .add_value(
                ty.clone(),
                ValueOrigin::ExchangeImport {
                    edge,
                    source_value: source,
                },
            )
            .unwrap();
        builder
            .add_exchange_source(
                receiver,
                edge,
                Box::from([(source, key)]),
                Box::from([key]),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        cuts.push(InboundFragmentCut {
            edge,
            kind: EdgeKind::Stream,
            source_fragment: FragmentId::new(id as u32),
            destination_node: receiver,
            imports: Box::from([CutImport {
                source: CutValue {
                    value: source,
                    ty: ty.clone(),
                },
                destination: key,
            }]),
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
            source_port: FragmentOutputPort::Root,
            payload: ExchangePayloadContract::Relational,
            delivery: DeliveryRequirement::DemandDriven,
            order: ExchangeInputOrder::Unordered,
        });
        (receiver, key)
    });
    let root = NodeId::new(12);
    let output = builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_row_consuming(
            root,
            inputs.map(|(node, _)| node).into(),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::from([output]),
            NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings: inputs.map(|(_, v)| Box::<[ValueId]>::from([v])).into(),
            },
        )
        .unwrap();
    let sink = FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
        novarocks_result_types::RootProfileId::V1,
        novarocks_result_types::FrozenRootOutput::CountOnly,
    )));
    let mut body = creation_body::finish(
        builder,
        root,
        sink,
        1,
        ConstantPools::empty(),
        FragmentCuts {
            inbound: cuts.into_boxed_slice(),
            ..Default::default()
        },
    );
    body.assignment.instance_ordinal = 0;
    receiver_probe::check_refused_binding(&body, nodes);
}
