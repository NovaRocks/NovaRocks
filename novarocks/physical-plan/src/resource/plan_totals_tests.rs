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
use crate::{
    DeliveryRequirement, Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning,
    EdgeSource, FragmentBuilder, FragmentId, FragmentOutputPort, OutputPort, OutputRole,
    PipelineDopDomain, PlanBuilder, PlanVersionId, RequiredInputs, ResultField, ResultPort,
    ResultValueDomain, RowMultiplicity, SetOperationKind, StagePlacementPolicy, ValueId,
    ValueOrigin,
};
use novarocks_type_contract::{CompilePhase, MAX_UNOBSERVED_COMPILE_WORK, PureCompileControl};

const WIDTH: usize = 13_312;
const FIELDS: usize = 128;
const DOP: PipelineDopDomain = PipelineDopDomain {
    min: 1,
    max: 1,
    requires_power_of_two: false,
};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= MAX_UNOBSERVED_COMPILE_WORK);
        Ok(())
    }
}

fn row_type(name_bytes: usize) -> ValueType {
    let fields: Vec<_> = (0..FIELDS)
        .map(|ordinal| {
            let width = name_bytes - "field_".len();
            Field::new(format!("field_{ordinal:0width$}"), DataType::Int64, false)
        })
        .collect();
    ValueType::new(DataType::Struct(fields.into()), false)
}

fn wide_producer(
    source: FragmentId,
    edge: EdgeId,
    ty: &ValueType,
) -> Result<(Fragment, ValueId), crate::ValidationErrors> {
    let mut builder = FragmentBuilder::new(source);
    let node = builder.reserve_node_id().unwrap();
    let mut output: Vec<_> = (0..WIDTH)
        .map(|ordinal| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: u32::try_from(ordinal).unwrap(),
                    },
                )
                .unwrap()
        })
        .collect();
    let carried = builder
        .add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: u32::try_from(WIDTH).unwrap(),
            },
        )
        .unwrap();
    output.push(carried);
    builder
        .add_values(node, Box::default(), output.into())
        .unwrap();
    let fragment = builder.finish_definition(
        node,
        FragmentSink::Stream { edge },
        DOP,
        StagePlacementPolicy::Singleton,
    )?;
    Ok((fragment, carried))
}

#[test]
fn independent_fragments_can_exceed_the_former_plan_dynamic_totals() {
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([21; 16]).unwrap());
    let destination = FragmentId::new(6);
    let mut gather = FragmentBuilder::new(destination);
    let wide = row_type(32);
    let scalar = ValueType::new(DataType::Int64, false);
    let mut inputs = Vec::new();
    let mut mappings = Vec::<Box<[ValueId]>>::new();
    let mut total_items = 0;
    let mut total_bytes = 0;
    for raw in 1..=5 {
        let source = FragmentId::new(raw);
        let edge = EdgeId::new(raw);
        let (fragment, carried) = wide_producer(source, edge, &wide).unwrap();
        let mut diagnostics = ValidationContext::new();
        let usage = fragment_usage(&fragment, &mut diagnostics);
        assert!(diagnostics.is_empty());
        assert_eq!(usage.items, WIDTH * (2 * FIELDS + 3) + 4);
        assert_eq!(usage.bytes, 52 << 20);
        assert!(!usage.exhausted());
        total_items += usage.items;
        total_bytes += usage.bytes;
        plan.add_fragment(fragment).unwrap();

        let node = gather.reserve_node_id().unwrap();
        let imported = gather
            .add_value(
                scalar.clone(),
                ValueOrigin::ExchangeImport {
                    edge,
                    source_value: carried,
                },
            )
            .unwrap();
        let mapping = [(carried, imported)];
        gather
            .add_exchange_source(
                node,
                edge,
                Box::from(mapping),
                Box::from([imported]),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        plan.add_edge(Edge {
            id: edge,
            role: OutputRole::Relational,
            delivery: DeliveryRequirement::DemandDriven,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                fragment: source,
                port: FragmentOutputPort::Root,
                projection: Box::from([carried]),
            },
            destination: EdgeDestination {
                fragment: destination,
                node,
                receive_mapping: Box::from(mapping),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        })
        .unwrap();
        inputs.push(node);
        mappings.push(Box::from([imported]));
    }
    assert!(total_items > MAX_PLAN_DYNAMIC_ITEMS);
    assert!(total_bytes > MAX_PLAN_DYNAMIC_BYTES);

    let root = gather.reserve_node_id().unwrap();
    let value = gather
        .add_value(
            scalar.clone(),
            ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 0,
            },
        )
        .unwrap();
    gather
        .add_row_consuming(
            root,
            inputs.into(),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::from([value]),
            NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings: mappings.into(),
            },
        )
        .unwrap();
    plan.add_fragment(
        gather
            .finish_definition(
                root,
                FragmentSink::Result,
                DOP,
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.set_result_port(ResultPort {
        scalar_schema: None,
        fragment: destination,
        output: OutputPort {
            node: root,
            columns: Box::from([value]),
        },
        fields: Box::from([ResultField {
            domain: ResultValueDomain::Plain,
            name: "carried".into(),
            alias: None,
            value,
            ty: scalar,
        }]),
    })
    .unwrap();
    let plan = plan.finish_observed(&Control).unwrap();
    crate::validate_plan(&plan).unwrap();
    assert_eq!((plan.fragments().len(), plan.edges().len()), (6, 5));
}

#[test]
fn one_wide_fragment_still_refuses_its_original_dynamic_byte_limit() {
    let errors = wide_producer(FragmentId::new(1), EdgeId::new(1), &row_type(40)).unwrap_err();
    let [error] = errors.errors() else {
        panic!("expected one fragment byte refusal, got {errors}");
    };
    assert_eq!(error.category(), ValidationErrorCategory::ResourceLimit);
    assert_eq!(error.path(), "fragments[1].resources");
    assert_eq!(
        error.message(),
        "contains 67108865 dynamic bytes, exceeding 67108864"
    );
}
