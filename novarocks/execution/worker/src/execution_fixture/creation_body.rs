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

// Real package carriers for task lifecycle tests. Every successful fixture is
// validated, encoded, decoded and compiled through the production package path.

#[cfg(test)]
use novarocks_execution_types::{DataStreamPartitionType, FrozenBytes, TaskCreationInput};
use prost::Message;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_functions::{ConstantPool, ConstantValidation};
use novarocks_physical_plan::*;
#[cfg(test)]
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
    SemanticParameters,
};
use std::collections::BTreeMap;

pub(crate) struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum BodySink {
    Result,
    Stream(DataStreamPartitionType),
}

#[derive(Clone)]
pub struct Body {
    pub package: bytes::Bytes,
}

fn constant_policy() -> ConstantValidation {
    novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
        max_rows: 65536,
        max_array_nodes: 64,
        max_logical_elements: 65536,
        max_retained_buffer_bytes: 1 << 20,
        max_type_depth: 32,
        max_type_nodes: 256,
        max_dictionary_depth: 8,
        max_metadata_bytes: 65536,
        max_library_validation_work: 1 << 20,
        max_library_validation_bytes: 1 << 20,
    })
}
fn pool(array: ArrayRef, nullable: bool) -> ConstantPool {
    let value = novarocks_functions::FunctionValueType::new(array.data_type().clone(), nullable);
    ConstantPool::try_new(
        Arc::new(Field::new("fixture", array.data_type().clone(), nullable)),
        value,
        array.to_data(),
        constant_policy(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}
#[cfg(test)]
fn distribution_for(kind: DataStreamPartitionType, value: ValueId) -> Distribution {
    match kind {
        DataStreamPartitionType::Unpartitioned => Distribution::Singleton,
        DataStreamPartitionType::Random => Distribution::RoundRobin,
        DataStreamPartitionType::BucketShuffleHashPartitioned => {
            panic!("bucket-shuffle fixture is not authored")
        }
        DataStreamPartitionType::HashPartitioned => Distribution::Hash {
            keys: Box::from([value]),
            scheme: HashPartitionScheme {
                space: PartitionSpaceId::try_new([41; 32]).unwrap(),
                count: PartitionCountParameter {
                    id: PartitionCountParameterId::try_new([42; 32]).unwrap(),
                    admissible: PartitionCountDomain {
                        min: 1,
                        max: 64,
                        requires_power_of_two: true,
                    },
                },
                definition: HashDefinition::exchange(),
            },
        },
    }
}
#[cfg(test)]
fn edge_partition(
    kind: DataStreamPartitionType,
    source: ValueId,
    destination: ValueId,
) -> EdgePartitioning {
    EdgePartitioning {
        source: distribution_for(kind, source),
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination: distribution_for(kind, destination),
        destination_multiplicity: RowMultiplicity::SingleCopy,
        routing_only: Box::default(),
    }
}

pub(crate) fn seal_units(builder: &mut FragmentBuilder) {
    let nodes: Vec<_> = builder
        .construction_nodes()
        .filter_map(|(&id, node)| {
            let mut roots = Vec::new();
            node.kind.root_references(&mut roots);
            (!roots.is_empty()).then_some(id)
        })
        .collect();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    for node in nodes {
        let ports = builder.node_ports(node).unwrap();
        let unit = builder
            .take_unit_builder(node)
            .unwrap()
            .seal(ports, &mut work)
            .unwrap()
            .finish(BTreeMap::new(), &mut work)
            .unwrap();
        builder.install_unit(node, Arc::new(unit)).unwrap();
    }
    work.finish().unwrap();
}

pub(crate) fn finish(
    mut builder: FragmentBuilder,
    root: NodeId,
    sink: FragmentSink,
    dop: u32,
    constants: ConstantPools,
    cuts: FragmentCuts,
) -> Body {
    seal_units(&mut builder);
    let fragment = builder
        .finish_definition(
            root,
            sink,
            PipelineDopDomain {
                min: dop,
                max: dop,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    package(fragment, constants, cuts)
}

pub(crate) fn package(fragment: Fragment, constants: ConstantPools, cuts: FragmentCuts) -> Body {
    let root = fragment.root();
    let result = matches!(
        fragment.sink(),
        FragmentSink::Result | FragmentSink::RootResult(_)
    )
    .then(|| {
        let fields = fragment.nodes()[&root]
            .output
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, value)| {
                let name = match fragment.sink() {
                    FragmentSink::RootResult(contract) => match contract.output() {
                        novarocks_result_types::FrozenRootOutput::ClientRows(schema) => {
                            schema.columns()[ordinal].name.clone()
                        }
                        novarocks_result_types::FrozenRootOutput::InternalFacts(
                            novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
                        ) => {
                            format!("analyze_body_{ordinal}")
                        }
                        _ => format!("result-{ordinal}"),
                    },
                    _ => format!("result-{ordinal}"),
                };
                ResultField {
                    domain: ResultValueDomain::Plain,
                    name: name.into(),
                    alias: None,
                    value: *value,
                    ty: fragment.values()[value].ty.clone(),
                }
            })
            .collect();
        ResultPort {
            fragment: fragment.id(),
            output: fragment.nodes()[&root].output.clone(),
            fields,
        }
    });
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            constants,
            version: PlanVersionId::try_new([1; 16]).unwrap(),
            fragment,

            cuts,
            result,
            parameters: SemanticParameters::try_new([]).unwrap(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            layouts: Default::default(),
        },
        FragmentPackageAdmission {
            source_retained_bytes: 64 << 20,
            property_projection_limits: PropertyProofProjectionLimits {
                max_request_bytes: 16 << 20,
                max_coexisting_bytes: 256 << 20,
                max_projection_work: 16 << 20,
            },
        },
        &Control,
    )
    .unwrap();
    let encoded =
        novarocks_plan_codec::physical_package_v2::encode_fragment_package(&package, &Control)
            .unwrap();
    Body {
        package: encoded.encode_to_vec().into(),
    }
}

impl Body {
    #[cfg(test)]
    pub(crate) fn values(dop: u32) -> Self {
        let mut body = Self::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[]);
        body.set_dop(dop);
        body
    }
    #[cfg(test)]
    pub(crate) fn with_sink(dop: u32, sink: BodySink) -> Self {
        let mut builder = FragmentBuilder::new(FragmentId::new(7));
        let root = NodeId::new(10);
        let ty = novarocks_functions::FunctionValueType::new(DataType::Int64, false);
        let value = builder
            .add_value(
                ty.clone(),
                ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        builder
            .add_values(root, Box::default(), Box::from([value]))
            .unwrap();
        let mut cuts = FragmentCuts::default();
        let sink = match sink {
            BodySink::Result => FragmentSink::Result,
            BodySink::Stream(kind) => {
                let edge = EdgeId::new(0);
                cuts.outbound = Box::from([OutboundFragmentCut {
                    merge_keys: Box::default(),
                    order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
                    edge,
                    kind: EdgeKind::Stream,
                    destination_fragment: FragmentId::new(8),
                    destination_node: NodeId::new(11),
                    projection: Box::from([CutValue {
                        value,
                        ty: ty.clone(),
                    }]),
                    destination_imports: Box::from([CutImport {
                        source: CutValue {
                            value,
                            ty: ty.clone(),
                        },
                        destination: ValueId::new(0),
                    }]),
                    partitioning: edge_partition(kind, value, ValueId::new(0)),
                    source_port: novarocks_physical_plan::FragmentOutputPort::Root,
                    delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
                    payload: novarocks_physical_plan::ExchangePayloadContract::Relational,
                }]);
                FragmentSink::Stream { edge }
            }
        };
        finish(builder, root, sink, dop, ConstantPools::empty(), cuts)
    }

    #[cfg(test)]
    pub(crate) fn multicast() -> Self {
        let mut builder = FragmentBuilder::new(FragmentId::new(7));
        let root = NodeId::new(10);
        let source = pool(Arc::new(Int64Array::from(vec![51, 79])), false);
        let ty = source.value_type().clone();
        let (values, row): (Vec<_>, Vec<_>) = (0..2)
            .map(|ordinal| {
                let value = builder
                    .add_value(
                        ty.clone(),
                        ValueOrigin::NodeOutput {
                            node: root,
                            output_ordinal: ordinal,
                        },
                    )
                    .unwrap();
                let unit = builder.unit(root).unwrap();
                let expression = unit
                    .add(
                        None,
                        ty.clone(),
                        ExprKind::Constant(ConstantReference {
                            pool: ConstantPoolId::new(0),
                            ordinal,
                        }),
                    )
                    .unwrap();
                let cell = unit
                    .root(expression, EvaluationDemand::Value, RootScope::AllPorts)
                    .unwrap();
                (value, cell)
            })
            .unzip();
        builder
            .add_values(
                root,
                Box::from([row.into_boxed_slice()]),
                values.clone().into_boxed_slice(),
            )
            .unwrap();
        let edges = [9, 2].map(EdgeId::new);
        let outbound = edges
            .into_iter()
            .zip([8, 9])
            .zip(values)
            .map(|((edge, fragment), value)| {
                let destination = ValueId::new(0);
                let projected = CutValue {
                    value,
                    ty: ty.clone(),
                };
                OutboundFragmentCut {
                    merge_keys: Box::default(),
                    order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
                    edge,
                    kind: EdgeKind::CteMulticast(CteDeliveryMode::Coupled),
                    destination_fragment: FragmentId::new(fragment),
                    destination_node: NodeId::new(11),
                    projection: Box::from([projected.clone()]),
                    destination_imports: Box::from([CutImport {
                        source: projected,
                        destination,
                    }]),
                    partitioning: edge_partition(
                        DataStreamPartitionType::Unpartitioned,
                        value,
                        destination,
                    ),
                    source_port: FragmentOutputPort::Root,
                    delivery: DeliveryRequirement::DemandDriven,
                    payload: ExchangePayloadContract::Relational,
                }
            })
            .rev()
            .collect();
        let mut constants = ConstantPools::empty();
        constants.insert(ConstantPoolId::new(0), source).unwrap();
        finish(
            builder,
            root,
            FragmentSink::Multicast {
                edges: Box::from(edges),
            },
            1,
            constants,
            FragmentCuts {
                outbound,
                ..FragmentCuts::default()
            },
        )
    }

    pub fn bounded_root(output: novarocks_result_types::FrozenRootOutput, rows: &[i64]) -> Self {
        let mut builder = FragmentBuilder::new(FragmentId::new(7));
        let root = NodeId::new(10);
        let value = builder
            .add_value(
                novarocks_functions::FunctionValueType::new(DataType::Int64, false),
                ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let source = pool(Arc::new(Int64Array::from(rows.to_vec())), false);
        let mut constants = ConstantPools::empty();
        let mut cells: Vec<Box<[RootOrdinal]>> = Vec::new();
        for ordinal in 0..rows.len() {
            let unit = builder.unit(root).unwrap();
            let expression = unit
                .add(
                    None,
                    source.value_type().clone(),
                    ExprKind::Constant(ConstantReference {
                        pool: ConstantPoolId::new(0),
                        ordinal: ordinal as u32,
                    }),
                )
                .unwrap();
            let cell = unit
                .root(expression, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap();
            cells.push(Box::from([cell]));
        }
        if !rows.is_empty() {
            constants.insert(ConstantPoolId::new(0), source).unwrap();
        }
        builder
            .add_values(root, cells.into_boxed_slice(), Box::from([value]))
            .unwrap();
        let contract = novarocks_result_types::RootOutputContract::new(
            novarocks_result_types::RootProfileId::V1,
            output,
        );
        finish(
            builder,
            root,
            FragmentSink::RootResult(Box::new(contract)),
            1,
            constants,
            FragmentCuts::default(),
        )
    }
    #[cfg(test)]
    pub(crate) fn bounded_statistics() -> Self {
        use arrow::array::BinaryArray;
        let mut builder = FragmentBuilder::new(FragmentId::new(7));
        let child = NodeId::new(9);
        let root = NodeId::new(10);
        let binary = pool(
            Arc::new(BinaryArray::from(vec![[255_u8, 0, 3].as_slice()])),
            false,
        );
        let input = builder
            .add_value(
                binary.value_type().clone(),
                ValueOrigin::NodeOutput {
                    node: child,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let unit = builder.unit(child).unwrap();
        let input_expression = unit
            .add(
                None,
                binary.value_type().clone(),
                ExprKind::Constant(ConstantReference {
                    pool: ConstantPoolId::new(0),
                    ordinal: 0,
                }),
            )
            .unwrap();
        let input_root = unit
            .root(
                input_expression,
                EvaluationDemand::Value,
                RootScope::AllPorts,
            )
            .unwrap();
        builder
            .add_values(
                child,
                Box::from([Box::from([input_root])]),
                Box::from([input]),
            )
            .unwrap();
        // Group the binary input itself so this host fixture exercises the real
        // aggregate and final projection without requiring a connector catalogue.
        let properties = builder.node_output_properties(child).unwrap().clone();
        let unit = builder.unit(root).unwrap();
        let expr = unit
            .add(None, binary.value_type().clone(), ExprKind::input(input))
            .unwrap();
        let key = unit
            .root(expr, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: root,
                inputs: Box::from([child]),
                required_inputs: Box::from([properties.clone()]),
                output_properties: novarocks_physical_plan::PhysicalProperties {
                    local: novarocks_physical_plan::LocalLayout::Unknown,
                    ..properties
                },
                output: OutputPort {
                    node: root,
                    columns: Box::from([input]),
                },
                kind: NodeKind::Aggregate {
                    group_by: Box::from([(key, input)]),
                    calls: Box::default(),
                    grouping: AggregateGrouping::Complete,
                    empty_groups: Box::new([]),
                },
            })
            .unwrap();
        let mut constants = ConstantPools::empty();
        constants.insert(ConstantPoolId::new(0), binary).unwrap();
        finish(
            builder,
            root,
            FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::InternalFacts(
                    novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
                ),
            ))),
            1,
            constants,
            FragmentCuts::default(),
        )
    }
    #[cfg(test)]
    pub(crate) fn mutate_package(&mut self, mutate: impl FnOnce(&mut wire::FragmentPackage)) {
        let mut package = wire::FragmentPackage::decode(self.package.as_ref()).unwrap();
        mutate(&mut package);
        self.package = package.encode_to_vec().into();
    }
    #[cfg(test)]
    pub(crate) fn set_dop(&mut self, dop: u32) {
        self.mutate_package(|package| {
            package.fragment.as_mut().unwrap().dop_domain = Some(wire::PipelineDopDomain {
                min: dop,
                max: dop,
                requires_power_of_two: false,
            })
        });
    }
    #[cfg(test)]
    pub(crate) fn frozen_bytes(&self) -> FrozenBytes {
        FrozenBytes::freeze(self.package.clone())
    }
    #[cfg(test)]
    pub(crate) fn input(&self) -> TaskCreationInput {
        TaskCreationInput::new(self.frozen_bytes())
    }
}
