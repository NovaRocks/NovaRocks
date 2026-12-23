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

//! Share the plan vocabulary, literal and scan inputs used by independent model checks.

use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding, ConnectorReadRelationKind,
    ConnectorReadRelationPayload,
};

pub fn version() -> PlanVersionId {
    PlanVersionId::try_new([7; 16]).unwrap()
}

pub fn write_route_id(byte: u8) -> ConnectorWriteRouteId {
    ConnectorWriteRouteId::from_bytes([byte; 32])
}

pub fn write_target_ordinal(value: u32) -> WriteTargetOrdinal {
    WriteTargetOrdinal::try_new(value).expect("test write target ordinal is bounded")
}

pub fn ty(data_type: DataType, nullable: bool) -> ValueType {
    ValueType::new(data_type, nullable)
}

pub fn unconstrained() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Unconstrained,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn singleton() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn hash_properties(value: ValueId) -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Hash {
            keys: Box::from([value]),
            scheme: hash_scheme(41),
        },
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn hash_scheme(seed: u8) -> HashPartitionScheme {
    HashPartitionScheme {
        space: PartitionSpaceId::try_new([seed; 32]).unwrap(),
        count: PartitionCountParameter {
            id: PartitionCountParameterId::try_new([seed.wrapping_add(1); 32]).unwrap(),
            admissible: PartitionCountDomain {
                min: 1,
                max: 64,
                requires_power_of_two: true,
            },
        },
        definition: HashDefinition::exchange(),
    }
}

pub fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 8,
        requires_power_of_two: true,
    }
}

/// Number the local endpoints of a single-fragment fixture.
pub fn fragment_runtime_filters(
    fragment: FragmentId,
    filters: &[RuntimeFilter],
) -> Box<[FragmentRuntimeFilter]> {
    let mut last = 0;
    filters
        .iter()
        .map(|filter| {
            let mut bindings = Vec::new();
            let producers = filter
                .producers
                .iter()
                .enumerate()
                .map(|(i, p)| (&p.endpoint, RuntimeFilterBindingRole::Producer(i)));
            let consumers = filter
                .consumers
                .iter()
                .enumerate()
                .map(|(i, c)| (&c.endpoint, RuntimeFilterBindingRole::Consumer(i)));
            for (endpoint, role) in producers.chain(consumers) {
                if endpoint.fragment == fragment {
                    bindings.push(RuntimeFilterBinding {
                        binding_id: crate::runtime_filter_binding::next_binding(&mut last).unwrap(),
                        filter: filter.id,
                        fragment,
                        node: endpoint.node,
                        role,
                    });
                }
            }
            let witnesses = filter
                .equality_witnesses
                .iter()
                .filter(|w| w.fragment == fragment)
                .copied()
                .collect::<Vec<_>>();
            crate::validation::local_filter(
                filter,
                &bindings,
                &witnesses,
                &mut crate::validation::plain_validation_work(),
            )
            .unwrap()
        })
        .collect()
}

pub fn literal_fragment(
    fragment_id: FragmentId,
    sink: FragmentSink,
    nullable: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, ValueId) {
    let mut builder = FragmentBuilder::new(fragment_id);
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, nullable);
    let expression = builder
        .define(
            node,
            (value_type.clone()).clone(),
            fixture_constants.i64(11, &(value_type.clone())),
        )
        .unwrap();
    let expression = builder.root_definition(
        node,
        expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .unwrap();
    crate::testkit::unit_fixture::seal_pure_unit(&mut builder, node);
    (
        builder
            .finish_fixture_definition(node, sink, dop(), crate::StagePlacementPolicy::Singleton)
            .unwrap(),
        value,
    )
}

pub fn connector_binding() -> ConnectorReadBinding {
    connector_binding_for("lakehouse")
}

pub fn connector_binding_for(selected_catalog_name: &str) -> ConnectorReadBinding {
    let connector_name = ConnectorName::parse("iceberg").unwrap();
    let catalog_name = CatalogName::parse(selected_catalog_name).unwrap();
    ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    )
}

pub fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    byte: u8,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![byte].into(),
    )
}

pub fn metadata_relation(
    binding: &ConnectorReadBinding,
    column: ConnectorColumnReference,
) -> Relation {
    Relation::Metadata(MetadataRelation {
        kind: MetadataRelationKind::try_new("iceberg.manifest.entries").unwrap(),
        read: ConnectorReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new(vec![9]).unwrap(),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::SystemTable,
                encoded(binding, ConnectorCodecCategory::ReadTable, 1),
                encoded(binding, ConnectorCodecCategory::ReadView, 2),
            ),
        },

        selection_digest: [8; 32],
        schema: Box::from([RelationField {
            column,
            ty: ty(DataType::Int64, false),
        }]),
        predicate_guarantees: Box::default(),
        provided_properties: unconstrained(),
        coverage_evidence: Box::from([4]),
    })
}

pub fn finish_scan_relation(relation: Relation) -> Result<Fragment, ValidationErrors> {
    finish_scan_relation_at(
        relation,
        FragmentId::new(91),
        ConnectorReadOccurrenceId::new(0),
    )
}

pub fn finish_scan_relation_at(
    relation: Relation,
    fragment_id: FragmentId,
    occurrence: ConnectorReadOccurrenceId,
) -> Result<Fragment, ValidationErrors> {
    let column = relation.schema()[0].column.clone();
    let output_properties = relation.provided_properties().clone();
    let mut builder = FragmentBuilder::new(fragment_id);
    let scan = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            relation.schema()[0].ty.clone(),
            ValueOrigin::ConnectorField {
                scan_node: scan,
                field: column.clone(),
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties,
            output: OutputPort {
                node: scan,
                columns: Box::from([value]),
            },
            kind: NodeKind::Scan {
                occurrence,
                relation: Box::new(relation),
                connector_outputs: Box::from([(column, value)]),
                residuals: Box::default(),
            },
        })
        .unwrap();
    builder.finish_fixture_definition(
        scan,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )
}
