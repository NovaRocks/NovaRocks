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

//! Provider-read scans built through the real physical builders, package
//! extraction and pure provider validation, then compiled into the final
//! LocalProgram owner. The provider compiler is a pure contract fixture that
//! canonicalizes private bytes; it is not an installed Iceberg or Paimon port.

use crate::LocalCompileOptions;
use novarocks_connector_api::PureProviderProgramCatalog;
use novarocks_physical_plan::{FragmentPackage, NodeId};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{collections::BTreeMap, sync::Arc};

use crate::testkit::units::PureUnitFixture;
use arrow_schema::{DataType, Field, Schema};

use novarocks_connector_api::{
    ConnectorReadProgramCompiler, PureProviderManifestEntry, PureProviderProgramDefinition,
};
use novarocks_connector_types::*;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_physical_plan::*;
use novarocks_scalar_types::EvaluationDemand;
use std::{collections::HashMap, num::NonZeroUsize, sync::Mutex};

pub const PRODUCER: FragmentId = FragmentId::new(1);
pub const CONSUMER: FragmentId = FragmentId::new(2);
pub const EDGE: EdgeId = EdgeId::new(5);
pub const SCAN: NodeId = NodeId::new(10);
pub const FILTER: NodeId = NodeId::new(11);
pub const RECEIVER: NodeId = NodeId::new(20);
pub const BUILD: FragmentId = FragmentId::new(3);
pub const BUILD_EDGE: EdgeId = EdgeId::new(6);
pub const BUILD_RECEIVER: NodeId = NodeId::new(12);
pub const JOIN: NodeId = NodeId::new(13);
pub const VALUES: NodeId = NodeId::new(30);
pub const SCAN2: NodeId = NodeId::new(14);
pub const UNION: NodeId = NodeId::new(15);

pub struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

/// Records every compile callback and refuses exactly one, after which no
/// further callback may arrive.
pub struct Trace {
    pub events: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}
impl Trace {
    pub fn new(stop: Option<(usize, CompileControlError)>) -> Self {
        Self {
            events: Mutex::default(),
            stop,
        }
    }
}
impl PureCompileControl for Trace {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after the original refusal");
        }
        events.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
pub enum Guarantee {
    None,
    PruningOnly,
    Exact,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Sink {
    /// The scan fragment streams to a Gather receiver that owns the result.
    Gather,
    /// The scan fragment itself publishes the result with these labels.
    Result([&'static str; 2]),
}

#[derive(Clone, Copy)]
pub struct Spec {
    pub residuals: usize,
    pub guarantee: Guarantee,
    pub metadata: bool,
    pub reordered: bool,
    pub filter: bool,
    /// The scan probes a broadcast hash join whose build is `VALUES (7)`.
    pub join: bool,
    /// The scan and a second plain scan of the same relation feed a UnionAll.
    pub union: bool,
    pub kind: ConnectorReadRelationKind,
    pub sink: Sink,
}
impl Spec {
    /// `SELECT v0, v1 FROM t WHERE v0 > 7` with a pruning-only provider answer.
    pub fn slice() -> Self {
        Self {
            residuals: 1,
            guarantee: Guarantee::PruningOnly,
            metadata: false,
            reordered: false,
            filter: false,
            join: false,
            union: false,
            kind: ConnectorReadRelationKind::Table,
            sink: Sink::Gather,
        }
    }
}

pub fn int64() -> ValueType {
    ValueType::new(DataType::Int64, false)
}
pub fn binding() -> ConnectorReadBinding {
    let instance = ConnectorInstanceId::parse("lake").unwrap();
    ConnectorReadBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("alpha").unwrap(),
            instance_id: instance.clone(),
        },
        CatalogHandle::new(instance, CatalogVersion::from_bytes([3; 32])),
    )
}
pub fn payload(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    value: &'static [u8],
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().provider_id.clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        value.into(),
    )
}
/// Provider execution projection; source IDs and attributes have their own facts.
pub fn public_schema() -> Schema {
    Schema::new(vec![
        Field::new("v0", DataType::Int64, false),
        Field::new("v1", DataType::Int64, false),
    ])
}
pub fn typed_public_schema(
    source: ConnectorReadStaticFacts<ScanColumnId>,
    kind: Option<ConnectorReadMetadataKind>,
    schema: Schema,
) -> ConnectorReadPublicFacts {
    let types = schema
        .fields()
        .iter()
        .map(|field| FunctionValueType::new(field.data_type().clone(), field.is_nullable()))
        .collect::<Vec<_>>()
        .into_boxed_slice();
    typed_public_schema_with_types(source, kind, schema, types)
}

pub fn typed_public_schema_with_types(
    source: ConnectorReadStaticFacts<ScanColumnId>,
    kind: Option<ConnectorReadMetadataKind>,
    schema: Schema,
    types: Box<[FunctionValueType]>,
) -> ConnectorReadPublicFacts {
    use novarocks_connector_types::{
        ConnectorReadExecutionSchema, ConnectorSourceFieldFacts, ConnectorSourceSchemaFacts,
        ConnectorSourceSchemaShape,
    };
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let storage = ValueTypeStorageLifetime::pure();
    let width = schema.fields().len();
    let schema = Arc::new(schema);
    let execution =
        ConnectorReadExecutionSchema::try_new(schema.clone(), types, storage.clone()).unwrap();
    let shape = ConnectorSourceSchemaShape::try_new(schema, storage.clone()).unwrap();
    let fields = (0..width as u32)
        .map(|ordinal| {
            ConnectorSourceFieldFacts::try_new(
                Box::from([ordinal]),
                Some(ordinal as i32 + 1),
                None,
                HashMap::new(),
                &[],
                storage.clone(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    // This fixture is the actual map creator: one reserved table, one insertion,
    // no removals or mutable escape. Its original geometry covers opaque source
    // iteration work only; it is no FE allocation quota or charged-bytes floor.
    let table =
        novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout::<String, String>(1)
            .unwrap();
    let mut attributes = HashMap::with_capacity(1);
    let key = "provider.schema";
    let value = "generation-1";
    attributes.insert(key.to_owned(), value.to_owned());
    let source_bytes = table.layout.unwrap().size() + key.len() + value.len();
    let facts = ConnectorSourceSchemaFacts::try_new_observed_with_source_invoice(
        shape,
        attributes,
        fields,
        storage,
        source_bytes,
        |_| Ok::<_, novarocks_connector_types::ConnectorError>(()),
        |_| Ok(()),
    )
    .unwrap();
    ConnectorReadPublicFacts::try_new_typed_with_control(
        source,
        kind,
        &execution,
        &facts,
        &FixtureControl,
    )
    .unwrap()
}

pub struct Fixture {
    pub package: Arc<FragmentPackage>,
}

pub fn build_scan(spec: Spec, catalogue: &PureEngineFunctionCatalog) -> Fixture {
    let binding = binding();
    let relation_payload = ConnectorReadRelationPayload::new(
        spec.kind,
        payload(&binding, ConnectorCodecCategory::ReadTable, b"table"),
        payload(&binding, ConnectorCodecCategory::ReadView, b"view"),
    );
    let columns = [b"c0" as &'static [u8], b"c1"].map(|bytes| ProviderColumnReference {
        column_payload: payload(&binding, ConnectorCodecCategory::ReadColumn, bytes),
    });
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(PRODUCER);
    let provider = columns
        .iter()
        .map(|column| {
            builder
                .add_value(
                    int64(),
                    ValueOrigin::ProviderField {
                        scan_node: SCAN,
                        field: column.clone(),
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let mut residuals = Vec::new();
    for ordinal in 0..spec.residuals {
        let column = builder
            .fixture_definition(SCAN, int64(), ExprKind::input(provider[ordinal % 2]))
            .unwrap();
        let literal = builder
            .fixture_definition(
                SCAN,
                int64(),
                crate::testkit::constants::i64(
                    &mut constants,
                    &int64(),
                    7 + ordinal as i64,
                    options(None).constants,
                ),
            )
            .unwrap();
        residuals.push(
            novarocks_expression::testkit::add_catalogue_predicate(
                catalogue,
                builder.unit(SCAN).unwrap(),
                &mut constants,
                novarocks_scalar_types::OperatorFunction::GreaterThan,
                vec![column, literal],
            )
            .unwrap(),
        );
    }
    let residuals: Vec<_> = residuals
        .into_iter()
        .map(|definition| {
            builder
                .fixture_occurrence(
                    SCAN,
                    definition,
                    EvaluationDemand::TruthOnly,
                    RootScope::Port(0),
                )
                .unwrap()
        })
        .collect();
    let predicate_guarantees: Box<[PredicateGuarantee]> = match spec.guarantee {
        Guarantee::None => Box::default(),
        Guarantee::PruningOnly | Guarantee::Exact => Box::from([PredicateGuarantee {
            predicate: residuals[0],
            kind: if spec.guarantee == Guarantee::Exact {
                PredicateGuaranteeKind::Exact
            } else {
                PredicateGuaranteeKind::PruningOnly
            },
        }]),
    };
    let mut output = if spec.reordered {
        vec![provider[1], provider[0]]
    } else {
        provider.clone()
    };
    let properties = PhysicalProperties {
        distribution: Distribution::Unconstrained,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let read = ProviderReadReference {
        binding: binding.clone(),
        input_version: ExactInputVersion::try_new([9]).unwrap(),
        relation: relation_payload.clone(),
    };
    let schema = columns
        .iter()
        .map(|column| RelationField {
            column: column.clone(),
            ty: int64(),
        })
        .collect::<Box<[_]>>();
    let relation = if spec.metadata {
        Relation::Metadata(MetadataRelation {
            kind: MetadataRelationKind::try_new("lake.entries").unwrap(),
            read,

            selection_digest: [7; 32],
            schema,
            predicate_guarantees,
            provided_properties: properties.clone(),
            coverage_evidence: Box::from([4]),
        })
    } else {
        Relation::Data(DataRelation {
            read,

            selection_digest: [7; 32],
            schema,
            predicate_guarantees,
            provided_properties: properties.clone(),
        })
    };
    builder
        .add_scan(
            SCAN,
            NodeKind::Scan {
                occurrence: ProviderReadOccurrenceId::new(0),
                relation: Box::new(relation),
                provider_outputs: columns
                    .iter()
                    .cloned()
                    .zip(provider.iter().copied())
                    .collect(),
                residuals: residuals.into_boxed_slice(),
            },
            output.clone().into_boxed_slice(),
        )
        .unwrap();
    if spec.residuals != 0 {
        seal_fixture_node(catalogue, &mut builder, SCAN, &constants, &FixtureControl);
    }
    let mut root = SCAN;
    if spec.filter {
        // A row-local filter over the unconstrained scan, reading `v1`.
        let column = builder
            .fixture_definition(FILTER, int64(), ExprKind::input(provider[1]))
            .unwrap();
        let literal = builder
            .fixture_definition(
                FILTER,
                int64(),
                crate::testkit::constants::i64(
                    &mut constants,
                    &int64(),
                    3,
                    options(None).constants,
                ),
            )
            .unwrap();
        let predicate = novarocks_expression::testkit::add_catalogue_predicate(
            catalogue,
            builder.unit(FILTER).unwrap(),
            &mut constants,
            novarocks_scalar_types::OperatorFunction::GreaterThan,
            vec![column, literal],
        )
        .unwrap();
        let predicate = builder
            .fixture_occurrence(
                FILTER,
                predicate,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            )
            .unwrap();
        builder
            .add_filter(FILTER, SCAN, Box::from([predicate]))
            .unwrap();
        seal_fixture_node(catalogue, &mut builder, FILTER, &constants, &FixtureControl);
        root = FILTER;
    }
    let dop = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    // `... JOIN broadcast(VALUES (7)) ON v0 = c0`: every instance receives
    // the whole build, and the join keeps the scan's output.
    let mut build_fragment = None;
    if spec.join {
        let mut build = FragmentBuilder::new(BUILD);
        let column = build
            .add_value(
                int64(),
                ValueOrigin::NodeOutput {
                    node: VALUES,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let cell = build
            .fixture_definition(
                VALUES,
                int64(),
                crate::testkit::constants::i64(
                    &mut constants,
                    &int64(),
                    7,
                    options(None).constants,
                ),
            )
            .unwrap();
        let cell = build
            .fixture_occurrence(VALUES, cell, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        build
            .add_values(VALUES, Box::from([Box::from([cell])]), Box::from([column]))
            .unwrap();
        build.finish_fixture_unit(VALUES, &FixtureControl).unwrap();
        let fragment = build
            .finish_definition(
                VALUES,
                FragmentSink::Stream { edge: BUILD_EDGE },
                dop,
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let imported = builder
            .add_value(
                int64(),
                ValueOrigin::ExchangeImport {
                    edge: BUILD_EDGE,
                    source_value: column,
                },
            )
            .unwrap();
        builder
            .add_exchange_source(
                BUILD_RECEIVER,
                BUILD_EDGE,
                Box::from([(column, imported)]),
                Box::from([imported]),
                Distribution::Broadcast,
                RowMultiplicity::Replicated,
            )
            .unwrap();
        let key = JoinKey {
            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
            left: {
                let definition = builder
                    .fixture_definition(JOIN, int64(), ExprKind::input(provider[0]))
                    .unwrap();
                builder
                    .fixture_occurrence(
                        JOIN,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )
                    .unwrap()
            },
            right: {
                let definition = builder
                    .fixture_definition(JOIN, int64(), ExprKind::input(imported))
                    .unwrap();
                builder
                    .fixture_occurrence(
                        JOIN,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(1),
                    )
                    .unwrap()
            },
            null_safe: false,
        };
        let probe = builder.node_output_properties(root).unwrap().clone();
        let replicated = builder
            .node_output_properties(BUILD_RECEIVER)
            .unwrap()
            .clone();
        builder
            .add_join(
                JOIN,
                [root, BUILD_RECEIVER],
                Box::from([probe, replicated]),
                output.clone().into_boxed_slice(),
                Distribution::Unconstrained,
                NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    build_side: JoinSide::Right,
                    distribution: JoinDistribution::BroadcastBuild,
                    null_extended: Box::default(),
                    condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                        keys: Box::from([key]),
                        residual: None,
                    },
                },
            )
            .unwrap();
        builder.finish_fixture_unit(JOIN, &FixtureControl).unwrap();
        build_fragment = Some((fragment, column, imported));
        root = JOIN;
    }
    // `SELECT v0, v1 FROM t UNION ALL SELECT v0, v1 FROM t`: two runtime-split
    // reads of one relation, concatenated on whichever driver holds them.
    let mut second_scan = false;
    if spec.union {
        assert!(!spec.join && !spec.filter && !spec.reordered);
        let second = columns
            .iter()
            .map(|column| {
                builder
                    .add_value(
                        int64(),
                        ValueOrigin::ProviderField {
                            scan_node: SCAN2,
                            field: column.clone(),
                        },
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        builder
            .add_scan(
                SCAN2,
                NodeKind::Scan {
                    occurrence: ProviderReadOccurrenceId::new(1),
                    relation: Box::new(Relation::Data(DataRelation {
                        read: ProviderReadReference {
                            binding: binding.clone(),
                            input_version: ExactInputVersion::try_new([9]).unwrap(),
                            relation: relation_payload.clone(),
                        },

                        selection_digest: [7; 32],
                        schema: columns
                            .iter()
                            .map(|column| RelationField {
                                column: column.clone(),
                                ty: int64(),
                            })
                            .collect(),
                        predicate_guarantees: Box::default(),
                        provided_properties: properties.clone(),
                    })),
                    provider_outputs: columns
                        .iter()
                        .cloned()
                        .zip(second.iter().copied())
                        .collect(),
                    residuals: Box::default(),
                },
                second.clone().into_boxed_slice(),
            )
            .unwrap();
        let concatenated = (0..2u32)
            .map(|ordinal| {
                builder
                    .add_value(
                        int64(),
                        ValueOrigin::NodeOutput {
                            node: UNION,
                            output_ordinal: ordinal,
                        },
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        builder
            .add_row_consuming(
                UNION,
                Box::from([root, SCAN2]),
                RequiredInputs::AsProduced,
                Distribution::Unconstrained,
                concatenated.clone().into_boxed_slice(),
                NodeKind::SetOp {
                    kind: SetOperationKind::UnionAll,
                    input_mappings: Box::from([
                        output.clone().into_boxed_slice(),
                        second.into_boxed_slice(),
                    ]),
                },
            )
            .unwrap();
        output = concatenated;
        root = UNION;
        second_scan = true;
    }
    let producer_sink = match spec.sink {
        Sink::Gather => FragmentSink::Stream { edge: EDGE },
        Sink::Result(_) => FragmentSink::Result,
    };
    let producer = builder
        .finish_definition(
            root,
            producer_sink,
            dop,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    if let Some((fragment, column, imported)) = build_fragment {
        plan.add_fragment(fragment).unwrap();
        plan.add_edge(Edge {
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
            id: BUILD_EDGE,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: BUILD,
                projection: Box::from([column]),
            },
            destination: EdgeDestination {
                fragment: PRODUCER,
                node: BUILD_RECEIVER,
                receive_mapping: Box::from([(column, imported)]),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Broadcast,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Broadcast,
                destination_multiplicity: RowMultiplicity::Replicated,
                routing_only: Box::default(),
            },
        })
        .unwrap();
    }
    match spec.sink {
        Sink::Gather => {
            let mut consumer = FragmentBuilder::new(CONSUMER);
            let imports = output
                .iter()
                .map(|&source| {
                    let imported = consumer
                        .add_value(
                            int64(),
                            ValueOrigin::ExchangeImport {
                                edge: EDGE,
                                source_value: source,
                            },
                        )
                        .unwrap();
                    (source, imported)
                })
                .collect::<Vec<_>>();
            let received = imports
                .iter()
                .map(|(_, imported)| *imported)
                .collect::<Box<[_]>>();
            consumer
                .add_exchange_source(
                    RECEIVER,
                    EDGE,
                    imports.clone().into_boxed_slice(),
                    received.clone(),
                    Distribution::Singleton,
                    RowMultiplicity::SingleCopy,
                )
                .unwrap();
            plan.add_fragment(
                consumer
                    .finish_definition(
                        RECEIVER,
                        FragmentSink::Result,
                        dop,
                        novarocks_physical_plan::StagePlacementPolicy::Singleton,
                    )
                    .unwrap(),
            )
            .unwrap();
            plan.add_edge(Edge {
                role: novarocks_physical_plan::OutputRole::Relational,
                delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
                id: EDGE,
                kind: EdgeKind::Stream,
                source: EdgeSource {
                    port: novarocks_physical_plan::FragmentOutputPort::Root,
                    fragment: PRODUCER,
                    projection: output.clone().into_boxed_slice(),
                },
                destination: EdgeDestination {
                    fragment: CONSUMER,
                    node: RECEIVER,
                    receive_mapping: imports.into_boxed_slice(),
                },
                // Gather: the edge places every row on one destination.
                partitioning: EdgePartitioning {
                    source: Distribution::Singleton,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            })
            .unwrap();
            plan.set_result_port(ResultPort {
                fragment: CONSUMER,
                output: OutputPort {
                    node: RECEIVER,
                    columns: received.clone(),
                },
                fields: received
                    .iter()
                    .enumerate()
                    .map(|(ordinal, value)| ResultField {
                        domain: novarocks_physical_plan::ResultValueDomain::Plain,
                        name: format!("c{ordinal}").into(),
                        alias: None,
                        value: *value,
                        ty: int64(),
                    })
                    .collect(),
            })
            .unwrap();
        }
        Sink::Result(labels) => {
            plan.set_result_port(ResultPort {
                fragment: PRODUCER,
                output: OutputPort {
                    node: root,
                    columns: output.clone().into_boxed_slice(),
                },
                fields: output
                    .iter()
                    .zip(labels)
                    .map(|(value, label)| ResultField {
                        domain: novarocks_physical_plan::ResultValueDomain::Plain,
                        name: label.into(),
                        alias: None,
                        value: *value,
                        ty: int64(),
                    })
                    .collect(),
            })
            .unwrap();
        }
    }
    let plan = plan.finish_observed(&FixtureControl).unwrap();

    let draft = ConnectorReadRelationRecipeDraft::try_new(
        binding,
        relation_payload,
        columns
            .iter()
            .map(|column| column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let scan = FrozenConnectorScan::try_new(
        draft,
        ["v0", "v1"]
            .into_iter()
            .map(|name| StaticScanAssignment::new(Arc::from(name), ConnectorValueType::BigInt))
            .collect(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        vec![],
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        if spec.metadata { vec![4] } else { vec![] },
    )
    .unwrap();
    let public = typed_public_schema(
        source,
        spec.metadata
            .then(|| ConnectorReadMetadataKind::try_new("lake.entries").unwrap()),
        public_schema(),
    );
    let read = FrozenConnectorRead::try_new(scan, public).unwrap();
    let mut scans = BTreeMap::from([(ProviderReadOccurrenceId::new(0), read.clone())]);
    if second_scan {
        scans.insert(ProviderReadOccurrenceId::new(1), read);
    }

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, crate::testkit::ADMISSION);
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &scans,
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap();
    Fixture {
        package: Arc::new(packages.remove(&PRODUCER).unwrap()),
    }
}

/// Canonicalizes private bytes only; the public facts are borrowed unchanged.
struct Port;
impl ConnectorReadProgramCompiler for Port {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        input: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureProviderCompileError<ConnectorError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ProviderValidation)?;
        let original = input.scan().recipe();
        work.step()?;
        work.finish()?;
        let canonical = |p: &ConnectorEncodedPayload| {
            ConnectorEncodedPayload::new(p.header().clone(), b"validated".as_slice().into())
        };
        ConnectorReadRelationRecipeDraft::try_new(
            original.binding().clone(),
            ConnectorReadRelationPayload::new(
                original.relation().kind(),
                canonical(original.relation().table()),
                canonical(original.relation().view()),
            ),
            original.columns().iter().map(canonical).collect(),
        )
        .map_err(|error| {
            PureProviderCompileError::Provider(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                error.to_string(),
            ))
        })
    }
}
pub fn providers() -> PureProviderProgramCatalog<ConnectorError> {
    let provider = ConnectorProviderId::parse("alpha").unwrap();
    PureProviderProgramCatalog::try_new(
        &[PureProviderManifestEntry::new(
            provider.clone(),
            true,
            false,
        )],
        vec![PureProviderProgramDefinition::new(
            provider,
            Some(Arc::new(Port)
                as Arc<
                    dyn ConnectorReadProgramCompiler<Error = ConnectorError>,
                >),
            None,
        )],
        &FixtureControl,
    )
    .unwrap()
}

pub fn seal_fixture_node(
    catalogue: &PureEngineFunctionCatalog,
    builder: &mut FragmentBuilder,
    node: NodeId,
    constants: &ConstantPools,
    control: &dyn PureCompileControl,
) {
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let unit = novarocks_expression::testkit::seal_catalogue_fixture(
        catalogue,
        draft,
        ports,
        constants,
        &novarocks_scalar_types::SemanticParameters::default(),
        control,
    );
    builder
        .install_unit(node, std::sync::Arc::new(unit))
        .unwrap();
}

pub fn options(root_sink_dop: Option<usize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: root_sink_dop.map(|dop| NonZeroUsize::new(dop).unwrap()),
        ..crate::testkit::options()
    }
}
