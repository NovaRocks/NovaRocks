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

//! Writer-family fragments (`Values -> TableWriter -> Stream` and
//! `ExchangeSource -> TableFinish -> Result`) built through the real physical
//! builders, package extraction and pure connector validation, then compiled
//! into the final LocalProgram owner. The connector compiler is a pure
//! contract fixture that keeps the draft; it is not the installed Iceberg port.

use super::*;
use crate::writer::admit_writer_family;
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use novarocks_connector_api::{
    ConnectorWriteRecipeCompiler, PureConnectorManifestEntry, PureConnectorProgramDefinition,
};
use novarocks_connector_types::*;
use novarocks_expression_types::{
    BoundFunction, ExprKind, PhysicalCallRequest, RootOrdinal, RootScope,
};
use novarocks_functions::FunctionBundleContributor;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionId, FunctionKind, FunctionOverloadId,
    InstalledPureKernel, PureEngineFunctionCatalog, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi,
};
use novarocks_local_program::{
    BindingRequirement, KernelAbiVersion, LocalProgram, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramNodeKind, ProgramRootRef, StaticSinkProgram,
};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{RelationCallId, RelationEffectContext};
use std::num::NonZeroUsize;

const WRITER_FRAGMENT: FragmentId = FragmentId::new(1);
const FINISH_FRAGMENT: FragmentId = FragmentId::new(2);
const EDGE: EdgeId = EdgeId::new(7);

struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn ty(data_type: DataType, nullable: bool) -> ValueType {
    ValueType::new(data_type, nullable)
}

fn binding() -> ConnectorWriteBinding {
    let selected_catalog_name = CatalogName::parse("lake").unwrap();
    ConnectorWriteBinding::new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("alpha").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        },
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
    )
}

/// Connector source fields keep their attributes on the write recipe. Its
/// separately authored execution bindings determine the static projection.
fn target_fields() -> Vec<Field> {
    vec![
        Field::new("c1", DataType::Int64, false).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            "connector.field-id".to_string(),
            "1".to_string(),
        )])),
        Field::new("c2", DataType::Utf8, true),
    ]
}

fn draft() -> ConnectorWriteRecipeDraft {
    draft_with_types([
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Utf8, true),
    ])
}
fn draft_with_types(declared: [FunctionValueType; 2]) -> ConnectorWriteRecipeDraft {
    let binding = binding();
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().connector_name.clone(),
            binding.catalog_handle().clone(),
            ConnectorCodecCategory::WriteHandle,
        ),
        Bytes::from_static(b"writer-handle"),
    );
    ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        ConnectorWriteInputShape::Data {
            fields: declared
                .into_iter()
                .enumerate()
                .map(|(ordinal, execution)| {
                    let name = if ordinal == 0 { "c1" } else { "c2" };
                    let mut field =
                        Field::new(name, execution.data_type().clone(), execution.nullable());
                    if ordinal == 0 {
                        field =
                            field.with_metadata(std::collections::HashMap::<String, String>::from(
                                [("connector.field-id".to_owned(), "1".to_owned())],
                            ));
                    }
                    ConnectorWriteFieldBinding::try_new_typed(
                        ConnectorWriteFieldToken::from_bytes([ordinal as u8 + 1; 32]),
                        field,
                        execution,
                    )
                    .unwrap()
                })
                .collect(),
        },
    )
    .unwrap()
}

fn property(distribution: Distribution) -> PhysicalProperties {
    PhysicalProperties {
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn dop_domain() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 8,
        requires_power_of_two: false,
    }
}

/// The writer multiplex relation (`root == false`) or the Root result
/// relation (`root == true`), exactly as the SPI defines them.
fn relation_fields(
    builder: &mut FragmentBuilder,
    owner: NodeId,
    root: bool,
) -> Box<[WriterRelationField]> {
    use WriterDerivedKind as K;
    use WriterRelationFieldRole as R;
    let mut specs = vec![
        ("kind", DataType::Int8, false, R::Kind, K::RelationKind),
        (
            "write_target_ordinal",
            DataType::Int32,
            root,
            R::TargetOrdinal,
            K::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            R::RowCount,
            K::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            R::CommitFragment,
            K::CommitFragment,
        ),
    ];
    if root {
        specs.extend([
            (
                "input_fields",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "blob_type",
                DataType::Utf8,
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "body",
                DataType::Binary,
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "properties",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", DataType::Utf8, false),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "requested",
                DataType::Int64,
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "matched",
                DataType::Int64,
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "insufficient_keys",
                DataType::Int64,
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
            (
                "insufficient_fingerprint",
                DataType::FixedSizeBinary(16),
                true,
                R::Auxiliary,
                K::RelationAuxiliary,
            ),
        ]);
    }
    specs
        .into_iter()
        .map(|(name, carrier, nullable, role, kind)| {
            let ty = ty(carrier, nullable);
            let value = builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: owner,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty,
                role,
            }
        })
        .collect()
}

struct Fixture {
    writer: Arc<FragmentPackage>,
    finish: Arc<FragmentPackage>,
    /// Physical TableWriter / TableFinish node IDs.
    writer_node: NodeId,
    finish_node: NodeId,
}

/// `INSERT INTO t VALUES (1, 'a')` without statistics: the writer fragment
/// writes one Values row of a non-null BIGINT and a non-null STRING into a
/// NOT NULL `c1` and a nullable `c2`; the finish fragment publishes the Root
/// result relation.
fn fixture() -> Fixture {
    fixture_with_types(
        [
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Utf8, false),
        ],
        draft(),
    )
    .unwrap()
}
fn fixture_with_types(
    source_types: [FunctionValueType; 2],
    draft: ConnectorWriteRecipeDraft,
) -> Result<Fixture, Box<dyn std::error::Error>> {
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(WRITER_FRAGMENT);
    let source = builder.reserve_node_id().unwrap();
    let cells = source_types.into_iter().enumerate().map(|(ordinal, ty)| {
        let literal = if ty.nullable() {
            crate::test_constants::null(&mut constants, &ty, options(1, None).constants)
        } else if ordinal == 0 {
            crate::test_constants::i64(&mut constants, &ty, 1, options(1, None).constants)
        } else {
            crate::test_constants::utf8(&mut constants, &ty, "a", options(1, None).constants)
        };
        (ty, literal)
    });
    let mut row = Vec::new();
    let mut values = Vec::new();
    for (ordinal, (value_type, literal)) in cells.enumerate() {
        row.push(
            builder
                .add_root(source, value_type.clone(), literal, RootScope::AllPorts)
                .unwrap(),
        );
        values.push(
            builder
                .add_value(
                    value_type,
                    ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    builder
        .insert_node_unchecked(PhysicalNode {
            id: source,
            expressions: None,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: source,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Values {
                rows: Box::from([row.into_boxed_slice()]),
            },
        })
        .unwrap();
    let writer = builder.reserve_node_id().unwrap();
    let fields = relation_fields(&mut builder, writer, false);
    let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> = draft
        .input()
        .fields_iter()
        .zip(&values)
        .map(|(binding, value)| WriterTargetField {
            storage_type: None,
            projected: builder
                .add_value(
                    binding
                        .execution_type()
                        .expect("connector complete target declaration")
                        .clone(),
                    novarocks_physical_plan::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: binding.field().name().clone().into(),
            token: binding.token(),
            input: *value,
            ty: binding
                .execution_type()
                .expect("connector complete target declaration")
                .clone(),
            hidden: false,
        })
        .collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: writer,
            expressions: None,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Unconstrained),
            output: OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: draft.payload().clone(),
                    write_target_ordinal: ordinal,
                    input: values.clone().into_boxed_slice(),
                    required_distribution: Distribution::Singleton,
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .unwrap();
    let producer = builder.finish_fixture_definition(
        writer,
        FragmentSink::Stream { edge: EDGE },
        dop_domain(),
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )?;

    let mut builder = FragmentBuilder::new(FINISH_FRAGMENT);
    let exchange = builder.reserve_node_id().unwrap();
    let imported = fields
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: field.value,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: field.name.clone(),
                ty: field.ty.clone(),
                role: field.role,
            }
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: exchange,
            expressions: None,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: exchange,
                columns: imported.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::ExchangeSource {
                edge: EDGE,
                imports: fields
                    .iter()
                    .zip(&imported)
                    .map(|(a, b)| (a.value, b.value))
                    .collect(),
            },
        })
        .unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let outputs = relation_fields(&mut builder, finish, true);
    builder
        .insert_node_unchecked(PhysicalNode {
            id: finish,
            expressions: None,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([ordinal]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: imported.clone(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: outputs.clone(),
                },
                final_aggregates: Box::default(),
                grouped_unpivot: None,
            }),
        })
        .unwrap();
    let consumer = builder
        .finish_fixture_definition(
            finish,
            FragmentSink::Result,
            dop_domain(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([1; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone())?;
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::WriterResults,
        delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: WRITER_FRAGMENT,
            projection: fields.iter().map(|field| field.value).collect(),
        },
        destination: EdgeDestination {
            fragment: FINISH_FRAGMENT,
            node: exchange,
            receive_mapping: fields
                .iter()
                .zip(&imported)
                .map(|(a, b)| (a.value, b.value))
                .collect(),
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
    plan.set_result_port(ResultPort {
        fragment: FINISH_FRAGMENT,
        output: OutputPort {
            node: finish,
            columns: outputs.iter().map(|field| field.value).collect(),
        },
        fields: outputs
            .iter()
            .map(|field| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    let plan = plan.finish_observed(&FixtureControl)?;

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, package_admission());
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::from([(ordinal, draft)]),
        &pruning,
        &admissions,
        &FixtureControl,
    )?;
    Ok(Fixture {
        writer: Arc::new(packages.remove(&WRITER_FRAGMENT).unwrap()),
        finish: Arc::new(packages.remove(&FINISH_FRAGMENT).unwrap()),
        writer_node: writer,
        finish_node: finish,
    })
}

trait WriterRootFixture {
    fn add_root(
        &mut self,
        node: NodeId,
        ty: ValueType,
        kind: ExprKind,
        scope: RootScope,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError>;
    fn finish_fixture_definition(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors>;
    fn finish_fixture_structure(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Fragment;
}
fn seal_fixture_units(builder: &mut FragmentBuilder) {
    let nodes = builder
        .construction_nodes()
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    for node in nodes {
        if builder.construction_unit(node).is_none() {
            continue;
        }
        let ports = builder.node_ports(node).unwrap();
        let draft = builder.take_unit_builder(node).unwrap();
        let mut work =
            CompileCheckpoints::try_new(&FixtureControl, CompilePhase::Validate).unwrap();
        let unit = draft
            .seal(ports, &mut work)
            .unwrap()
            .finish(BTreeMap::new(), &mut work)
            .unwrap();
        work.finish().unwrap();
        builder.install_unit(node, Arc::new(unit)).unwrap();
    }
}
impl WriterRootFixture for FragmentBuilder {
    fn add_root(
        &mut self,
        node: NodeId,
        ty: ValueType,
        kind: ExprKind,
        scope: RootScope,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError> {
        let draft = self.unit(node).expect("original node fixture unit draft");
        let definition = draft.add(None, ty, kind)?;
        draft.root(definition, EvaluationDemand::Value, scope)
    }
    fn finish_fixture_definition(
        mut self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors> {
        seal_fixture_units(&mut self);
        self.finish_definition(root, sink, dop, placement)
    }
    fn finish_fixture_structure(
        mut self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Fragment {
        seal_fixture_units(&mut self);
        self.finish_structure(
            root,
            sink,
            dop,
            PlanLimits::FROZEN,
            &FixtureControl,
            placement,
        )
        .unwrap()
    }
}
/// Borrow the actual compiled root's input position in its original runtime schema.
fn root_input_ordinal(program: &LocalProgram, reference: ProgramRootRef) -> u32 {
    let unit = program.unit(reference.unit).unwrap();
    let root = unit.root(reference.root).unwrap();
    assert!(matches!(
        unit.definitions().node(root.definition).unwrap().kind(),
        novarocks_expression::StaticExprKind::Input
    ));
    unit.input(root.use_id)
        .expect("actual input-read root")
        .ordinal
}
fn root_input_slot(
    program: &LocalProgram,
    reference: ProgramRootRef,
    layout: &novarocks_local_program::StaticLayout,
) -> novarocks_local_program::SlotId {
    layout.slots()[root_input_ordinal(program, reference) as usize]
}

// Conservative retained-source invoice and independent projection ceilings for
// these small fixtures only; this is not a production default or a MEM grant.
fn package_admission() -> FragmentPackageAdmission {
    FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

/// Keeps the draft unchanged; the public fields are borrowed as they are.
struct Port;
impl ConnectorWriteRecipeCompiler for Port {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        _: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<ConnectorError>> {
        Ok(draft.clone())
    }
}

fn connectors() -> PureConnectorProgramCatalog<ConnectorError> {
    let connector = ConnectorName::parse("alpha").unwrap();
    PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            false,
            true,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            None,
            Some(Arc::new(Port)
                as Arc<
                    dyn ConnectorWriteRecipeCompiler<Error = ConnectorError>,
                >),
        )],
        &FixtureControl,
    )
    .unwrap()
}

// A real RAND-only sealed subset; the fixtures call no function.
fn functions() -> PureEngineFunctionCatalog {
    crate::test_catalogue::rng_subset()
}

fn options(pipeline_dop: usize, root_sink_dop: Option<usize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
        root_sink_dop: root_sink_dop.map(|dop| NonZeroUsize::new(dop).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        // Explicit fixture admission; these values are not production defaults.
        constants: novarocks_functions::ConstantValidation::bounded(
            novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
    }
}

fn compile(
    package: &Arc<FragmentPackage>,
    pipeline_dop: usize,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    let validated =
        validate_fragment_connectors(Arc::clone(package), &connectors(), &FixtureControl).unwrap();
    compile_fragment(
        validated,
        &functions(),
        options(pipeline_dop, root_sink_dop),
        &FixtureControl,
    )
}

fn names(layout: &novarocks_local_program::StaticLayout) -> Vec<String> {
    layout
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

const WRITER_RELATION: [&str; 4] = [
    "kind",
    "write_target_ordinal",
    "row_count",
    "commit_fragment",
];

#[test]
fn writer_fragment_compiles_a_positional_relation_over_synthetic_slot_reads() {
    let fixture = fixture();
    for dop in [1, 4] {
        let program = compile(&fixture.writer, dop, None).unwrap();
        let graph = program.graph();
        let root = graph.root();
        let ProgramNodeKind::TableWriter {
            input,
            target,
            expected_layout,
            projection,
            writer_multiplex_layout,
            partial_aggregates,
            partial_preparation,
        } = graph.nodes()[root.index()].kind()
        else {
            panic!("the writer fragment roots at its TableWriter");
        };
        assert!(partial_aggregates.is_empty());
        assert!(partial_preparation.is_none());
        assert_eq!(target.get(), 0);
        assert!(matches!(
            graph.nodes()[input.index()].kind(),
            ProgramNodeKind::Values { .. }
        ));
        // The successful projection declares the connector's complete W:
        // c1 is required and c2 remains optional even for this non-NULL source.
        // The synthetic reads below keep their original source declarations.
        let fields = projection.layout.schema().fields();
        assert_eq!(fields.len(), 2);
        assert_eq!(
            fields[0].as_ref(),
            &Field::new("c1", DataType::Int64, false)
        );
        assert!(projection.layout.is_typed());
        assert!(fields[0].metadata().is_empty());
        assert_eq!(
            program.write_recipes()[&root]
                .draft()
                .input()
                .fields_iter()
                .next()
                .unwrap()
                .field()
                .metadata()
                .get("connector.field-id")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(fields[1].as_ref(), &target_fields()[1]);
        assert_eq!(expected_layout.schema(), projection.layout.schema());
        assert_eq!(expected_layout.slots(), projection.layout.slots());
        // Each projected field is a synthetic slot read of its input
        // occurrence, never a slot the projection itself produces.
        let input_slots = graph.nodes()[input.index()].output_layout().slots();
        for (ordinal, expr) in projection.expressions.iter().enumerate() {
            assert_eq!(
                root_input_slot(
                    &program,
                    *expr,
                    graph.nodes()[input.index()].output_layout()
                ),
                input_slots[ordinal]
            );
            assert!(!projection.layout.slots().contains(&input_slots[ordinal]));
        }
        // The multiplex relation is named by its frozen fields with fresh slots.
        assert_eq!(names(writer_multiplex_layout), WRITER_RELATION);
        assert_eq!(
            graph.nodes()[root.index()].output_layout().slots(),
            writer_multiplex_layout.slots()
        );
        // The recipe moved into the writer, which is bound as a TableWriter.
        assert_eq!(program.write_recipes().len(), 1);
        assert_eq!(
            program.write_recipes()[&root].draft().input().field_count(),
            2
        );
        assert!(
            graph
                .requirements()
                .entries()
                .iter()
                .any(|requirement| matches!(
                    requirement,
                    BindingRequirement::TableWriter { node, .. } if *node == root
                ))
        );
        assert!(matches!(
            graph.sink(),
            Some(StaticSinkProgram::DataStream { .. })
        ));
        // Every projected read is bound to the writer input's occurrence.
        let channels = program.channels();
        for ordinal in 0..2u32 {
            let reference = projection.expressions[ordinal as usize];
            assert_eq!(root_input_ordinal(&program, reference), ordinal);
            assert!(
                channels
                    .channel_type(ProgramChannelSite::Layout {
                        node: root,
                        role: ProgramChannelLayoutRole::WriterProjection,
                        ordinal
                    })
                    .is_some()
            );
        }
        let bound = projection
            .expressions
            .iter()
            .map(|reference| {
                root_input_slot(
                    &program,
                    *reference,
                    graph.nodes()[input.index()].output_layout(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(bound, input_slots);
    }
}

#[test]
fn finish_fragment_reads_the_writer_relation_and_publishes_the_root_relation() {
    let fixture = fixture();
    let program = compile(&fixture.finish, 2, Some(1)).unwrap();
    let graph = program.graph();
    let root = graph.root();
    let ProgramNodeKind::TableFinish {
        count_mode: novarocks_local_program::FinishCountMode::WriterReported,
        input_roles:
            novarocks_local_program::FinishInputs {
                writer_results: 0,
                summaries:
                    novarocks_physical_plan::PerKind {
                        write_counts: None,
                        delete_verification: None,
                    },
            },
        summary_layouts:
            novarocks_local_program::PerKind {
                write_counts: None,
                delete_verification: None,
            },
        inputs,
        expected_targets,
        writer_multiplex_layout,
        root_result_layout,
        final_aggregates,
    } = graph.nodes()[root.index()].kind()
    else {
        panic!("the finish fragment roots at its TableFinish");
    };
    assert_eq!(expected_targets.len(), 1);
    assert!(final_aggregates.calls.is_empty() && final_aggregates.unpivot.is_none());
    let [input] = inputs.as_slice() else {
        panic!("one writer-result receiver");
    };
    let receiver = &graph.nodes()[input.index()];
    assert!(matches!(
        receiver.kind(),
        ProgramNodeKind::ExchangeSource { .. }
    ));
    // The receiver is the writer relation by name; the finish reads it as is.
    assert_eq!(names(receiver.output_layout()), WRITER_RELATION);
    assert_eq!(
        writer_multiplex_layout.slots(),
        receiver.output_layout().slots()
    );
    assert_eq!(
        writer_multiplex_layout.schema(),
        receiver.output_layout().schema()
    );
    // The Root relation keeps its exact nested child names.
    assert_eq!(
        names(root_result_layout),
        [
            "kind",
            "write_target_ordinal",
            "row_count",
            "commit_fragment",
            "input_fields",
            "blob_type",
            "body",
            "properties",
            "requested",
            "matched",
            "insufficient_keys",
            "insufficient_fingerprint"
        ]
    );
    let properties = root_result_layout.schema().field(7);
    let DataType::Map(entries, false) = properties.data_type() else {
        panic!("properties is a map");
    };
    assert_eq!(entries.name(), "entries");
    let DataType::List(item) = root_result_layout.schema().field(4).data_type() else {
        panic!("input_fields is a list");
    };
    assert_eq!(item.name(), "item");
    assert!(program.write_recipes().is_empty());
    assert!(
        graph
            .requirements()
            .entries()
            .iter()
            .any(|requirement| matches!(
                requirement,
                BindingRequirement::TableFinish { node, .. } if *node == root
            ))
    );
    assert!(matches!(graph.sink(), Some(StaticSinkProgram::Result)));
    assert_eq!(
        program.exchange_inputs()[input].receiver_node,
        fixture.finish.fragment().nodes()[&fixture.finish_node].inputs[0].get()
    );
}

fn unsupported(error: FragmentCompileError) -> &'static str {
    match error {
        FragmentCompileError::Unsupported { feature, .. } => feature,
        other => panic!("expected an explicit refusal, got {other:?}"),
    }
}

/// A partitioned writer input is co-located per instance only, so without a
/// compiled local shuffle it runs on one driver.
#[test]
fn a_partitioned_writer_input_is_refused_at_more_than_one_driver() {
    let fixture = fixture();
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let mut writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    let NodeKind::TableWriter { target } = &mut writer.kind else {
        unreachable!()
    };
    target.required_distribution = Distribution::Hash {
        keys: Box::from([target.input[0]]),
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
    };
    admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(1).unwrap(),
        &mut control,
    )
    .unwrap();
    let error = admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(2).unwrap(),
        &mut control,
    )
    .unwrap_err();
    assert_eq!(
        unsupported(error),
        "partitioned writer input at pipeline DOP > 1"
    );
    control.finish().unwrap();
}

/// Neither family runs below its fragment root: one writer per fragment, and
/// a finish never shares a fragment with a writer.
#[test]
fn a_writer_family_node_below_its_fragment_root_is_refused() {
    let fixture = fixture();
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let mut writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    writer.id = NodeId::new(fixture.writer_node.get() + 100);
    let error = admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(1).unwrap(),
        &mut control,
    )
    .unwrap_err();
    assert!(unsupported(error).contains("one writer per fragment"));
    control.finish().unwrap();
}

// ---------------------------------------------------------------------------
// Writer statistics: the Iceberg Theta sketch collected on write over `c1`
// (BIGINT) and `c2` (STRING), exactly as the coordinator plans and freezes it.

use novarocks_functions::{
    AggregateBindingSelection, AggregateKernelPhase, AggregatePreparationOptions,
    AggregateStateFormatIdentity, CallArgumentUses, CallEffectInput, FunctionBindingRequest,
    FunctionBindingSelection, FunctionResultType, PureCallPreparation, PurePreparationSource,
    ScopedRelationalEffects,
};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
    ICEBERG_THETA_STATE_FORMAT_IDENTITY, IcebergFunctionBundle,
};
use novarocks_local_program::{
    ProgramCallSite, ProgramStateTemplate, UnpivotConstant as LocalConstant,
};
use novarocks_scalar_types::{
    CallProofScope, DecimalOverflowPolicy, EvaluationDemand, ExpressionEffects, SemanticParameters,
};

const THETA_OVERLOADS: [&str; 17] = [
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "long",
    "float",
    "double",
    "decimal",
    "date",
    "time-micros",
    "timestamp-micros",
    "timestamp-nanos",
    "string",
    "large-string",
    "binary",
    "large-binary",
    "fixed",
];
const BLOB_TYPE: &str = "apache-datasketches-theta-v1";

/// The installed Iceberg bundle sealed with its own pure owner, as the
/// process seals it.
fn theta_catalog() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    IcebergFunctionBundle.contribute(&mut builder).unwrap();
    builder
        .seal_pure(THETA_OVERLOADS.map(|suffix| InstalledPureKernel {
            function: FunctionId::try_new("parametric.aggregate/$iceberg_theta_stat/v1").unwrap(),
            kind: FunctionKind::Aggregate,
            implementation: PureImplementationDeclaration {
                overload:
                    FunctionOverloadId::try_new(format!("iceberg/theta-stat/{suffix}/v1")).unwrap(),
                implementation:
                    PureImplementationId::try_new(ICEBERG_THETA_IMPLEMENTATION_IDENTITY).unwrap(),
                abi: PureKernelAbi::AggregateV1,
            },
            aggregate_state_format: Some(
                AggregateStateFormatIdentity::try_new(ICEBERG_THETA_STATE_FORMAT_IDENTITY).unwrap(),
            ),
        }))
        .unwrap()
}

/// The Theta binding the coordinator resolves for one input type, at `phase`.
fn theta_binding(
    catalog: &PureEngineFunctionCatalog,
    input: &ValueType,
    phase: AggregatePhase,
) -> AggregateBinding {
    let arguments = [StaticFunctionArgument::Value {
        value_type: input.clone(),
        constant: None,
    }];
    let bound = catalog
        .metadata()
        .resolve_bound_trusted(
            ICEBERG_THETA_AGGREGATE_NAME,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &FixtureControl,
        )
        .unwrap();
    let aggregate = bound.selected.aggregate.clone().unwrap();
    let FunctionResultType::Scalar(result_type) = bound.selected.result_type.clone() else {
        panic!("Theta returns one scalar")
    };
    AggregateBinding {
        function: BoundFunction {
            legacy_metadata: None,
            function_id: bound.function_id,
            overload: bound.selected.overload.clone(),
            kind: FunctionKind::Aggregate,
            argument_types: bound.selected.argument_types.clone(),
            result_type,
        },
        phase,
        logical_argument_count: 1,
        merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract: aggregate.state_argument_contract,
            intermediate_type: aggregate.intermediate_type,
            state_format: aggregate.state_format,
        }),
    }
}

fn selection(binding: &AggregateBinding) -> Arc<FunctionBindingSelection> {
    Arc::new(FunctionBindingSelection {
        overload: binding.function.overload.clone(),
        argument_types: binding.function.argument_types.clone(),
        result_type: FunctionResultType::Scalar(binding.function.result_type.clone()),
        aggregate: Some(AggregateBindingSelection {
            state_argument_contract: binding
                .merge_state
                .as_ref()
                .unwrap()
                .state_argument_contract,
            intermediate_type: binding
                .merge_state
                .as_ref()
                .unwrap()
                .intermediate_type
                .clone(),
            state_format: binding.merge_state.as_ref().unwrap().state_format.clone(),
        }),
    })
}

/// The original logical request of one writer call: its one value argument.
fn theta_request(binding: &AggregateBinding) -> PhysicalCallRequest {
    let [novarocks_scalar_types::FunctionArgumentType::Value(input)] =
        binding.function.argument_types.as_ref()
    else {
        panic!("Theta has one value argument")
    };
    PhysicalCallRequest {
        json_path: None,
        arguments: Box::from([StaticFunctionArgument::Value {
            value_type: input.clone(),
            constant: None,
        }]),
        logical_argument_count: 1,
        expected_result_type: None,
    }
}

fn binary(nullable: bool) -> ValueType {
    ty(DataType::Binary, nullable)
}

fn list_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int32, false)))
}

fn map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, false),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}

const LIST_POOL: ConstantPoolId = ConstantPoolId::new(1);
const MAP_POOL: ConstantPoolId = ConstantPoolId::new(2);

/// One checked pool of each collection constant: input-field ID lists `[1]`
/// and `[2]`, and one empty property map.
fn pools() -> [(ConstantPoolId, ConstantPool); 2] {
    use arrow_array::{Array, ListArray, MapArray, StringArray, StructArray};
    let DataType::List(item) = list_type() else {
        unreachable!()
    };
    let raw = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1)]),
        Some(vec![Some(2)]),
    ]);
    let lists = ListArray::try_new(item, raw.offsets().clone(), raw.values().clone(), None)
        .unwrap()
        .to_data();
    let list_type = ty(list_type(), false);
    let list = ConstantPool::try_new(
        Arc::new(list_type.try_to_field("input_fields").unwrap()),
        list_type,
        lists,
        options(1, None).constants,
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let DataType::Map(entries, _) = map_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries.data_type().clone() else {
        unreachable!()
    };
    let children = StructArray::try_new(
        fields,
        vec![
            Arc::new(StringArray::from(Vec::<&str>::new())),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ],
        None,
    )
    .unwrap();
    let empty =
        ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([Some(Vec::<
            Option<i32>,
        >::new(
        ))]);
    let maps = MapArray::try_new(entries, empty.offsets().clone(), children, None, false)
        .unwrap()
        .to_data();
    let map_type = ty(map_type(), false);
    let map = ConstantPool::try_new(
        Arc::new(map_type.try_to_field("properties").unwrap()),
        map_type,
        maps,
        options(1, None).constants,
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    [(LIST_POOL, list), (MAP_POOL, map)]
}

struct StatisticsFixture {
    writer: Arc<FragmentPackage>,
    finish: Arc<FragmentPackage>,
    writer_node: NodeId,
    finish_node: NodeId,
    catalog: PureEngineFunctionCatalog,
}

/// `INSERT INTO t VALUES (1, 'a')` into a target collecting a Theta sketch of
/// each column: the writer fragment's two partial calls write two auxiliary
/// channels, and the finish fragment's two final calls feed one grouped
/// Unpivot whose two mappings expand target 0's sketches into Root artifact
/// rows with the input-field list, the blob-type literal and a property map.
fn statistics_fixture() -> StatisticsFixture {
    let catalog = theta_catalog();
    let draft = draft();
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    for (id, pool) in pools() {
        constants.insert(id, pool).unwrap();
    }
    let mut builder = FragmentBuilder::new(WRITER_FRAGMENT);
    let source = builder.reserve_node_id().unwrap();
    let cells = [
        (
            ty(DataType::Int64, false),
            crate::test_constants::i64(
                &mut constants,
                &ty(DataType::Int64, false),
                1,
                options(1, None).constants,
            ),
        ),
        (
            ty(DataType::Utf8, false),
            crate::test_constants::utf8(
                &mut constants,
                &ty(DataType::Utf8, false),
                "a",
                options(1, None).constants,
            ),
        ),
    ];
    let mut row = Vec::new();
    let mut values = Vec::new();
    for (ordinal, (value_type, literal)) in cells.into_iter().enumerate() {
        row.push(
            builder
                .add_root(source, value_type.clone(), literal, RootScope::AllPorts)
                .unwrap(),
        );
        values.push(
            builder
                .add_value(
                    value_type,
                    ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    builder
        .insert_node_unchecked(PhysicalNode {
            id: source,
            expressions: None,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: source,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Values {
                rows: Box::from([row.into_boxed_slice()]),
            },
        })
        .unwrap();
    let writer = builder.reserve_node_id().unwrap();
    let mut fields = relation_fields(&mut builder, writer, false).into_vec();
    for channel in 0..2 {
        let value = builder
            .add_value(
                binary(true),
                ValueOrigin::WriterDerived {
                    writer_node: writer,
                    kind: WriterDerivedKind::RelationAuxiliary,
                },
            )
            .unwrap();
        fields.push(WriterRelationField {
            value,
            name: format!("auxiliary_channel_{channel}").into(),
            ty: binary(true),
            role: WriterRelationFieldRole::Auxiliary,
        });
    }
    // Aggregate arguments describe materialized W, independently of the
    // non-NULL source literals above. The connector declares c2 optional.
    let inputs = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    let partial = AggregatePhase::Partial {
        sequence: AggregateSequenceId::new(1),
    };
    let partial_aggregates = (0..2)
        .map(|channel| WriterAggregateCall {
            input: values[channel],
            binding: theta_binding(&catalog, &inputs[channel], partial),
            output: fields[4 + channel].value,
        })
        .collect::<Box<[_]>>();
    let projected_target_fields_1: Box<[novarocks_physical_plan::WriterTargetField]> = draft
        .input()
        .fields_iter()
        .zip(&values)
        .map(|(binding, value)| WriterTargetField {
            storage_type: None,
            projected: builder
                .add_value(
                    binding
                        .execution_type()
                        .expect("connector complete target declaration")
                        .clone(),
                    novarocks_physical_plan::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: binding.field().name().clone().into(),
            token: binding.token(),
            input: *value,
            ty: binding
                .execution_type()
                .expect("connector complete target declaration")
                .clone(),
            hidden: false,
        })
        .collect();
    let partial_aggregates = partial_aggregates
        .iter()
        .cloned()
        .map(|mut call| {
            call.input = projected_target_fields_1
                .iter()
                .find(|field| field.input == call.input)
                .expect("fixture aggregate reads a projected field")
                .projected;
            call
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: writer,
            expressions: None,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Unconstrained),
            output: OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: draft.payload().clone(),
                    write_target_ordinal: ordinal,
                    input: values.clone().into_boxed_slice(),
                    required_distribution: Distribution::Singleton,
                    target_fields: projected_target_fields_1,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone().into_boxed_slice(),
                    },
                    partial_aggregates: partial_aggregates.clone(),
                },
            },
        })
        .unwrap();
    let producer = with_requests(
        &catalog,
        builder.finish_fixture_structure(
            writer,
            FragmentSink::Stream { edge: EDGE },
            dop_domain(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        ),
        partial_aggregates.iter().enumerate().map(|(call, item)| {
            (
                PhysicalCallSite::WriterPartial {
                    node: writer,
                    call: call as u32,
                },
                &item.binding,
            )
        }),
    );

    let mut builder = FragmentBuilder::new(FINISH_FRAGMENT);
    let exchange = builder.reserve_node_id().unwrap();
    let imported = fields
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: field.value,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: field.name.clone(),
                ty: field.ty.clone(),
                role: field.role,
            }
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: exchange,
            expressions: None,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: exchange,
                columns: imported.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::ExchangeSource {
                edge: EDGE,
                imports: fields
                    .iter()
                    .zip(&imported)
                    .map(|(a, b)| (a.value, b.value))
                    .collect(),
            },
        })
        .unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let outputs = relation_fields(&mut builder, finish, true);
    let final_phase = AggregatePhase::Final {
        sequence: AggregateSequenceId::new(1),
    };
    let final_aggregates = (0..2)
        .map(|channel| {
            let binding = theta_binding(&catalog, &inputs[channel], final_phase);
            let output = builder
                .add_value(
                    binding.function.result_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind: WriterDerivedKind::RelationAuxiliary,
                    },
                )
                .unwrap();
            WriterAggregateCall {
                input: imported[4 + channel].value,
                binding,
                output,
            }
        })
        .collect::<Box<[_]>>();
    let grouping_output = builder
        .add_value(
            ty(DataType::Int32, false),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::GroupingKey,
            },
        )
        .unwrap();
    let mappings = (0..2u32)
        .map(|channel| {
            let blob = builder
                .add_root(
                    finish,
                    ty(DataType::Utf8, false),
                    crate::test_constants::utf8(
                        &mut constants,
                        &ty(DataType::Utf8, false),
                        BLOB_TYPE,
                        options(1, None).constants,
                    ),
                    RootScope::Port(0),
                )
                .unwrap();
            WriterGroupedUnpivotMapping {
                write_target_ordinal: ordinal,
                input: final_aggregates[channel as usize].output,
                constants: Box::from([
                    UnpivotConstant::Int32List(ConstantReference {
                        pool: LIST_POOL,
                        ordinal: channel,
                    }),
                    UnpivotConstant::Scalar(blob),
                    UnpivotConstant::Utf8Map(ConstantReference {
                        pool: MAP_POOL,
                        ordinal: 0,
                    }),
                ]),
            }
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            id: finish,
            expressions: None,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([ordinal]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: imported.clone(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: outputs.clone(),
                },
                final_aggregates: final_aggregates.clone(),
                grouped_unpivot: Some(WriterGroupedUnpivotSpec {
                    statistics_target_ordinals: Box::from([ordinal]),
                    grouping_input: imported[1].value,
                    grouping_output,
                    passthrough_output: outputs[1].value,
                    value_output: outputs[6].value,
                    literal_outputs: Box::from([
                        outputs[4].value,
                        outputs[5].value,
                        outputs[7].value,
                    ]),
                    mappings,
                    max_output_rows: 1024,
                    max_output_bytes: 1 << 20,
                }),
            }),
        })
        .unwrap();
    let consumer = with_requests(
        &catalog,
        builder.finish_fixture_structure(
            finish,
            FragmentSink::Result,
            dop_domain(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        ),
        final_aggregates.iter().enumerate().map(|(call, item)| {
            (
                PhysicalCallSite::WriterFinal {
                    node: finish,
                    call: call as u32,
                },
                &item.binding,
            )
        }),
    );

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([2; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::WriterResults,
        delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: WRITER_FRAGMENT,
            projection: fields.iter().map(|field| field.value).collect(),
        },
        destination: EdgeDestination {
            fragment: FINISH_FRAGMENT,
            node: exchange,
            receive_mapping: fields
                .iter()
                .zip(&imported)
                .map(|(a, b)| (a.value, b.value))
                .collect(),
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
    plan.set_result_port(ResultPort {
        fragment: FINISH_FRAGMENT,
        output: OutputPort {
            node: finish,
            columns: outputs.iter().map(|field| field.value).collect(),
        },
        fields: outputs
            .iter()
            .map(|field| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the statistics plan validates: {error:?}"));

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, package_admission());
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::from([(ordinal, draft)]),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap_or_else(|error| panic!("the statistics packages extract: {error:?}"));
    StatisticsFixture {
        writer: Arc::new(packages.remove(&WRITER_FRAGMENT).unwrap()),
        finish: Arc::new(packages.remove(&FINISH_FRAGMENT).unwrap()),
        writer_node: writer,
        finish_node: finish,
        catalog,
    }
}

/// Attach the original request of every writer call to its fragment.
fn with_requests<'a>(
    catalog: &PureEngineFunctionCatalog,
    fragment: Fragment,
    sites: impl Iterator<Item = (PhysicalCallSite, &'a AggregateBinding)>,
) -> Fragment {
    let mut entries = fragment
        .call_requests()
        .entries()
        .iter()
        .map(|(definition, request)| (*definition, request.clone()))
        .collect::<Vec<_>>();
    for (site, binding) in sites {
        entries.push((site, theta_request(binding)));
    }
    let fragment = fragment
        .with_call_requests_observed(entries, &FixtureControl)
        .unwrap();
    let calls = freeze_writer_calls(&fragment, catalog);
    fragment
        .with_calls_observed(calls, &FixtureControl)
        .unwrap()
}

/// The original relation author issues the call and materialized-input roles
/// under one identity; neither role enters an expression unit's use space.
fn freeze_writer_calls(
    fragment: &Fragment,
    catalog: &PureEngineFunctionCatalog,
) -> Vec<FrozenPhysicalCall> {
    let mut sites = Vec::new();
    for node in fragment.nodes().values() {
        let (calls, partial): (&[WriterAggregateCall], bool) = match &node.kind {
            NodeKind::TableWriter { target } => (&target.partial_aggregates, true),
            NodeKind::TableFinish(spec) => (&spec.final_aggregates, false),
            _ => continue,
        };
        for (ordinal, item) in calls.iter().enumerate() {
            let site = if partial {
                PhysicalCallSite::WriterPartial {
                    node: node.id,
                    call: ordinal as u32,
                }
            } else {
                PhysicalCallSite::WriterFinal {
                    node: node.id,
                    call: ordinal as u32,
                }
            };
            let identity = RelationCallId::new(sites.len() as u32);
            sites.push((
                site,
                item,
                RelationEffectContext::call(identity),
                RelationEffectContext::materialized_input(identity),
            ));
        }
    }
    let parameters = SemanticParameters::try_new([]).unwrap();
    sites
        .into_iter()
        .map(|(site, item, context, input)| {
            let binding = &item.binding;
            let selected = selection(binding);
            let request = theta_request(binding);
            let [StaticFunctionArgument::Value { value_type, .. }] = request.arguments.as_ref()
            else {
                unreachable!()
            };
            let arguments = [StaticFunctionArgument::Value {
                value_type: value_type.clone(),
                constant: None,
            }];
            let state_type = fragment.values()[&item.input].ty.clone();
            let partial = matches!(site, PhysicalCallSite::WriterPartial { .. });
            let phase = if partial {
                AggregateKernelPhase::Partial
            } else {
                AggregateKernelPhase::Final
            };
            let token = catalog
                .prepare_fresh(
                    CallEffectInput {
                        context: context.into(),
                        argument_uses: if partial {
                            CallArgumentUses::MaterializedInput {
                                context: input,
                                input_type: &state_type,
                            }
                        } else {
                            CallArgumentUses::AggregateMerge {
                                phase,
                                state_context: input.into(),
                                state_input_type: &state_type,
                            }
                        },
                        function_id: &binding.function.function_id,
                        kind: FunctionKind::Aggregate,
                        selected: selected.as_ref(),
                        request: FunctionBindingRequest {
                            arguments: &arguments,
                            logical_argument_count: 1,
                            expected_result_type: None,
                        },
                        environment: &[],
                        parameters: &parameters,
                        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                        proof_scope: CallProofScope::Relation(context.identity),
                    },
                    Arc::clone(&selected),
                    PureCallPreparation::Aggregate {
                        arguments: ScopedRelationalEffects::primitive(
                            context,
                            ExpressionEffects::PURE_VALUE,
                        ),
                        options: AggregatePreparationOptions {
                            state_interpretation: None,
                            phase,
                            distinct: false,
                            order_keys: Arc::from([]),
                            state_input_type: (!partial).then(|| state_type.clone()),
                        },
                    },
                    &FixtureControl,
                )
                .unwrap_or_else(|error| panic!("the coordinator prepares {site:?}: {error}"));
            FrozenPhysicalCall {
                materialized_writer_input: Some(input),
                site,
                context,
                effects: token.call_contract().effects().clone(),
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            }
        })
        .collect()
}

fn compile_with(
    package: &Arc<FragmentPackage>,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    let validated =
        validate_fragment_connectors(Arc::clone(package), &connectors(), &FixtureControl).unwrap();
    compile_fragment(
        validated,
        catalog,
        options(pipeline_dop, root_sink_dop),
        &FixtureControl,
    )
}

/// Each partial call reads the projected field of its target input value and
/// writes its auxiliary multiplex channel; each is prepared at its writer
/// site in its Partial phase, under the frozen relational context.
#[test]
fn writer_partial_calls_read_the_projection_and_write_their_auxiliary_channels() {
    let fixture = statistics_fixture();
    for dop in [1, 4] {
        let program = compile_with(&fixture.writer, &fixture.catalog, dop, None)
            .unwrap_or_else(|error| panic!("the statistics writer compiles: {error}"));
        let graph = program.graph();
        let root = graph.root();
        let ProgramNodeKind::TableWriter {
            projection,
            writer_multiplex_layout,
            partial_aggregates,
            ..
        } = graph.nodes()[root.index()].kind()
        else {
            panic!("the writer fragment roots at its TableWriter");
        };
        assert_eq!(
            names(writer_multiplex_layout),
            [
                "kind",
                "write_target_ordinal",
                "row_count",
                "commit_fragment",
                "auxiliary_channel_0",
                "auxiliary_channel_1"
            ]
        );
        assert_eq!(partial_aggregates.len(), 2);
        for (channel, call) in partial_aggregates.iter().enumerate() {
            assert_eq!(call.input_slot_id, projection.layout.slots()[channel]);
            assert_eq!(
                call.intermediate_slot_id,
                writer_multiplex_layout.slots()[4 + channel]
            );
            assert_eq!(
                call.resolved.state_format.as_str(),
                ICEBERG_THETA_STATE_FORMAT_IDENTITY
            );
            assert_eq!(call.resolved.intermediate_type, DataType::Binary);
            let site = ProgramCallSite::WriterPartial {
                node: root,
                call: channel as u32,
            };
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
            else {
                panic!("partial call {channel} has its prepared aggregate");
            };
            assert_eq!(kernel.contract().phase(), AggregateKernelPhase::Partial);
        }
    }
}

/// The actual source fixture authors its call and Value root domains once.
/// Compilation consumes that exact receipt instead of rebuilding a context.
#[test]
fn a_writer_call_input_is_its_own_materialized_occurrence_and_the_frozen_preparation_accepts_it() {
    let fixture = statistics_fixture();
    for (package, phase) in [
        (&fixture.writer, AggregateKernelPhase::Partial),
        (&fixture.finish, AggregateKernelPhase::Final),
    ] {
        let root_sink = (phase == AggregateKernelPhase::Final).then_some(1);
        let program = compile_with(package, &fixture.catalog, 1, root_sink)
            .unwrap_or_else(|error| panic!("the statistics fragment compiles: {error}"));
        let frozen = package
            .calls()
            .entries()
            .values()
            .map(|call| call.context)
            .collect::<Vec<_>>();
        assert_eq!(frozen.len(), 2);
        let resolved = program.resolved_calls();
        let mut prepared = 0;
        for (site, call) in resolved.calls() {
            if !matches!(
                site,
                ProgramCallSite::WriterPartial { .. } | ProgramCallSite::WriterFinal { .. }
            ) {
                continue;
            }
            prepared += 1;
            let context = call.call_contract().context();
            assert!(
                frozen.iter().any(|original| context == (*original).into()),
                "{site:?} keeps its frozen context"
            );
            assert_eq!(
                call.specialization().source(),
                PurePreparationSource::Frozen
            );
            let original = package
                .calls()
                .entries()
                .values()
                .find(|source| context == source.context.into())
                .unwrap();
            let input = original
                .materialized_writer_input
                .expect("actual writer Value receipt");
            assert!(input.is_materialized_input_of(original.context));
            assert_eq!(input.identity.call, original.context.identity.call);
            assert_ne!(input.identity.role, original.context.identity.role);
            assert_eq!(input.demand, EvaluationDemand::Value);
            assert!(program.units().iter().all(|unit| unit.calls().is_empty()));
        }
        assert_eq!(prepared, 2);
    }
}

/// Each final call merges its auxiliary receiver channel into a fresh
/// internal final channel; the grouped Unpivot groups by the receiver's
/// target ordinal, passes it through to the Root's, and expands each target
/// mapping's final value with its list, blob-type root and map constants.
#[test]
fn finish_final_calls_and_the_grouped_unpivot_lower_onto_their_relations() {
    let fixture = statistics_fixture();
    let program = compile_with(&fixture.finish, &fixture.catalog, 1, Some(1))
        .unwrap_or_else(|error| panic!("the statistics finish compiles: {error}"));
    let graph = program.graph();
    let root = graph.root();
    let ProgramNodeKind::TableFinish {
        inputs,
        writer_multiplex_layout,
        root_result_layout,
        final_aggregates,
        ..
    } = graph.nodes()[root.index()].kind()
    else {
        panic!("the finish fragment roots at its TableFinish");
    };
    let receiver = graph.nodes()[inputs[0].index()].output_layout();
    assert_eq!(writer_multiplex_layout.slots(), receiver.slots());
    let unpivot = final_aggregates
        .unpivot
        .as_ref()
        .expect("a grouped Unpivot");
    let mut internal = Vec::new();
    for (channel, call) in final_aggregates.calls.iter().enumerate() {
        assert_eq!(
            call.intermediate_input_slot_id,
            receiver.slots()[4 + channel]
        );
        internal.push(call.final_output_slot_id);
        let site = ProgramCallSite::WriterFinal {
            node: root,
            call: channel as u32,
        };
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
        else {
            panic!("final call {channel} has its prepared aggregate");
        };
        assert_eq!(kernel.contract().phase(), AggregateKernelPhase::Final);
        // The final output is an internal typed channel of the call's result.
        let output = program
            .channels()
            .channel_type(ProgramChannelSite::WriterFinalOutput {
                node: root,
                call: channel as u32,
            })
            .expect("a typed final output channel");
        assert_eq!(output, &binary(false));
    }
    internal.push(unpivot.grouping_output_slot_id);
    // Every internal channel is fresh: no relation slot carries it.
    for slot in &internal {
        assert!(!receiver.slots().contains(slot));
        assert!(!root_result_layout.slots().contains(slot));
    }
    internal.sort();
    internal.dedup();
    assert_eq!(internal.len(), 3);
    let root_slots = root_result_layout.slots();
    assert_eq!(unpivot.grouping_input_slot_id, receiver.slots()[1]);
    assert_eq!(unpivot.passthrough_output_slot_id, root_slots[1]);
    assert_eq!(unpivot.value_output_slot_id, root_slots[6]);
    assert_eq!(
        unpivot.literal_output_slot_ids,
        [root_slots[4], root_slots[5], root_slots[7]]
    );
    assert_eq!(
        (unpivot.max_output_rows, unpivot.max_output_bytes),
        (1024, 1 << 20)
    );
    assert_eq!(unpivot.mappings.len(), 2);
    for (mapping, lowered) in unpivot.mappings.iter().enumerate() {
        assert_eq!(lowered.grouping_key, 0);
        assert_eq!(
            lowered.input_value_slot_id,
            final_aggregates.calls[mapping].final_output_slot_id
        );
        let [
            LocalConstant::Int32List(fields),
            LocalConstant::Scalar { expr_id, nullable },
            LocalConstant::Utf8Map(properties),
        ] = lowered.constants.as_slice()
        else {
            panic!("mapping {mapping} keeps its list, scalar and map constants");
        };
        assert_eq!(fields, &vec![mapping as i32 + 1]);
        assert!(properties.is_empty());
        assert!(!nullable);
        // The blob type is the actual node-unit constant root, preserving its CV source.
        let unit = program.unit(expr_id.unit).unwrap();
        let root = unit.root(expr_id.root).unwrap();
        assert!(unit.control_flow().root_use_ids().contains(&root.use_id));
        let novarocks_expression::StaticExprKind::Constant(value) =
            unit.definitions().node(root.definition).unwrap().kind()
        else {
            panic!("actual grouped Unpivot blob constant")
        };
        assert_eq!(value.try_utf8().unwrap(), Some(BLOB_TYPE));
    }
}

/// Writer statistics shapes the compiled path does not own are refused by
/// name before any channel exists: a non-Partial writer call, a partial call
/// over a value outside its target input, more than one logical argument, a
/// non-Final finish call, and a grouped Unpivot mapping for a target that is
/// not one of the finish's statistics targets.
#[test]
fn unsupported_writer_statistics_shapes_are_refused_by_name() {
    let fixture = statistics_fixture();
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let dop = NonZeroUsize::new(1).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    admit_writer_family(&fixture.writer, &writer, recipe.as_ref(), dop, &mut control).unwrap();
    let refuse = |edit: &dyn Fn(&mut WriterTarget), control: &mut CompileCheckpoints<'_>| {
        let mut writer = writer.clone();
        let NodeKind::TableWriter { target } = &mut writer.kind else {
            unreachable!()
        };
        edit(target);
        unsupported(
            admit_writer_family(&fixture.writer, &writer, recipe.as_ref(), dop, control)
                .unwrap_err(),
        )
    };
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[0].binding.phase = AggregatePhase::Single,
            &mut control
        ),
        "writer partial aggregate outside its Partial phase"
    );
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[1].input = target.output_schema.fields[0].value,
            &mut control
        ),
        "writer partial aggregate over a value outside its target input"
    );
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[0].binding.logical_argument_count = 2,
            &mut control
        ),
        "writer aggregate over other than one logical value argument"
    );

    let finish = fixture.finish.fragment().nodes()[&fixture.finish_node].clone();
    admit_writer_family(&fixture.finish, &finish, None, dop, &mut control).unwrap();
    let refuse = |edit: &dyn Fn(&mut WriterFinishSpec), control: &mut CompileCheckpoints<'_>| {
        let mut finish = finish.clone();
        let NodeKind::TableFinish(spec) = &mut finish.kind else {
            unreachable!()
        };
        edit(spec);
        unsupported(admit_writer_family(&fixture.finish, &finish, None, dop, control).unwrap_err())
    };
    assert_eq!(
        refuse(
            &|spec| {
                spec.final_aggregates[0].binding.phase = AggregatePhase::Partial {
                    sequence: AggregateSequenceId::new(1),
                }
            },
            &mut control
        ),
        "writer final aggregate outside its Final phase"
    );
    assert_eq!(
        refuse(
            &|spec| spec.final_aggregates[0].input = spec.input_schema.fields[2].value,
            &mut control
        ),
        "writer final aggregate over a value outside its auxiliary writer channels"
    );
    assert_eq!(
        refuse(
            &|spec| {
                spec.grouped_unpivot.as_mut().unwrap().mappings[1].write_target_ordinal =
                    WriteTargetOrdinal::try_new(5).unwrap()
            },
            &mut control
        ),
        "writer grouped Unpivot mapping for a target outside the finish's statistics targets"
    );
    control.finish().unwrap();
}

#[test]
fn actual_writer_compilation_keeps_source_types_and_checks_only_null_differences_at_output() {
    use novarocks_scalar_types::{
        ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    fn nested(json: bool, child_nullable: bool) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let child = ValueTypeRef::try_new(
            if json {
                ValueKind::Nominal(ValueLogicalType::Json)
            } else {
                ValueKind::Binary
            },
            child_nullable,
            storage.clone(),
        )
        .unwrap();
        let value = ValueTypeRef::try_new(
            ValueKind::Struct(Box::from([ValueField::new(
                "payload",
                child,
                storage.clone(),
            )])),
            true,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(
            &DataType::Struct(
                vec![Field::new("payload", DataType::LargeBinary, child_nullable)].into(),
            ),
            storage,
        )
        .unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    }
    let source = [
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Utf8, false),
    ];
    let fixture = fixture_with_types(source, draft()).unwrap();
    let program = compile(&fixture.writer, 1, None).unwrap();
    let root = program.graph().root();
    let ProgramNodeKind::TableWriter { projection, .. } =
        program.graph().nodes()[root.index()].kind()
    else {
        panic!("actual writer")
    };
    assert!(!projection.layout.value_binding_at(0).unwrap().nullable());
    assert!(
        !program.write_recipes()[&root]
            .draft()
            .input()
            .fields_iter()
            .next()
            .unwrap()
            .execution_type()
            .unwrap()
            .nullable()
    );
    {
        let (actual, expected) = (nested(false, true), nested(true, true));
        let declared = draft_with_types([FunctionValueType::new(DataType::Int64, false), expected]);
        let actual_source = [FunctionValueType::new(DataType::Int64, false), actual];
        match fixture_with_types(actual_source, declared) {
            Err(cause) => assert!(
                cause.to_string().contains("type") || cause.to_string().contains("binding"),
                "{cause}"
            ),
            Ok(fixture) => assert!(
                compile(&fixture.writer, 1, None).is_err(),
                "writer must refuse nested domain drift"
            ),
        }
    }
    for (source_nullable, required_nullable) in [(true, false), (false, true)] {
        let source = nested(true, source_nullable);
        let required = nested(true, required_nullable);
        let declared = draft_with_types([
            FunctionValueType::new(DataType::Int64, false),
            required.clone(),
        ]);
        let fixture = fixture_with_types(
            [
                FunctionValueType::new(DataType::Int64, false),
                source.clone(),
            ],
            declared,
        )
        .unwrap();
        let program = compile(&fixture.writer, 1, None).unwrap();
        let root = program.graph().root();
        let ProgramNodeKind::TableWriter { projection, .. } =
            program.graph().nodes()[root.index()].kind()
        else {
            panic!("actual writer")
        };
        assert!(
            projection
                .layout
                .value_binding_at(1)
                .unwrap()
                .borrowed()
                .exactly_equals_observed(required.typed_binding().borrowed(), || Ok::<_, ()>(()))
                .unwrap(),
            "the published projection must satisfy the original target requirement",
        );
        let reference = projection.expressions[1];
        let unit = program.unit(reference.unit).unwrap();
        let definition = unit.root(reference.root).unwrap().definition;
        let Some(novarocks_scalar_types::FunctionArgumentType::Value(original)) =
            unit.types().get(definition.index())
        else {
            panic!("the original projection expression remains typed")
        };
        assert_eq!(
            original, &source,
            "the source must not be restated as required"
        );
    }
}

#[path = "writer_lowering_tests/change_stream.rs"]
mod change_stream;

#[test]
fn writer_statistics_read_projected_values_and_reject_the_original_source_port() {
    let fixture = statistics_fixture();
    let writer = &fixture.writer.fragment().nodes()[&fixture.writer_node];
    let NodeKind::TableWriter { target } = &writer.kind else {
        unreachable!()
    };
    for (ordinal, call) in target.partial_aggregates.iter().enumerate() {
        assert_eq!(call.input, target.target_fields[ordinal].projected);
        assert_ne!(call.input, target.target_fields[ordinal].input);
        assert_eq!(
            fixture.writer.fragment().values()[&call.input].ty,
            target.target_fields[ordinal].ty
        );
    }
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let mut invalid = writer.clone();
    let NodeKind::TableWriter { target } = &mut invalid.kind else {
        unreachable!()
    };
    target.partial_aggregates[0].input = target.target_fields[0].input;
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    assert_eq!(
        unsupported(
            admit_writer_family(
                &fixture.writer,
                &invalid,
                recipe.writes().get(&fixture.writer_node),
                NonZeroUsize::new(1).unwrap(),
                &mut control
            )
            .unwrap_err()
        ),
        "writer partial aggregate over a value outside its target input"
    );
}

#[test]
fn writer_statistics_preserve_the_selected_signature_in_both_phases() {
    use crate::writer_statistics::{
        FinishStatisticsChannels, admit_finish_statistics, admit_partial_calls,
        finish_statistics_slots, lower_finish_statistics, lower_partial_calls,
    };
    use novarocks_local_program::{ProgramNodeId, ProgramUnitId, SlotId};

    let fixture = statistics_fixture();
    let writer = &fixture.writer.fragment().nodes()[&fixture.writer_node];
    let finish = &fixture.finish.fragment().nodes()[&fixture.finish_node];
    let NodeKind::TableWriter { mut target } = writer.kind.clone() else {
        unreachable!()
    };
    let NodeKind::TableFinish(mut spec) = finish.kind.clone() else {
        unreachable!()
    };
    let key = "fixture.aggregate/sample/(bigint)->binary | (decimal(p,s))->binary";
    for binding in [
        &mut target.partial_aggregates[0].binding,
        &mut spec.final_aggregates[0].binding,
    ] {
        binding.function.function_id = FunctionId::try_new("fixture.aggregate/sample/v1").unwrap();
        binding.function.overload = FunctionOverloadId::try_new(key).unwrap();
        binding.merge_state.as_mut().unwrap().state_format =
            novarocks_functions::AggregateStateFormatIdentity::try_new("fixture/sample/state-v1")
                .unwrap();
    }
    let mut work =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    admit_partial_calls(writer, &target, &mut work).unwrap();
    admit_finish_statistics(finish, &spec, &mut work).unwrap();
    let mut request = |_| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_| Ok::<_, std::convert::Infallible>(());
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let mut next = 0u32;
    let mut slots = |len| {
        (0..len)
            .map(|_| {
                next += 1;
                SlotId(next)
            })
            .collect::<Vec<_>>()
    };
    let output = slots(target.output_schema.fields.len());
    let partial = lower_partial_calls(
        &target,
        &slots(target.input.len()),
        &output,
        &mut work,
        &mut creation,
    )
    .unwrap();
    let mut expressions = crate::expressions::RootMap::new();
    for mapping in &spec.grouped_unpivot.as_ref().unwrap().mappings {
        for constant in &mapping.constants {
            if let UnpivotConstant::Scalar(id) = constant {
                expressions.insert(*id, ProgramRootRef::new(ProgramUnitId::new(0), *id));
            }
        }
    }
    let lowered = lower_finish_statistics(
        &fixture.finish,
        &spec,
        FinishStatisticsChannels {
            node: ProgramNodeId::new(0),
            physical: fixture.finish_node,
            input_slots: &output,
            root_slots: &slots(spec.output_schema.fields.len()),
            statistics_slots: &slots(finish_statistics_slots(&spec)),
            expressions: &expressions,
        },
        &mut work,
        &mut creation,
    )
    .unwrap();
    work.finish().unwrap();
    let final_call = &lowered.plan.calls[0];
    for (resolved, frozen) in [
        (&partial[0].resolved, partial[0].frozen.as_ref().unwrap()),
        (&final_call.resolved, final_call.frozen.as_ref().unwrap()),
    ] {
        assert_eq!(resolved.overload.as_str(), key);
        assert_eq!(frozen.selected().overload.as_str(), key);
        assert_eq!(frozen.function_id().as_str(), "fixture.aggregate/sample/v1");
        assert_eq!(resolved.state_format.as_str(), "fixture/sample/state-v1");
        assert_eq!(resolved.intermediate_type, DataType::Binary);
    }
}
