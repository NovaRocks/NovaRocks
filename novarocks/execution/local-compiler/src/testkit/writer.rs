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

use crate::{
    FragmentCompileError, LocalCompileOptions, compile_fragment, validate_fragment_providers,
};
use arrow_schema::{DataType, Field};
use novarocks_connector_api::{
    ConnectorWriteRecipeCompiler, PureProviderManifestEntry, PureProviderProgramCatalog,
    PureProviderProgramDefinition,
};
use novarocks_connector_types::*;
use novarocks_expression_types::{
    BoundFunction, ExprKind, PhysicalCallRequest, RootOrdinal, RootScope,
};
use novarocks_functions::{
    AggregateBindingSelection, AggregateKernelPhase, AggregatePreparationOptions,
    AggregateStateFormatIdentity, CallArgumentUses, CallEffectInput, EngineFunctionCatalogBuilder,
    FunctionBindingRequest, FunctionBindingSelection, FunctionBundleContributor, FunctionId,
    FunctionKind, FunctionOverloadId, FunctionResultType, InstalledPureKernel, PureCallPreparation,
    PureEngineFunctionCatalog, PureImplementationDeclaration, PureImplementationId, PureKernelAbi,
    ScopedRelationalEffects,
};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{FragmentPackage, NodeId, *};
use novarocks_scalar_types::{
    CallProofScope, CompileCheckpoints, CompileControlError, CompilePhase, DecimalOverflowPolicy,
    EvaluationDemand, ExpressionEffects, PureCompileControl, RelationCallId, RelationEffectContext,
    SemanticParameters,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub const WRITER_FRAGMENT: FragmentId = FragmentId::new(1);
pub const FINISH_FRAGMENT: FragmentId = FragmentId::new(2);
pub const EDGE: EdgeId = EdgeId::new(7);

pub struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn ty(data_type: DataType, nullable: bool) -> ValueType {
    ValueType::new(data_type, nullable)
}

pub fn binding() -> ConnectorWriteBinding {
    let instance = ConnectorInstanceId::parse("lake").unwrap();
    ConnectorWriteBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("alpha").unwrap(),
            instance_id: instance.clone(),
        },
        CatalogHandle::new(instance, CatalogVersion::from_bytes([3; 32])),
    )
}

/// Provider source fields keep their attributes on the write recipe. Its
/// separately authored execution bindings determine the static projection.
pub fn target_fields() -> Vec<Field> {
    vec![
        Field::new("c1", DataType::Int64, false).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            "provider.field-id".to_string(),
            "1".to_string(),
        )])),
        Field::new("c2", DataType::Utf8, true),
    ]
}

pub fn draft() -> ConnectorWriteRecipeDraft {
    draft_with_types([
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Utf8, true),
    ])
}
pub fn draft_with_types(declared: [FunctionValueType; 2]) -> ConnectorWriteRecipeDraft {
    let binding = binding();
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().provider_id.clone(),
            binding.catalog_handle().clone(),
            ConnectorCodecCategory::WriteHandle,
        ),
        b"writer-handle".as_slice().into(),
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
                                [("provider.field-id".to_owned(), "1".to_owned())],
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

pub fn property(distribution: Distribution) -> PhysicalProperties {
    PhysicalProperties {
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn dop_domain() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 8,
        requires_power_of_two: false,
    }
}

/// The writer multiplex relation (`root == false`) or the Root result
/// relation (`root == true`), exactly as the SPI defines them.
pub fn relation_fields(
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

pub struct Fixture {
    pub writer: Arc<FragmentPackage>,
    pub finish: Arc<FragmentPackage>,
    /// Physical TableWriter / TableFinish node IDs.
    pub writer_node: NodeId,
    pub finish_node: NodeId,
}

/// `INSERT INTO t VALUES (1, 'a')` without statistics: the writer fragment
/// writes one Values row of a non-null BIGINT and a non-null STRING into a
/// NOT NULL `c1` and a nullable `c2`; the finish fragment publishes the Root
/// result relation.
pub fn fixture() -> Fixture {
    fixture_with_types(
        [
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Utf8, false),
        ],
        draft(),
    )
    .unwrap()
}
pub fn fixture_with_types(
    source_types: [FunctionValueType; 2],
    draft: ConnectorWriteRecipeDraft,
) -> Result<Fixture, Box<dyn std::error::Error>> {
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(WRITER_FRAGMENT);
    let source = builder.reserve_node_id().unwrap();
    let cells = source_types.into_iter().enumerate().map(|(ordinal, ty)| {
        let literal = if ty.nullable() {
            crate::testkit::constants::null(&mut constants, &ty, options(1, None).constants)
        } else if ordinal == 0 {
            crate::testkit::constants::i64(&mut constants, &ty, 1, options(1, None).constants)
        } else {
            crate::testkit::constants::utf8(&mut constants, &ty, "a", options(1, None).constants)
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
                        .expect("provider complete target declaration")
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
                .expect("provider complete target declaration")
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
        admissions.insert(id, crate::testkit::ADMISSION);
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

pub trait WriterRootFixture {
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
pub fn seal_fixture_units(builder: &mut FragmentBuilder) {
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

/// Keeps the draft unchanged; the public fields are borrowed as they are.
struct Port;
impl ConnectorWriteRecipeCompiler for Port {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        _: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, PureProviderCompileError<ConnectorError>> {
        Ok(draft.clone())
    }
}

pub fn providers() -> PureProviderProgramCatalog<ConnectorError> {
    let provider = ConnectorProviderId::parse("alpha").unwrap();
    PureProviderProgramCatalog::try_new(
        &[PureProviderManifestEntry::new(
            provider.clone(),
            false,
            true,
        )],
        vec![PureProviderProgramDefinition::new(
            provider,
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

pub fn options(pipeline_dop: usize, root_sink_dop: Option<usize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
        root_sink_dop: root_sink_dop.map(|dop| NonZeroUsize::new(dop).unwrap()),
        ..crate::testkit::options()
    }
}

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
pub const BLOB_TYPE: &str = "apache-datasketches-theta-v1";

/// The installed Iceberg bundle sealed with its own pure owner, as the
/// process seals it.
fn theta_catalog(
    bundle: &dyn FunctionBundleContributor,
    implementation: &str,
    state_format: &str,
) -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    bundle.contribute(&mut builder).unwrap();
    builder
        .seal_pure(THETA_OVERLOADS.map(|suffix| InstalledPureKernel {
            function: FunctionId::try_new("parametric.aggregate/$iceberg_theta_stat/v1").unwrap(),
            kind: FunctionKind::Aggregate,
            implementation: PureImplementationDeclaration {
                overload:
                    FunctionOverloadId::try_new(format!("iceberg/theta-stat/{suffix}/v1")).unwrap(),
                implementation: PureImplementationId::try_new(implementation).unwrap(),
                abi: PureKernelAbi::AggregateV1,
            },
            aggregate_state_format: Some(
                AggregateStateFormatIdentity::try_new(state_format).unwrap(),
            ),
        }))
        .unwrap()
}

/// The Theta binding the coordinator resolves for one input type, at `phase`.
fn theta_binding(
    name: &str,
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
            name,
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
pub fn theta_request(binding: &AggregateBinding) -> PhysicalCallRequest {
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

pub fn binary(nullable: bool) -> ValueType {
    ty(DataType::Binary, nullable)
}

pub fn list_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int32, false)))
}

pub fn map_type() -> DataType {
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

pub const LIST_POOL: ConstantPoolId = ConstantPoolId::new(1);
pub const MAP_POOL: ConstantPoolId = ConstantPoolId::new(2);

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

pub struct StatisticsFixture {
    pub writer: Arc<FragmentPackage>,
    pub finish: Arc<FragmentPackage>,
    pub writer_node: NodeId,
    pub finish_node: NodeId,
    pub catalog: PureEngineFunctionCatalog,
}

/// `INSERT INTO t VALUES (1, 'a')` into a target collecting a Theta sketch of
/// each column: the writer fragment's two partial calls write two auxiliary
/// channels, and the finish fragment's two final calls feed one grouped
/// Unpivot whose two mappings expand target 0's sketches into Root artifact
/// rows with the input-field list, the blob-type literal and a property map.
pub fn statistics_fixture(
    bundle: &dyn FunctionBundleContributor,
    name: &str,
    implementation: &str,
    state_format: &str,
) -> StatisticsFixture {
    let catalog = theta_catalog(bundle, implementation, state_format);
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
            crate::testkit::constants::i64(
                &mut constants,
                &ty(DataType::Int64, false),
                1,
                options(1, None).constants,
            ),
        ),
        (
            ty(DataType::Utf8, false),
            crate::testkit::constants::utf8(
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
    // non-NULL source literals above. The provider declares c2 optional.
    let inputs = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    let partial = AggregatePhase::Partial {
        sequence: AggregateSequenceId::new(1),
    };
    let partial_aggregates = (0..2)
        .map(|channel| WriterAggregateCall {
            input: values[channel],
            binding: theta_binding(name, &catalog, &inputs[channel], partial),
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
                        .expect("provider complete target declaration")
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
                .expect("provider complete target declaration")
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
            let binding = theta_binding(name, &catalog, &inputs[channel], final_phase);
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
                    crate::testkit::constants::utf8(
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
        admissions.insert(id, crate::testkit::ADMISSION);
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

pub fn compile_with(
    package: &Arc<FragmentPackage>,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    let validated =
        validate_fragment_providers(Arc::clone(package), &providers(), &FixtureControl).unwrap();
    compile_fragment(
        validated,
        catalog,
        options(pipeline_dop, root_sink_dop),
        &FixtureControl,
    )
}
