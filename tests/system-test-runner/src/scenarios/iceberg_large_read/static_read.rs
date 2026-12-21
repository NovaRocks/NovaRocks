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

//! A real Iceberg data scan issued at the frozen read boundary. The same
//! ordered column descriptions are used on both sides of the method limit.
use super::super::{
    catalog_manifest_pages::read_single_static_catalog,
    iceberg_delete_applicability::{CATALOG, table_name},
    result_delivery_root_protocol, rpc,
    task_creation::{self, RawBackendSession, RawCreate},
};
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, bail, ensure};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, isolated_iceberg_rest::IsolatedIcebergRestFixture,
};
use novarocks_connector_api::{
    ConnectorReadProgramRecipe,
    connector::read_stack::{SchemaTableName, SplitWeight, adapter::ReadRuntimeAdapter},
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadArtifactCoverage,
    ConnectorReadDistribution, ConnectorReadExecutionSchema, ConnectorReadInputVersion,
    ConnectorReadProperties, ConnectorReadPublicFacts, ConnectorReadRelationKind,
    ConnectorReadRelationPayload, ConnectorReadRelationRecipeDraft, ConnectorReadStaticFacts,
    ConnectorSourceFieldFacts, ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape,
    ConnectorValueType, FrozenConnectorRead, FrozenConnectorScan, StaticScanAssignment,
    TupleDomain,
};
use novarocks_iceberg::{
    connector_types::{IcebergReadTypes, IcebergReadView},
    delete_semantics::{PinnedEndpointFacts, ReadDomain, ReadObservationId, TypedPartition},
    iceberg::spec::{PartitionSpec, Schema, Struct},
    typed_read::{
        HiveTransactionHandle, IcebergColumnHandle, IcebergConnectorReadWireAdapter,
        IcebergExecutionReadRuntime, IcebergFileFormat, IcebergReadSplit, IcebergRuntimeRelation,
        IcebergSplit, IcebergSplitParams, IcebergTableHandle, IcebergTableHandleParams,
        codec::IcebergReadRecipeCompiler,
    },
};
use novarocks_proto::{connector_read as dto, novarocks as proto};
use novarocks_rpc_codec::connector_read::ConnectorReadEncoder;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    ValueTypeStorageLifetime,
};
use prost::Message;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

const NODE: i32 = 10;
const MIB: usize = 1 << 20;
const REQUEST: &str = "novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes";
const NAMES: [&str; 2] = ["v0", "v1"];
const COLUMN_BYTES: usize = 17 * MIB;
const DEFAULT_LIMIT: usize = 64 * MIB;
// Column references are repeated across the physical package. Keep the
// complete request within the role-local transport budgets and measure it
// independently of the distinct private payloads.
const EXPANDED_LIMIT: usize = 216 * MIB;
pub(super) fn configure(launch: &mut ScenarioLaunchConfig, expanded: bool) -> Result<()> {
    if expanded {
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            launch
                .config_overlay
                .set(role, RoleFile::Sidecar, REQUEST, EXPANDED_LIMIT.to_string());
        }
    }
    Ok(())
}

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn table_digest(bytes: Vec<u8>) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"iceberg-final-static-table-v1")
        .chain_update((bytes.len() as u64).to_be_bytes())
        .chain_update(bytes)
        .finalize()
        .into()
}
fn bigint() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}
fn freeze(
    scan: FrozenConnectorScan,
    version: [u8; 32],
    selection: [u8; 32],
) -> Result<FrozenConnectorRead> {
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new(version)?,
        selection,
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![])?,
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )?;
    let schema = Arc::new(ArrowSchema::new(
        NAMES
            .map(|name| Field::new(name, DataType::Int64, false))
            .to_vec(),
    ));
    let storage = ValueTypeStorageLifetime::pure();
    let execution = ConnectorReadExecutionSchema::try_new(
        schema.clone(),
        Box::new([bigint(), bigint()]),
        storage.clone(),
    )?;
    let shape = ConnectorSourceSchemaShape::try_new(schema, storage.clone())?;
    let fields = (0..2u32)
        .map(|ordinal| {
            ConnectorSourceFieldFacts::try_new(
                Box::new([ordinal]),
                Some(ordinal as i32 + 1),
                None,
                Default::default(),
                &[],
                storage.clone(),
            )
        })
        .collect::<Result<Box<[_]>, _>>()?;
    let facts =
        ConnectorSourceSchemaFacts::try_new(shape, Default::default(), fields, storage.clone())?;
    let public = ConnectorReadPublicFacts::try_new_typed(source, None, execution, facts, storage)?;
    Ok(FrozenConnectorRead::try_new(scan, public)?)
}

struct ScanInput {
    fragment: bytes::Bytes,
    split: dto::ScheduledSplit,
    evidence: Value,
}

fn build(case: &Value, catalog: &CatalogHandle) -> Result<ScanInput> {
    let text = |name: &str| {
        case[name]
            .as_str()
            .with_context(|| format!("missing {name} in static receipt"))
    };
    let number = |name: &str| {
        case[name]
            .as_i64()
            .with_context(|| format!("missing {name} in static receipt"))
    };
    let name = table_name(text("table")?)?;
    let mut parts = name.split('.');
    ensure!(parts.next() == Some(CATALOG), "unexpected static catalog");
    let table_name = SchemaTableName::try_new(
        parts.next().context("missing namespace")?,
        parts.next().context("missing table")?,
    )?;
    let schema: Schema = serde_json::from_str(text("schema_json")?)?;
    let spec: Value = serde_json::from_str(text("spec_json")?)?;
    ensure!(
        spec["fields"] == json!([]) && spec["spec-id"] == 0 && number("format_version")? == 2,
        "expected an unpartitioned v2 table"
    );
    let snapshot = number("snapshot_id")?;
    let partition_spec = PartitionSpec::unpartition_spec();
    let domain = Arc::new(ReadDomain::new(
        ReadObservationId::try_new([7; 16])?,
        PinnedEndpointFacts::try_new(
            uuid::Uuid::parse_str(text("table_uuid")?)?,
            text("metadata_location")?,
            snapshot,
            &schema,
            std::slice::from_ref(&partition_spec),
        )?,
    ));
    let description = "Each row records the original v0 and v1 values in field ID order. ";
    let description = description.repeat((32 * MIB).div_ceil(description.len()));
    let description_digest = digest(description.as_bytes());
    let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
        schema_table_name: table_name,
        snapshot_id: Some(snapshot),
        read_domain: Some(domain.clone()),
        table_schema_json: domain.endpoint().schema_json().to_string(),
        spec_id: Some(0),
        partition_spec_jsons: domain
            .endpoint()
            .partition_spec_jsons()
            .iter()
            .map(|(id, value)| (*id, value.to_string()))
            .collect(),
        format_version: 2,
        unenforced_predicate: TupleDomain::all(),
        enforced_predicate: TupleDomain::all(),
        limit: None,
        projected_columns: Default::default(),
        name_mapping_json: None,
        table_location: text("table_location")?.into(),
        storage_properties: BTreeMap::from([("description".into(), description)]),
        pinned_data_files: None,
    })?;
    let mut input = table.to_proto();
    let selection = table_digest(input.encode_to_vec());
    input.enforced_predicate = None;
    input.unenforced_predicate = None;
    let version = table_digest(input.encode_to_vec());
    let transaction = HiveTransactionHandle::new(true, [7; 16]);
    let descriptor = CatalogConnectorBinding {
        catalog_name: catalog.catalog_name().clone(),
        connector_name: ConnectorName::parse(novarocks_iceberg::CONNECTOR_NAME)?,
    };
    let adapter = ReadRuntimeAdapter::new(Arc::new(IcebergExecutionReadRuntime::new(
        novarocks_connector_types::ConnectorReadBinding::new(
            catalog.clone(),
            descriptor.connector_name.clone(),
        ),
        transaction,
    )));
    let payload = |category, bytes| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                descriptor.connector_name.clone(),
                catalog.clone(),
                category,
            ),
            bytes,
        )
    };
    let codecs = IcebergReadTypes::wire_codecs();
    let relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(
            ConnectorCodecCategory::ReadTable,
            codecs.encode_table(&IcebergRuntimeRelation::Table(table), Default::default())?,
        ),
        payload(
            ConnectorCodecCategory::ReadView,
            codecs.encode_read_view(&IcebergReadView::new(transaction))?,
        ),
    );
    let mut columns = Vec::new();
    let mut fields = Vec::new();
    for (ordinal, name) in NAMES.iter().enumerate() {
        let id = ordinal as i32 + 1;
        let mut raw = IcebergColumnHandle::base_column_of(&schema, id)?.to_proto();
        let description = format!("Field {id} records the original value of {name}. ");
        raw.comment = Some(description.repeat(COLUMN_BYTES.div_ceil(description.len())));
        let column = IcebergColumnHandle::from_proto(&raw)?;
        ensure!(
            column.base_column_identity().name() == *name && column.base_field_id() == id,
            "wrong static field occurrence"
        );
        let bytes = codecs.encode_column(&column)?;
        ensure!(
            bytes.len() > 16 * MIB,
            "static column did not exceed the retired limit"
        );
        fields.push(json!({"id":id,"name":name,"bytes":bytes.len(),"sha256":digest(&bytes)}));
        columns.push(payload(ConnectorCodecCategory::ReadColumn, bytes));
    }
    let recipe =
        ConnectorReadRelationRecipeDraft::try_new(adapter.binding().clone(), relation, columns)?;
    ensure!(
        fields[0]["sha256"] != fields[1]["sha256"],
        "distinct fields have identical encoded payloads"
    );
    let distinct = recipe.payload_bytes();
    ensure!(
        distinct > DEFAULT_LIMIT,
        "static input did not exceed 64 MiB"
    );
    let scan = FrozenConnectorScan::try_new(
        recipe,
        NAMES
            .map(|name| StaticScanAssignment::new(Arc::from(name), ConnectorValueType::BigInt))
            .to_vec(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        vec![],
    )?;
    let frozen = freeze(scan, version, selection)?;
    let compiled = ConnectorReadProgramRecipe::try_compile_with_connector(
        &frozen,
        &IcebergReadRecipeCompiler,
        &Control,
    )?;
    ensure!(
        compiled.frozen() == &frozen,
        "connector compilation changed the frozen read"
    );
    drop(compiled);
    let fragment = package(frozen)?;
    let size = number("data_size")?;
    let split = IcebergSplit::try_new(IcebergSplitParams {
        path: text("data_path")?.into(),
        start: 0,
        length: size,
        file_size: size,
        file_record_count: number("record_count")?,
        file_format: IcebergFileFormat::Parquet,
        partition_spec_id: 0,
        read_domain: domain,
        partition_data_json: TypedPartition::bind(&partition_spec, &schema, &Struct::empty())?
            .to_json_string(),
        deletes: vec![].into(),
        file_statistics_domain: TupleDomain::all(),
        data_sequence_number: Some(number("data_sequence_number")?),
        file_first_row_id: None,
        decryption_data: None,
        split_weight: SplitWeight::STANDARD,
        affinity_key: None,
    })?;
    let codec = IcebergConnectorReadWireAdapter::new(adapter.clone());
    let split = codec.encode_scheduled_split(
        1,
        NODE,
        &adapter.wrap_split(IcebergReadSplit::Data(split)),
    )?;
    let evidence = json!({"table":name,"table_uuid":text("table_uuid")?,"snapshot_id":snapshot,
        "fields":fields,"description_sha256":description_digest,"input_version":version,"selection":selection,"catalog_version":catalog.version().as_bytes(),
        "distinct_payload_bytes":distinct,"package_bytes":fragment.len(),"package_sha256":digest(&fragment)});
    Ok(ScanInput {
        fragment,
        split,
        evidence,
    })
}

fn package(read: FrozenConnectorRead) -> Result<bytes::Bytes> {
    use novarocks_physical_plan::*;
    use novarocks_result_types::{
        ClientPresentationFamily, ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField,
        RenderPresentation, RenderType, RootOutputContract, RootProfileId, TrinoJsonFacts,
    };
    let id = FragmentId::new(1);
    let node = NodeId::new(NODE as u32);
    let mut builder = FragmentBuilder::new(id);
    let recipe = read.scan().recipe();
    let source = read.public_facts().source();
    let columns = recipe
        .columns()
        .iter()
        .cloned()
        .map(|column_payload| ConnectorColumnReference { column_payload })
        .collect::<Vec<_>>();
    let values = columns
        .iter()
        .map(|field| {
            builder.add_value(
                bigint(),
                ValueOrigin::ConnectorField {
                    scan_node: node,
                    field: field.clone(),
                },
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    builder.add_scan(
        node,
        NodeKind::Scan {
            occurrence: ConnectorReadOccurrenceId::new(0),
            relation: Box::new(Relation::Data(DataRelation {
                read: ConnectorReadReference {
                    binding: recipe.binding().clone(),
                    input_version: ExactInputVersion::try_new(source.input_version().as_bytes())?,
                    relation: recipe.relation().clone(),
                },
                selection_digest: source.selection_digest(),
                schema: columns
                    .iter()
                    .map(|column| RelationField {
                        column: column.clone(),
                        ty: bigint(),
                    })
                    .collect(),
                predicate_guarantees: Box::default(),
                provided_properties: PhysicalProperties {
                    distribution: Distribution::Unconstrained,
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                },
            })),
            connector_outputs: columns.into_iter().zip(values.iter().copied()).collect(),
            residuals: Box::default(),
        },
        values.clone().into_boxed_slice(),
    )?;
    let schema = ClientRenderSchema::try_new(
        ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
            parametric_datetime: true,
            parametric_interval: false,
            variant: true,
            variant_binary: true,
            number: false,
        }),
        NAMES
            .iter()
            .enumerate()
            .map(|(ordinal, name)| RenderColumn {
                source_ordinal: ordinal as _,
                source_slot: None,
                name: (*name).into(),
                field: RenderField {
                    presentation: RenderPresentation::TrinoValue,
                    nullable: false,
                    render_type: RenderType::SignedInteger(64),
                },
            })
            .collect(),
        NAMES.len() as _,
    )?;
    let sink = FragmentSink::RootResult(Box::new(RootOutputContract::new(
        RootProfileId::V1,
        FrozenRootOutput::ClientRows(schema),
    )));
    let fragment = builder.finish_definition(
        node,
        sink,
        PipelineDopDomain {
            min: 2,
            max: 2,
            requires_power_of_two: false,
        },
        StagePlacementPolicy::Singleton,
    )?;
    let result = ResultPort {
        fragment: id,
        output: fragment.nodes()[&node].output.clone(),
        fields: values
            .into_iter()
            .zip(NAMES)
            .map(|(value, name)| ResultField {
                domain: ResultValueDomain::Plain,
                name: name.into(),
                alias: None,
                value,
                ty: bigint(),
            })
            .collect(),
    };
    let package = FragmentPackage::try_new_input_derived(
        FragmentPackageInput {
            constants: ConstantPools::empty(),
            version: PlanVersionId::try_new([0x5b; 16])?,
            pruning: FrozenFragmentPruning::try_new(id, vec![], &Control)?,
            fragment,
            cuts: FragmentCuts::default(),
            result: Some(result),
            parameters: novarocks_scalar_types::SemanticParameters::try_new([])?,
            scans: BTreeMap::from([(node, read)]),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        PlanLimits::FROZEN,
        &Control,
    )?;
    let encoded =
        novarocks_plan_codec::physical_package_v2::encode_fragment_package(&package, &Control)?;
    Ok(encoded.encode_to_vec().into())
}

fn deliver_split(
    session: &RawBackendSession,
    create: &RawCreate,
    split: dto::ScheduledSplit,
) -> Result<()> {
    let identity = task_creation::raw_create_identity(create);
    let domains = vec![proto::TaskDomainUpdate {
        domain: Some(proto::task_domain_update::Domain::SplitAssignment(
            proto::TaskSplitAssignmentDomain {
                assignment: Some(dto::SplitAssignment {
                    plan_node_id: NODE,
                    splits: vec![split],
                    no_more_splits: true,
                }),
            },
        )),
    }];
    let receipt = session.apply(
        proto::TaskOperation {
            envelope: Some(rpc::raw_operation_envelope(create.max_wait_millis)),
            operation: Some(proto::task_operation::Operation::UpdateTask(
                proto::UpdateTaskRequest {
                    identity: Some(identity.clone()),
                    domains,
                },
            )),
        },
        "deliver the installed scan's only split and seal",
    )?;
    let Some(proto::task_operation_verdict::Ack::UpdateTask(ack)) =
        task_creation::receipt_verdict(&receipt)?.ack.as_ref()
    else {
        bail!("missing split acknowledgement: {receipt:?}")
    };
    ensure!(
        ack.identity.as_ref() == Some(&identity),
        "foreign split acknowledgement"
    );
    let [domain] = ack.accepted_domains.as_slice() else {
        bail!("missing split receipt")
    };
    let Some(proto::task_domain_receipt::Receipt::SplitAssignment(split)) = domain.receipt.as_ref()
    else {
        bail!("wrong update receipt")
    };
    ensure!(
        matches!(split.nodes.as_slice(), [node] if node.plan_node_id==NODE && node.accepted_through_sequence==1 && node.no_more_splits),
        "incomplete split receipt: {split:?}"
    );
    Ok(())
}

fn rows(
    context: &mut ScenarioContext,
    session: &RawBackendSession,
    task: &proto::TaskIdentity,
) -> Result<Vec<[i64; 2]>> {
    use novarocks_execution_types::root_result::RootReadOutcome;
    use novarocks_proto::result::{RootOutputKind, root_output_kind};
    use novarocks_result_types::{ClientRowProfile, ClientRowStreamCursor, RootProfileV1};
    let deadline = context.deadline();
    let profile = ClientRowProfile::try_new(
        RootProfileV1::SEGMENT_BYTES,
        RootProfileV1::ROW_PAYLOAD_BYTES,
    )?;
    let mut cursor = ClientRowStreamCursor::new();
    let mut row = Vec::new();
    let mut rows = Vec::new();
    let mut consumed = 0;
    let mut at_end = false;
    loop {
        context.remaining("read the static Iceberg Root")?;
        let wanted = consumed + 1;
        let request = proto::FetchRootResultRequest {
            root_task: Some(task.clone()),
            profile_id: 1,
            output_kind: Some(RootOutputKind {
                kind: Some(root_output_kind::Kind::ClientRows(true)),
            }),
            wanted_sequence: (!at_end).then_some(wanted),
            consumed_sequence: consumed,
            max_wait_millis: 100,
        };
        let (reply, _) = result_delivery_root_protocol::probe(
            context,
            session.index,
            &request,
            consumed,
            deadline,
        )?;
        ensure!(
            reply.accepted_consumed == consumed,
            "static read Root lost the consumed prefix"
        );
        match reply.outcome {
            RootReadOutcome::NotReady if !at_end => continue,
            RootReadOutcome::Data(data) if !at_end => {
                ensure!(
                    data.sequence().get() == wanted,
                    "unexpected static Root sequence"
                );
                let body = cursor.validate_body(profile, data.body())?;
                for span in body.payload_spans() {
                    row.extend_from_slice(span.bytes);
                    if span.completes_row {
                        rows.push(serde_json::from_slice::<[i64; 2]>(&row)?);
                        row.clear();
                    }
                }
                cursor = body.after();
            }
            RootReadOutcome::End(end) if !at_end => {
                ensure!(
                    end.sequence.get() == wanted
                        && end.output_rows == rows.len() as u64
                        && row.is_empty(),
                    "invalid static Root End"
                );
                cursor.validate_end()?;
                at_end = true;
            }
            RootReadOutcome::AckOnly if at_end => break,
            other => bail!("unexpected static Root response: {other:?}"),
        }
        consumed = wanted;
    }
    rows.sort_unstable();
    Ok(rows)
}

fn configured(context: &ScenarioContext, expanded: bool) -> Result<Value> {
    let config = context.effective_launch_config_evidence();
    let effective: Value = serde_json::from_slice(config.artifact_bytes())?;
    let roles = effective["semantics"]["roles"]
        .as_array()
        .context("missing effective roles")?;
    ensure!(roles.len() == 4, "expected 1FE and 3BE");
    let mut seen = Vec::new();
    for role in roles {
        let limit = usize::try_from(crate::scenario::effective_unsigned(role, REQUEST)?)?;
        ensure!(
            limit
                == if expanded {
                    EXPANDED_LIMIT
                } else {
                    DEFAULT_LIMIT
                },
            "unexpected effective ordinary Apply request limit"
        );
        seen.push(json!({"role":role["role"],"request_bytes":limit}));
    }
    Ok(json!({"roles":seen,"sha256":config.artifact_sha256()}))
}

pub(super) fn run(
    context: &mut ScenarioContext,
    rest: &IsolatedIcebergRestFixture,
    case: &Value,
    expanded: bool,
) -> Result<()> {
    let config = configured(context, expanded)?;
    ensure!(
        case["case"] == "static"
            && case["table_location"]
                .as_str()
                .is_some_and(|s| s.starts_with(&rest.endpoints().rest_warehouse)),
        "static read does not belong to this private warehouse"
    );
    let expected: Vec<[i64; 2]> =
        serde_json::from_value(case["independent_expected_rows"].clone())?;
    let mut java: Vec<[i64; 2]> = serde_json::from_value(case["java_row_read"]["rows"].clone())?;
    java.sort_unstable();
    ensure!(
        expected == [[17, 29], [31, 41]] && java == expected,
        "independent Iceberg receipt mismatch"
    );
    let backend = context.handle().launched_worker_topology()?[0].verified_process_id()?;
    let catalog = read_single_static_catalog(context, 0, backend, CATALOG)?;
    // Finish canonicalization before opening the node execution.
    let ScanInput {
        fragment,
        split,
        mut evidence,
    } = build(case, &catalog)?;
    evidence["config"] = config;
    evidence["backend"] = json!(backend.to_string());
    let path = context.scenario_root().join("static-read.json");
    let session = RawBackendSession::establish_catalog(context, 0, backend, &catalog)?;
    let create = RawCreate::values(&session, 1);
    let identity = task_creation::raw_create_identity(&create);
    let primary = (|| -> Result<()> {
        let operation = create.operation_with_fragment(fragment);
        let request = proto::ApplyTaskOperationsRequest {
            creation_header: None,
            operations: vec![operation],
            response_max_bytes: rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
        };
        let length = request.encoded_len();
        evidence["request_bytes"] = json!(length);
        std::fs::write(&path, serde_json::to_vec_pretty(&evidence)?)?;
        ensure!(
            length > DEFAULT_LIMIT && length <= EXPANDED_LIMIT,
            "unexpected complete static request {length}"
        );
        let mut response = rpc::raw_apply_task_operations_until(
            &session.connector,
            &session.authorization,
            request.operations.clone(),
            context.deadline(),
        )?;
        evidence["grpc_status"] = json!(response.grpc_status);
        if !expanded {
            let message = response
                .grpc_message
                .as_deref()
                .context("size refusal has no provenance")?;
            ensure!(
                (response.grpc_status == tonic::Code::OutOfRange as u16
                    && message.contains("message")
                    && message.contains("limit"))
                    || (response.grpc_status == tonic::Code::ResourceExhausted as u16
                        && message.contains("body_limit")),
                "expected Apply message boundary refusal, got {} {message}",
                response.grpc_status
            );
            evidence["refusal"] = json!(message);
            return Ok(());
        }
        loop {
            let receipt = rpc::only_successful_receipt(response, "large static CreateTask")?;
            let Some(proto::task_operation_verdict::Ack::CreateTask(ack)) =
                task_creation::receipt_verdict(&receipt)?.ack.clone()
            else {
                bail!("missing static CreateTask ACK: {receipt:?}");
            };
            let status = ack.current_status.context("missing static Task status")?;
            ensure!(
                status.state != proto::TaskState::Failed as i32,
                "large static read failed: {status:?}"
            );
            if status.installed == Some(true) {
                ensure!(
                    status.split_progress.len() == 1,
                    "large read did not bind its scan queue"
                );
                break;
            }
            std::thread::sleep(
                context
                    .remaining("wait for static Create installation")?
                    .min(std::time::Duration::from_millis(100)),
            );
            let mut replay = request.operations[0].clone();
            replay.envelope = Some(rpc::raw_operation_envelope(create.max_wait_millis));
            response = rpc::raw_apply_task_operations_until(
                &session.connector,
                &session.authorization,
                vec![replay],
                context.deadline(),
            )?;
        }
        deliver_split(&session, &create, split)?;
        let actual = rows(context, &session, &identity)?;
        evidence["rows"] = json!(actual);
        ensure!(
            actual == expected,
            "static Iceberg result changed: {actual:?}"
        );
        task_creation::observe_task_terminal_and_stopped(
            context,
            &session,
            &identity,
            proto::TaskState::Finished,
        )?;
        Ok(())
    })();
    if primary.is_err() && expanded {
        let _ = task_creation::session_control(
            &session,
            proto::task_control_operation::Control::CancelTask(proto::CancelTaskRequest {
                identity: Some(identity),
                reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
            }),
        );
    }
    let cleanup = session
        .release(context)
        .map(|state| evidence["release"] = json!(state.as_str_name()));
    let result = rpc::combine_raw_cleanup(primary, cleanup);
    evidence["passed"] = json!(result.is_ok());
    rpc::combine_raw_cleanup(
        result,
        (|| {
            std::fs::write(path, serde_json::to_vec_pretty(&evidence)?)?;
            Ok(())
        })(),
    )
}

#[test]
fn static_iceberg_contract_crosses_default_apply_with_distinct_fields() -> Result<()> {
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_connector_types::{CatalogName, CatalogVersion};
    use novarocks_iceberg::iceberg::spec::{NestedField, PrimitiveType, Type};
    let schema = Schema::builder()
        .with_fields(NAMES.iter().enumerate().map(|(ordinal, name)| {
            Arc::new(NestedField::required(
                ordinal as i32 + 1,
                *name,
                Type::Primitive(PrimitiveType::Long),
            ))
        }))
        .build()?;
    let case = json!({
        "table":"ice_rest.ns.static_read","table_location":"s3://warehouse/ns/static_read",
        "metadata_location":"s3://warehouse/ns/static_read/metadata/0001.json",
        "table_uuid":uuid::Uuid::from_u128(7),"snapshot_id":11,"schema_json":serde_json::to_string(&schema)?,
        "spec_json":r#"{"spec-id":0,"fields":[]}"#,"format_version":2,"record_count":2,
        "data_sequence_number":1,"data_size":1024,"data_path":"s3://warehouse/ns/static_read/data/data.parquet"
    });
    let handle = CatalogHandle::new(
        CatalogName::try_from_canonical(CATALOG)?,
        CatalogVersion::from_bytes([7; 32]),
    );
    let input = build(&case, &handle)?;
    let create = RawCreate {
        node_execution: rpc::raw_node_execution(WorkerProcessId::try_from_uuid(
            uuid::Uuid::now_v7(),
        )?),
        task_id: 1,
        backend_override: None,
        pipeline_dop: 2,
        sink: task_creation::RawSink::ClientRows,
        max_wait_millis: 15_000,
        exchange_input: false,
        exchange_source_backend: None,
    };
    let operation = create.operation_with_fragment(input.fragment);
    let request = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: rpc::RAW_ORDINARY_RESPONSE_MAX_BYTES,
        operations: vec![operation],
    };
    let bytes = request.encoded_len();
    ensure!(
        bytes > DEFAULT_LIMIT && bytes <= EXPANDED_LIMIT,
        "unexpected static request size: {bytes}"
    );
    eprintln!(
        "Static Iceberg input bytes={} package bytes={} request bytes={bytes}",
        input.evidence["distinct_payload_bytes"], input.evidence["package_bytes"]
    );
    Ok(())
}
