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

// This test needs the original installed receiver before driver submission,
// so that Apply can run against a dormant scan and the test can inspect both
// the private Iceberg descriptor and the exact Task allocation counters.

use super::*;
use crate::compiled_scan_binding::tests::{SCAN_NODE, freeze_scan_fields, scan_package_for};
use crate::worker_task_execution::execution_host::{SplitDecodeControl, TaskRuntime};
use novarocks_connector_api::connector::read_stack::adapter::ReadRuntimeAdapter;
use novarocks_connector_api::connector::read_stack::{
    ConnectorTableHandle, SchemaTableName, SplitWeight,
};
use novarocks_connector_api::{
    ConnectorReadRelationRecipeCompiler, PureProviderManifestEntry, PureProviderProgramDefinition,
};
use novarocks_connector_types::{
    CatalogVersion, ConnectorCodecCategory, ConnectorCodecError, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
    ConnectorReadArtifactCoverage, ConnectorReadDistribution, ConnectorReadInputVersion,
    ConnectorReadProperties, ConnectorReadRelationKind, ConnectorReadRelationPayload,
    ConnectorReadRelationRecipeDraft, ConnectorReadStaticFacts, ConnectorValueType,
    FrozenConnectorRead, FrozenConnectorScan, StaticScanAssignment, TupleDomain,
};
use novarocks_execution::connector::scan_queue::SplitPoll;
use novarocks_execution::runtime::query_options::InstalledQueryDeadline;
use novarocks_execution_types::failure::{FailureClass, FailureProjection};
use novarocks_iceberg::access_binding::IcebergReadBinding;
use novarocks_iceberg::delete_semantics::{
    PinnedEndpointFacts, ReadDomain, ReadObservationId, TypedPartition,
};
use novarocks_iceberg::iceberg::spec::{
    NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Type,
};
use novarocks_iceberg::provider_types::{IcebergReadTypes, IcebergReadView};
use novarocks_iceberg::typed_provider_factory::IcebergTypedProviderFactory;
use novarocks_iceberg::typed_read::codec::IcebergReadRecipeCompiler;
use novarocks_iceberg::typed_read::{
    HiveTransactionHandle, IcebergColumnHandle, IcebergConnectorReadWireAdapter,
    IcebergExecutionReadRuntime, IcebergFileFormat, IcebergReadSplit, IcebergRuntimeRelation,
    IcebergSplit, IcebergSplitParams, IcebergTableHandle, IcebergTableHandleParams,
};
use novarocks_plan_codec::physical_package_v2::PackageDecodeLimits;
use novarocks_rpc_codec::connector_read::ConnectorReadEncoder;
use prost::Message;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Instant;

type Adapter = ReadRuntimeAdapter<IcebergExecutionReadRuntime>;

struct Source {
    adapter: Adapter,
    transaction: HiveTransactionHandle,
    schema: Schema,
    domain: Arc<ReadDomain>,
}

impl Source {
    fn new() -> Self {
        let instance = ConnectorInstanceId::try_from_canonical("test.typed").unwrap();
        let transaction = HiveTransactionHandle::new(true, [7; 16]);
        let adapter = ReadRuntimeAdapter::new(Arc::new(IcebergExecutionReadRuntime::new(
            ConnectorInstanceDescriptor {
                instance_id: instance.clone(),
                provider_id: ConnectorProviderId::parse(novarocks_iceberg::PROVIDER_ID).unwrap(),
            },
            CatalogHandle::new(instance, CatalogVersion::from_bytes([7; 32])),
            transaction,
        )));
        let schema = Schema::builder()
            .with_fields(["v0", "v1"].into_iter().enumerate().map(|(ordinal, name)| {
                Arc::new(NestedField::required(
                    ordinal as i32 + 1,
                    name,
                    Type::Primitive(PrimitiveType::Long),
                ))
            }))
            .build()
            .unwrap();
        let domain = Arc::new(ReadDomain::new(
            ReadObservationId::try_new([7; 16]).unwrap(),
            PinnedEndpointFacts::try_new(
                uuid::Uuid::from_u128(7),
                "file:///warehouse/t/v1.json",
                11,
                &schema,
                &[PartitionSpec::unpartition_spec()],
            )
            .unwrap(),
        ));
        Self {
            adapter,
            transaction,
            schema,
            domain,
        }
    }

    fn frozen(&self, large: bool) -> FrozenConnectorRead {
        let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            snapshot_id: Some(11),
            read_domain: Some(self.domain.clone()),
            table_schema_json: self.domain.endpoint().schema_json().to_string(),
            spec_id: Some(0),
            partition_spec_jsons: self
                .domain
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
            table_location: "file:///warehouse/t".into(),
            storage_properties: BTreeMap::from([(
                "description".into(),
                "x".repeat(if large { 59 << 20 } else { 1 }),
            )]),
            pinned_data_files: None,
        })
        .unwrap();
        // Author FE input and selection digests independently from the
        // receiver's comparison. The input version excludes pushed fields.
        let digest = |bytes: Vec<u8>| -> [u8; 32] {
            use sha2::{Digest, Sha256};
            Sha256::new()
                .chain_update(b"iceberg-final-static-table-v1")
                .chain_update((bytes.len() as u64).to_be_bytes())
                .chain_update(bytes)
                .finalize()
                .into()
        };
        let selection = digest(table.to_proto().encode_to_vec());
        let mut input = table.to_proto();
        input.unenforced_predicate = None;
        input.enforced_predicate = None;
        let version = digest(input.encode_to_vec());
        drop(input);
        let source = ConnectorReadStaticFacts::try_new(
            ConnectorReadInputVersion::try_new(version).unwrap(),
            selection,
            ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![])
                .unwrap(),
            ConnectorReadArtifactCoverage::NoArtifactInputs,
            vec![],
        )
        .unwrap();
        let binding = self.adapter.binding();
        let payload = |category, bytes| {
            ConnectorEncodedPayload::new(
                ConnectorEnvelopeHeader::new(
                    binding.descriptor().provider_id.clone(),
                    binding.catalog_handle().clone(),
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
                codecs
                    .encode_table(&IcebergRuntimeRelation::Table(table), Default::default())
                    .unwrap(),
            ),
            payload(
                ConnectorCodecCategory::ReadView,
                codecs
                    .encode_read_view(&IcebergReadView::new(self.transaction))
                    .unwrap(),
            ),
        );
        let columns = [1, 2]
            .into_iter()
            .map(|id| {
                let mut raw = IcebergColumnHandle::base_column_of(&self.schema, id)
                    .unwrap()
                    .to_proto();
                raw.comment =
                    Some((if id == 1 { "a" } else { "b" }).repeat(if large { 3 << 20 } else { 1 }));
                let column = IcebergColumnHandle::from_proto(&raw).unwrap();
                payload(
                    ConnectorCodecCategory::ReadColumn,
                    codecs.encode_column(&column).unwrap(),
                )
            })
            .collect();
        let draft =
            ConnectorReadRelationRecipeDraft::try_new(binding.clone(), relation, columns).unwrap();
        let canonical = ConnectorReadRelationRecipeCompiler::compile_private(
            &IcebergReadRecipeCompiler,
            &draft,
        )
        .unwrap();
        assert!(canonical == draft);
        drop(draft);
        let scan = FrozenConnectorScan::try_new(
            canonical,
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
        let frozen = freeze_scan_fields(scan, source, Some([1, 2]));
        assert_eq!(
            frozen.public_facts().source().input_version().as_bytes(),
            version.as_slice()
        );
        assert_eq!(frozen.public_facts().source().selection_digest(), selection);
        frozen
    }

    fn installed(&self) -> ConnectorExecutionReadBinding {
        use novarocks_iceberg::novarocks_fs::{
            FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
        };
        let runtime = crate::worker_test_support::test_worker_data_runtime();
        let handle = runtime.handle();
        let binding = IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(handle.clone())),
            TokioRefreshExecutor::shared(handle.clone()),
            Arc::new(TokioFileIoSpawner::new(handle.clone())),
        );
        let factory = IcebergTypedProviderFactory::new(binding, Default::default())
            .into_read_runtime_factory(self.adapter.clone());
        ConnectorExecutionReadBinding::new(
            Arc::new(factory),
            Arc::new(IcebergConnectorReadWireAdapter::new(self.adapter.clone())),
            Arc::new(IcebergReadRecipeCompiler),
        )
    }

    fn scheduled(&self, bytes: usize) -> connector_dto::ScheduledSplit {
        let partition = TypedPartition::bind(
            &PartitionSpec::unpartition_spec(),
            &self.schema,
            &Struct::empty(),
        )
        .unwrap()
        .to_json_string();
        let split = IcebergReadSplit::Data(
            IcebergSplit::try_new(IcebergSplitParams {
                path: "file:///warehouse/t/data.parquet".into(),
                start: 0,
                length: 32,
                file_size: 32,
                file_record_count: 1,
                file_format: IcebergFileFormat::Parquet,
                partition_spec_id: 0,
                read_domain: self.domain.clone(),
                partition_data_json: format!("{partition}{}", " ".repeat(bytes)),
                deletes: vec![].into(),
                file_statistics_domain: TupleDomain::all(),
                data_sequence_number: Some(1),
                file_first_row_id: None,
                decryption_data: None,
                split_weight: SplitWeight::STANDARD,
                affinity_key: None,
            })
            .unwrap(),
        );
        let codec = IcebergConnectorReadWireAdapter::new(self.adapter.clone());
        codec
            .encode_scheduled_split(1, SCAN_NODE, &self.adapter.wrap_split(split))
            .unwrap()
    }
}

fn run_installed(
    large: bool,
    limit: i64,
    check: impl FnOnce(
        &RpcTaskExecutionHost,
        &TaskDescriptor,
        &TaskRuntime,
        &Source,
        &FrozenConnectorRead,
        InstalledQueryDeadline,
    ) + Send
    + 'static,
) {
    let source = Source::new();
    let frozen = source.frozen(large);
    let (package, receiver) = scan_package_for(frozen.clone());
    let provider = source.adapter.binding().descriptor().provider_id.clone();
    let providers = PureProviderProgramCatalog::<ConnectorCodecError>::try_new(
        &[PureProviderManifestEntry::new(
            provider.clone(),
            true,
            false,
        )],
        vec![PureProviderProgramDefinition::new(
            provider,
            Some(Arc::new(IcebergReadRecipeCompiler)),
            None,
        )],
        &Unbounded,
    )
    .unwrap();
    let model = Arc::new(FragmentDecodeResourceModel::try_new(&Unbounded).unwrap());
    let limits = PackageDecodeLimits::FROZEN;
    model.preflight(&package, limits.wire, &Unbounded).unwrap();
    let deadline = InstalledQueryDeadline::new(Instant::now() + Duration::from_secs(120));
    let stub = StubParticipationFacts {
        local_memory: Arc::new(
            novarocks_memory::LocalMemoryManager::for_worker(3 << 30, 512 << 20, 2 << 30).unwrap(),
        ),
        ..Default::default()
    };
    {
        let mut options = stub.query_options.lock().unwrap();
        options.node_query_memory_limit_bytes = Some(limit);
        options.query_deadline = Some(deadline.clone());
    }
    let facts = Arc::new(ScanParticipationFacts(stub, Some(source.installed())));
    let host = Arc::new(
        scan_host(facts.clone()).with_compiled_package_compiler(Arc::new(
            CompiledPackageInterpreter::new(
                model,
                limits,
                crate::test_catalogue::scan_predicate(),
                Arc::new(providers),
            ),
        )),
    );
    let task = identity(4104, 1, 1);
    let descriptor = producer_descriptor(task, receiver, &[SCAN_NODE]);
    let input = scan_input(
        &descriptor,
        package_carrier(&package),
        vec![empty_scan_ranges(SCAN_NODE)],
    );
    drop(package);
    let prepared = host.clone();
    // Return assertions to the test thread so a failed check still lets
    // the real preparation owner retire the dormant receiver.
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    inspect_rpc_receiver(
        &host,
        facts,
        descriptor.clone(),
        input,
        None,
        move |result| {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                result.as_ref().expect("the real Iceberg package installs");
                let runtime = prepared.task_runtime(task).unwrap();
                assert_eq!(runtime.memory.execution(), task.query_execution_id());
                check(&prepared, &descriptor, &runtime, &source, &frozen, deadline);
            }));
            sender.send(outcome).unwrap();
        },
    );
    assert!(host.task_runtime(task).is_none());
    host.root_producer_pool.shutdown().unwrap();
    if let Err(failure) = receiver.recv().unwrap() {
        std::panic::resume_unwind(failure);
    }
}

#[test]
fn large_package_preserves_iceberg_columns_table_and_exact_generation() {
    run_installed(true, 2 << 30, |_, _, runtime, source, frozen, _| {
        let binding = runtime
            .read_context
            .resolve(SCAN_NODE)
            .expect("installed Iceberg execution");
        assert_eq!(binding.binding(), source.adapter.binding());
        let draft = frozen.scan().recipe();
        let table = draft.relation().table().payload().len();
        let view = draft.relation().view().payload().len();
        let columns = draft.columns();
        assert_ne!(columns[0].payload(), columns[1].payload());
        let distinct = table + view + columns[0].payload().len() + columns[1].payload().len();
        eprintln!(
            "Iceberg read bytes table={table} ordered={} distinct={distinct}",
            draft.payload_bytes()
        );
        assert!(table > 16 << 20 && distinct > 64 << 20);
        let decoder = binding.decoder();
        let control = SplitDecodeControl(runtime);
        runtime
            .memory
            .run_attributed(|| {
                let relation = decoder
                    .decode_relation_payload(draft.relation(), &control)
                    .unwrap();
                let IcebergRuntimeRelation::Table(table) =
                    source.adapter.table(relation.table()).unwrap()
                else {
                    panic!("Iceberg table")
                };
                assert_eq!(table.snapshot_id(), Some(11));
                assert_eq!(table.schema_table_name().table_name(), "t");
                assert_eq!(table.storage_properties()["description"].len(), 59 << 20);
                assert_eq!(table.read_domain().unwrap(), &source.domain);
                for (i, payload) in columns.iter().enumerate() {
                    let column = decoder.decode_column_payload(payload, &control).unwrap();
                    let value = source.adapter.column(&column).unwrap();
                    assert_eq!(value.base_field_id(), i as i32 + 1);
                    assert_eq!(
                        value.base_column_identity().name(),
                        frozen.public_facts().schema().field(i).name()
                    );
                    assert_eq!(value.comment().unwrap().len(), 3 << 20);
                    assert_eq!(value.comment().unwrap().as_bytes()[0], b'a' + i as u8);
                }
            })
            .unwrap();
    });
}

#[derive(Clone, Copy)]
enum Case {
    Success,
    Memory,
    Cancel,
    Deadline,
}

fn apply<const BODY: usize>(case: Case) {
    let limit = if matches!(case, Case::Memory) {
        // The assignment, scheduled item, public split and extracted
        // payload coexist. Leave room for all four before private Prost
        // decoding allocates the partition string.
        (4 * BODY + BODY / 2) as i64
    } else {
        (64 << 20).max(10 * BODY as i64)
    };
    run_installed(
        false,
        limit,
        move |host, descriptor, runtime, source, _, deadline| {
            // No driver has been submitted. Only this test can poll the installed
            // queue between acceptance and original receiver retirement.
            let queue = runtime.splits.queue(SCAN_NODE);
            let split = source.scheduled(BODY);
            assert!(split.encoded_len() > BODY && split.encoded_len() < 64 << 20);
            let update = split_intent(
                PlanNodeId::new(SCAN_NODE).unwrap(),
                SCAN_NODE,
                vec![split],
                SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, true).unwrap(),
            );
            let apply = || {
                host.apply_task_domain(
                    descriptor,
                    &update,
                    novarocks_execution_types::testkit::task_operation_id(),
                )
            };
            let memory = runtime.memory.memory_context();
            let initial = memory.accounted_bytes();
            let before = queue.stats();
            let calls = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicI64::new(initial));
            let observation = memory.observe();
            let stop = runtime.stop.clone();
            let inside = calls.clone();
            let during = peak.clone();
            assert!(
                runtime
                    .split_observer
                    .set(Arc::new(move |units| {
                        inside.fetch_add(1, Ordering::Relaxed);
                        during.fetch_max(observation.accounted_bytes(), Ordering::Relaxed);
                        // A positive work count distinguishes the private wire
                        // scanner from the initial zero-work checkpoint.
                        if units > 0 && observation.accounted_bytes() >= initial + BODY as i64 {
                            match case {
                                Case::Cancel => stop.request_stop(),
                                Case::Deadline => {
                                    deadline.shorten(Instant::now());
                                }
                                _ => {}
                            }
                        }
                    }))
                    .is_ok()
            );
            let result = apply();
            assert!(
                calls.load(Ordering::Relaxed) > 0,
                "private decoder was not reached: {result:?}"
            );
            if matches!(case, Case::Success) {
                assert_eq!(result.unwrap(), Some(1));
                let accepted = memory.accounted_bytes();
                let decode_peak = peak.load(Ordering::Relaxed);
                assert!(accepted - initial >= BODY as i64);
                assert!(
                    decode_peak > accepted,
                    "temporary and retained backing coexisted"
                );
                assert_eq!(queue.stats().max_accepted_sequence, Some(1));
                assert!(queue.no_more_splits());
                let decoded = calls.load(Ordering::Relaxed);
                assert_eq!(apply().unwrap(), Some(1));
                assert_eq!(
                    calls.load(Ordering::Relaxed),
                    decoded,
                    "a duplicate never decodes again"
                );
                let SplitPoll::Ready(item) = queue.poll() else {
                    panic!("installed split")
                };
                let IcebergReadSplit::Data(data) = source.adapter.split(item.split()).unwrap()
                else {
                    panic!("data")
                };
                assert_eq!(data.path(), "file:///warehouse/t/data.parquet");
                assert_eq!(data.read_domain(), &source.domain);
                assert!(data.partition_data_json().len() >= BODY);
                assert!(memory.accounted_bytes() - initial >= BODY as i64);
                let held = memory.accounted_bytes();
                drop(item);
                let released = memory.accounted_bytes();
                assert!(held - released >= BODY as i64);
                assert!(matches!(queue.poll(), SplitPoll::Exhausted));
                eprintln!(
                    "Iceberg Apply Task bytes before={initial} decode={decode_peak} queued={accepted} released={released}"
                );
            } else {
                let rejection = result.unwrap_err();
                let fact = rejection.failure_fact();
                assert_eq!(rejection.operation_failure().fact(), fact);
                match case {
                    Case::Memory => {
                        let cause = memory.check_limit().unwrap_err();
                        assert_eq!(cause.limit_bytes, limit as u64);
                        assert_eq!(rejection.category(), TaskFailureCategory::ResourceExhausted);
                        assert_eq!(fact.class(), FailureClass::Resource);
                        assert_eq!(
                            fact,
                            ExecutionFailure::task_memory_limit(memory, cause).failure_fact()
                        );
                    }
                    Case::Cancel => assert_eq!(
                        fact,
                        novarocks_functions::KernelFailure::Cancelled.failure_fact()
                    ),
                    Case::Deadline => assert_eq!(
                        fact,
                        novarocks_functions::KernelFailure::DeadlineExceeded.failure_fact()
                    ),
                    Case::Success => unreachable!(),
                }
                if !matches!(case, Case::Memory) {
                    assert_eq!(rejection.category(), TaskFailureCategory::Execution);
                    assert_eq!(fact.class(), FailureClass::Control);
                }
                assert_eq!(rejection.into_failure().failure_fact(), fact);
                assert_eq!(queue.stats(), before);
                assert!(matches!(queue.poll(), SplitPoll::Blocked));
                assert!(peak.load(Ordering::Relaxed) >= initial + BODY as i64);
                assert!(
                    memory.accounted_bytes() < initial + BODY as i64,
                    "the staged split was released"
                );
            }
        },
    );
}

#[test]
fn apply_retains_then_refunds_the_installed_tasks_iceberg_descriptor() {
    apply::<{ 6 << 20 }>(Case::Success);
}

#[test]
fn apply_local_memory_failure_in_decode_does_not_publish_or_seal() {
    apply::<{ 6 << 20 }>(Case::Memory);
}

#[test]
fn apply_cancellation_in_decode_does_not_publish_or_seal() {
    apply::<{ 6 << 20 }>(Case::Cancel);
}

#[test]
fn apply_shortened_original_deadline_in_decode_does_not_publish_or_seal() {
    apply::<{ 6 << 20 }>(Case::Deadline);
}

#[test]
fn iceberg_read_large_dynamic_assignment_uses_original_task_limit() {
    apply::<{ 49 << 20 }>(Case::Success);
    apply::<{ 49 << 20 }>(Case::Memory);
}
