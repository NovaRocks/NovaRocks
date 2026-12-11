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

//! Shared constructors for the write-stack unit tests.
//!
//! They build *valid* values so each test can perturb exactly one fact and
//! assert that the perturbation is what fails.

use arrow::datatypes::{DataType, Field};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard,
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceClass,
    ConnectorResourceLedger, ConnectorWriteBaseVersion,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorError, ConnectorInstanceDescriptor,
    ConnectorInstanceId, ConnectorProviderId, ConnectorTableIdentity, ConnectorTableObjectId,
    ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    ProviderBindingEpoch,
};

use crate::commit::write_stack::domain::{
    IcebergArtifactMetrics, IcebergArtifactPartition, IcebergContentRange, IcebergDataBranchRecipe,
    IcebergDeletionVectorArtifact, IcebergDocumentPublicationFacts,
    IcebergEqualityDeleteColumnFacts, IcebergEqualityDeleteRecipe, IcebergWriteBranch,
    IcebergWriteTableFacts, IcebergWriterOutput,
};
use crate::commit::write_stack::flavor::IcebergSessionMaterial;
use crate::commit::write_stack::planning::{IcebergDataBranchPlan, IcebergDeleteBranchPlan};
use crate::delete_file::IcebergFileFormat;
use crate::write_descriptor::IcebergPartitionDescriptor;

use novarocks_connector_api::connector::write_stack::{
    ConnectorCommitFragment, ConnectorWriteCommitSession, ConnectorWriteControl,
    ConnectorWriteProductionProof, ConnectorWriteQueryIdentity, ConnectorWriterPhysicalContext,
};
use novarocks_connector_types::WriteTargetOrdinal;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub(crate) fn received_write_proof(
    target: WriteTargetOrdinal,
    physical: ConnectorWriterPhysicalContext,
) -> Arc<dyn ConnectorWriteProductionProof> {
    struct ExactWriter {
        target: WriteTargetOrdinal,
        physical: ConnectorWriterPhysicalContext,
    }
    impl ConnectorWriteProductionProof for ExactWriter {
        fn admits(
            &self,
            target: WriteTargetOrdinal,
            physical: &ConnectorWriterPhysicalContext,
        ) -> Result<bool, ConnectorError> {
            Ok(target == self.target && physical == &self.physical)
        }
    }
    Arc::new(ExactWriter { target, physical })
}

pub(crate) fn write_query_identity() -> ConnectorWriteQueryIdentity {
    ConnectorWriteQueryIdentity::try_new(*uuid::Uuid::now_v7().as_bytes(), 1, [2; 16]).unwrap()
}

pub(super) struct FixtureByteAuthor(pub(super) Arc<AtomicUsize>);
struct FixtureByteReceipt(Arc<AtomicUsize>, usize);
impl Drop for FixtureByteReceipt {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::SeqCst);
    }
}
impl ConnectorPayloadByteBudget for FixtureByteAuthor {
    fn reserve_bytes(
        &self,
        bytes: usize,
    ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        self.0.fetch_add(bytes, Ordering::SeqCst);
        Ok(ConnectorPayloadRetentionGuard::new(FixtureByteReceipt(
            Arc::clone(&self.0),
            bytes,
        )))
    }
}

// Exercise the actual wire decoder before any fixture enters compact receiving.
pub(crate) fn paid_fragments(
    adapter: &super::runtime::IcebergWriteAdapter,
    fragments: Vec<ConnectorCommitFragment>,
) -> (
    Vec<ConnectorCommitFragment>,
    novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
) {
    let (paid, author, _) = paid_fragments_counted(adapter, fragments);
    (paid, author)
}

pub(crate) fn paid_fragments_counted(
    adapter: &super::runtime::IcebergWriteAdapter,
    fragments: Vec<ConnectorCommitFragment>,
) -> (
    Vec<ConnectorCommitFragment>,
    novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    use novarocks_connector_api::connector::{
        ConnectorWriteFragmentWireDecoder, ConnectorWriteFragmentWireEncoder,
    };

    let live = Arc::new(AtomicUsize::new(0));
    let author = ConnectorPayloadRetentionGuard::from_byte_budget(Arc::new(FixtureByteAuthor(
        Arc::clone(&live),
    )));
    let encoder = super::codec::IcebergWriteFragmentEncoder::new(adapter.clone());
    let decoder = super::codec::IcebergWriteFragmentDecoder::new(adapter.clone());
    let paid = fragments
        .into_iter()
        .map(|fragment| {
            let encoded = encoder.encode_commit_fragment_payload(&fragment).unwrap();
            decoder
                .decode_commit_fragment_payload(&encoded, &author)
                .unwrap()
        })
        .collect();
    (paid, author, live)
}

pub(crate) fn seal_staged_files(
    files: Vec<crate::commit::WrittenFile>,
    metadata: &crate::iceberg::spec::TableMetadata,
    session_id: [u8; 16],
    owner: &novarocks_connector_types::ConnectorProviderBindingKey,
) -> Result<novarocks_connector_api::connector::ConnectorWriteReceipt, ConnectorError> {
    seal_staged_files_with_statistics(files, Vec::new(), metadata, session_id, owner)
}

pub(crate) fn seal_staged_files_with_statistics(
    files: Vec<crate::commit::WrittenFile>,
    statistics: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
    metadata: &crate::iceberg::spec::TableMetadata,
    session_id: [u8; 16],
    owner: &novarocks_connector_types::ConnectorProviderBindingKey,
) -> Result<novarocks_connector_api::connector::ConnectorWriteReceipt, ConnectorError> {
    use novarocks_connector_types::{
        CatalogHandle, CatalogVersion, ConnectorInstanceDescriptor, ConnectorProviderId,
    };

    use super::codec::CompactFragmentCodec;
    use super::domain::{IcebergCommitFragment, IcebergDataFileArtifact};
    use super::receiving::{IcebergReceiving, ReceivedCompactFiles, compact::CompactEntry};

    let adapter = super::runtime::build_write_adapter(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: owner.instance_id.clone(),
        },
        CatalogHandle::new(
            owner.instance_id.clone(),
            CatalogVersion::from_bytes([1; 32]),
        ),
    );
    let fragments = files
        .into_iter()
        .map(|file| {
            let report =
                crate::commit::report::writer_report_from_written_file(&file, metadata).unwrap();
            assert_eq!(
                report.file.content,
                crate::delete_file::IcebergFileContent::Data
            );
            let partition = IcebergArtifactPartition::try_new(
                report.file.partition.partition_path,
                report.file.partition.null_fingerprint,
                file.partition_spec_id,
                crate::write_descriptor::encode_partition_descriptor(
                    &file.partition_values,
                    file.partition_spec_id,
                    metadata,
                )
                .unwrap(),
            )?;
            let metrics = IcebergArtifactMetrics::try_new(
                file.record_count,
                file.file_size_in_bytes,
                report.file.split_offsets.unwrap_or_default(),
                report.file.column_stats,
            )?;
            let artifact = IcebergDataFileArtifact::try_new(
                file.path,
                IcebergFileFormat::Parquet,
                partition,
                metrics,
                file.first_row_id,
            )?;
            Ok(adapter.wrap_commit_fragment(IcebergCommitFragment::data_file(artifact)))
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    let (fragments, author) = paid_fragments(&adapter, fragments);
    let mut files = ReceivedCompactFiles::default();
    for fragment in fragments {
        let entry = CompactEntry::prepare(&adapter, &fragment, 0, &author, None)?
            .finish(&adapter, &mut Some(fragment))?;
        files.counts = files.counts.checked_add(entry.counts)?;
        files.push(entry);
    }
    files.author = Some(author);
    let rows = files.counts.data.rows;
    crate::write_codec::seal_compact_staged_files(
        &mut IcebergReceiving::from_compact_files(files),
        statistics,
        metadata,
        session_id,
        rows,
        CompactFragmentCodec::for_adapter(&adapter),
        owner,
    )
}

pub(crate) fn open_staged_files(
    receipt: &novarocks_connector_api::connector::ConnectorWriteReceipt,
    metadata: &crate::iceberg::spec::TableMetadata,
    owner: &novarocks_connector_types::ConnectorProviderBindingKey,
) -> Result<Arc<Vec<crate::commit::WrittenFile>>, ConnectorError> {
    let seal = crate::write_codec::open_compact_staged_files(
        receipt,
        metadata,
        crate::write_codec::StagedSeal::row_count_in_receipt(receipt),
        owner,
    )?;
    seal.with_inventory(|inventory| {
        inventory
            .files
            .entries()
            .map(|entry| {
                let (fragment, _receipt) = inventory
                    .codec
                    .decode(
                        &entry.addition.as_ref().unwrap().payload,
                        inventory.files.author.as_ref().unwrap(),
                    )
                    .unwrap();
                super::control::written_file_from_fragment(&fragment, metadata)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Arc::new)
    })
}

pub(crate) fn receive_write_query(
    control: &dyn ConnectorWriteControl,
    commit: &ConnectorWriteCommitSession,
    targets: &[WriteTargetOrdinal],
    fragments: Vec<(WriteTargetOrdinal, ConnectorCommitFragment)>,
) -> Result<(), ConnectorError> {
    let query = write_query_identity();
    control.begin_write_query(commit, &query, targets, None, None)?;
    control.arrive_write_fragments(
        commit,
        &query,
        fragments,
        &novarocks_connector_api::connector::ConnectorPayloadRetentionGuard::new(()),
    )?;
    control.confirm_write_received(commit, &query)
}

pub(crate) fn writer_resources() -> ConnectorExecutionResources {
    ConnectorExecutionResources::from_admitted_ledger(Arc::new(LocalLedger))
}

struct LocalLedger;

impl ConnectorResourceLedger for LocalLedger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(1))
    }

    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert_eq!(class, ConnectorResourceClass::WriterState);
        Ok(Box::new(LocalReservation(bytes)))
    }
}

struct LocalReservation(u64);

impl ConnectorReservationBackend for LocalReservation {
    fn bytes(&self) -> u64 {
        self.0
    }

    fn try_grow(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 += bytes;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.0 = bytes;
        Ok(())
    }
}

pub(crate) fn table_facts() -> IcebergWriteTableFacts {
    IcebergWriteTableFacts::try_new(
        "6f7c3a0e-0000-4000-8000-000000000001".to_string(),
        "db".to_string(),
        "t".to_string(),
        "s3://b/wh/db/t".to_string(),
        "s3://b/wh/db/t/data".to_string(),
        "main".to_string(),
        Some(77),
        4,
        1,
        0,
        3,
    )
    .expect("table facts")
}

/// A frozen staged target, as the staged-create capability would hand one to a
/// session. It carries no snapshot, because nothing has ever been written to a
/// staged table.
pub(crate) fn staged_table_metadata() -> std::sync::Arc<crate::iceberg::spec::TableMetadata> {
    let schema = crate::iceberg::spec::Schema::builder()
        .with_fields(vec![std::sync::Arc::new(
            crate::iceberg::spec::NestedField::required(
                1,
                "id",
                crate::iceberg::spec::Type::Primitive(crate::iceberg::spec::PrimitiveType::Long),
            ),
        )])
        .build()
        .expect("staged schema");
    let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
        schema,
        crate::iceberg::spec::PartitionSpec::unpartition_spec(),
        crate::iceberg::spec::SortOrder::unsorted_order(),
        "s3://b/wh/_novarocks/ctas-staging/v1/staged/table".to_string(),
        crate::iceberg::spec::FormatVersion::V2,
        std::collections::HashMap::new(),
    )
    .expect("staged metadata builder")
    .build()
    .expect("staged metadata")
    .metadata;
    std::sync::Arc::new(metadata)
}

/// A stable test publication identity, bound by a real admission.
fn document_publication_id() -> novarocks_connector_types::LakePublicationId {
    novarocks_connector_types::LakePublicationId::try_from_uuid(
        uuid::Uuid::parse_str("019200aa-0000-7000-8000-0000000000ab").expect("publication uuid"),
    )
    .expect("publication id")
}

/// Ask the actual document provider for admission, under the same explicitly
/// admitted catalog fixture used by document_publication_for_refusal.
pub(crate) fn admitted_document_publication_declaration(
    runtime: &std::sync::Arc<crate::metadata_context::IcebergMetadataContext>,
    incarnation: ProviderBindingEpoch,
    catalog_handle: novarocks_connector_types::CatalogHandle,
    target: novarocks_connector_types::ConnectorTableIdentity,
    object_id: novarocks_connector_types::ConnectorTableObjectId,
    base: ConnectorWriteBaseVersion,
    technique: novarocks_connector_api::connector::ConnectorManagedPublicationTechnique,
    empty_input: novarocks_connector_api::connector::ConnectorManagedPublicationEmptyInputDisposition,
) -> novarocks_connector_api::connector::ConnectorDocumentPublicationDeclaration {
    use novarocks_connector_api::connector::*;
    use novarocks_connector_types::{CatalogProperties, ConnectorMutationOperationId};
    use std::sync::Arc;
    let descriptor = ConnectorInstanceDescriptor {
        provider_id: ConnectorProviderId::parse("iceberg").expect("provider"),
        instance_id: catalog_handle.catalog_name().clone(),
    };
    let admitted_runtime = Arc::new(
        crate::metadata_context::IcebergMetadataContext::with_catalog_for_test(
            runtime.control_state().clone(),
            runtime.resources().clone(),
            crate::catalog::admission_test_support::all_admitted(Arc::clone(
                runtime.novarocks_catalog(),
            )),
        ),
    );
    let provider = Arc::new(crate::metadata::IcebergMetadata::new(
        descriptor.clone(),
        incarnation,
        Arc::clone(&admitted_runtime),
    ));
    let storage = Arc::new(crate::document_storage::IcebergDocumentStorage::new(
        descriptor.clone(),
        incarnation,
        admitted_runtime,
    ));
    let documents = ConnectorDocumentStorageBinding::try_new(
        descriptor.clone(),
        incarnation,
        Some(storage.clone()),
        Some(storage),
    )
    .expect("document binding");
    let binding = ConnectorControlBinding::try_new(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        provider.clone(),
        provider.clone(),
        Arc::new(crate::provider_binding::IcebergInstanceDistribution::new(
            descriptor.clone(),
            incarnation,
        )),
        Some(provider),
    )
    .and_then(|binding| {
        binding.with_catalog_properties(
            CatalogProperties::new(
                catalog_handle.clone(),
                descriptor.provider_id,
                1,
                vec![],
                vec![],
            )
            .expect("properties"),
        )
    })
    .and_then(|binding| binding.try_with_document_storage(Some(documents)))
    .expect("control binding");
    let lease = ConnectorControlPlanningPin::new(Arc::new(binding), || {})
        .derive_document_storage_lease()
        .expect("document lease");
    let publication_id = document_publication_id();
    let admission = lease
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                lease.owner().clone(),
                catalog_handle,
                ConnectorMutationOperationId::from_bytes(publication_id.to_bytes()),
                target,
                Some(object_id.clone()),
                ConnectorDocumentManagementOperation::Publication,
                super::tests::request_context(),
            )
            .expect("admission request"),
        )
        .expect("actual provider admission");
    ConnectorDocumentPublicationDeclaration::try_new(
        publication_id,
        admission,
        object_id,
        base,
        technique,
        empty_input,
        None,
        None,
    )
    .expect("document publication declaration")
}

pub(crate) fn document_publication_facts(
    technique: novarocks_connector_api::connector::ConnectorManagedPublicationTechnique,
    empty_input: novarocks_connector_api::connector::ConnectorManagedPublicationEmptyInputDisposition,
) -> IcebergDocumentPublicationFacts {
    document_publication_facts_with_shape(
        technique,
        empty_input,
        novarocks_connector_api::connector::write_stack::ConnectorManagedPublicationShape::Data,
    )
}

pub(crate) fn document_publication_facts_with_shape(
    technique: novarocks_connector_api::connector::ConnectorManagedPublicationTechnique,
    empty_input: novarocks_connector_api::connector::ConnectorManagedPublicationEmptyInputDisposition,
    shape: novarocks_connector_api::connector::write_stack::ConnectorManagedPublicationShape,
) -> IcebergDocumentPublicationFacts {
    use novarocks_connector_api::connector::*;
    // No network request is made by provider admission: the catalog explicitly
    // admits it, while ordinary I/O against this REST endpoint still refuses.
    let (_executor, runtime) = super::tests::unreachable_rest_runtime();
    let table = table_facts();
    let declaration = admitted_document_publication_declaration(
        &runtime,
        ProviderBindingEpoch::from_bytes([7; 16]),
        CatalogHandle::new(
            ConnectorInstanceId::parse("unit").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        ),
        ConnectorTableIdentity {
            instance_id: ConnectorInstanceId::parse("unit").unwrap(),
            namespace: table.namespace().into(),
            table: table.table_name().into(),
        },
        ConnectorTableObjectId::try_new(bytes::Bytes::copy_from_slice(
            table.table_uuid().as_bytes(),
        ))
        .unwrap(),
        ConnectorWriteBaseVersion::try_new(bytes::Bytes::from_static(b"base")).unwrap(),
        technique,
        empty_input,
    );
    IcebergDocumentPublicationFacts::new(declaration, shape)
}

pub(crate) fn sample_partition() -> IcebergArtifactPartition {
    IcebergArtifactPartition::try_new(
        String::new(),
        String::new(),
        0,
        IcebergPartitionDescriptor { values: Vec::new() },
    )
    .expect("partition")
}

pub(crate) fn sample_metrics(record_count: u64, file_size: u64) -> IcebergArtifactMetrics {
    IcebergArtifactMetrics::try_new(record_count, file_size, Vec::new(), None).expect("metrics")
}

pub(crate) fn dv_artifact(
    path: &str,
    referenced: &str,
    cardinality: u64,
    file_size: u64,
    offset: i64,
    size: i64,
) -> Result<IcebergDeletionVectorArtifact, ConnectorError> {
    IcebergDeletionVectorArtifact::try_new(
        path.to_string(),
        sample_partition(),
        sample_metrics(cardinality, file_size),
        referenced.to_string(),
        IcebergContentRange::try_new(offset, size)?,
        cardinality,
        Vec::new(),
    )
}

pub(crate) fn binding(name: &str, seed: u8, data_type: DataType) -> ConnectorWriteFieldBinding {
    ConnectorWriteFieldBinding::new(
        ConnectorWriteFieldToken::from_bytes([seed; 32]),
        Field::new(name, data_type, false),
    )
}

/// A row-lineage input whose identity is `_file`/`_pos`: the merge-on-read
/// shape, carrying both halves of a change event in one row.
pub(crate) fn merge_on_read_input_shape() -> ConnectorWriteInputShape {
    ConnectorWriteInputShape::RowLineage {
        data_fields: vec![
            binding("k1", 1, DataType::Int64),
            binding("v1", 4, DataType::Utf8),
        ],
        row_identity_fields: vec![
            binding("_file", 2, DataType::Utf8),
            binding("_pos", 3, DataType::Int64),
        ],
    }
}

/// The frozen material a flavor's branch planning is cut from.
///
/// It is deliberately built the same way `begin_write` builds it, so a test
/// perturbs only the input shape or the merge targets and asserts that the
/// branch structure is what changes.
pub(crate) fn session_material(input: ConnectorWriteInputShape) -> IcebergSessionMaterial {
    use novarocks_connector_types::ConnectorWriteBinding;
    use novarocks_connector_types::{
        CatalogHandle, CatalogVersion, ConnectorInstanceDescriptor, ConnectorInstanceId,
        ConnectorProviderId,
    };
    let data = data_branch_plan();
    let instance_id = ConnectorInstanceId::parse("unit").unwrap();
    let write_binding = ConnectorWriteBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse(crate::PROVIDER_ID).unwrap(),
            instance_id: instance_id.clone(),
        },
        CatalogHandle::new(instance_id, CatalogVersion::from_bytes([1; 32])),
    );
    let table = table_facts();
    IcebergSessionMaterial {
        write_binding,
        write_partition_spec_id: table.default_partition_spec_id(),
        table,
        input,
        data_output: data.output,
        data_recipe: data.recipe,
        equality: None,
    }
}

pub(crate) fn data_input_shape() -> ConnectorWriteInputShape {
    ConnectorWriteInputShape::Data {
        fields: vec![binding("k1", 1, DataType::Int64)],
    }
}

pub(crate) fn delete_input_shape(branch: IcebergWriteBranch) -> ConnectorWriteInputShape {
    let identity_fields = vec![
        binding("_file", 2, DataType::Utf8),
        binding("_pos", 3, DataType::Int64),
    ];
    match branch {
        IcebergWriteBranch::DeletionVector => ConnectorWriteInputShape::DeletionVector {
            identity_fields,
            partition_source_fields: Vec::new(),
        },
        _ => ConnectorWriteInputShape::PositionDelete {
            identity_fields,
            partition_source_fields: Vec::new(),
        },
    }
}

/// The `ALTER TABLE ... ADD EQUALITY DELETE` input: the match columns and
/// nothing else.
pub(crate) fn equality_delete_input_shape() -> ConnectorWriteInputShape {
    ConnectorWriteInputShape::EqualityDelete {
        equality_fields: vec![binding("k1", 1, DataType::Int64)],
    }
}

/// The match key `begin_write` resolves against the frozen schema, as branch
/// planning receives it.
pub(crate) fn equality_delete_recipe() -> IcebergEqualityDeleteRecipe {
    IcebergEqualityDeleteRecipe::try_new(vec![
        IcebergEqualityDeleteColumnFacts::try_new(
            "k1".to_string(),
            1,
        )
        .expect("equality column"),
    ], serde_json::json!({"type":"struct","schema-id":1,"fields":[{"id":1,"name":"k1","required":false,"type":"long"}]}).to_string())
    .expect("equality recipe")
}

pub(crate) fn data_branch_plan() -> IcebergDataBranchPlan {
    IcebergDataBranchPlan {
        output: IcebergWriterOutput::for_test(
            IcebergFileFormat::Parquet,
            parquet::basic::Compression::SNAPPY,
            ),
        recipe: IcebergDataBranchRecipe::try_new(Some(serde_json::json!({"type":"struct","schema-id":1,"fields":[{"id":1,"name":"k1","required":false,"type":"long"}]}).to_string()), Vec::new(), Vec::new(), Vec::new(), false)
            .expect("recipe"),
        input: data_input_shape(),
    }
}

pub(crate) fn delete_branch_plan(branch: IcebergWriteBranch) -> IcebergDeleteBranchPlan {
    let file_format = match branch {
        IcebergWriteBranch::DeletionVector => IcebergFileFormat::Puffin,
        _ => IcebergFileFormat::Parquet,
    };
    IcebergDeleteBranchPlan {
        branch,
        output: IcebergWriterOutput::for_test(file_format, parquet::basic::Compression::SNAPPY),
        input: delete_input_shape(branch),
    }
}

/// A lineage-only identity is insufficient to locate a physical delete row.
pub(crate) fn lineage_only_input_shape() -> ConnectorWriteInputShape {
    ConnectorWriteInputShape::RowLineage {
        data_fields: vec![binding("k1", 1, DataType::Int64)],
        row_identity_fields: vec![
            binding("_row_id", 5, DataType::Int64),
            ConnectorWriteFieldBinding::new(
                ConnectorWriteFieldToken::from_bytes([6; 32]),
                Field::new("_last_updated_sequence_number", DataType::Int64, true),
            ),
        ],
    }
}
