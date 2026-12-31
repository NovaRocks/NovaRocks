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

//! Iceberg's concrete write domain for the connector-neutral write stack.
//!
//! Three values live here, and each one owns its cross-field validation in its
//! constructor so an invalid value cannot be built at all:
//!
//! * [`IcebergWriteCommitSession`] is the coordinator-only write session. It carries the
//!   sealed logical target set, the frozen table/ref/base facts, and the single
//!   terminal state a commit may reach.
//! * [`IcebergWriterHandle`] is one logical write recipe. It carries table
//!   format facts and — for a delete branch — *exact references* to the old
//!   delete artifacts a writer must re-read. It never carries a credential and
//!   never carries an already-read bulk object such as a materialized deletion
//!   vector.
//! * [`IcebergCommitFragment`] describes exactly one artifact: one written data
//!   file, one position-delete file, or one deletion vector. It is not a report
//!   document and carries no writer identity.

use crate::commit::model::EntryIdentity;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use novarocks_connector_api::connector::write_stack::{
    ConnectorManagedPublicationShape, ConnectorWriteAbortProduction, ConnectorWriteCleanupState,
    ConnectorWriteNeededReady, ConnectorWritePublicationCompletion,
};
use novarocks_connector_api::connector::{
    ConnectorDocumentPublicationDeclaration, ConnectorManagedPublicationEmptyInputDisposition,
    ConnectorManagedPublicationTechnique, ConnectorMutationFailure, ConnectorMutationFailureKind,
    ConnectorWriteAdmissionPurpose, ExternalMutationFinalization,
};
use novarocks_connector_types::ConnectorMutationContributionGroupId;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use parquet::basic::Compression;

use crate::commit::CommitOpKind;
use crate::commit::report::IcebergColumnStats;
use crate::delete_file::IcebergFileFormat;
use crate::write_descriptor::IcebergPartitionDescriptor;

use super::receiving::IcebergReceiving;

pub(crate) fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

pub(crate) fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message.into())
}

/// Reject a value that is empty, carries a NUL byte, or embeds a credential.
///
/// Wire-visible paths must never embed secrets in URL userinfo or query
/// parameters.
pub(crate) fn validate_location(subject: &str, value: &str) -> Result<(), ConnectorError> {
    if value.is_empty() {
        return Err(invalid(format!("Iceberg {subject} must not be empty")));
    }
    if value.contains('\0') {
        return Err(invalid(format!("Iceberg {subject} contains a NUL byte")));
    }
    if let Ok(url) = url::Url::parse(value) {
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid(format!(
                "Iceberg {subject} must not embed credentials"
            )));
        }
        for (key, _) in url.query_pairs() {
            if [
                "access_key",
                "access_key_id",
                "secret",
                "secret_key",
                "session_token",
                "token",
            ]
            .iter()
            .any(|candidate| key.eq_ignore_ascii_case(candidate))
            {
                return Err(invalid(format!(
                    "Iceberg {subject} must not embed credentials"
                )));
            }
        }
    }
    Ok(())
}

/// Which physical branch one logical write target drives.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum IcebergWriteBranch {
    /// New data files, optionally carrying Iceberg row lineage.
    Data,
    /// Parquet position-delete files.
    PositionDelete,
    /// Puffin deletion vectors, one blob per referenced data file.
    DeletionVector,
    /// Parquet equality-delete files, matched on column values rather than on
    /// row position.
    EqualityDelete,
}

impl IcebergWriteBranch {
    /// Whether this branch writes deletes addressed by data file and position.
    pub const fn writes_deletes(self) -> bool {
        matches!(self, Self::PositionDelete | Self::DeletionVector)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::PositionDelete => "position-delete",
            Self::DeletionVector => "deletion-vector",
            Self::EqualityDelete => "equality-delete",
        }
    }
}

/// Every SQL-level write shape Iceberg supports, mapped onto one commit op.
///
/// This enum is connector-private on purpose: the neutral write stack never
/// learns how Iceberg represents row mutations or distributed rewrites.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum IcebergWriteFlavor {
    /// `INSERT INTO`.
    Append,
    /// Merge-on-read row mutation staging Parquet position deletes.
    RowMutationPositionDelete,
    /// Merge-on-read row mutation staging Puffin deletion vectors.
    RowMutationDeletionVector,
    /// `ALTER TABLE ... ADD EQUALITY DELETE`: append Parquet equality-delete
    /// files matched on column values.
    EqualityDelete,
    /// `CREATE TABLE AS SELECT` publishing into a staged table.
    StagedCreate,
    /// Materialized-view refresh publication.
    ManagedPublication,
    /// Distributed compaction / rewrite of a frozen data file set.
    DistributedRewrite,
}

impl IcebergWriteFlavor {
    /// Preserve the admitted operation family through catalog publication.
    pub(crate) const fn catalog_operation(self) -> crate::catalog::admission::CatalogOperation {
        use crate::catalog::admission::CatalogOperation;
        match self {
            Self::Append => CatalogOperation::Append,
            Self::RowMutationPositionDelete | Self::RowMutationDeletionVector => {
                CatalogOperation::RowMutation
            }
            Self::EqualityDelete => CatalogOperation::RowDelta,
            Self::StagedCreate => CatalogOperation::CreateTable(
                crate::catalog::CatalogCreateIntent::CreateTableAsSelect,
            ),
            Self::ManagedPublication => CatalogOperation::PublishDocuments,
            Self::DistributedRewrite => CatalogOperation::RewriteDataFiles,
        }
    }

    /// The single external commit op this flavor performs.
    ///
    /// The mapping is the one the connector already commits today: a
    /// deletion-vector mutation lands on `MaterializedRowDelta` because a Puffin
    /// artifact makes the delta file-based, and a distributed rewrite lands on
    /// `SelectedRewrite` because its input file set is frozen at planning.
    pub const fn commit_op_kind(self) -> CommitOpKind {
        match self {
            Self::Append | Self::StagedCreate | Self::ManagedPublication => {
                CommitOpKind::FastAppend
            }
            Self::RowMutationPositionDelete => CommitOpKind::RowDelta,
            Self::RowMutationDeletionVector => CommitOpKind::MaterializedRowDelta,
            // The same op a Parquet position-delete row mutation commits: the
            // delta is file-based only when the artifacts are Puffin, and an
            // equality delete's are not.
            Self::EqualityDelete => CommitOpKind::RowDelta,
            // Both rewrites commit as one selected replacement of a frozen
            // input set; what differs is which half of that set they replace,
            // and the commit reads that off the session's flavor.
            Self::DistributedRewrite => CommitOpKind::SelectedRewrite,
        }
    }

    /// These row deltas can change table state only through produced artifacts.
    pub(crate) const fn is_artifact_row_delta(self) -> bool {
        matches!(
            self,
            Self::RowMutationPositionDelete
                | Self::RowMutationDeletionVector
                | Self::EqualityDelete
        )
    }

    /// This flavor freezes one target per data-file rewrite group.
    pub const fn is_distributed_rewrite(self) -> bool {
        matches!(self, Self::DistributedRewrite)
    }

    /// The physical branches this flavor may seal as logical targets, in the
    /// exact order their ordinals are assigned.
    pub fn branches(self) -> &'static [IcebergWriteBranch] {
        match self {
            Self::Append
            | Self::StagedCreate
            | Self::ManagedPublication
            | Self::DistributedRewrite => &[IcebergWriteBranch::Data],
            Self::RowMutationPositionDelete => {
                &[IcebergWriteBranch::Data, IcebergWriteBranch::PositionDelete]
            }
            Self::RowMutationDeletionVector => {
                &[IcebergWriteBranch::Data, IcebergWriteBranch::DeletionVector]
            }
            // An equality delete writes delete files and nothing else. Sealing
            // a data branch beside it would give SQL somewhere to send rows the
            // statement never produces.
            Self::EqualityDelete => &[IcebergWriteBranch::EqualityDelete],
        }
    }

    /// Whether this flavor may reach `finish_write` with no fragment at all.
    ///
    /// Every flavor may: a zero-row `INSERT` still commits an empty snapshot,
    /// and a mutation matching no row still needs its session terminated. The
    /// method exists to make that decision explicit rather than incidental.
    pub const fn accepts_empty_prepared_set(self) -> bool {
        true
    }

    /// Whether one sealed session may seal the same physical branch more than
    /// once.
    ///
    /// A distributed rewrite seals one target per group, distinguished by ordinal.
    pub const fn seals_one_target_per_branch(self) -> bool {
        !self.is_distributed_rewrite()
    }

    /// Whether this flavor's write must be serialized behind the distributed
    /// external write fence.
    ///
    /// A distributed rewrite must not be: it is arbitrated by the ordinary
    /// Iceberg base-state compare and swap that the frozen publication runner already
    /// performs, and taking the fence would serialize it against ordinary DML
    /// it does not conflict with. Every other flavor keeps the fence, because a
    /// DML write that skipped it would lose that protection.
    pub const fn requires_external_write_fence(self) -> bool {
        !self.is_distributed_rewrite()
    }
}

/// The application-document publication declaration frozen by `begin_write`.
///
/// The application documents are the durable truth and
/// are supplied only to `finish_write`, while this declaration keeps the
/// admission-time target, base, technique, shape, and repartition decision
/// available for exact validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergDocumentPublicationFacts {
    declaration: ConnectorDocumentPublicationDeclaration,
    shape: ConnectorManagedPublicationShape,
}

impl IcebergDocumentPublicationFacts {
    pub const fn new(
        declaration: ConnectorDocumentPublicationDeclaration,
        shape: ConnectorManagedPublicationShape,
    ) -> Self {
        Self { declaration, shape }
    }

    pub const fn declaration(&self) -> &ConnectorDocumentPublicationDeclaration {
        &self.declaration
    }

    pub const fn shape(&self) -> ConnectorManagedPublicationShape {
        self.shape
    }

    pub const fn technique(&self) -> ConnectorManagedPublicationTechnique {
        self.declaration.technique()
    }

    pub const fn empty_input(&self) -> ConnectorManagedPublicationEmptyInputDisposition {
        self.declaration.empty_input()
    }

    pub const fn commit_op_kind(&self, delete_branch: Option<IcebergWriteBranch>) -> CommitOpKind {
        publication_commit_op_kind(self.technique(), delete_branch)
    }
}

const fn publication_commit_op_kind(
    technique: ConnectorManagedPublicationTechnique,
    delete_branch: Option<IcebergWriteBranch>,
) -> CommitOpKind {
    match (technique, delete_branch) {
        // A full refresh never seals a delete branch:
        // `plan_document_publication_branches` refuses a full refresh with a
        // change-stream shape, because a commit that replaces every live
        // row has no prior row for a change event to supersede.
        (ConnectorManagedPublicationTechnique::Full, _) => CommitOpKind::FullRefresh,
        // A metadata-only publication writes no files and seals no delete
        // branch: it exists to move the watermark, and the rows it publishes
        // are the ones already there.
        (ConnectorManagedPublicationTechnique::MetadataOnly, _) => CommitOpKind::FastAppend,
        (ConnectorManagedPublicationTechnique::Incremental, None)
        | (ConnectorManagedPublicationTechnique::Incremental, Some(IcebergWriteBranch::Data)) => {
            CommitOpKind::FastAppend
        }
        (
            ConnectorManagedPublicationTechnique::Incremental,
            Some(IcebergWriteBranch::DeletionVector),
        ) => IcebergWriteFlavor::RowMutationDeletionVector.commit_op_kind(),
        (
            ConnectorManagedPublicationTechnique::Incremental,
            Some(IcebergWriteBranch::PositionDelete),
        ) => IcebergWriteFlavor::RowMutationPositionDelete.commit_op_kind(),
        // `sealed_delete_branch` only ever reports a branch that supersedes
        // the deletes of a data file, and an equality delete does not; a
        // publication cannot seal one either, because
        // `allowed_session_branches` never offers it.
        (
            ConnectorManagedPublicationTechnique::Incremental,
            Some(IcebergWriteBranch::EqualityDelete),
        ) => IcebergWriteFlavor::EqualityDelete.commit_op_kind(),
    }
}

/// The physical branches one sealed session may own.
///
/// Every flavor but one answers this from itself. A managed publication cannot:
/// its branch structure follows the shape its caller declared, so a `Data`
/// publication owns only its data branch while a `RowMutation` one owns the
/// branches a row mutation needs. Deriving it from the sealed publication facts
/// keeps the planner's check and the handle's reading the same source, instead
/// of a second connector flavor that would say the same thing twice.
///
/// A row-mutation publication is admitted for the union of the delete branches,
/// not for one of them: which delete branch it seals is the branch planner's
/// decision from the signed input, and the sealed session still refuses to
/// repeat a branch, so the union cannot admit two delete owners.
pub fn allowed_session_branches(
    flavor: IcebergWriteFlavor,
    publication_shape: Option<ConnectorManagedPublicationShape>,
) -> &'static [IcebergWriteBranch] {
    const ROW_MUTATION_BRANCHES: &[IcebergWriteBranch] = &[
        IcebergWriteBranch::Data,
        IcebergWriteBranch::PositionDelete,
        IcebergWriteBranch::DeletionVector,
    ];
    match publication_shape {
        Some(ConnectorManagedPublicationShape::RowMutation) => ROW_MUTATION_BRANCHES,
        _ => flavor.branches(),
    }
}

/// The exact input files one distributed-rewrite branch replaces.
///
/// A rewrite names its inputs at planning time: the frozen base snapshot says
/// which data files and which attached delete artifacts the new files supersede.
/// Freezing them here is what keeps the commit's replaced set a planning fact
/// instead of something recovered from whatever the writers happened to produce
/// — a writer that produced nothing for its group must still retire that
/// group's inputs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IcebergFrozenRewriteBranchInput {
    data_paths: BTreeSet<EntryIdentity>,
    delete_paths: BTreeSet<EntryIdentity>,
}

impl IcebergFrozenRewriteBranchInput {
    /// An empty input is admissible: a rewrite that found nothing to rewrite
    /// still seals one branch so its session can terminate. An empty *path* is
    /// not, because it would name no file while claiming to replace one.
    pub fn try_new(
        data_paths: BTreeSet<EntryIdentity>,
        delete_paths: BTreeSet<EntryIdentity>,
    ) -> Result<Self, ConnectorError> {
        for path in data_paths.iter().chain(&delete_paths) {
            path.validate()
                .map_err(|error| invalid(error.to_string()))?;
            validate_location("rewrite input path", path.path())?;
        }
        if data_paths
            .iter()
            .any(|entry| !matches!(entry, EntryIdentity::DataFile { .. }))
            || delete_paths
                .iter()
                .any(|entry| matches!(entry, EntryIdentity::DataFile { .. }))
            || data_paths.iter().any(|data| {
                delete_paths
                    .iter()
                    .any(|delete| data.path() == delete.path())
            })
        {
            return Err(invalid(
                "Iceberg rewrite branch input names one path as both data and delete",
            ));
        }
        Ok(Self {
            data_paths,
            delete_paths,
        })
    }

    pub const fn data_paths(&self) -> &BTreeSet<EntryIdentity> {
        &self.data_paths
    }

    pub const fn delete_paths(&self) -> &BTreeSet<EntryIdentity> {
        &self.delete_paths
    }

    pub fn is_empty(&self) -> bool {
        self.data_paths.is_empty() && self.delete_paths.is_empty()
    }
}

/// What an *empty* prepared write set means for one sealed session.
///
/// The decision stays inside the connector on purpose. A generic coordinator that
/// guessed from "there were no fragments" would have to invent a policy for a
/// publication that asked to abort, and would turn a rewrite with nothing to
/// rewrite into a failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergEmptyWriteDecision {
    /// Publish the empty write as a snapshot.
    Commit,
    /// Terminate the session with no external commit at all. The target ref
    /// keeps the head the session was frozen against.
    SkipExternalCommit,
}

impl IcebergWriteFlavor {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::RowMutationPositionDelete => "row-mutation-position-delete",
            Self::RowMutationDeletionVector => "row-mutation-deletion-vector",
            Self::StagedCreate => "staged-create",
            Self::ManagedPublication => "managed-publication",
            Self::DistributedRewrite => "distributed-rewrite",
            Self::EqualityDelete => "equality-delete",
        }
    }
}

/// The exact table generation one write session is frozen against.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergWriteTableFacts {
    pub(crate) credential_set: Option<novarocks_connector_types::CredentialSetId>,
    table_uuid: String,
    namespace: String,
    table_name: String,
    table_location: String,
    data_location: String,
    target_ref: String,
    base_snapshot_id: Option<i64>,
    base_sequence_number: i64,
    schema_id: i32,
    default_partition_spec_id: i32,
    format_version: u8,
}

impl IcebergWriteTableFacts {
    pub(crate) fn bind_request(
        &self,
        request: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> novarocks_connector_api::connector::ConnectorRequestContext {
        match self.credential_set {
            Some(id) => request.with_credential_set_id(id),
            None => request,
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "This public constructor preserves the frozen write-fact field contract without changing its callers."
    )]
    pub fn try_new(
        table_uuid: String,
        namespace: String,
        table_name: String,
        table_location: String,
        data_location: String,
        target_ref: String,
        base_snapshot_id: Option<i64>,
        base_sequence_number: i64,
        schema_id: i32,
        default_partition_spec_id: i32,
        format_version: u8,
    ) -> Result<Self, ConnectorError> {
        if table_uuid.is_empty() {
            return Err(invalid("Iceberg write session requires a table UUID"));
        }
        if namespace.is_empty() || table_name.is_empty() {
            return Err(invalid(
                "Iceberg write session requires a namespace and a table name",
            ));
        }
        if target_ref.is_empty() || target_ref.chars().any(char::is_control) {
            return Err(invalid(
                "Iceberg write session target ref must be non-empty and control-free",
            ));
        }
        validate_location("table location", &table_location)?;
        validate_location("data location", &data_location)?;
        if base_sequence_number < 0 {
            return Err(invalid(
                "Iceberg write session base sequence number must not be negative",
            ));
        }
        if !(1..=3).contains(&format_version) {
            return Err(invalid(
                "Iceberg write session format version must be 1, 2, or 3",
            ));
        }
        Ok(Self {
            credential_set: None,
            table_uuid,
            namespace,
            table_name,
            table_location,
            data_location,
            target_ref,
            base_snapshot_id,
            base_sequence_number,
            schema_id,
            default_partition_spec_id,
            format_version,
        })
    }

    pub fn table_uuid(&self) -> &str {
        &self.table_uuid
    }
    pub fn namespace(&self) -> &str {
        &self.namespace
    }
    pub fn table_name(&self) -> &str {
        &self.table_name
    }
    pub fn table_location(&self) -> &str {
        &self.table_location
    }
    pub fn data_location(&self) -> &str {
        &self.data_location
    }
    pub fn target_ref(&self) -> &str {
        &self.target_ref
    }
    pub const fn base_snapshot_id(&self) -> Option<i64> {
        self.base_snapshot_id
    }
    pub const fn base_sequence_number(&self) -> i64 {
        self.base_sequence_number
    }
    pub const fn schema_id(&self) -> i32 {
        self.schema_id
    }
    pub const fn default_partition_spec_id(&self) -> i32 {
        self.default_partition_spec_id
    }
    pub const fn format_version(&self) -> u8 {
        self.format_version
    }
}

/// An immutable metadata object and the snapshot interpretation fixed at begin.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergMutationReadRecipe {
    metadata_location: String,
    metadata_identity: String,
    snapshot: Option<IcebergMutationSnapshot>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergMutationSnapshot {
    manifest_list: String,
    schema_id: i32,
}

impl IcebergMutationSnapshot {
    pub fn try_new(manifest_list: String, schema_id: i32) -> Result<Self, ConnectorError> {
        validate_location("mutation manifest list", &manifest_list)?;
        if schema_id < 0 {
            return Err(invalid(
                "Iceberg mutation snapshot schema ID must be nonnegative",
            ));
        }
        Ok(Self {
            manifest_list,
            schema_id,
        })
    }

    pub fn manifest_list(&self) -> &str {
        &self.manifest_list
    }

    pub const fn schema_id(&self) -> i32 {
        self.schema_id
    }
}

impl IcebergMutationReadRecipe {
    pub fn try_new(
        facts: &IcebergWriteTableFacts,
        metadata_location: String,
        metadata_identity: String,
        snapshot: Option<IcebergMutationSnapshot>,
    ) -> Result<Self, ConnectorError> {
        validate_location("mutation metadata location", &metadata_location)?;
        let canonical_digest = metadata_identity
            .strip_prefix("sha256:")
            .is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            });
        if !canonical_digest || snapshot.is_some() != facts.base_snapshot_id().is_some() {
            return Err(invalid(
                "Iceberg mutation recipe differs from its pinned write endpoint",
            ));
        }
        Ok(Self {
            metadata_location,
            metadata_identity,
            snapshot,
        })
    }

    pub fn metadata_location(&self) -> &str {
        &self.metadata_location
    }

    pub fn metadata_identity(&self) -> &str {
        &self.metadata_identity
    }

    pub const fn snapshot(&self) -> Option<&IcebergMutationSnapshot> {
        self.snapshot.as_ref()
    }

    /// The caller reads this exact object through its original scoped binding.
    pub fn validate_loaded(
        &self,
        facts: &IcebergWriteTableFacts,
        metadata: &crate::iceberg::spec::TableMetadata,
    ) -> Result<(), ConnectorError> {
        let identity = crate::read_snapshot::metadata_identity(metadata).map_err(corrupt)?;
        let actual = metadata
            .refs()
            .get(facts.target_ref())
            .map(|reference| {
                metadata
                    .snapshot_by_id(reference.snapshot_id)
                    .ok_or_else(|| corrupt("Iceberg mutation ref names a missing snapshot"))
            })
            .transpose()?;
        if identity != self.metadata_identity
            || metadata.uuid().to_string() != facts.table_uuid()
            || metadata.location() != facts.table_location()
            || metadata.current_schema_id() != facts.schema_id()
            || metadata.default_partition_spec_id() != facts.default_partition_spec_id()
            || actual.map(|snapshot| snapshot.snapshot_id()) != facts.base_snapshot_id()
            || actual.map_or(0, |snapshot| snapshot.sequence_number())
                != facts.base_sequence_number()
        {
            return Err(corrupt(
                "Iceberg mutation metadata differs from the fixed write endpoint",
            ));
        }
        if let (Some(expected), Some(actual)) = (&self.snapshot, actual) {
            let schema = actual
                .schema(metadata)
                .map_err(|error| corrupt(error.to_string()))?;
            if expected.manifest_list() != actual.manifest_list()
                || expected.schema_id() != schema.schema_id()
            {
                return Err(corrupt(
                    "Iceberg mutation snapshot differs from its fixed list or schema",
                ));
            }
        }
        Ok(())
    }
}

/// Physical output settings frozen for one logical writer.
#[derive(Clone, Debug)]
pub struct IcebergWriterOutput {
    file_format: IcebergFileFormat,
    compression: Compression,
    parquet_row_group_size_bytes: u64,
    target_file_size_bytes: u64,
    max_partitions_per_writer: u32,
}

impl IcebergWriterOutput {
    pub fn try_new(
        file_format: IcebergFileFormat,
        compression: Compression,
        parquet_row_group_size_bytes: u64,
        target_file_size_bytes: u64,
        max_partitions_per_writer: u32,
    ) -> Result<Self, ConnectorError> {
        if file_format == IcebergFileFormat::Unknown {
            return Err(invalid(
                "Iceberg writer output requires an exact file format",
            ));
        }
        if parquet_row_group_size_bytes == 0 {
            return Err(invalid("Iceberg Parquet row group size must be positive"));
        }
        if target_file_size_bytes == 0 {
            return Err(invalid("Iceberg target file size must be positive"));
        }
        if max_partitions_per_writer == 0 {
            return Err(invalid("Iceberg maximum open partitions must be positive"));
        }
        Ok(Self {
            file_format,
            compression,
            parquet_row_group_size_bytes,
            target_file_size_bytes,
            max_partitions_per_writer,
        })
    }

    #[cfg(test)]
    pub(crate) fn for_test(file_format: IcebergFileFormat, compression: Compression) -> Self {
        Self::try_new(
            file_format,
            compression,
            crate::commit::data_writer::DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES,
            crate::catalog_config::DEFAULT_TARGET_FILE_SIZE_BYTES,
            crate::catalog_config::DEFAULT_MAX_PARTITIONS_PER_WRITER,
        )
        .expect("positive test writer output settings")
    }

    pub const fn file_format(&self) -> IcebergFileFormat {
        self.file_format
    }
    pub const fn compression(&self) -> Compression {
        self.compression
    }
    pub const fn parquet_row_group_size_bytes(&self) -> u64 {
        self.parquet_row_group_size_bytes
    }
    pub const fn target_file_size_bytes(&self) -> u64 {
        self.target_file_size_bytes
    }
    pub const fn max_partitions_per_writer(&self) -> u32 {
        self.max_partitions_per_writer
    }
}

/// Complete connector schema JSON; its allocation retains the original scoped holder.
#[derive(Clone, Debug)]
pub(crate) enum IcebergDataSchema {
    Owned(String),
    Shared(Arc<IcebergSharedTargetSchemaBacking>),
}
#[derive(Debug)]
pub(crate) struct IcebergSharedTargetSchemaBacking {
    schema: String,
    _original: novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
}
impl IcebergSharedTargetSchemaBacking {
    pub(crate) fn from_checked(
        schema: String,
        original: novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
    ) -> Arc<Self> {
        Arc::new(Self {
            schema,
            _original: original,
        })
    }
}
impl IcebergDataSchema {
    pub(crate) fn schema(&self) -> &str {
        match self {
            Self::Owned(schema) => schema,
            Self::Shared(owner) => &owner.schema,
        }
    }
}

/// Canonical private identity of the actual DATA input. Flavor-only delete
/// identities are excluded; reserved row-lineage data fields remain included.
/// This is not an identity of the independent raw Field attribute namespace.
/// No alternate semantic table or inferred nominal domain is constructed.
pub(crate) fn data_write_input_identity_observed<E>(
    input: &novarocks_connector_types::ConnectorWriteInputShape,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<[u8; 32], E> {
    use novarocks_connector_types::{ConnectorWriteFieldBinding, ConnectorWriteInputShape};
    use sha2::{Digest, Sha256};
    let (data, identities): (&[ConnectorWriteFieldBinding], &[ConnectorWriteFieldBinding]) =
        match input {
            ConnectorWriteInputShape::Data { fields } => (fields, &[]),
            ConnectorWriteInputShape::RowLineage {
                data_fields,
                row_identity_fields,
            } => (data_fields, row_identity_fields),
            ConnectorWriteInputShape::PositionDelete {
                partition_source_fields,
                ..
            }
            | ConnectorWriteInputShape::DeletionVector {
                partition_source_fields,
                ..
            } => (partition_source_fields, &[]),
            ConnectorWriteInputShape::EqualityDelete { .. } => (&[], &[]),
        };
    let is_lineage = |field: &&ConnectorWriteFieldBinding| {
        field
            .field()
            .name()
            .eq_ignore_ascii_case(crate::row_lineage_synth::ICEBERG_ROW_ID_COL)
            || field
                .field()
                .name()
                .eq_ignore_ascii_case(crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL)
    };
    let mut hasher = Sha256::new();
    hasher.update(b"novarocks.iceberg.data-write-input-identity.v1\0");
    let mut count = data.len();
    for field in identities {
        observe()?;
        if is_lineage(&field) {
            count += 1;
        }
    }
    hasher.update((count as u64).to_be_bytes());
    for (ordinal, field) in data
        .iter()
        .chain(identities.iter().filter(is_lineage))
        .enumerate()
    {
        observe()?;
        hasher.update((ordinal as u64).to_be_bytes());
        hasher.update(field.token().to_bytes());
        let name = field.field().name().as_bytes();
        hasher.update((name.len() as u64).to_be_bytes());
        for bytes in name.chunks(1024) {
            observe()?;
            hasher.update(bytes);
        }
        novarocks_connector_types::write_input_projection_identity_observed(
            field.execution_type(),
            field.storage_type(),
            |bytes| {
                for chunk in bytes.chunks(1024) {
                    observe()?;
                    hasher.update(chunk);
                }
                Ok::<(), E>(())
            },
        )?;
    }
    observe()?;
    Ok(hasher.finalize().into())
}

pub(crate) fn data_write_input_identity(
    input: &novarocks_connector_types::ConnectorWriteInputShape,
) -> Result<[u8; 32], ConnectorError> {
    data_write_input_identity_observed(input, || Ok(()))
}

/// Complete frozen target schema and partition facts for the data branch.
#[derive(Clone, Debug)]
pub struct IcebergDataBranchRecipe {
    target_schema: Option<IcebergDataSchema>,
    write_input_identity: Option<[u8; 32]>,
    partition_source_column_names: Vec<String>,
    partition_column_names: Vec<String>,
    transform_exprs: Vec<String>,
    aggregate_state_sort_fields: Vec<i32>,
    pub(crate) layout: Arc<crate::commit::file_layout::FileLayout>,
    /// Descriptive only. Input lineage columns select the reserved definitions.
    row_lineage: bool,
    _source_retention: Option<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>,
}
impl IcebergDataBranchRecipe {
    pub fn try_new(
        target_schema: Option<String>,
        partition_source_column_names: Vec<String>,
        partition_column_names: Vec<String>,
        transform_exprs: Vec<String>,
        row_lineage: bool,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_schema_backing(
            target_schema.map(IcebergDataSchema::Owned),
            partition_source_column_names,
            partition_column_names,
            transform_exprs,
            row_lineage,
        )
    }
    pub(crate) fn try_new_shared(
        target_schema: Arc<IcebergSharedTargetSchemaBacking>,
        partition_source_column_names: Vec<String>,
        partition_column_names: Vec<String>,
        transform_exprs: Vec<String>,
        row_lineage: bool,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_schema_backing(
            Some(IcebergDataSchema::Shared(target_schema)),
            partition_source_column_names,
            partition_column_names,
            transform_exprs,
            row_lineage,
        )
    }
    fn try_new_schema_backing(
        target_schema: Option<IcebergDataSchema>,
        partition_source_column_names: Vec<String>,
        partition_column_names: Vec<String>,
        transform_exprs: Vec<String>,
        row_lineage: bool,
    ) -> Result<Self, ConnectorError> {
        if partition_source_column_names.len() != partition_column_names.len()
            || partition_column_names.len() != transform_exprs.len()
        {
            return Err(invalid(
                "Iceberg data writer partition sources, names, and transforms must be parallel",
            ));
        }
        for transform in &transform_exprs {
            validate_location("partition transform", transform)?;
        }
        let unique = partition_column_names.iter().collect::<BTreeSet<_>>();
        if unique.len() != partition_column_names.len() {
            return Err(invalid(
                "Iceberg data writer repeats a partition column name",
            ));
        }
        let original = match &target_schema {
            Some(IcebergDataSchema::Shared(owner)) => Some(owner._original.clone()),
            _ => None,
        };
        Ok(Self {
            write_input_identity: None,
            target_schema,
            partition_source_column_names,
            partition_column_names,
            transform_exprs,
            aggregate_state_sort_fields: Vec::new(),
            layout: Default::default(),
            row_lineage,
            _source_retention: original,
        })
    }
    /// The private seal covers ordered field tokens/names and complete W/T.
    /// Raw Field attributes retain their independent original-schema authors.
    pub fn with_write_input_identity(mut self, identity: [u8; 32]) -> Self {
        self.write_input_identity = Some(identity);
        self
    }
    pub fn write_input_identity(&self) -> Option<&[u8; 32]> {
        self.write_input_identity.as_ref()
    }
    pub fn target_schema_json(&self) -> Option<&str> {
        self.target_schema.as_ref().map(IcebergDataSchema::schema)
    }
    pub fn partition_source_column_names(&self) -> &[String] {
        &self.partition_source_column_names
    }
    pub fn partition_column_names(&self) -> &[String] {
        &self.partition_column_names
    }
    pub fn transform_exprs(&self) -> &[String] {
        &self.transform_exprs
    }
    pub(crate) fn with_layout(mut self, layout: crate::commit::file_layout::FileLayout) -> Self {
        self.layout = Arc::new(layout);
        self
    }

    pub(crate) fn with_aggregate_state_sort_fields(
        mut self,
        fields: Vec<i32>,
    ) -> Result<Self, ConnectorError> {
        let unique = fields.iter().collect::<BTreeSet<_>>();
        if unique.len() != fields.len() || fields.iter().any(|field| *field <= 0) {
            return Err(invalid(
                "Iceberg aggregate state sort field ids are invalid",
            ));
        }
        self.aggregate_state_sort_fields = fields;
        Ok(self)
    }
    pub(crate) fn aggregate_state_sort_fields(&self) -> &[i32] {
        &self.aggregate_state_sort_fields
    }
    pub const fn row_lineage(&self) -> bool {
        self.row_lineage
    }
}

/// One logical write recipe, copied to every physical writer placement.
///
#[derive(Clone, Debug)]
pub struct IcebergWriterHandle {
    branch: IcebergWriteBranch,
    table: IcebergWriteTableFacts,
    output: IcebergWriterOutput,
    data: Option<IcebergDataBranchRecipe>,
    mutation_read: Option<IcebergMutationReadRecipe>,
    position_group: Option<ConnectorMutationContributionGroupId>,
    creation_scope: Option<IcebergCreationScope>,
    equality: Option<IcebergEqualityDeleteRecipe>,
}

impl IcebergWriterHandle {
    /// Build the data branch's recipe.
    pub fn try_new_data(
        table: IcebergWriteTableFacts,
        output: IcebergWriterOutput,
        data: IcebergDataBranchRecipe,
    ) -> Result<Self, ConnectorError> {
        if output.file_format() != IcebergFileFormat::Parquet {
            return Err(invalid("Iceberg data writer must produce Parquet"));
        }
        if data.write_input_identity().is_none() {
            return Err(invalid(
                "Iceberg data writer requires its complete write input identity",
            ));
        }
        Ok(Self {
            branch: IcebergWriteBranch::Data,
            table,
            output,
            data: Some(data),
            mutation_read: None,
            position_group: None,
            creation_scope: None,
            equality: None,
        })
    }

    /// Build the equality-delete branch's recipe.
    ///
    /// It freezes no old-delete reference and needs no base snapshot: the file
    /// it writes names no data file and supersedes no existing artifact, so
    /// there is nothing for it to merge.
    pub fn try_new_equality_delete(
        table: IcebergWriteTableFacts,
        output: IcebergWriterOutput,
        equality: IcebergEqualityDeleteRecipe,
    ) -> Result<Self, ConnectorError> {
        if output.file_format() != IcebergFileFormat::Parquet {
            return Err(invalid(
                "Iceberg equality-delete writer must produce Parquet",
            ));
        }
        Ok(Self {
            branch: IcebergWriteBranch::EqualityDelete,
            table,
            output,
            data: None,
            mutation_read: None,
            position_group: None,
            creation_scope: None,
            equality: Some(equality),
        })
    }

    /// Build the format-specific position writer recipe.
    pub fn try_new_delete(
        branch: IcebergWriteBranch,
        table: IcebergWriteTableFacts,
        output: IcebergWriterOutput,
    ) -> Result<Self, ConnectorError> {
        let expected_format = match branch {
            IcebergWriteBranch::PositionDelete => IcebergFileFormat::Parquet,
            IcebergWriteBranch::DeletionVector => IcebergFileFormat::Puffin,
            IcebergWriteBranch::Data | IcebergWriteBranch::EqualityDelete => {
                return Err(invalid(format!(
                    "Iceberg {} branch cannot be built as a position-delete branch",
                    branch.as_str()
                )));
            }
        };
        if output.file_format() != expected_format {
            return Err(invalid(format!(
                "Iceberg {} branch must produce {expected_format:?}",
                branch.as_str()
            )));
        }
        Ok(Self {
            branch,
            table,
            output,
            data: None,
            mutation_read: None,
            position_group: None,
            creation_scope: None,
            equality: None,
        })
    }

    pub const fn branch(&self) -> IcebergWriteBranch {
        self.branch
    }
    pub const fn table(&self) -> &IcebergWriteTableFacts {
        &self.table
    }
    pub const fn output(&self) -> &IcebergWriterOutput {
        &self.output
    }
    pub fn data(&self) -> Option<&IcebergDataBranchRecipe> {
        self.data.as_ref()
    }

    /// The match key an equality-delete branch writes its file on, present
    /// exactly on that branch.
    pub const fn equality(&self) -> Option<&IcebergEqualityDeleteRecipe> {
        self.equality.as_ref()
    }

    pub fn try_with_mutation_read(
        mut self,
        recipe: IcebergMutationReadRecipe,
        group: Option<ConnectorMutationContributionGroupId>,
    ) -> Result<Self, ConnectorError> {
        let valid_branch = match self.branch {
            IcebergWriteBranch::PositionDelete => group.is_none(),
            IcebergWriteBranch::DeletionVector => group.is_some_and(|id| id.to_bytes() != [0; 32]),
            _ => false,
        };
        if !valid_branch
            || self.mutation_read.is_some()
            || recipe.snapshot().is_some() != self.table.base_snapshot_id().is_some()
        {
            return Err(invalid(
                "Iceberg fixed mutation input conflicts with the writer recipe",
            ));
        }
        self.mutation_read = Some(recipe);
        self.position_group = group;
        Ok(self)
    }

    pub const fn position_group(&self) -> Option<ConnectorMutationContributionGroupId> {
        self.position_group
    }

    pub fn with_creation_scope(mut self, scope: IcebergCreationScope) -> Self {
        self.creation_scope = Some(scope);
        self
    }

    pub const fn creation_scope(&self) -> Option<IcebergCreationScope> {
        self.creation_scope
    }

    pub const fn mutation_read(&self) -> Option<&IcebergMutationReadRecipe> {
        self.mutation_read.as_ref()
    }
}
/// A partition, as one staged artifact reports it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergArtifactPartition {
    pub(super) partition_path: String,
    pub(super) null_fingerprint: String,
    pub(super) partition_spec_id: i32,
    pub(super) descriptor: IcebergPartitionDescriptor,
}

impl IcebergArtifactPartition {
    pub fn try_new(
        partition_path: String,
        null_fingerprint: String,
        partition_spec_id: i32,
        descriptor: IcebergPartitionDescriptor,
    ) -> Result<Self, ConnectorError> {
        if partition_spec_id < 0 {
            return Err(invalid(
                "Iceberg artifact partition spec id must not be negative",
            ));
        }
        if partition_path.contains('\0') || null_fingerprint.contains('\0') {
            return Err(invalid(
                "Iceberg artifact partition path contains a NUL byte",
            ));
        }
        for (index, value) in descriptor.values.iter().enumerate() {
            match (value.is_null, value.datum_bytes.as_ref()) {
                (true, Some(_)) => {
                    return Err(corrupt(format!(
                        "Iceberg partition descriptor value {index} is null but carries a payload"
                    )));
                }
                (false, None) => {
                    return Err(corrupt(format!(
                        "Iceberg partition descriptor value {index} is non-null but has no payload"
                    )));
                }
                _ => {}
            }
        }
        Ok(Self {
            partition_path,
            null_fingerprint,
            partition_spec_id,
            descriptor,
        })
    }

    pub fn partition_path(&self) -> &str {
        &self.partition_path
    }
    pub fn null_fingerprint(&self) -> &str {
        &self.null_fingerprint
    }
    pub const fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }
    pub const fn descriptor(&self) -> &IcebergPartitionDescriptor {
        &self.descriptor
    }
}

/// The physical metrics one staged artifact reports.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IcebergArtifactMetrics {
    pub(super) record_count: u64,
    pub(super) file_size_in_bytes: u64,
    pub(super) split_offsets: Vec<i64>,
    pub(super) column_stats: Option<IcebergColumnStats>,
}

impl IcebergArtifactMetrics {
    pub fn try_new(
        record_count: u64,
        file_size_in_bytes: u64,
        split_offsets: Vec<i64>,
        column_stats: Option<IcebergColumnStats>,
    ) -> Result<Self, ConnectorError> {
        if file_size_in_bytes == 0 {
            return Err(invalid(
                "Iceberg staged artifact must report a positive file size",
            ));
        }
        i64::try_from(record_count)
            .map_err(|_| invalid("Iceberg staged artifact record count overflows i64"))?;
        let size = i64::try_from(file_size_in_bytes)
            .map_err(|_| invalid("Iceberg staged artifact file size overflows i64"))?;
        let mut previous: Option<i64> = None;
        for offset in &split_offsets {
            if *offset < 0 || *offset >= size {
                return Err(invalid(
                    "Iceberg staged artifact split offset falls outside the file",
                ));
            }
            if previous.is_some_and(|last| *offset <= last) {
                return Err(invalid(
                    "Iceberg staged artifact split offsets must strictly ascend",
                ));
            }
            previous = Some(*offset);
        }
        if let Some(stats) = &column_stats {
            for counts in [
                &stats.column_sizes,
                &stats.value_counts,
                &stats.null_value_counts,
                &stats.nan_value_counts,
            ] {
                if counts.values().any(|value| *value < 0) {
                    return Err(corrupt(
                        "Iceberg staged artifact column statistic count is negative",
                    ));
                }
            }
        }
        Ok(Self {
            record_count,
            file_size_in_bytes,
            split_offsets,
            column_stats,
        })
    }

    pub const fn record_count(&self) -> u64 {
        self.record_count
    }
    pub const fn file_size_in_bytes(&self) -> u64 {
        self.file_size_in_bytes
    }
    pub fn split_offsets(&self) -> &[i64] {
        &self.split_offsets
    }
    pub fn column_stats(&self) -> Option<&IcebergColumnStats> {
        self.column_stats.as_ref()
    }
}

/// The bounded byte range one Puffin blob occupies inside its file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergContentRange {
    offset: i64,
    size_in_bytes: i64,
}

impl IcebergContentRange {
    pub fn try_new(offset: i64, size_in_bytes: i64) -> Result<Self, ConnectorError> {
        if offset < 0 {
            return Err(invalid("Iceberg content range offset must not be negative"));
        }
        if size_in_bytes <= 0 {
            return Err(invalid("Iceberg content range size must be positive"));
        }
        offset
            .checked_add(size_in_bytes)
            .ok_or_else(|| invalid("Iceberg content range end overflows i64"))?;
        Ok(Self {
            offset,
            size_in_bytes,
        })
    }

    pub const fn offset(&self) -> i64 {
        self.offset
    }
    pub const fn size_in_bytes(&self) -> i64 {
        self.size_in_bytes
    }
    pub const fn end(&self) -> i64 {
        self.offset + self.size_in_bytes
    }
}

/// One written data file.
#[derive(Clone, Debug)]
pub struct IcebergDataFileArtifact {
    pub(super) path: String,
    pub(super) file_format: IcebergFileFormat,
    pub(super) partition: IcebergArtifactPartition,
    pub(super) metrics: IcebergArtifactMetrics,
    pub(super) first_row_id: Option<i64>,
    pub(super) sort_order_id: i32,
}

impl IcebergDataFileArtifact {
    pub(super) fn with_sort_order(mut self, id: i32) -> Self {
        self.sort_order_id = id;
        self
    }
    pub fn try_new(
        path: String,
        file_format: IcebergFileFormat,
        partition: IcebergArtifactPartition,
        metrics: IcebergArtifactMetrics,
        first_row_id: Option<i64>,
    ) -> Result<Self, ConnectorError> {
        validate_location("staged data file", &path)?;
        if file_format != IcebergFileFormat::Parquet {
            return Err(invalid("Iceberg staged data file must be Parquet"));
        }
        if let Some(first_row_id) = first_row_id
            && first_row_id < 0
        {
            return Err(invalid(
                "Iceberg staged data file row lineage must not be negative",
            ));
        }
        Ok(Self {
            path,
            file_format,
            partition,
            metrics,
            first_row_id,
            sort_order_id: 0,
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    pub const fn file_format(&self) -> IcebergFileFormat {
        self.file_format
    }
    pub const fn partition(&self) -> &IcebergArtifactPartition {
        &self.partition
    }
    pub const fn metrics(&self) -> &IcebergArtifactMetrics {
        &self.metrics
    }
    pub const fn first_row_id(&self) -> Option<i64> {
        self.first_row_id
    }
}

/// One written Parquet position-delete file.
#[derive(Clone, Debug)]
pub struct IcebergPositionDeleteFileArtifact {
    pub(super) path: String,
    pub(super) partition: IcebergArtifactPartition,
    pub(super) metrics: IcebergArtifactMetrics,
    pub(super) referenced_data_file: String,
    pub(super) merged_old_references: Vec<EntryIdentity>,
}

impl IcebergPositionDeleteFileArtifact {
    pub fn try_new(
        path: String,
        partition: IcebergArtifactPartition,
        metrics: IcebergArtifactMetrics,
        referenced_data_file: String,
        merged_old_references: Vec<EntryIdentity>,
    ) -> Result<Self, ConnectorError> {
        validate_location("staged position-delete file", &path)?;
        validate_location("referenced data file", &referenced_data_file)?;
        if metrics.record_count() == 0 {
            return Err(invalid(
                "Iceberg staged position-delete file must delete at least one row",
            ));
        }
        validate_merged_references(&merged_old_references)?;
        Ok(Self {
            path,
            partition,
            metrics,
            referenced_data_file,
            merged_old_references,
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    pub const fn partition(&self) -> &IcebergArtifactPartition {
        &self.partition
    }
    pub const fn metrics(&self) -> &IcebergArtifactMetrics {
        &self.metrics
    }
    pub fn referenced_data_file(&self) -> &str {
        &self.referenced_data_file
    }
    /// The exact old artifacts this file superseded, in sorted order.
    pub fn merged_old_references(&self) -> &[EntryIdentity] {
        &self.merged_old_references
    }
}

/// One column an equality-delete file matches rows on.
///
/// The name and field identity of one equality key; types belong to field_schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergEqualityDeleteColumnFacts {
    name: String,
    field_id: i32,
}
impl IcebergEqualityDeleteColumnFacts {
    pub fn try_new(name: String, field_id: i32) -> Result<Self, ConnectorError> {
        if name.is_empty() {
            return Err(invalid("Iceberg equality-delete column requires a name"));
        }
        if field_id < 0 {
            return Err(invalid(format!(
                "Iceberg equality-delete column `{name}` requires a nonnegative field id"
            )));
        }
        Ok(Self { name, field_id })
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub const fn field_id(&self) -> i32 {
        self.field_id
    }
}

/// Complete connector schema projection in equality-key input order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergEqualityDeleteRecipe {
    columns: Vec<IcebergEqualityDeleteColumnFacts>,
    field_schema_json: String,
}
impl IcebergEqualityDeleteRecipe {
    pub fn try_new(
        columns: Vec<IcebergEqualityDeleteColumnFacts>,
        field_schema_json: String,
    ) -> Result<Self, ConnectorError> {
        if columns.is_empty() {
            return Err(invalid(
                "Iceberg equality delete matches on at least one column",
            ));
        }
        let mut seen = BTreeSet::new();
        for column in &columns {
            if !seen.insert(column.field_id()) {
                return Err(invalid(format!(
                    "Iceberg equality-delete columns repeat field id {}",
                    column.field_id()
                )));
            }
        }
        Ok(Self {
            columns,
            field_schema_json,
        })
    }
    pub fn columns(&self) -> &[IcebergEqualityDeleteColumnFacts] {
        &self.columns
    }
    pub fn field_schema_json(&self) -> &str {
        &self.field_schema_json
    }
    pub fn field_ids(&self) -> Vec<i32> {
        self.columns
            .iter()
            .map(IcebergEqualityDeleteColumnFacts::field_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

/// One written Parquet equality-delete file.
///
/// It names no data file: Iceberg applies an equality delete to every row whose
/// equality-column values match, across the data files the delete's sequence
/// number covers. That is also why it supersedes nothing and merges nothing.
#[derive(Clone, Debug)]
pub struct IcebergEqualityDeleteFileArtifact {
    pub(super) path: String,
    pub(super) partition: IcebergArtifactPartition,
    pub(super) metrics: IcebergArtifactMetrics,
    pub(super) equality_field_ids: Vec<i32>,
}

impl IcebergEqualityDeleteFileArtifact {
    pub fn try_new(
        path: String,
        partition: IcebergArtifactPartition,
        metrics: IcebergArtifactMetrics,
        equality_field_ids: Vec<i32>,
    ) -> Result<Self, ConnectorError> {
        validate_location("staged equality-delete file", &path)?;
        if metrics.record_count() == 0 {
            return Err(invalid(
                "Iceberg staged equality-delete file must carry at least one match row",
            ));
        }
        if equality_field_ids.is_empty() {
            return Err(invalid(
                "Iceberg staged equality-delete file matches on at least one field id",
            ));
        }
        // Iceberg reads these back as a set, so a duplicate is meaningless and
        // an unstable order would make the same file look different on replay.
        let mut previous: Option<i32> = None;
        for field_id in &equality_field_ids {
            if *field_id < 0 {
                return Err(invalid(
                    "Iceberg staged equality-delete field id must be nonnegative",
                ));
            }
            if previous.is_some_and(|previous| previous >= *field_id) {
                return Err(invalid(
                    "Iceberg staged equality-delete field ids must be sorted and unique",
                ));
            }
            previous = Some(*field_id);
        }
        Ok(Self {
            path,
            partition,
            metrics,
            equality_field_ids,
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    pub const fn partition(&self) -> &IcebergArtifactPartition {
        &self.partition
    }
    pub const fn metrics(&self) -> &IcebergArtifactMetrics {
        &self.metrics
    }
    pub fn equality_field_ids(&self) -> &[i32] {
        &self.equality_field_ids
    }
}

/// One written Puffin deletion vector.
#[derive(Clone, Debug)]
pub struct IcebergDeletionVectorArtifact {
    pub(super) path: String,
    pub(super) partition: IcebergArtifactPartition,
    pub(super) metrics: IcebergArtifactMetrics,
    pub(super) referenced_data_file: String,
    pub(super) content_range: IcebergContentRange,
    pub(super) cardinality: u64,
    pub(super) merged_old_references: Vec<EntryIdentity>,
}

impl IcebergDeletionVectorArtifact {
    pub fn try_new(
        path: String,
        partition: IcebergArtifactPartition,
        metrics: IcebergArtifactMetrics,
        referenced_data_file: String,
        content_range: IcebergContentRange,
        cardinality: u64,
        merged_old_references: Vec<EntryIdentity>,
    ) -> Result<Self, ConnectorError> {
        validate_location("staged deletion vector", &path)?;
        validate_location("referenced data file", &referenced_data_file)?;
        if cardinality == 0 {
            return Err(invalid(
                "Iceberg staged deletion vector must delete at least one row",
            ));
        }
        if cardinality != metrics.record_count() {
            return Err(corrupt(
                "Iceberg staged deletion vector cardinality differs from its record count",
            ));
        }
        let size = i64::try_from(metrics.file_size_in_bytes())
            .map_err(|_| invalid("Iceberg staged deletion vector file size overflows i64"))?;
        if content_range.end() > size {
            return Err(corrupt(
                "Iceberg staged deletion vector blob range extends past its Puffin file",
            ));
        }
        validate_merged_references(&merged_old_references)?;
        Ok(Self {
            path,
            partition,
            metrics,
            referenced_data_file,
            content_range,
            cardinality,
            merged_old_references,
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    pub const fn partition(&self) -> &IcebergArtifactPartition {
        &self.partition
    }
    pub const fn metrics(&self) -> &IcebergArtifactMetrics {
        &self.metrics
    }
    pub fn referenced_data_file(&self) -> &str {
        &self.referenced_data_file
    }
    pub const fn content_range(&self) -> IcebergContentRange {
        self.content_range
    }
    pub const fn cardinality(&self) -> u64 {
        self.cardinality
    }
    pub fn merged_old_references(&self) -> &[EntryIdentity] {
        &self.merged_old_references
    }
}

fn validate_merged_references(references: &[EntryIdentity]) -> Result<(), ConnectorError> {
    let mut previous: Option<&EntryIdentity> = None;
    for reference in references {
        reference
            .validate()
            .map_err(|error| corrupt(error.to_string()))?;
        validate_location("merged old delete reference", reference.path())?;
        if matches!(reference, EntryIdentity::DataFile { .. }) {
            return Err(corrupt(
                "Merged old-delete reference must identify a delete entry",
            ));
        }
        if previous.is_some_and(|last| last >= reference) {
            return Err(corrupt(
                "Iceberg merged old-delete references must be sorted and unique",
            ));
        }
        previous = Some(reference);
    }
    Ok(())
}

/// A live data entry identified by its immutable list and physical ordinals.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergDeleteTargetLocator {
    pub(super) manifest_list: String,
    pub(super) manifest_path: String,
    manifest_ordinal: u64,
    entry_ordinal: u64,
    snapshot_id: i64,
    pub(super) data_file_path: String,
    record_count: u64,
}

impl IcebergDeleteTargetLocator {
    pub fn try_new(
        manifest_list: String,
        manifest_path: String,
        manifest_ordinal: u64,
        entry_ordinal: u64,
        snapshot_id: i64,
        data_file_path: String,
        record_count: u64,
    ) -> Result<Self, ConnectorError> {
        validate_location("target manifest list", &manifest_list)?;
        validate_location("target manifest", &manifest_path)?;
        validate_location("target data file", &data_file_path)?;
        if record_count == 0 {
            return Err(invalid("Iceberg delete target must contain physical rows"));
        }
        Ok(Self {
            manifest_list,
            manifest_path,
            manifest_ordinal,
            entry_ordinal,
            snapshot_id,
            data_file_path,
            record_count,
        })
    }

    pub fn manifest_list(&self) -> &str {
        &self.manifest_list
    }

    pub fn manifest_path(&self) -> &str {
        &self.manifest_path
    }

    pub const fn manifest_ordinal(&self) -> u64 {
        self.manifest_ordinal
    }

    pub const fn entry_ordinal(&self) -> u64 {
        self.entry_ordinal
    }

    pub const fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }

    pub const fn record_count(&self) -> u64 {
        self.record_count
    }
}

/// Original position effect. Only its artifact, when present, names a new object.
#[derive(Clone, Debug)]
pub struct IcebergFinalDeleteEffect {
    pub(super) target: IcebergDeleteTargetLocator,
    pub(super) newly_deleted_rows: std::num::NonZeroU64,
    pub(super) kind: IcebergFinalDeleteKind,
}

#[derive(Clone, Debug)]
pub enum IcebergFinalDeleteKind {
    RemoveDataFile {
        partition: IcebergArtifactPartition,
        old_exclusive_deletes: Box<[EntryIdentity]>,
    },
    ReplacePositions(Box<IcebergDeletionVectorArtifact>),
}

impl IcebergFinalDeleteEffect {
    pub fn try_new(
        target: IcebergDeleteTargetLocator,
        newly_deleted_rows: u64,
        kind: IcebergFinalDeleteKind,
    ) -> Result<Self, ConnectorError> {
        let newly_deleted_rows = std::num::NonZeroU64::new(newly_deleted_rows)
            .filter(|rows| rows.get() <= target.record_count())
            .ok_or_else(|| {
                invalid("Iceberg new visible positions exceed the target row domain or are empty")
            })?;
        match &kind {
            IcebergFinalDeleteKind::RemoveDataFile {
                old_exclusive_deletes,
                ..
            } => {
                validate_merged_references(old_exclusive_deletes)?;
            }
            IcebergFinalDeleteKind::ReplacePositions(vector) => {
                if vector.referenced_data_file() != target.data_file_path()
                    || vector.cardinality() < newly_deleted_rows.get()
                    || vector.cardinality() >= target.record_count()
                {
                    return Err(corrupt(
                        "Iceberg replacement DV differs from its target or coverage",
                    ));
                }
            }
        }
        Ok(Self {
            target,
            newly_deleted_rows,
            kind,
        })
    }

    pub const fn target(&self) -> &IcebergDeleteTargetLocator {
        &self.target
    }

    pub const fn newly_deleted_rows(&self) -> u64 {
        self.newly_deleted_rows.get()
    }

    pub const fn kind(&self) -> &IcebergFinalDeleteKind {
        &self.kind
    }

    pub const fn partition(&self) -> &IcebergArtifactPartition {
        match &self.kind {
            IcebergFinalDeleteKind::RemoveDataFile { partition, .. } => partition,
            IcebergFinalDeleteKind::ReplacePositions(file) => file.partition(),
        }
    }
}

/// Identifies the logical step that froze a writer independently of placement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCreationScope {
    session: IcebergWriteSessionId,
    step_id: [u8; 16],
    endpoint_digest: [u8; 32],
}

impl IcebergCreationScope {
    pub fn try_new(
        session: IcebergWriteSessionId,
        step_id: [u8; 16],
        endpoint_digest: [u8; 32],
    ) -> Result<Self, ConnectorError> {
        if session.to_bytes() == [0; 16] || step_id == [0; 16] {
            return Err(invalid(
                "Iceberg creation scope requires a session and logical step",
            ));
        }
        Ok(Self {
            session,
            step_id,
            endpoint_digest,
        })
    }

    pub const fn session(&self) -> IcebergWriteSessionId {
        self.session
    }

    pub const fn step_id(&self) -> [u8; 16] {
        self.step_id
    }

    pub const fn endpoint_digest(&self) -> [u8; 32] {
        self.endpoint_digest
    }

    pub fn identity(
        self,
        physical: novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext,
        path: &str,
        format: IcebergFileFormat,
    ) -> Result<[u8; 32], ConnectorError> {
        use sha2::{Digest, Sha256};
        validate_location("new object", path)?;
        let path_len = u32::try_from(path.len()).map_err(|_| {
            invalid("Iceberg new object path length exceeds the creation identity domain")
        })?;
        let format = match format {
            IcebergFileFormat::Parquet => 1u8,
            IcebergFileFormat::Puffin => 2u8,
            _ => {
                return Err(invalid(
                    "Iceberg file format does not support managed creation",
                ));
            }
        };
        let mut hash = Sha256::new();
        hash.update(b"novarocks.iceberg.staged-object.v1\0");
        hash.update(self.session.to_bytes());
        hash.update(self.step_id);
        hash.update(self.endpoint_digest);
        hash.update(physical.execution_query_id());
        hash.update(physical.execution_attempt_id().to_be_bytes());
        hash.update(physical.task_key());
        hash.update(physical.driver_id().to_be_bytes());
        hash.update(physical.writer_ordinal().to_be_bytes());
        hash.update(path_len.to_be_bytes());
        hash.update(path.as_bytes());
        hash.update([format]);
        Ok(hash.finalize().into())
    }
}

/// Content evidence for one newly created physical object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCreationReceipt {
    physical: novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext,
    identity: [u8; 32],
    size: u64,
    content_sha256: [u8; 32],
}

impl IcebergCreationReceipt {
    pub fn try_new(
        physical: novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext,
        identity: [u8; 32],
        size: u64,
        content_sha256: [u8; 32],
    ) -> Result<Self, ConnectorError> {
        if size == 0 {
            return Err(invalid(
                "Iceberg creation receipt requires an object creation and nonempty content",
            ));
        }
        Ok(Self {
            physical,
            identity,
            size,
            content_sha256,
        })
    }

    pub const fn physical(
        &self,
    ) -> &novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext {
        &self.physical
    }

    pub const fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub const fn size(&self) -> u64 {
        self.size
    }

    pub const fn content_sha256(&self) -> [u8; 32] {
        self.content_sha256
    }
}

/// The one artifact a commit fragment describes.
#[derive(Clone, Debug)]
pub enum IcebergCommitArtifact {
    DataFile(IcebergDataFileArtifact),
    PositionDeleteFile(IcebergPositionDeleteFileArtifact),
    DeletionVector(IcebergDeletionVectorArtifact),
    EqualityDeleteFile(IcebergEqualityDeleteFileArtifact),
    FinalDelete(IcebergFinalDeleteEffect),
}

/// One staged artifact or final position-delete effect.
/// Physical creation evidence is independent of the logical entry identity.
#[derive(Clone, Debug)]
pub struct IcebergCommitFragment {
    artifact: IcebergCommitArtifact,
    creation: Option<IcebergCreationReceipt>,
    compact_payload_bytes: Option<usize>,
}

impl IcebergCommitFragment {
    pub const fn new(artifact: IcebergCommitArtifact) -> Self {
        Self {
            artifact,
            creation: None,
            compact_payload_bytes: None,
        }
    }

    pub(super) fn with_compact_payload_bytes(mut self, bytes: Option<usize>) -> Self {
        self.compact_payload_bytes = bytes;
        self
    }

    pub(super) const fn compact_payload_bytes(&self) -> Option<usize> {
        self.compact_payload_bytes
    }

    pub(super) fn into_artifact(self) -> IcebergCommitArtifact {
        self.artifact
    }

    pub fn data_file(artifact: IcebergDataFileArtifact) -> Self {
        Self::new(IcebergCommitArtifact::DataFile(artifact))
    }

    pub fn position_delete_file(artifact: IcebergPositionDeleteFileArtifact) -> Self {
        Self::new(IcebergCommitArtifact::PositionDeleteFile(artifact))
    }

    pub fn deletion_vector(artifact: IcebergDeletionVectorArtifact) -> Self {
        Self::new(IcebergCommitArtifact::DeletionVector(artifact))
    }

    pub fn equality_delete_file(artifact: IcebergEqualityDeleteFileArtifact) -> Self {
        Self::new(IcebergCommitArtifact::EqualityDeleteFile(artifact))
    }

    pub fn final_delete(effect: IcebergFinalDeleteEffect) -> Self {
        Self::new(IcebergCommitArtifact::FinalDelete(effect))
    }

    pub fn try_with_creation(
        mut self,
        receipt: IcebergCreationReceipt,
    ) -> Result<Self, ConnectorError> {
        if self.creation.is_some()
            || self
                .metrics()
                .map(IcebergArtifactMetrics::file_size_in_bytes)
                != Some(receipt.size())
        {
            return Err(corrupt(
                "Iceberg creation receipt differs from the written object",
            ));
        }
        self.creation = Some(receipt);
        Ok(self)
    }

    pub const fn creation(&self) -> Option<IcebergCreationReceipt> {
        self.creation
    }

    pub const fn artifact(&self) -> &IcebergCommitArtifact {
        &self.artifact
    }

    /// The logical identity is unique across one prepared write set.
    pub fn entry_identity(&self) -> EntryIdentity {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(file) => EntryIdentity::DataFile {
                path: file.path().to_string(),
            },
            IcebergCommitArtifact::PositionDeleteFile(file) => EntryIdentity::DeleteFile {
                path: file.path().to_string(),
            },
            IcebergCommitArtifact::EqualityDeleteFile(file) => EntryIdentity::DeleteFile {
                path: file.path().to_string(),
            },
            IcebergCommitArtifact::DeletionVector(file) => EntryIdentity::DeletionVector {
                path: file.path().to_string(),
                offset: file.content_range().offset(),
                length: file.content_range().size_in_bytes(),
                referenced_data_file: file.referenced_data_file().to_string(),
            },
            IcebergCommitArtifact::FinalDelete(effect) => match effect.kind() {
                IcebergFinalDeleteKind::RemoveDataFile { .. } => EntryIdentity::DataFile {
                    path: effect.target().data_file_path().to_owned(),
                },
                IcebergFinalDeleteKind::ReplacePositions(file) => EntryIdentity::DeletionVector {
                    path: file.path().to_owned(),
                    offset: file.content_range().offset(),
                    length: file.content_range().size_in_bytes(),
                    referenced_data_file: effect.target().data_file_path().to_owned(),
                },
            },
        }
    }

    /// Primary entry path for diagnostics. Use new_object_path for ownership.
    pub fn path(&self) -> &str {
        self.new_object_path().unwrap_or_else(|| {
            self.referenced_data_file()
                .expect("a pure removal always has a target")
        })
    }

    pub fn new_object_path(&self) -> Option<&str> {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(file) => Some(file.path()),
            IcebergCommitArtifact::PositionDeleteFile(file) => Some(file.path()),
            IcebergCommitArtifact::DeletionVector(file) => Some(file.path()),
            IcebergCommitArtifact::EqualityDeleteFile(file) => Some(file.path()),
            IcebergCommitArtifact::FinalDelete(effect) => match effect.kind() {
                IcebergFinalDeleteKind::RemoveDataFile { .. } => None,
                IcebergFinalDeleteKind::ReplacePositions(file) => Some(file.path()),
            },
        }
    }

    pub fn partition(&self) -> Option<&IcebergArtifactPartition> {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(file) => Some(file.partition()),
            IcebergCommitArtifact::PositionDeleteFile(file) => Some(file.partition()),
            IcebergCommitArtifact::DeletionVector(file) => Some(file.partition()),
            IcebergCommitArtifact::EqualityDeleteFile(file) => Some(file.partition()),
            IcebergCommitArtifact::FinalDelete(effect) => match effect.kind() {
                IcebergFinalDeleteKind::RemoveDataFile { .. } => None,
                IcebergFinalDeleteKind::ReplacePositions(file) => Some(file.partition()),
            },
        }
    }

    pub fn metrics(&self) -> Option<&IcebergArtifactMetrics> {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(file) => Some(file.metrics()),
            IcebergCommitArtifact::PositionDeleteFile(file) => Some(file.metrics()),
            IcebergCommitArtifact::DeletionVector(file) => Some(file.metrics()),
            IcebergCommitArtifact::EqualityDeleteFile(file) => Some(file.metrics()),
            IcebergCommitArtifact::FinalDelete(effect) => match effect.kind() {
                IcebergFinalDeleteKind::RemoveDataFile { .. } => None,
                IcebergFinalDeleteKind::ReplacePositions(file) => Some(file.metrics()),
            },
        }
    }

    /// The data file a delete artifact supersedes deletes for, if any.
    pub fn referenced_data_file(&self) -> Option<&str> {
        match &self.artifact {
            // A data file supersedes nothing, and an equality delete names no
            // data file at all: it matches on column values across every file
            // its sequence number covers.
            IcebergCommitArtifact::DataFile(_) | IcebergCommitArtifact::EqualityDeleteFile(_) => {
                None
            }
            IcebergCommitArtifact::PositionDeleteFile(file) => Some(file.referenced_data_file()),
            IcebergCommitArtifact::DeletionVector(file) => Some(file.referenced_data_file()),
            IcebergCommitArtifact::FinalDelete(effect) => Some(effect.target().data_file_path()),
        }
    }

    pub fn merged_old_references(&self) -> &[EntryIdentity] {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(_) | IcebergCommitArtifact::EqualityDeleteFile(_) => {
                &[]
            }
            IcebergCommitArtifact::PositionDeleteFile(file) => file.merged_old_references(),
            IcebergCommitArtifact::DeletionVector(file) => file.merged_old_references(),
            IcebergCommitArtifact::FinalDelete(effect) => match effect.kind() {
                IcebergFinalDeleteKind::RemoveDataFile {
                    old_exclusive_deletes,
                    ..
                } => old_exclusive_deletes,
                IcebergFinalDeleteKind::ReplacePositions(file) => file.merged_old_references(),
            },
        }
    }

    /// The branch that may legally produce this artifact.
    pub const fn branch(&self) -> IcebergWriteBranch {
        match &self.artifact {
            IcebergCommitArtifact::DataFile(_) => IcebergWriteBranch::Data,
            IcebergCommitArtifact::PositionDeleteFile(_) => IcebergWriteBranch::PositionDelete,
            IcebergCommitArtifact::DeletionVector(_) | IcebergCommitArtifact::FinalDelete(_) => {
                IcebergWriteBranch::DeletionVector
            }
            IcebergCommitArtifact::EqualityDeleteFile(_) => IcebergWriteBranch::EqualityDelete,
        }
    }
}

/// One sealed logical target inside a begin session.
///
#[derive(Clone, Debug)]
pub struct IcebergSealedWriteTarget {
    ordinal: WriteTargetOrdinal,
    branch: IcebergWriteBranch,
}

impl IcebergSealedWriteTarget {
    pub const fn new(ordinal: WriteTargetOrdinal, branch: IcebergWriteBranch) -> Self {
        Self { ordinal, branch }
    }

    pub const fn ordinal(&self) -> WriteTargetOrdinal {
        self.ordinal
    }

    pub const fn branch(&self) -> IcebergWriteBranch {
        self.branch
    }
}

/// The coordinator-only write session identity.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct IcebergWriteSessionId([u8; 16]);

impl IcebergWriteSessionId {
    pub fn new() -> Self {
        Self(*uuid::Uuid::new_v4().as_bytes())
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

impl Default for IcebergWriteSessionId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for IcebergWriteSessionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", uuid::Uuid::from_bytes(self.0))
    }
}

/// The coordinator-only Iceberg write session.
///
/// It is never `Clone`: exactly one owner may finish, abort, or reconcile it.
/// Receiving and terminal claims share a mutex because the neutral contract
/// borrows the handle on every call.
#[derive(Debug)]
pub struct IcebergWriteCommitSession {
    session_id: IcebergWriteSessionId,
    creation_scope: Option<IcebergCreationScope>,
    mutation_read: Option<IcebergMutationReadRecipe>,
    commit_protocol: crate::commit::model::WriteSessionCommitProtocol,
    table: IcebergWriteTableFacts,
    flavor: IcebergWriteFlavor,
    purpose: ConnectorWriteAdmissionPurpose,
    base_version_digest: Option<[u8; 32]>,
    document_publication: Option<IcebergDocumentPublicationFacts>,
    targets: Vec<IcebergSealedWriteTarget>,
    /// The frozen metadata of a staged target, present exactly on a
    /// staged-create session. It stands in for the catalog load every other
    /// flavor performs, and the seal reads its schema and partition spec to
    /// interpret the artifacts the backends staged.
    staged_metadata: Option<Arc<crate::iceberg::spec::TableMetadata>>,
    /// Source facts remain pinned across retries, independently of latest M.
    /// This is a connector-private runtime value, never a serialized handle.
    source_metadata: Option<Arc<crate::iceberg::spec::TableMetadata>>,
    /// The frozen input file set of every sealed rewrite branch, in ordinal
    /// order. Present exactly on a distributed rewrite, which is the one flavor
    /// whose commit replaces files it named before any writer ran.
    rewrite_inputs: Vec<IcebergFrozenRewriteBranchInput>,
    /// Exact original removal facts followed by their original metadata guard.
    rewrite_removals: Option<FrozenRewriteRemovals>,
    /// The partition replacement this session's single external commit applies
    /// ahead of its snapshot. Present only on a managed publication that was
    /// admitted with one.
    repartition: Option<crate::commit::write_stack::repartition::IcebergPreparedRepartition>,
    /// Exact collect-on-write artifact identities frozen for each logical
    /// target. These remain connector-private session facts; only the cloneable
    /// aggregate requirements are exposed to FE planning.
    statistics_expectations: BTreeMap<
        WriteTargetOrdinal,
        Vec<novarocks_connector_api::connector::StatisticsArtifactIdentity>,
    >,
    document_records: std::sync::Mutex<Option<BTreeMap<String, String>>>,
    terminal_finalization:
        std::sync::Mutex<novarocks_connector_api::connector::ExternalMutationFinalization>,
    terminal_cleanup: std::sync::Mutex<
        novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState,
    >,
    recovery_evidence:
        Arc<std::sync::Mutex<Option<novarocks_connector_api::connector::ExternalMutationEvidence>>>,
    keyed_observation:
        Mutex<Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>>>,
    // The original session retains the actual operation and journal before
    // their first poll. Neither a waiter nor an evidence projection owns exit.
    publication: std::sync::Mutex<Option<IcebergWritePublication>>,
    empty_cleanup_disposed: std::sync::atomic::AtomicBool,
    progress: Mutex<IcebergWriteSessionProgress>,
}

#[derive(Debug)]
struct FrozenRewriteRemovals {
    entries: Arc<[crate::commit::model::FrozenEntry]>,
    _retention: Option<Arc<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>>,
    payload_byte_author: Option<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>,
}

#[derive(Debug)]
struct IcebergWriteSessionProgress {
    state: IcebergWriteSessionState,
    receiving: IcebergReceiving,
}

pub(super) enum ClaimedWriteFinish {
    EmptyNoOp(ConnectorWritePublicationCompletion),
    Publish {
        received: IcebergReceiving,
        empty_preflight_error: Option<ConnectorError>,
    },
}

impl IcebergWriteSessionProgress {
    fn require_active(&self) -> Result<(), ConnectorError> {
        match &self.state {
            IcebergWriteSessionState::Active => Ok(()),
            IcebergWriteSessionState::Committing => Err(invalid(
                "Iceberg write session already has a commit in flight",
            )),
            IcebergWriteSessionState::KnownCommitted { .. } => {
                Err(invalid("Iceberg write session is already known committed"))
            }
            IcebergWriteSessionState::Sealed => Err(invalid(
                "Iceberg write session is already sealed for its publication",
            )),
            IcebergWriteSessionState::KnownUncommitted { .. } => Err(invalid(
                "Iceberg write session is already known uncommitted",
            )),
            IcebergWriteSessionState::CommitUnknown { .. } => Err(invalid(
                "Iceberg write session outcome is unknown and requires reconciliation",
            )),
        }
    }
}

struct IcebergWritePublication {
    operation: crate::commit::operation::IcebergCommitOperation,
    journal: crate::commit::attempt::observation::PublicationJournal<
        novarocks_connector_api::connector::ConnectorWriteReceipt,
    >,
    // Rejection can precede the first send entry. Preserve its actual
    // report here; reports after send stay in the SAME original journal.
    early_cleanup: Option<crate::commit::model::IcebergCleanupReport>,
    // The same positive entry's finite context, received before necessary
    // awaits. It is neither a new grant nor a restartable deadline.
    finalization_context: Option<(
        crate::commit::attempt::observation::JournalEntryRef,
        novarocks_connector_api::connector::ConnectorRequestContext,
    )>,
}
impl std::fmt::Debug for IcebergWritePublication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergWritePublication")
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

/// Everything a sealed session carries besides its identity, its table
/// generation and its logical targets.
///
/// It is one value rather than a parameter list because these facts are
/// cross-validated against each other and against the flavor: a publication
/// technique, frozen staged metadata and a frozen rewrite input set are each
/// admissible on exactly one flavor, and stating them together is what makes
/// that checkable in one place.
#[derive(Clone, Debug)]
pub struct IcebergSessionFacts {
    pub purpose: ConnectorWriteAdmissionPurpose,
    pub base_version_digest: Option<[u8; 32]>,
    /// Present exactly on an application-document publication flavor.
    pub document_publication: Option<IcebergDocumentPublicationFacts>,
    /// Present exactly on the staged-create flavor.
    pub staged_metadata: Option<Arc<crate::iceberg::spec::TableMetadata>>,
    /// Present exactly on the distributed-rewrite flavor, one entry per sealed
    /// branch and in the same order.
    pub rewrite_inputs: Vec<IcebergFrozenRewriteBranchInput>,
    /// Present only on a managed publication that replaces the target's default
    /// partitioning in the same external commit that publishes its rows.
    pub(crate) repartition:
        Option<crate::commit::write_stack::repartition::IcebergPreparedRepartition>,
}

impl IcebergSessionFacts {
    /// The facts of a session that carries none of the flavor-specific ones:
    /// no publication, no staged target, nothing frozen to rewrite.
    pub const fn ordinary(
        purpose: ConnectorWriteAdmissionPurpose,
        base_version_digest: Option<[u8; 32]>,
    ) -> Self {
        Self {
            purpose,
            base_version_digest,
            document_publication: None,
            staged_metadata: None,
            rewrite_inputs: Vec::new(),
            repartition: None,
        }
    }
}

/// The terminal state a write session may reach. It mirrors the connector's
/// existing commit verdicts exactly: a session never reports a commit it did
/// not observe, and an unknown outcome stays unknown until reconciliation
/// resolves it.
#[derive(Clone, Debug)]
pub enum IcebergWriteSessionState {
    /// No external effect has happened yet.
    Active,
    /// A commit is in flight. A second terminal call must not start another.
    Committing,
    /// The external commit is proven to have happened.
    KnownCommitted {
        needed: Arc<novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady>,
    },
    /// The prepared write set was sealed into a receipt and no external commit
    /// was attempted. Only a staged-create session reaches this: the single
    /// external effect belongs to the publication that owns the staged target,
    /// so this session is finished without ever having touched the catalog.
    Sealed,
    /// The external commit is proven not to have happened.
    KnownUncommitted { message: String },
    /// The external outcome is unknown and staged files were deliberately left
    /// in place for reconciliation.
    CommitUnknown {
        message: String,
        staging_dir: String,
    },
}

impl IcebergWriteCommitSession {
    pub(crate) fn with_row_mutation_isolation(
        mut self,
        isolation: crate::commit::model::IsolationLevel,
    ) -> Self {
        self.commit_protocol =
            crate::commit::model::WriteSessionCommitProtocol::RowDelta(isolation);
        self
    }

    pub(crate) const fn commit_protocol(&self) -> crate::commit::model::WriteSessionCommitProtocol {
        self.commit_protocol
    }

    pub(crate) fn with_mutation_read(mut self, recipe: IcebergMutationReadRecipe) -> Self {
        assert!(
            self.progress
                .get_mut()
                .expect("new write session progress")
                .receiving
                .is_unstarted(),
            "fixed mutation must be bound before receiving"
        );
        self.mutation_read = Some(recipe);
        self
    }

    pub const fn mutation_read(&self) -> Option<&IcebergMutationReadRecipe> {
        self.mutation_read.as_ref()
    }

    pub(crate) fn try_with_creation_scope(
        mut self,
        scope: IcebergCreationScope,
    ) -> Result<Self, ConnectorError> {
        if scope.session() != self.session_id || self.creation_scope.is_some() {
            return Err(invalid(
                "Iceberg creation scope must belong to this write session",
            ));
        }
        self.creation_scope = Some(scope);
        Ok(self)
    }

    pub const fn creation_scope(&self) -> Option<IcebergCreationScope> {
        self.creation_scope
    }

    pub(crate) const fn fixed_backing_bytes() -> usize {
        std::mem::size_of::<Self>()
    }

    /// Seal a begin session.
    ///
    /// Target ordinals must be dense from zero and each branch must appear at
    /// most once, because a duplicate branch would make the delete-owner route
    /// ambiguous.
    pub fn try_new(
        session_id: IcebergWriteSessionId,
        table: IcebergWriteTableFacts,
        flavor: IcebergWriteFlavor,
        purpose: ConnectorWriteAdmissionPurpose,
        base_version_digest: Option<[u8; 32]>,
        targets: Vec<IcebergSealedWriteTarget>,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_sealed(
            session_id,
            table,
            flavor,
            IcebergSessionFacts::ordinary(purpose, base_version_digest),
            targets,
        )
    }

    /// Seal a begin session together with the facts only its own flavor
    /// carries.
    ///
    /// Each of those facts is admissible on exactly one flavor: a session that
    /// carried a publication technique it does not publish under would decide
    /// its commit op from a fact its own flavor contradicts, and one carrying a
    /// frozen rewrite input set it does not replace would retire live files no
    /// writer superseded.
    pub fn try_new_sealed(
        session_id: IcebergWriteSessionId,
        table: IcebergWriteTableFacts,
        flavor: IcebergWriteFlavor,
        facts: IcebergSessionFacts,
        targets: Vec<IcebergSealedWriteTarget>,
    ) -> Result<Self, ConnectorError> {
        let IcebergSessionFacts {
            purpose,
            base_version_digest,
            document_publication,
            staged_metadata,
            rewrite_inputs,
            repartition,
        } = facts;
        if document_publication.is_some() && flavor != IcebergWriteFlavor::ManagedPublication {
            return Err(invalid(format!(
                "Iceberg {} write session cannot carry application-document publication facts",
                flavor.as_str()
            )));
        }
        // The two directions are both errors, and for the same reason: a staged
        // session with no frozen metadata has nothing to interpret its
        // artifacts against, and any other flavor carrying staged metadata
        // would have two disagreeing sources for its target's schema.
        if staged_metadata.is_some() != (flavor == IcebergWriteFlavor::StagedCreate) {
            return Err(invalid(format!(
                "Iceberg {} write session must carry frozen staged metadata exactly when it stages a create",
                flavor.as_str()
            )));
        }
        // The rewrite input set is per branch, so a session holding a different
        // number of entries than it sealed branches could not say which files
        // any one branch replaces. The two directions are both errors for the
        // same reason as the staged metadata above.
        if rewrite_inputs.is_empty() == flavor.is_distributed_rewrite() {
            return Err(invalid(format!(
                "Iceberg {} write session must carry a frozen rewrite input per branch exactly when it rewrites a frozen file set",
                flavor.as_str()
            )));
        }
        // A partition replacement changes what the target *is*, and only a
        // managed publication is admitted to do that. Every other flavor
        // carrying one would apply a spec change its own caller never asked
        // for, in a commit that is not the publication's.
        if repartition.is_some() && flavor != IcebergWriteFlavor::ManagedPublication {
            return Err(invalid(format!(
                "Iceberg {} write session cannot carry an atomic partition replacement",
                flavor.as_str()
            )));
        }
        if !rewrite_inputs.is_empty() && rewrite_inputs.len() != targets.len() {
            return Err(invalid(format!(
                "Iceberg {} write session froze {} rewrite inputs for {} sealed branches",
                flavor.as_str(),
                rewrite_inputs.len(),
                targets.len()
            )));
        }
        let ordinals = targets
            .iter()
            .map(IcebergSealedWriteTarget::ordinal)
            .collect::<Vec<_>>();
        novarocks_connector_api::connector::write_stack::validate_dense_target_ordinals(&ordinals)?;
        let mut branches = BTreeSet::new();
        for target in &targets {
            if !branches.insert(target.branch()) && flavor.seals_one_target_per_branch() {
                return Err(invalid(
                    "Iceberg write session repeats a physical write branch",
                ));
            }
        }
        let publication_shape = document_publication
            .as_ref()
            .map(IcebergDocumentPublicationFacts::shape);
        let allowed = allowed_session_branches(flavor, publication_shape)
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        if !branches.is_subset(&allowed) {
            return Err(invalid(format!(
                "Iceberg {} write session seals a branch the flavor does not own",
                flavor.as_str()
            )));
        }
        let rewrite_groups = flavor.is_distributed_rewrite().then_some(targets.len());
        Ok(Self {
            session_id,
            creation_scope: None,
            mutation_read: None,
            commit_protocol: match (flavor, &document_publication) {
                (_, Some(publication)) => {
                    use crate::commit::model::{MvRefreshMode, WriteSessionCommitProtocol};
                    let mode = if publication
                        .declaration()
                        .aggregate_state_storage()
                        .is_some()
                    {
                        MvRefreshMode::AggregateState
                    } else if repartition.is_some() {
                        MvRefreshMode::Repartition
                    } else {
                        match publication.technique() {
                            ConnectorManagedPublicationTechnique::Full => MvRefreshMode::Full,
                            ConnectorManagedPublicationTechnique::Incremental => {
                                MvRefreshMode::Incremental
                            }
                            ConnectorManagedPublicationTechnique::MetadataOnly => {
                                MvRefreshMode::MetadataOnly
                            }
                        }
                    };
                    WriteSessionCommitProtocol::RefreshMaterializedView(mode)
                }
                (IcebergWriteFlavor::Append, None) => {
                    crate::commit::model::WriteSessionCommitProtocol::Append
                }
                (flavor, None) if flavor.is_distributed_rewrite() => {
                    crate::commit::model::WriteSessionCommitProtocol::RewriteFiles
                }
                _ => crate::commit::model::WriteSessionCommitProtocol::Legacy,
            },
            table,
            flavor,
            purpose,
            base_version_digest,
            document_publication,
            targets,
            staged_metadata,
            source_metadata: None,
            rewrite_inputs,
            rewrite_removals: None,
            repartition,
            statistics_expectations: BTreeMap::new(),
            document_records: std::sync::Mutex::new(None),
            terminal_finalization: std::sync::Mutex::new(
                novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
            ),
            terminal_cleanup: std::sync::Mutex::new(
                novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending,
            ),
            recovery_evidence: Arc::new(std::sync::Mutex::new(None)),
            keyed_observation: Mutex::new(None),
            publication: std::sync::Mutex::new(None),
            empty_cleanup_disposed: std::sync::atomic::AtomicBool::new(false),
            progress: Mutex::new(IcebergWriteSessionProgress {
                state: IcebergWriteSessionState::Active,
                receiving: IcebergReceiving::new(rewrite_groups),
            }),
        })
    }

    pub(crate) fn with_source_metadata(
        mut self,
        metadata: Arc<crate::iceberg::spec::TableMetadata>,
    ) -> Result<Self, ConnectorError> {
        let fixed_state_head = self.document_publication().and_then(|publication| {
            let declaration = publication.declaration();
            declaration.aggregate_state_storage()?;
            declaration.aggregate_state_head()
        });
        let base = self.table.base_snapshot_id();
        let target_ref = self.table.target_ref();
        // A private aggregate write may finish without changing state when its
        // original computation produces no rows. Check its retained snapshot
        // here. A sent write still asserts the original main parent.
        let source = match fixed_state_head.flatten() {
            Some(snapshot_id) => metadata.snapshot_by_id(snapshot_id),
            None => metadata.snapshot_for_ref(target_ref),
        };
        let mut uuid_buffer = [0u8; 36];
        let uuid = metadata.uuid().hyphenated().encode_lower(&mut uuid_buffer);
        if self.flavor == IcebergWriteFlavor::StagedCreate
            || self.source_metadata.is_some()
            || fixed_state_head.is_some_and(|head| target_ref != "main" || head != base)
            || uuid != self.table.table_uuid()
            || source.map(|snapshot| snapshot.snapshot_id()) != base
            || source.map_or(0, |snapshot| snapshot.sequence_number())
                != self.table.base_sequence_number()
        {
            return Err(invalid(
                "Pinned Iceberg source metadata contradicts the admitted session",
            ));
        }
        self.source_metadata = Some(metadata);
        Ok(self)
    }

    pub(crate) fn source_metadata_ref(&self) -> Option<&Arc<crate::iceberg::spec::TableMetadata>> {
        self.source_metadata.as_ref()
    }

    pub(crate) fn with_statistics_expectations(
        mut self,
        expectations: BTreeMap<
            WriteTargetOrdinal,
            Vec<novarocks_connector_api::connector::StatisticsArtifactIdentity>,
        >,
    ) -> Result<Self, ConnectorError> {
        let targets = self
            .targets
            .iter()
            .map(IcebergSealedWriteTarget::ordinal)
            .collect::<BTreeSet<_>>();
        for (target, identities) in &expectations {
            if !targets.contains(target) {
                return Err(invalid(
                    "Iceberg write statistics expectation names an unsealed target",
                ));
            }
            let unique = identities.iter().collect::<BTreeSet<_>>();
            if unique.len() != identities.len() {
                return Err(invalid(
                    "Iceberg write statistics expectation repeats an artifact identity",
                ));
            }
        }
        self.statistics_expectations = expectations;
        Ok(self)
    }

    pub(crate) fn with_frozen_rewrite_removals(
        mut self,
        removals: Arc<[crate::commit::model::FrozenEntry]>,
        retention: Option<Arc<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>>,
        payload_byte_author: Option<
            novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
        >,
    ) -> Result<Self, ConnectorError> {
        if self.flavor != IcebergWriteFlavor::DistributedRewrite
            || self.rewrite_removals.is_some()
            || removals.is_empty()
        {
            return Err(invalid(
                "Frozen rewrite removals do not belong to this sealed session",
            ));
        }
        self.rewrite_removals = Some(FrozenRewriteRemovals {
            entries: removals,
            _retention: retention,
            payload_byte_author,
        });
        Ok(self)
    }

    pub(crate) fn frozen_rewrite_removals(
        &self,
    ) -> Option<&Arc<[crate::commit::model::FrozenEntry]>> {
        self.rewrite_removals
            .as_ref()
            .map(|rewrite| &rewrite.entries)
    }

    pub(crate) fn rewrite_payload_byte_author(
        &self,
    ) -> Option<&novarocks_connector_api::connector::ConnectorPayloadRetentionGuard> {
        self.rewrite_removals
            .as_ref()
            .and_then(|rewrite| rewrite.payload_byte_author.as_ref())
    }

    /// The frozen input files this session's commit replaces, unioned across
    /// every sealed branch.
    ///
    /// The union, not the per-branch sets, is what the commit needs: one
    /// snapshot replaces the whole planned set at once. Reading it off the
    /// session keeps it a planning fact — a branch whose writer produced
    /// nothing still retires its inputs, which is exactly what makes a rewrite
    /// that compacted rows away correct.
    pub fn frozen_rewrite_input(&self) -> IcebergFrozenRewriteBranchInput {
        let mut data_paths = BTreeSet::new();
        let mut delete_paths = BTreeSet::new();
        for input in &self.rewrite_inputs {
            data_paths.extend(input.data_paths().iter().cloned());
            delete_paths.extend(input.delete_paths().iter().cloned());
        }
        IcebergFrozenRewriteBranchInput {
            data_paths,
            delete_paths,
        }
    }

    pub const fn session_id(&self) -> IcebergWriteSessionId {
        self.session_id
    }
    pub const fn table(&self) -> &IcebergWriteTableFacts {
        &self.table
    }
    pub const fn flavor(&self) -> IcebergWriteFlavor {
        self.flavor
    }
    pub const fn purpose(&self) -> ConnectorWriteAdmissionPurpose {
        self.purpose
    }
    pub const fn base_version_digest(&self) -> Option<[u8; 32]> {
        self.base_version_digest
    }
    pub const fn document_publication(&self) -> Option<&IcebergDocumentPublicationFacts> {
        self.document_publication.as_ref()
    }

    pub(crate) fn bind_document_records(
        &self,
        records: BTreeMap<String, String>,
    ) -> Result<(), ConnectorError> {
        if self.document_publication.is_none() || records.is_empty() {
            return Err(invalid(
                "keyed publication requires a document session and at least one record",
            ));
        }
        let mut bound = self
            .document_records
            .lock()
            .map_err(|_| corrupt("keyed record lock is poisoned"))?;
        match &*bound {
            Some(existing) if existing != &records => Err(invalid(
                "write session is already bound to different keyed record bytes",
            )),
            Some(_) => Ok(()),
            None => {
                *bound = Some(records);
                Ok(())
            }
        }
    }
    pub(crate) fn document_records(
        &self,
    ) -> Result<Option<BTreeMap<String, String>>, ConnectorError> {
        self.document_records
            .lock()
            .map(|records| records.clone())
            .map_err(|_| corrupt("keyed record lock is poisoned"))
    }
    pub(crate) fn document_records_digest(&self) -> Result<Option<[u8; 32]>, ConnectorError> {
        use sha2::{Digest, Sha256};
        self.document_records()?
            .map(|records| {
                let mut digest = Sha256::new();
                for (key, value) in records {
                    for bytes in [key.as_bytes(), value.as_bytes()] {
                        let length = u32::try_from(bytes.len())
                            .map_err(|_| invalid("keyed record exceeds digest length framing"))?;
                        digest.update(length.to_be_bytes());
                        digest.update(bytes);
                    }
                }
                Ok(digest.finalize().into())
            })
            .transpose()
    }

    /// The partition replacement this session's commit applies, present only on
    /// a managed publication admitted with one.
    ///
    /// It carries the prospective metadata every writer already wrote under, so
    /// the commit interprets the staged artifacts against the same spec that
    /// produced them rather than against the one the table still has.
    pub(crate) const fn repartition(
        &self,
    ) -> Option<&crate::commit::write_stack::repartition::IcebergPreparedRepartition> {
        self.repartition.as_ref()
    }

    /// The frozen metadata a staged-create session interprets its artifacts
    /// against. Absent on every other flavor, which loads its target instead.
    pub fn staged_metadata(&self) -> Option<&crate::iceberg::spec::TableMetadata> {
        self.staged_metadata.as_deref()
    }

    pub fn targets(&self) -> &[IcebergSealedWriteTarget] {
        &self.targets
    }

    /// The single external commit op this session performs.
    ///
    /// A managed publication decides it from its technique — a full refresh
    /// replaces, an incremental one appends — and every other session decides
    /// it from its flavor alone.
    pub fn commit_op_kind(&self) -> CommitOpKind {
        match &self.document_publication {
            Some(publication) => publication.commit_op_kind(self.sealed_delete_branch()),
            None => self.flavor.commit_op_kind(),
        }
    }

    /// The delete branch this session sealed, if it sealed one.
    ///
    /// At most one exists: `seals_one_target_per_branch` forbids repeating a
    /// branch for every flavor that can own a delete branch at all, so the
    /// first match is the only one.
    fn sealed_delete_branch(&self) -> Option<IcebergWriteBranch> {
        self.targets
            .iter()
            .map(IcebergSealedWriteTarget::branch)
            .find(|branch| branch.writes_deletes())
    }

    /// Whether this session must be serialized behind the distributed external
    /// write fence.
    ///
    /// Read off the sealed session rather than re-derived, so the exemption a
    /// rewrite relies on is stated once and cannot drift from what the session
    /// actually is.
    pub const fn requires_external_write_fence(&self) -> bool {
        self.flavor.requires_external_write_fence()
    }

    /// What an empty prepared write set means for this session.
    ///
    /// Empty inserts, artifact-only row deltas and explicit managed aborts finish without
    /// publishing. A rewrite session already owns a nonempty removal set and
    /// settles it even when no rows survive. A plan with no groups starts no
    /// session.
    pub fn empty_write_decision(&self) -> IcebergEmptyWriteDecision {
        if self.flavor == IcebergWriteFlavor::Append || self.flavor.is_artifact_row_delta() {
            return IcebergEmptyWriteDecision::SkipExternalCommit;
        }
        let disposition = self
            .document_publication
            .as_ref()
            .map(IcebergDocumentPublicationFacts::empty_input);
        match disposition {
            Some(ConnectorManagedPublicationEmptyInputDisposition::AbortWithoutExternalCommit) => {
                IcebergEmptyWriteDecision::SkipExternalCommit
            }
            _ => IcebergEmptyWriteDecision::Commit,
        }
    }

    pub fn expected_targets(&self) -> Vec<WriteTargetOrdinal> {
        self.targets
            .iter()
            .map(IcebergSealedWriteTarget::ordinal)
            .collect()
    }

    pub(crate) const fn statistics_expectations(
        &self,
    ) -> &BTreeMap<
        WriteTargetOrdinal,
        Vec<novarocks_connector_api::connector::StatisticsArtifactIdentity>,
    > {
        &self.statistics_expectations
    }

    pub fn branch_of(&self, ordinal: WriteTargetOrdinal) -> Option<IcebergWriteBranch> {
        self.targets
            .iter()
            .find(|target| target.ordinal() == ordinal)
            .map(IcebergSealedWriteTarget::branch)
    }

    /// The staging directory this session owns, used for recovery evidence.
    pub fn staging_dir(&self) -> String {
        let prospective_path = self
            .repartition()
            .filter(|prepared| prepared.storage_projection_digest().is_some())
            .map(|prepared| super::control::iceberg_data_location(prepared.prospective_metadata()));
        format!(
            "{}/_staging/{}",
            prospective_path
                .as_deref()
                .unwrap_or_else(|| self.table.data_location())
                .trim_end_matches('/'),
            self.session_id
        )
    }

    fn progress(&self) -> Result<MutexGuard<'_, IcebergWriteSessionProgress>, ConnectorError> {
        self.progress
            .lock()
            .map_err(|_| corrupt("Iceberg write session state lock is poisoned"))
    }

    pub fn state(&self) -> Result<IcebergWriteSessionState, ConnectorError> {
        Ok(self.progress()?.state.clone())
    }

    pub(crate) fn with_active_receiving<T>(
        &self,
        access: impl FnOnce(&mut IcebergReceiving) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        let mut progress = self.progress()?;
        progress.require_active()?;
        access(&mut progress.receiving)
    }

    pub(crate) fn retain_publication(
        &self,
        operation: crate::commit::operation::IcebergCommitOperation,
        journal: crate::commit::attempt::observation::PublicationJournal<
            novarocks_connector_api::connector::ConnectorWriteReceipt,
        >,
    ) -> Result<(), ConnectorError> {
        let mut original = self
            .publication
            .lock()
            .map_err(|_| corrupt("Iceberg publication custody lock is poisoned"))?;
        if original.is_some() {
            return Err(invalid("Iceberg session already retains its publication"));
        }
        *original = Some(IcebergWritePublication {
            operation,
            journal,
            early_cleanup: None,
            finalization_context: None,
        });
        Ok(())
    }

    pub(crate) fn finalization_context_for_entry(
        &self,
        entry: crate::commit::attempt::observation::JournalEntryRef,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorRequestContext>, ConnectorError>
    {
        let original = self
            .publication
            .lock()
            .map_err(|_| corrupt("Iceberg publication custody lock is poisoned"))?;
        match original
            .as_ref()
            .and_then(|source| source.finalization_context.as_ref())
        {
            Some((actual, context)) if *actual == entry => Ok(Some(context.clone())),
            Some(_) => Err(invalid(
                "Iceberg finalization context belongs to another journal entry",
            )),
            None => Ok(None),
        }
    }

    pub(crate) fn receive_finalization_context(
        &self,
        entry: crate::commit::attempt::observation::JournalEntryRef,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorRequestContext, ConnectorError> {
        // A competing unused projection, including its retained capabilities,
        // must be dropped outside the original receiving lock.
        let mut context = Some(context);
        let received = {
            let mut original = self
                .publication
                .lock()
                .map_err(|_| corrupt("Iceberg publication custody lock is poisoned"))?;
            let source = original
                .as_mut()
                .ok_or_else(|| invalid("Iceberg finalization requires its original publication"))?;
            match source.finalization_context.as_ref() {
                Some((actual, existing)) if *actual == entry => existing.clone(),
                Some(_) => {
                    return Err(invalid(
                        "Iceberg finalization context belongs to another journal entry",
                    ));
                }
                None => {
                    let received = context.take().expect("first original finalization context");
                    source.finalization_context = Some((entry, received));
                    source.finalization_context.as_ref().unwrap().1.clone()
                }
            }
        };
        drop(context);
        Ok(received)
    }

    /// Pure observation: neither absence nor an expired cached context creates
    /// another finalization grant. Positive evidence and same entry are exact.
    pub(crate) fn existing_finalization_context(
        &self,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorRequestContext>, ConnectorError>
    {
        if !matches!(self.state()?, IcebergWriteSessionState::KnownCommitted { needed }
            if needed.effect() == novarocks_connector_api::connector::ExternalMutationEffect::Applied)
        {
            return Ok(None);
        }
        let received = {
            let original = self
                .publication
                .lock()
                .map_err(|_| corrupt("Iceberg publication custody lock is poisoned"))?;
            original.as_ref().and_then(|source| {
                source
                    .finalization_context
                    .as_ref()
                    .map(|(entry, context)| (source.journal.clone(), *entry, context.clone()))
            })
        };
        let Some((journal, entry, context)) = received else {
            return Ok(None);
        };
        if journal.current_entry() != Some(entry) {
            return Err(invalid(
                "Iceberg finalization context lost its original journal entry",
            ));
        }
        Ok(Some(context))
    }

    /// Same retained publication owner, borrowed out of its lock before any
    /// necessary finalizer, handoff notification or cleanup await.
    pub(crate) fn retained_publication(
        &self,
    ) -> Result<
        Option<(
            crate::commit::operation::IcebergCommitOperation,
            crate::commit::attempt::observation::PublicationJournal<
                novarocks_connector_api::connector::ConnectorWriteReceipt,
            >,
        )>,
        ConnectorError,
    > {
        let original = self
            .publication
            .lock()
            .map_err(|_| corrupt("Iceberg publication custody lock is poisoned"))?;
        Ok(original
            .as_ref()
            .map(|original| (original.operation.clone(), original.journal.clone())))
    }
    pub(crate) fn retain_early_cleanup(&self, report: crate::commit::model::IcebergCleanupReport) {
        let mut original = self
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let original = original
            .as_mut()
            .expect("cleanup follows original publication custody");
        assert!(
            original.early_cleanup.is_none(),
            "early cleanup is recorded once"
        );
        original.early_cleanup = Some(report);
    }

    #[cfg(test)]
    pub(crate) fn early_cleanup_report_for_test(
        &self,
    ) -> Option<crate::commit::model::IcebergCleanupReport> {
        self.publication
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|original| original.early_cleanup.clone())
    }

    pub(crate) fn record_empty_cleanup_disposed(&self) {
        self.retain_cleanup(
            novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
        );
        self.empty_cleanup_disposed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn record_unstarted_cleanup_disposed(&self) -> Result<bool, ConnectorError> {
        let original = self.publication.lock().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "write publication custody is poisoned",
            )
        })?;
        if original.is_some() {
            return Ok(false);
        }
        self.record_empty_cleanup_disposed();
        Ok(true)
    }

    pub(crate) fn cleanup_responsibility(
        &self,
    ) -> novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility {
        use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as R;
        // Unwind, an in-flight operation and Unknown cannot authorize release.
        if !matches!(
            self.state(),
            Ok(IcebergWriteSessionState::KnownCommitted { .. }
                | IcebergWriteSessionState::KnownUncommitted { .. })
        ) {
            return R::Retained;
        }
        let original = self
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match original.as_ref() {
            Some(original) if original.journal.cleanup_inventory_is_disposed() => R::Disposed,
            Some(original)
                if original.journal.current_entry().is_none()
                    && matches!(
                        &original.early_cleanup,
                        Some(crate::commit::model::IcebergCleanupReport::Complete { .. })
                    ) =>
            {
                R::Disposed
            }
            None if self
                .empty_cleanup_disposed
                .load(std::sync::atomic::Ordering::Acquire) =>
            {
                R::Disposed
            }
            _ => R::Retained,
        }
    }

    /// Atomically close receiving and take its inventory for the sole finish.
    /// An empty NoOp settles directly under this lock, as it has no external
    /// work in flight for a competing abort to wait on.
    pub(super) fn claim_finish(
        &self,
        prepare_empty: impl FnOnce() -> Result<Option<Arc<ConnectorWriteNeededReady>>, ConnectorError>,
    ) -> Result<ClaimedWriteFinish, ConnectorError> {
        let mut progress = self.progress()?;
        progress.require_active()?;
        progress.receiving.require_complete()?;
        progress.receiving.require_rewrite_groups_complete()?;
        let empty = if progress.receiving.is_empty() {
            prepare_empty()
        } else {
            Ok(None)
        };
        let received = std::mem::take(&mut progress.receiving);
        if let Ok(Some(needed)) = empty {
            self.record_empty_cleanup_disposed();
            progress.state = IcebergWriteSessionState::KnownCommitted {
                needed: Arc::clone(&needed),
            };
            drop(progress);
            drop(received);
            return Ok(ClaimedWriteFinish::EmptyNoOp(
                ConnectorWritePublicationCompletion::KnownCommitted {
                    needed,
                    cleanup: ConnectorWriteCleanupState::Observed(
                        ExternalMutationFinalization::Complete,
                    ),
                },
            ));
        }
        progress.state = IcebergWriteSessionState::Committing;
        Ok(ClaimedWriteFinish::Publish {
            received,
            empty_preflight_error: empty.err(),
        })
    }

    #[cfg(test)]
    pub(crate) fn begin_commit(&self) -> Result<IcebergReceiving, ConnectorError> {
        let ClaimedWriteFinish::Publish { received, .. } = self.claim_finish(|| Ok(None))? else {
            unreachable!("this test claim does not propose an empty result");
        };
        Ok(received)
    }

    /// The abort that claims Active is the only owner of the received records.
    /// Later callers can only project the original lifecycle and cleanup facts.
    pub(crate) fn claim_release_state(
        &self,
        production: ConnectorWriteAbortProduction,
    ) -> Result<(IcebergWriteSessionState, Option<IcebergReceiving>), ConnectorError> {
        use ConnectorWriteAbortProduction as P;

        let mut progress = self.progress()?;
        let observed = progress.state.clone();
        if !matches!(observed, IcebergWriteSessionState::Active) {
            return Ok((observed, None));
        }
        if production == P::CompleteReceived {
            progress.receiving.require_complete()?;
        }
        if production == P::NotStarted && !progress.receiving.is_unstarted() {
            return Err(invalid(
                "Iceberg write release names a session with registered production",
            ));
        }
        if production != P::NotStarted || !self.record_unstarted_cleanup_disposed()? {
            self.retain_unproven_write_release();
        }
        progress.state = IcebergWriteSessionState::KnownUncommitted {
            message: "Iceberg write session was released before any external commit".to_string(),
        };
        Ok((observed, Some(std::mem::take(&mut progress.receiving))))
    }

    /// Refuse the claimed finish before an operation can send. A competing
    /// abort sees a retained inventory until the finish author settles cleanup.
    pub(crate) fn reject_claimed_finish(
        &self,
        error: &ConnectorError,
    ) -> Result<(), ConnectorError> {
        let mut progress = self.progress()?;
        if !matches!(progress.state, IcebergWriteSessionState::Committing) {
            return Err(invalid(
                "Iceberg commit refusal requires its original finish claim",
            ));
        }
        self.retain_unproven_write_release();
        progress.state = IcebergWriteSessionState::KnownUncommitted {
            message: error.message().to_string(),
        };
        Ok(())
    }

    fn retain_unproven_write_release(&self) {
        let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "write release retains an unproven object inventory",
        ));
        self.retain_cleanup(cleanup.clone());
        self.retain_finalization(cleanup);
    }

    pub(crate) fn retain_finalization(
        &self,
        result: novarocks_connector_api::connector::ExternalMutationFinalization,
    ) {
        *self
            .terminal_finalization
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = result;
    }

    pub(crate) fn terminal_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        self.terminal_finalization
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn retain_cleanup(
        &self,
        result: novarocks_connector_api::connector::ExternalMutationFinalization,
    ) {
        let retired = {
            let mut current = self
                .terminal_cleanup
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::replace(
                &mut *current,
                novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(result),
            )
        };
        drop(retired);
    }

    pub(crate) fn terminal_cleanup(
        &self,
    ) -> novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState {
        self.terminal_cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn recovery_evidence_slot(
        &self,
    ) -> Arc<std::sync::Mutex<Option<novarocks_connector_api::connector::ExternalMutationEvidence>>>
    {
        Arc::clone(&self.recovery_evidence)
    }

    pub(super) fn retain_keyed_observation(
        &self,
        observation: novarocks_connector_api::connector::KeyedWriteObservation,
    ) {
        *self
            .keyed_observation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(observation));
    }

    pub(super) fn keyed_observation(
        &self,
    ) -> Option<Arc<novarocks_connector_api::connector::KeyedWriteObservation>> {
        self.keyed_observation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn retain_recovery_evidence(
        &self,
        evidence: novarocks_connector_api::connector::ExternalMutationEvidence,
    ) -> Result<(), ConnectorError> {
        if evidence.operation_id().to_bytes() != self.session_id.to_bytes() {
            return Err(invalid(
                "Iceberg recovery evidence names a different session",
            ));
        }
        *self
            .recovery_evidence
            .lock()
            .map_err(|_| invalid("Iceberg recovery evidence state poisoned"))? = Some(evidence);
        Ok(())
    }

    pub(crate) fn recovery_evidence(
        &self,
    ) -> Result<novarocks_connector_api::connector::ExternalMutationEvidence, ConnectorError> {
        self.recovery_evidence
            .lock()
            .map_err(|_| invalid("Iceberg recovery evidence state poisoned"))?
            .clone()
            .ok_or_else(|| {
                invalid("Iceberg unknown session has no complete checked recovery evidence")
            })
    }

    pub fn settle(&self, terminal: IcebergWriteSessionState) -> Result<(), ConnectorError> {
        if matches!(
            terminal,
            IcebergWriteSessionState::Active | IcebergWriteSessionState::Committing
        ) {
            return Err(invalid(
                "Iceberg write session cannot settle into a non-terminal state",
            ));
        }
        self.progress()?.state = terminal;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::write_stack::test_support::{
        dv_artifact, sample_metrics, sample_partition, table_facts,
    };

    #[test]
    fn every_flavor_maps_to_one_commit_op_and_owns_its_branches() {
        for flavor in [
            IcebergWriteFlavor::Append,
            IcebergWriteFlavor::RowMutationPositionDelete,
            IcebergWriteFlavor::RowMutationDeletionVector,
            IcebergWriteFlavor::StagedCreate,
            IcebergWriteFlavor::ManagedPublication,
            IcebergWriteFlavor::DistributedRewrite,
        ] {
            let branches = flavor.branches();
            assert!(!branches.is_empty(), "{} has no branch", flavor.as_str());
            assert_eq!(
                branches[0],
                IcebergWriteBranch::Data,
                "{} must open its data branch first",
                flavor.as_str()
            );
            // A commit op is a total function of the flavor; calling it must
            // never panic and must never be inferred from a fragment.
            let _ = flavor.commit_op_kind();
            assert!(flavor.accepts_empty_prepared_set());
        }
        assert_eq!(
            IcebergWriteFlavor::RowMutationDeletionVector.branches(),
            &[IcebergWriteBranch::Data, IcebergWriteBranch::DeletionVector]
        );
        // Equality deletes write only delete artifacts. Sealing a data branch
        // would give SQL somewhere to send rows this statement never produces.
        let flavor = IcebergWriteFlavor::EqualityDelete;
        assert_eq!(flavor.branches(), &[IcebergWriteBranch::EqualityDelete]);
        let _ = flavor.commit_op_kind();
        assert!(flavor.accepts_empty_prepared_set());
    }

    #[test]
    fn a_location_that_embeds_a_credential_is_rejected() {
        assert!(validate_location("table location", "s3://bucket/warehouse").is_ok());
        assert!(validate_location("table location", "").is_err());
        assert!(validate_location("table location", "s3://a\0b").is_err());
        assert!(validate_location("table location", "s3://key:secret@bucket/x").is_err());
        assert!(
            validate_location("table location", "s3://bucket/x?session_token=abc").is_err(),
            "a query-string credential must not survive into a handle"
        );
    }

    #[test]
    fn artifact_metrics_reject_a_zero_size_or_unsorted_split_offsets() {
        assert!(IcebergArtifactMetrics::try_new(1, 0, Vec::new(), None).is_err());
        assert!(IcebergArtifactMetrics::try_new(1, 100, vec![0, 40, 80], None).is_ok());
        assert!(IcebergArtifactMetrics::try_new(1, 100, vec![0, 80, 40], None).is_err());
        assert!(IcebergArtifactMetrics::try_new(1, 100, vec![0, 100], None).is_err());
        assert!(IcebergArtifactMetrics::try_new(1, 100, vec![-1], None).is_err());
    }

    #[test]
    fn a_deletion_vector_artifact_must_agree_with_its_own_blob_range() {
        assert!(dv_artifact("s3://b/dv.puffin", "s3://b/a.parquet", 3, 1024, 0, 64).is_ok());
        assert_eq!(
            dv_artifact("s3://b/dv.puffin", "s3://b/a.parquet", 0, 1024, 0, 64)
                .expect_err("empty vector")
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
        assert_eq!(
            dv_artifact("s3://b/dv.puffin", "s3://b/a.parquet", 3, 32, 0, 64)
                .expect_err("blob past end of file")
                .kind(),
            ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn a_deletion_vector_cardinality_must_equal_its_record_count() {
        let partition = sample_partition();
        let metrics = sample_metrics(3, 1024);
        let error = IcebergDeletionVectorArtifact::try_new(
            "s3://b/dv.puffin".to_string(),
            partition,
            metrics,
            "s3://b/a.parquet".to_string(),
            IcebergContentRange::try_new(0, 64).expect("range"),
            4,
            Vec::new(),
        )
        .expect_err("cardinality disagreement");
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn merged_old_references_must_be_sorted_and_unique() {
        let build = |references: Vec<EntryIdentity>| {
            IcebergPositionDeleteFileArtifact::try_new(
                "s3://b/d.parquet".to_string(),
                sample_partition(),
                sample_metrics(2, 512),
                "s3://b/a.parquet".to_string(),
                references,
            )
        };
        assert!(
            build(vec![
                EntryIdentity::DeleteFile {
                    path: "s3://b/1".to_string()
                },
                EntryIdentity::DeleteFile {
                    path: "s3://b/2".to_string()
                }
            ])
            .is_ok()
        );
        assert!(
            build(vec![
                EntryIdentity::DeleteFile {
                    path: "s3://b/2".to_string()
                },
                EntryIdentity::DeleteFile {
                    path: "s3://b/1".to_string()
                }
            ])
            .is_err()
        );
        assert!(
            build(vec![
                EntryIdentity::DeleteFile {
                    path: "s3://b/1".to_string()
                },
                EntryIdentity::DeleteFile {
                    path: "s3://b/1".to_string()
                }
            ])
            .is_err()
        );
    }

    #[test]
    fn merged_vector_identity_keeps_range_and_referenced_data_file() {
        let first = EntryIdentity::DeletionVector {
            path: "s3://b/shared.puffin".to_string(),
            offset: 4,
            length: 64,
            referenced_data_file: "s3://b/a.parquet".to_string(),
        };
        let mut second = first.clone();
        if let EntryIdentity::DeletionVector { offset, .. } = &mut second {
            *offset = 80;
        }
        assert!(validate_merged_references(&[first.clone(), second.clone()]).is_ok());
        assert!(validate_merged_references(&[first.clone(), first.clone()]).is_err());
        assert!(
            validate_merged_references(&[EntryIdentity::DataFile {
                path: "s3://b/a.parquet".to_string()
            }])
            .is_err()
        );
        if let EntryIdentity::DeletionVector { length, .. } = &mut second {
            *length = 0;
        }
        assert!(validate_merged_references(&[first, second]).is_err());
    }

    #[test]
    fn a_session_seals_dense_ordinals_and_refuses_a_repeated_branch() {
        let target = |ordinal: u32, branch| {
            IcebergSealedWriteTarget::new(
                WriteTargetOrdinal::try_new(ordinal).expect("ordinal"),
                branch,
            )
        };
        assert!(
            IcebergWriteCommitSession::try_new(
                IcebergWriteSessionId::new(),
                table_facts(),
                IcebergWriteFlavor::RowMutationDeletionVector,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
                None,
                vec![
                    target(0, IcebergWriteBranch::Data),
                    target(1, IcebergWriteBranch::DeletionVector),
                ],
            )
            .is_ok()
        );
        assert!(
            IcebergWriteCommitSession::try_new(
                IcebergWriteSessionId::new(),
                table_facts(),
                IcebergWriteFlavor::RowMutationDeletionVector,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
                None,
                vec![
                    target(0, IcebergWriteBranch::Data),
                    target(1, IcebergWriteBranch::Data),
                ],
            )
            .is_err(),
            "a repeated branch makes the delete route ambiguous"
        );
        assert!(
            IcebergWriteCommitSession::try_new(
                IcebergWriteSessionId::new(),
                table_facts(),
                IcebergWriteFlavor::Append,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
                None,
                vec![
                    target(0, IcebergWriteBranch::Data),
                    target(1, IcebergWriteBranch::DeletionVector),
                ],
            )
            .is_err(),
            "an append flavor does not own a deletion-vector branch"
        );
        assert!(
            IcebergWriteCommitSession::try_new(
                IcebergWriteSessionId::new(),
                table_facts(),
                IcebergWriteFlavor::Append,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
                None,
                vec![target(1, IcebergWriteBranch::Data)],
            )
            .is_err(),
            "ordinals must be dense from zero"
        );
    }

    #[test]
    fn aggregate_session_keeps_its_exact_retained_snapshot_when_main_advances() {
        use crate::commit::write_shared::mv_aggregate_state_base;
        use crate::commit::write_stack::test_support::{
            admitted_document_publication_declaration, staged_table_metadata,
        };
        use crate::iceberg::spec::{FormatVersion, Operation, Snapshot, Summary};
        use novarocks_connector_api::connector::aggregate_state_table_name;
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, ConnectorMutationOperationId,
            ConnectorTableIdentity, ConnectorTableObjectId, LocalConnectorBindingEpoch,
        };

        let (_executor, runtime) = super::super::tests::unreachable_rest_runtime();
        let empty = Arc::unwrap_or_clone(staged_table_metadata())
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let timestamp = empty.last_updated_ms();
        let snapshot = |id, parent, sequence| {
            Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(sequence)
                .with_timestamp_ms(timestamp + sequence)
                .with_manifest_list(format!("s3://b/metadata/snap-{id}.avro"))
                .with_schema_id(empty.current_schema_id())
                .with_row_range(0, 0)
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: Default::default(),
                })
                .build()
        };
        let original = Arc::new(
            empty
                .clone()
                .into_builder(None)
                .set_branch_snapshot(snapshot(10, None, 1), "main")
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        );
        let advanced = Arc::new(
            original
                .as_ref()
                .clone()
                .into_builder(None)
                .set_branch_snapshot(snapshot(20, Some(10), 2), "main")
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        );
        let selected_catalog_name = CatalogName::parse("unit").unwrap();
        let table_name = aggregate_state_table_name(ConnectorMutationOperationId::from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        ));
        let table_facts = |base, sequence| {
            IcebergWriteTableFacts::try_new(
                original.uuid().to_string(),
                "db".into(),
                table_name.clone(),
                original.location().into(),
                format!("{}/data", original.location()),
                "main".into(),
                base,
                sequence,
                original.current_schema_id(),
                original.default_partition_spec_id(),
                3,
            )
            .unwrap()
        };
        let state_storage =
            ConnectorTableObjectId::try_new(bytes::Bytes::from_static(b"owner-storage-object"))
                .unwrap();
        let data_target = || {
            IcebergSealedWriteTarget::new(
                WriteTargetOrdinal::try_new(0).unwrap(),
                IcebergWriteBranch::Data,
            )
        };
        let session = |declared: Option<i64>, admitted, sequence| {
            let (technique, shape, empty_input) = if declared.is_some() {
                (
                    ConnectorManagedPublicationTechnique::Incremental,
                    ConnectorManagedPublicationShape::RowMutation,
                    ConnectorManagedPublicationEmptyInputDisposition::AbortWithoutExternalCommit,
                )
            } else {
                (
                    ConnectorManagedPublicationTechnique::Full,
                    ConnectorManagedPublicationShape::Data,
                    ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
                )
            };
            let declaration = admitted_document_publication_declaration(
                &runtime,
                LocalConnectorBindingEpoch::from_bytes([7; 16]),
                CatalogHandle::new(
                    selected_catalog_name.clone(),
                    CatalogVersion::from_bytes([1; 32]),
                ),
                ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: "db".into(),
                    table: table_name.clone().into(),
                },
                crate::document_storage::observation::table_object_id(&original).unwrap(),
                mv_aggregate_state_base(&original.uuid().to_string(), "main", declared).unwrap(),
                technique,
                empty_input,
            )
            .for_aggregate_state(state_storage.clone(), declared)
            .unwrap();
            let mut targets = vec![data_target()];
            if shape == ConnectorManagedPublicationShape::RowMutation {
                targets.push(IcebergSealedWriteTarget::new(
                    WriteTargetOrdinal::try_new(1).unwrap(),
                    IcebergWriteBranch::DeletionVector,
                ));
            }
            IcebergWriteCommitSession::try_new_sealed(
                IcebergWriteSessionId::new(),
                table_facts(admitted, sequence),
                IcebergWriteFlavor::ManagedPublication,
                IcebergSessionFacts {
                    document_publication: Some(IcebergDocumentPublicationFacts::new(
                        declaration,
                        shape,
                    )),
                    ..IcebergSessionFacts::ordinary(
                        ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
                        None,
                    )
                },
                targets,
            )
            .unwrap()
        };

        for metadata in [&original, &advanced] {
            let handle = session(Some(10), Some(10), 1)
                .with_source_metadata(Arc::clone(metadata))
                .unwrap();
            assert_eq!(handle.table().base_snapshot_id(), Some(10));
            assert_eq!(
                handle.empty_write_decision(),
                IcebergEmptyWriteDecision::SkipExternalCommit,
            );
            assert!(Arc::ptr_eq(handle.source_metadata_ref().unwrap(), metadata));
        }
        assert!(
            session(None, None, 0)
                .with_source_metadata(Arc::new(empty))
                .is_ok()
        );
        assert!(
            session(Some(30), Some(30), 3)
                .with_source_metadata(Arc::clone(&advanced))
                .is_err()
        );
        assert!(
            session(Some(10), Some(10), 2)
                .with_source_metadata(Arc::clone(&advanced))
                .is_err()
        );
        assert!(
            session(Some(10), Some(20), 2)
                .with_source_metadata(Arc::clone(&advanced))
                .is_err()
        );
        assert!(
            session(None, None, 0)
                .with_source_metadata(Arc::clone(&advanced))
                .is_err()
        );
        let wrong_uuid = advanced
            .as_ref()
            .clone()
            .into_builder(None)
            .assign_uuid(uuid::Uuid::now_v7())
            .build()
            .unwrap()
            .metadata;
        assert!(
            session(Some(10), Some(10), 1)
                .with_source_metadata(Arc::new(wrong_uuid))
                .is_err()
        );
        let ordinary = IcebergWriteCommitSession::try_new(
            IcebergWriteSessionId::new(),
            table_facts(Some(10), 1),
            IcebergWriteFlavor::Append,
            ConnectorWriteAdmissionPurpose::OrdinaryDml,
            None,
            vec![data_target()],
        )
        .unwrap();
        assert!(ordinary.with_source_metadata(advanced).is_err());
    }

    #[test]
    fn a_session_allows_exactly_one_commit_attempt() {
        let handle = IcebergWriteCommitSession::try_new(
            IcebergWriteSessionId::new(),
            table_facts(),
            IcebergWriteFlavor::Append,
            ConnectorWriteAdmissionPurpose::OrdinaryDml,
            None,
            vec![IcebergSealedWriteTarget::new(
                WriteTargetOrdinal::try_new(0).expect("ordinal"),
                IcebergWriteBranch::Data,
            )],
        )
        .expect("session");
        assert!(matches!(
            handle.state().expect("state"),
            IcebergWriteSessionState::Active
        ));
        handle.begin_commit().expect("first attempt");
        assert!(handle.begin_commit().is_err());
        handle
            .settle(IcebergWriteSessionState::KnownCommitted {
                needed: Arc::new(
                    novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady::new(
                        novarocks_connector_api::connector::ExternalMutationEffect::Applied,
                        crate::write_codec::connector_write_receipt_with_partitioning(
                            7, None, None,
                        )
                        .expect("actual fixture receipt"),
                        novarocks_connector_api::connector::ExternalMutationFinalization::Complete,
                    ),
                ),
            })
            .expect("settle");
        assert!(handle.begin_commit().is_err());
        assert!(handle.settle(IcebergWriteSessionState::Active).is_err());
    }
}
