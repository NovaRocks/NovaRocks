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
//! One pinned snapshot read manifest by manifest, for a scan that hands out
//! splits while later manifests are still unread.
//!
//! Every method returns the work of one job. Who starts it, and in what order,
//! is up to the split source that owns the jobs.

use std::future::Future;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorMetadataBacking, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, TupleDomain};

use super::manifest_jobs::{
    EncodedManifest, JobCustody, ManifestRecords, ObservationInputs, ObservedData, job_failure,
    until_interrupted,
};
use super::owned_backing::{self, ChargedIter, ChargedVec, ScanBacking};
use super::scoped_capture::ReadFailure;
use super::{
    DeleteIndex, ManifestPruning, PreparedReadManifestList, check_read_control,
    load_candidate_manifest_list, original_scan_failure, pinned_snapshot, select_manifests,
    top_level_field_names,
};
use crate::delete_semantics::{RawDeleteEntry, ReadDomain};
use crate::iceberg::spec::{
    DataFile, ManifestContentType, ManifestFile, ManifestList, SchemaRef, SnapshotRef,
};
use crate::iceberg::table::Table;
use crate::manifest::scan_pruning::PartitionProjections;
use crate::read_model::IcebergReadFile;
use crate::typed_read::IcebergColumnHandle;

/// A pinned snapshot that passed every check that reads no manifest.
pub(crate) struct PinnedScan {
    table: Table,
    snapshot: SnapshotRef,
    domain: Arc<ReadDomain>,
    context: Arc<ConnectorRequestContext>,
    schema: SchemaRef,
    prepared: Option<Arc<PreparedReadManifestList>>,
}

/// The predicates a scan may use to leave out data manifests.
pub(crate) struct ScanPruning {
    /// The static predicate, which also decides about files later.
    pub(crate) projections: PartitionProjections,
    /// Whether this read may leave out manifests for its static predicate.
    pub(crate) prunes_statically: bool,
    /// What the dynamic filter allows when the scan starts.
    pub(crate) dynamic_filter: Option<TupleDomain<IcebergColumnHandle>>,
}

/// The manifests one scan reads. Positions refer to the manifest list.
pub(crate) struct SelectedScan {
    pub(crate) reader: Arc<ManifestReader>,
    pub(crate) deletes: ChargedIter<usize>,
    pub(crate) data: ChargedIter<usize>,
    /// Loaded for the spec of every selected manifest.
    pub(crate) projections: PartitionProjections,
    /// The dynamic filter this selection used, loaded for the same specs.
    pub(crate) dynamic_projections: Option<PartitionProjections>,
    pub(crate) pruned_static: u64,
    pub(crate) pruned_dynamic: u64,
}

enum ScanManifestList {
    Prepared(Arc<PreparedReadManifestList>),
    Loaded {
        list: ManifestList,
        _backing: Option<Box<dyn ConnectorMetadataBacking>>,
    },
}

impl ScanManifestList {
    fn entries(&self) -> &[ManifestFile] {
        match self {
            Self::Prepared(prepared) => prepared.entries.entries(),
            Self::Loaded { list, .. } => list.entries(),
        }
    }
}

/// Reads the selected manifests of one scan, one per call.
pub(crate) struct ManifestReader {
    list: ScanManifestList,
    domain: Arc<ReadDomain>,
    context: Arc<ConnectorRequestContext>,
    inputs: ObservationInputs,
    _field_names_backing: ScanBacking,
}

/// The live entries of one delete manifest.
pub(crate) struct ManifestDeletes(ChargedVec<(Option<usize>, RawDeleteEntry)>);

impl PinnedScan {
    pub(crate) fn try_new(
        table: Table,
        domain: Arc<ReadDomain>,
        context: Arc<ConnectorRequestContext>,
        schema: SchemaRef,
        prepared: Option<Arc<PreparedReadManifestList>>,
    ) -> Result<Self, ConnectorError> {
        let snapshot = pinned_snapshot(table.metadata(), &domain)
            .map_err(ReadFailure::into_connector)?
            .clone();
        if let Some(prepared) = &prepared {
            prepared.validate(&domain)?;
        }
        Ok(Self {
            table,
            snapshot,
            domain,
            context,
            schema,
            prepared,
        })
    }

    /// Load the manifest list and decide which manifests this scan reads.
    pub(crate) async fn select(self, pruning: ScanPruning) -> Result<SelectedScan, ConnectorError> {
        let context = Arc::clone(&self.context);
        until_interrupted(&context, self.select_manifests(pruning))
            .await?
            .map_err(ReadFailure::into_connector)
    }

    async fn select_manifests(self, pruning: ScanPruning) -> Result<SelectedScan, ReadFailure> {
        let Self {
            table,
            snapshot,
            domain,
            context,
            schema,
            prepared,
        } = self;
        let ScanPruning {
            mut projections,
            prunes_statically,
            dynamic_filter,
        } = pruning;
        let governed = context
            .io_admission()
            .is_some()
            .then(|| Arc::clone(&context));
        let governed = governed.as_ref();
        if let Some(context) = governed {
            context
                .prepare_metadata_backing()
                .await
                .map_err(original_scan_failure)?;
        }
        let metadata = table.metadata();
        let list = match prepared {
            Some(prepared) => ScanManifestList::Prepared(prepared),
            None => {
                let (list, backing) =
                    load_candidate_manifest_list(&table, &snapshot, &context).await?;
                ScanManifestList::Loaded {
                    list,
                    _backing: backing,
                }
            }
        };
        let entries = list.entries();
        let (field_names, field_names_backing) = top_level_field_names(&schema, governed)?;
        let mut dynamic_projections =
            dynamic_filter
                .filter(|predicate| !predicate.is_all())
                .map(|predicate| {
                    PartitionProjections::new(
                        Arc::clone(&schema),
                        metadata.format_version(),
                        Arc::new(predicate),
                        ScanBacking::new(governed),
                    )
                });
        let selection = select_manifests(
            metadata,
            &domain,
            entries,
            governed,
            Some(context.as_ref()),
            None,
            ManifestPruning {
                static_predicate: prunes_statically.then_some(&mut projections),
                dynamic_filter: dynamic_projections.as_mut(),
            },
        )
        .await?;
        for (spec_id, partition_type) in &selection.partition_types {
            let spec = metadata
                .partition_spec_by_id(*spec_id)
                .expect("selection resolved the spec of every selected manifest");
            for projections in std::iter::once(&mut projections).chain(&mut dynamic_projections) {
                projections
                    .for_files(*spec_id, || {
                        Ok((spec.as_ref().clone(), partition_type.clone()))
                    })
                    .map_err(original_scan_failure)?;
            }
        }
        let mut deletes = ChargedVec::new(governed);
        let mut data = ChargedVec::new(governed);
        for position in selection.manifests {
            match entries[position].content {
                ManifestContentType::Deletes => deletes.push(position)?,
                ManifestContentType::Data => data.push(position)?,
            }
        }
        let inputs = ObservationInputs {
            snapshot_id: snapshot.snapshot_id(),
            manifest_list: snapshot.manifest_list().to_owned(),
            schema,
            historical_delete_schema: None,
            field_names,
            partition_types: selection.partition_types,
            governed: governed.cloned(),
            mv_content_target: false,
            append_only: false,
            table,
        };
        Ok(SelectedScan {
            reader: Arc::new(ManifestReader {
                list,
                domain,
                context,
                inputs,
                _field_names_backing: field_names_backing,
            }),
            deletes: deletes.into_iter(),
            data: data.into_iter(),
            projections,
            dynamic_projections,
            pruned_static: selection.pruned_static,
            pruned_dynamic: selection.pruned_dynamic,
        })
    }
}

impl ManifestReader {
    /// Read one delete manifest. `None` means that `halted` came first.
    pub(crate) async fn read_deletes(
        self: Arc<Self>,
        position: usize,
        custody: JobCustody,
        halted: impl Future<Output = ()> + Send,
    ) -> Result<Option<ManifestDeletes>, ConnectorError> {
        self.read(position, custody, halted, |_, records| {
            if records.data.len() != 0 {
                return Err(misplaced_entry("data", "delete"));
            }
            Ok(ManifestDeletes(records.deletes))
        })
        .await
    }

    /// Index the deletes of the whole snapshot.
    pub(crate) async fn index_deletes(
        self: Arc<Self>,
        mut manifests: Vec<(usize, ManifestDeletes)>,
    ) -> Result<DeleteIndex, ConnectorError> {
        on_blocking_thread(move || {
            let governed = self.inputs.governed.as_ref();
            // The outcome never depends on which manifest was read first.
            manifests.sort_unstable_by_key(|(position, _)| *position);
            let mut backing = ScanBacking::new(governed);
            let mut sources = ChargedVec::new(governed);
            for (position, ManifestDeletes(entries)) in manifests {
                let path = self.descriptor(position).manifest_path.as_str();
                if governed.is_some() {
                    backing.grow(owned_backing::path_bytes(path)?)?;
                }
                sources.push((Arc::from(path), entries))?;
            }
            DeleteIndex::build(Arc::clone(&self.domain), sources, backing, None, || {
                check_read_control(Some(self.context.as_ref()))
            })
        })
        .await
        .map_err(ReadFailure::into_connector)
    }

    /// Read one data manifest and convert its live files on the thread that
    /// decoded it. `None` means that `halted` came first.
    pub(crate) async fn read_files<T: Send + 'static>(
        self: Arc<Self>,
        position: usize,
        custody: JobCustody,
        halted: impl Future<Output = ()> + Send,
        deletes: Arc<DeleteIndex>,
        convert: impl FnOnce(DataFiles<'_>) -> Result<T, ConnectorError> + Send + 'static,
    ) -> Result<Option<T>, ConnectorError> {
        self.read(position, custody, halted, move |reader, records| {
            if records.deletes.len() != 0 {
                return Err(misplaced_entry("delete", "data"));
            }
            convert(DataFiles {
                reader,
                deletes: &deletes,
                observed: records.data.into_iter(),
                copies: records.data_copies,
            })
            .map_err(original_scan_failure)
        })
        .await
    }

    fn descriptor(&self, position: usize) -> &ManifestFile {
        &self.list.entries()[position]
    }

    /// Only the object read gives way to `halted`. Decoding runs to its end,
    /// because its thread cannot be stopped and this work must not outlive
    /// its job unnoticed.
    async fn read<T: Send + 'static>(
        self: Arc<Self>,
        position: usize,
        custody: JobCustody,
        halted: impl Future<Output = ()> + Send,
        convert: impl FnOnce(&Self, ManifestRecords<DataFile>) -> Result<T, ReadFailure>
        + Send
        + 'static,
    ) -> Result<Option<T>, ConnectorError> {
        let encoded = tokio::select! {
            biased;
            () = halted => return Ok(None),
            encoded = until_interrupted(
                &self.context,
                EncodedManifest::read(
                    &self.inputs.table,
                    self.descriptor(position),
                    self.inputs.governed.as_deref(),
                ),
            ) => encoded?
                .map_err(ReadFailure::into_connector)?,
        };
        custody
            .convert(move || {
                let manifest =
                    encoded.decode(&self.inputs.table, &self.descriptor(position).manifest_path)?;
                let (records, original) = self.inputs.records::<DataFile>(
                    self.descriptor(position),
                    manifest,
                    Some(self.context.as_ref()),
                    None,
                )?;
                drop(original);
                convert(&self, records)
            })
            .await
            .map(Some)
            .map_err(ReadFailure::into_connector)
    }
}

/// The live files of one data manifest with their deletes already matched.
pub(crate) struct DataFiles<'a> {
    reader: &'a ManifestReader,
    deletes: &'a DeleteIndex,
    observed: ChargedIter<ObservedData<DataFile>>,
    copies: ScanBacking,
}

impl DataFiles<'_> {
    /// Storage for what the caller keeps, charged as other scan metadata is.
    pub(crate) fn charged_vec<T>(&self) -> ChargedVec<T> {
        ChargedVec::new(self.reader.inputs.governed.as_ref())
    }
}

impl Iterator for DataFiles<'_> {
    type Item = Result<IcebergReadFile, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        let observed = self.observed.next()?;
        let raw_copy = observed.raw_copy;
        let control: Option<&dyn ConnectorOperationControl> = Some(self.reader.context.as_ref());
        let file = check_read_control(control).and_then(|()| {
            self.deletes
                .finish_file(observed, &self.reader.inputs.field_names, &[], control)
        });
        self.copies.retire(raw_copy);
        Some(file.map_err(ReadFailure::into_connector))
    }
}

fn misplaced_entry(entry: &str, manifest: &str) -> ReadFailure {
    original_scan_failure(ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        format!("Iceberg {manifest} manifest holds a live {entry} file"),
    ))
}

#[expect(
    clippy::disallowed_methods,
    reason = "the calling job awaits this thread, and its split source joins the job before it closes"
)]
async fn on_blocking_thread<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ReadFailure> + Send + 'static,
) -> Result<T, ReadFailure> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(job_failure)?
}
