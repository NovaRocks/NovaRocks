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

//! Reading one selected manifest, in place or as one of several parallel jobs.
//!
//! Both ways share the same read, decode and conversion. A parallel job reads
//! the object on the injected runtime and does the rest on a blocking thread.
//! Its slot and activity guard stay with that work until it has really ended.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use novarocks_connector_api::connector::{
    CatalogActivityPhase, ConnectorMetadataBacking, ConnectorOperationControl,
    ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};

use super::owned_backing::{self, ChargedVec, ScanBacking};
use super::scoped_capture::{CaptureScope, ReadFailure, active as check_scoped_active};
use super::{
    ObservedDataFileProjection, check_read_control, manifest_metrics_checked,
    manifest_scan_read_failure, observed_data_sequence, observed_raw_delete_entry_for_projection,
    original_scan_failure, require_manifest_spec, resolved_partition_values,
};
use crate::activity::ActivityGuard;
use crate::delete_semantics::{DataFileFact, DeleteKind, RawDeleteEntry, TypedPartition};
use crate::iceberg::spec::{
    DataContentType, Manifest, ManifestFile, ManifestStatus, SchemaRef, Struct, StructType,
};
use crate::iceberg::table::Table;
use crate::manifest::source::ManifestSource;
use crate::resources::IcebergCatalogRuntime;

/// Fewer manifests are read in place, so a small table never waits behind the
/// reads of other statements. Trino's statistics reader uses the same number.
pub(crate) const MIN_PARALLEL_MANIFESTS: usize = 4;

/// Everything the conversion of one manifest needs besides the manifest.
pub(super) struct ObservationInputs {
    pub(super) table: Table,
    pub(super) snapshot_id: i64,
    pub(super) manifest_list: String,
    pub(super) schema: SchemaRef,
    pub(super) historical_delete_schema: Option<SchemaRef>,
    pub(super) field_names: HashMap<i32, String>,
    /// The resolved partition type of every spec a selected manifest names.
    pub(super) partition_types: BTreeMap<i32, StructType>,
    /// Set when the scan charges its decoded metadata to the request.
    pub(super) governed: Option<Arc<ConnectorRequestContext>>,
    pub(super) mv_content_target: bool,
    pub(super) append_only: bool,
}

/// One live data entry before deletes are matched to it.
pub(super) struct ObservedData<P> {
    pub(super) projection: P,
    pub(super) fact: DataFileFact,
    pub(super) partition_values: Struct,
    pub(super) manifest_path: String,
    pub(super) first_row_id: Option<i64>,
    pub(super) added_snapshot_id: Option<i64>,
    pub(super) raw_copy: u64,
    pub(super) output_backing: ScanBacking,
    pub(super) output_bytes: u64,
}

/// The live entries of one manifest, holding the receipts of what they retain.
pub(super) struct ManifestRecords<P> {
    pub(super) data: ChargedVec<ObservedData<P>>,
    pub(super) data_copies: ScanBacking,
    pub(super) deletes: ChargedVec<(Option<usize>, RawDeleteEntry)>,
}

/// A manifest object as read. The bytes are freed before their receipt.
pub(super) struct EncodedManifest {
    bytes: Bytes,
    _backing: Option<Box<dyn ConnectorMetadataBacking>>,
}

impl EncodedManifest {
    pub(super) async fn read(
        table: &Table,
        descriptor: &ManifestFile,
        governed: Option<&ConnectorRequestContext>,
    ) -> Result<Self, ReadFailure> {
        let io_error =
            |error| manifest_scan_read_failure(error, &descriptor.manifest_path, table.metadata());
        let Some(context) = governed else {
            let input = table
                .file_io()
                .new_input(&descriptor.manifest_path)
                .map_err(io_error)?;
            return Ok(Self {
                bytes: input.read().await.map_err(io_error)?,
                _backing: None,
            });
        };
        context
            .prepare_metadata_backing()
            .await
            .map_err(original_scan_failure)?;
        let input = table
            .file_io()
            .new_input(&descriptor.manifest_path)
            .map_err(io_error)?;
        let size = input.metadata().await.map_err(io_error)?.size;
        let backing = context
            .reserve_metadata_backing(size)
            .map_err(original_scan_failure)?;
        let bytes = input.read().await.map_err(io_error)?;
        context.check_active().map_err(original_scan_failure)?;
        if bytes.len() as u64 != size {
            return Err(original_scan_failure(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Immutable Iceberg manifest size changed during read",
            )));
        }
        Ok(Self {
            bytes,
            _backing: backing,
        })
    }

    pub(super) fn decode(self, table: &Table, path: &str) -> Result<Manifest, ReadFailure> {
        super::manifest_decode::parse(&self.bytes, table.metadata().format_version())
            .map_err(|error| manifest_scan_read_failure(error, path, table.metadata()))
    }
}

impl ObservationInputs {
    pub(super) fn source<'a>(&'a self, descriptor: &'a ManifestFile) -> ManifestSource<'a> {
        if self.append_only {
            let id = descriptor.added_snapshot_id;
            let snapshot = self
                .table
                .metadata()
                .snapshot_by_id(id)
                .expect("selected append step");
            ManifestSource::committed(id, snapshot.manifest_list(), descriptor)
        } else {
            ManifestSource::committed(self.snapshot_id, &self.manifest_list, descriptor)
        }
    }

    /// Convert one decoded manifest. A read that charges nothing gets its
    /// manifest back, for a caller that still needs the original entries.
    pub(super) fn records<P: ObservedDataFileProjection>(
        &self,
        descriptor: &ManifestFile,
        manifest: Manifest,
        control: Option<&dyn ConnectorOperationControl>,
        capture: Option<&CaptureScope<'_>>,
    ) -> Result<(ManifestRecords<P>, Option<Manifest>), ReadFailure> {
        check_read_control(control)?;
        check_scoped_active(capture)?;
        let governed = self.governed.as_ref();
        let source = self.source(descriptor);
        let spec = require_manifest_spec(self.table.metadata(), descriptor)?;
        if manifest.metadata().partition_spec != **spec {
            return Err(format!(
                "manifest {} partition spec differs from pinned metadata",
                descriptor.manifest_path
            )
            .into());
        }
        let partition_type = self
            .partition_types
            .get(&spec.spec_id())
            .expect("selection resolved the partition type of every selected spec");
        source
            .check_header(manifest.metadata())
            .map_err(|error| error.to_string())?;
        let format_version = manifest.metadata().format_version;

        let mut records = ManifestRecords {
            data: ChargedVec::new(governed),
            data_copies: ScanBacking::new(governed),
            deletes: ChargedVec::new(governed),
        };
        let original_manifest;
        let admitted;
        let manifest_entries = if let Some(context) = governed {
            let (entries, header) = manifest.into_parts();
            drop(header);
            admitted = owned_backing::DecodedEntries::admit(entries, context)?;
            original_manifest = None;
            admitted.entries.as_slice()
        } else {
            original_manifest = Some(manifest);
            original_manifest.as_ref().unwrap().entries()
        };

        for entry in source
            .bind_entries(manifest_entries)
            .map_err(|error| error.to_string())?
        {
            check_read_control(control)?;
            check_scoped_active(capture)?;
            let entry = entry.map_err(|error| error.to_string())?;
            // Historical tombstones are excluded from the live read observation.
            if entry.raw.status == ManifestStatus::Deleted {
                continue;
            }
            // Merged manifests can include inherited data from older snapshots.
            if self.append_only
                && (entry.raw.status != ManifestStatus::Added
                    || entry.sequences.snapshot_id != Some(descriptor.added_snapshot_id))
            {
                continue;
            }
            let df = entry.raw.data_file();
            if self.mv_content_target && df.content_type() == DataContentType::Data {
                // This preflight validates live delete content. The ordinary
                // split-opening path still authors all data file facts.
                continue;
            }
            let mut entry_backing = ScanBacking::new(governed);
            if governed.is_some() {
                entry_backing.grow(owned_backing::observation_entry_bytes(df)?)?;
                entry_backing.grow(owned_backing::shared_retention_bytes()?)?;
                match df.content_type() {
                    DataContentType::Data => {
                        entry_backing.grow(owned_backing::arc_bytes::<DataFileFact>()?)?
                    }
                    DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                        entry_backing.grow(owned_backing::delete_entry_bytes(df)?)?;
                        entry_backing.grow(owned_backing::arc_bytes::<
                            crate::delete_semantics::DeleteFact,
                        >()?)?;
                    }
                }
            }
            let typed_partition = if let Some(capture) = capture {
                TypedPartition::bind_type_checked(
                    spec,
                    partition_type,
                    df.partition(),
                    |_, _| capture.active(),
                    || capture.active(),
                )
                .map_err(|failure| match failure {
                    crate::delete_semantics::PartitionBindFailure::Semantic(error) => {
                        ReadFailure::Semantic(error.to_string())
                    }
                    crate::delete_semantics::PartitionBindFailure::Original(error) => error,
                })?
            } else {
                TypedPartition::bind_type(spec, partition_type, df.partition())
                    .map_err(|e| e.to_string())?
            };
            let mut metrics = manifest_metrics_checked(df, &self.schema, capture)?;
            match df.content_type() {
                DataContentType::Data => {
                    i64::try_from(df.record_count())
                        .map_err(|_| format!("record_count too large for {}", df.file_path()))?;
                    let sequence = observed_data_sequence(&entry, format_version);
                    if governed.is_some() {
                        let bytes = owned_backing::retained_entry_bytes(
                            &typed_partition,
                            &metrics,
                            df.file_path(),
                        )?;
                        metrics.retain_scan_storage(
                            entry_backing.finish_entry::<DataFileFact>(bytes)?,
                        );
                    }
                    let fact = DataFileFact::try_new(
                        df.file_path(),
                        sequence.required_sequence().map_err(|e| e.to_string())?,
                        typed_partition,
                        df.record_count(),
                        metrics,
                    )
                    .map_err(|e| e.to_string())?;

                    let mut output_backing = ScanBacking::new(governed);
                    let (raw_copy, output_bytes) = if governed.is_some() {
                        let raw_copy = owned_backing::data_file_bytes(df)?;
                        records.data_copies.grow(raw_copy)?;
                        output_backing.grow(owned_backing::add(
                            owned_backing::partition_bytes(df.partition())?,
                            descriptor.manifest_path.len() as u64,
                        )?)?;
                        (
                            raw_copy,
                            owned_backing::projected_file_bytes(df, &self.field_names)?,
                        )
                    } else {
                        (0, 0)
                    };
                    records.data.push(ObservedData {
                        partition_values: resolved_partition_values(df.partition(), partition_type),
                        projection: P::capture(df, &self.field_names, capture)?,
                        fact,
                        manifest_path: descriptor.manifest_path.clone(),
                        first_row_id: entry.first_row_id,
                        added_snapshot_id: entry.added_snapshot_id(),
                        raw_copy,
                        output_backing,
                        output_bytes,
                    })?;
                }
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                    let mut delete = observed_raw_delete_entry_for_projection(
                        &entry,
                        format_version,
                        &self.schema,
                        Some((
                            self.table.metadata(),
                            self.historical_delete_schema.as_deref(),
                        )),
                        typed_partition,
                        metrics,
                    )?;
                    if governed.is_some() {
                        let bytes = owned_backing::retained_delete_bytes(&delete.file)?;
                        delete.file.metrics.retain_scan_storage(
                            entry_backing
                                .finish_entry::<crate::delete_semantics::DeleteFact>(bytes)?,
                        );
                    }
                    if self.mv_content_target
                        && !matches!(delete.file.kind, DeleteKind::DeletionVector { .. })
                    {
                        return Err(original_scan_failure(ConnectorError::new(
                            ConnectorErrorKind::CorruptData,
                            "Iceberg MV content target has a live equality or position delete file",
                        )));
                    }
                    records.deletes.push((Some(entry.ordinal), delete))?;
                }
            }
        }
        Ok((records, original_manifest))
    }
}

// Design: ADR-0400 (docs/adr/ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md)
/// Parallel manifest reads of one catalog generation. Every statement that
/// uses the same instance shares its slots.
#[derive(Clone, Debug)]
pub(crate) struct ManifestJobs {
    runtime: IcebergCatalogRuntime,
    slots: Arc<Semaphore>,
    concurrency: usize,
}

impl ManifestJobs {
    pub(crate) fn new(runtime: IcebergCatalogRuntime, concurrency: usize) -> Self {
        Self {
            runtime,
            slots: Arc::new(Semaphore::new(concurrency)),
            concurrency,
        }
    }

    /// Wait for one slot. Dropping the future gives up its place.
    pub(crate) fn claim(
        &self,
    ) -> impl Future<Output = OwnedSemaphorePermit> + Send + 'static + use<> {
        let slots = Arc::clone(&self.slots);
        async move {
            slots
                .acquire_owned()
                .await
                .expect("the generation never closes its manifest slots")
        }
    }

    /// Read every selected manifest and return the records in list order.
    ///
    /// Jobs start in list order. After a failure no further job starts, and
    /// the jobs already running end before the earliest failure is returned.
    /// It is therefore the failure that reading them one by one would report.
    pub(super) async fn read_all<P>(
        &self,
        context: &ConnectorRequestContext,
        inputs: &Arc<ObservationInputs>,
        entries: &[ManifestFile],
        selected: &[usize],
    ) -> Result<Vec<ManifestRecords<P>>, ReadFailure>
    where
        P: ObservedDataFileProjection + Send + 'static,
    {
        self.read_ordered(
            context,
            inputs,
            entries,
            selected,
            |inputs, descriptor, body, request| {
                let (records, _) = inputs.records::<P>(descriptor, body, Some(request), None)?;
                Ok(records)
            },
        )
        .await
        .into_iter()
        .collect()
    }

    /// The converter may bind one decoded object to more than one endpoint.
    /// Errors in this endpoint are still selected by the input positions.
    pub(super) async fn read_ordered<R, F>(
        &self,
        context: &ConnectorRequestContext,
        inputs: &Arc<ObservationInputs>,
        entries: &[ManifestFile],
        selected: &[usize],
        convert: F,
    ) -> Vec<Result<R, ReadFailure>>
    where
        R: Send + 'static,
        F: Fn(
                &ObservationInputs,
                &ManifestFile,
                Manifest,
                &ConnectorRequestContext,
            ) -> Result<R, ReadFailure>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        let owned_context = Arc::new(context.clone());
        let jobs = (0..selected.len()).map(|position| {
            let convert = convert.clone();
            let inputs = Arc::clone(inputs);
            let context = Arc::clone(&owned_context);
            move |custody: JobCustody| {
                let descriptor = entries[selected[position]].clone();
                async move {
                    let encoded = until_interrupted(
                        &context,
                        EncodedManifest::read(
                            &inputs.table,
                            &descriptor,
                            inputs.governed.as_deref(),
                        ),
                    )
                    .await??;
                    custody
                        .convert(move || {
                            let manifest =
                                encoded.decode(&inputs.table, &descriptor.manifest_path)?;
                            convert(&inputs, &descriptor, manifest, &context)
                        })
                        .await
                }
            }
        });
        let mut outcomes = Outcomes::new(selected.len());
        let lost = run_each(
            &self.runtime,
            Some(self),
            context,
            jobs,
            |position, result| {
                match result {
                    Ok(records) => outcomes.records[position] = Some(records),
                    Err(failure) => outcomes.fail(position, failure),
                }
                outcomes.failure.is_none()
            },
        )
        .await;
        if let Some(error) = lost {
            // The position is lost with the task. Any known failure wins.
            outcomes.fail(usize::MAX, original_scan_failure(error));
        }
        outcomes.finish()
    }
}

impl From<ConnectorError> for ReadFailure {
    fn from(error: ConnectorError) -> Self {
        original_scan_failure(error)
    }
}

/// Held by one job until its read and conversion have ended.
pub(crate) struct JobCustody {
    handle: tokio::runtime::Handle,
    slot: Option<OwnedSemaphorePermit>,
    // Dropped last, so the activity never ends before the slot returns.
    activity: Option<ActivityGuard>,
}

impl JobCustody {
    pub(crate) fn enter(
        runtime: &IcebergCatalogRuntime,
        slot: Option<OwnedSemaphorePermit>,
    ) -> Self {
        Self {
            handle: runtime.handle().clone(),
            slot,
            activity: runtime
                .activity()
                .map(|activity| activity.enter(CatalogActivityPhase::ManifestRead)),
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the job awaits this thread; if the job is dropped, the slot and activity guard stay here until it ends"
    )]
    pub(crate) async fn convert<T, E>(
        self,
        convert: impl FnOnce() -> Result<T, E> + Send + 'static,
    ) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<ConnectorError> + Send + 'static,
    {
        let Self {
            handle,
            slot,
            activity,
        } = self;
        handle
            .spawn_blocking(move || {
                let _custody = (slot, activity);
                convert()
            })
            .await
            .map_err(job_failure)?
    }
}

type JobOutcome<T, E> = (usize, Result<T, E>);

/// Start jobs in input order and deliver owned results in completion order.
/// A false callback stops new starts but all in-flight jobs are delivered.
/// Only an abnormal exit without a position is reported separately.
#[expect(
    clippy::disallowed_methods,
    reason = "run_each joins every job before it returns; dropping it aborts the object reads"
)]
pub(crate) async fn run_each<T, E, J, F>(
    runtime: &IcebergCatalogRuntime,
    slots: Option<&ManifestJobs>,
    context: &ConnectorRequestContext,
    jobs: impl IntoIterator<Item = J>,
    mut consume: impl FnMut(usize, Result<T, E>) -> bool,
) -> Option<ConnectorError>
where
    T: Send + 'static,
    E: From<ConnectorError> + Send + 'static,
    J: FnOnce(JobCustody) -> F,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    let mut lost = None;
    let mut deliver = |ended: Result<JobOutcome<T, E>, JoinError>| match ended {
        Ok((position, result)) => consume(position, result),
        Err(error) => {
            lost.get_or_insert_with(|| job_failure(error));
            false
        }
    };
    // Completed jobs can have returned their slots before their results are
    // delivered. Count those results against this call's width as well.
    let width = slots.map_or(1, |jobs| jobs.concurrency);
    let mut running = JoinSet::new();
    'start: for (position, job) in jobs.into_iter().enumerate() {
        let claim = until_interrupted(context, async { Some(slots?.claim().await) });
        tokio::pin!(claim);
        let slot = loop {
            tokio::select! {
                biased;
                Some(ended) = running.join_next(), if !running.is_empty() => {
                    if !deliver(ended) {
                        break 'start;
                    }
                }
                slot = &mut claim, if running.len() < width => break slot,
            }
        };
        let slot = match slot {
            Ok(slot) => slot,
            Err(interrupted) => {
                deliver(Ok((position, Err(interrupted.into()))));
                break;
            }
        };
        let work = job(JobCustody::enter(runtime, slot));
        running.spawn_on(async move { (position, work.await) }, runtime.handle());
    }
    while let Some(ended) = running.join_next().await {
        deliver(ended);
    }
    lost
}

struct Outcomes<R> {
    records: Vec<Option<R>>,
    /// The failure at the earliest position seen so far.
    failure: Option<(usize, ReadFailure)>,
}

impl<R> Outcomes<R> {
    fn new(jobs: usize) -> Self {
        Self {
            records: (0..jobs).map(|_| None).collect(),
            failure: None,
        }
    }

    fn fail(&mut self, position: usize, failure: ReadFailure) {
        if self
            .failure
            .as_ref()
            .is_none_or(|(earliest, _)| position < *earliest)
        {
            self.failure = Some((position, failure));
        }
    }

    /// Keep the successful prefix. A later I/O failure must not suppress an
    /// earlier error when the consumer applies deletes or interprets a file.
    fn finish(self) -> Vec<Result<R, ReadFailure>> {
        let mut prefix = Vec::with_capacity(self.records.len());
        for value in self.records {
            match value {
                Some(value) => prefix.push(Ok(value)),
                None => {
                    let (_, failure) = self.failure.expect("unfilled position without failure");
                    prefix.push(Err(failure));
                    break;
                }
            }
        }
        prefix
    }
}

pub(crate) fn job_failure(error: JoinError) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Internal,
        format!("Iceberg manifest read job failed: {error}"),
    )
}

/// Drop `work` as soon as the request stops or its deadline passes.
pub(crate) async fn until_interrupted<T>(
    context: &ConnectorRequestContext,
    work: impl Future<Output = T>,
) -> Result<T, ConnectorError> {
    tokio::pin!(work);
    let control = context.original_operation_control();
    loop {
        context.check_active()?;
        let deadline = control.deadline();
        tokio::select! {
            biased;
            _ = context.stop().stopped() => {}
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {}
            _ = control.deadline_shortened_since(deadline) => {}
            output = &mut work => return Ok(output),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
