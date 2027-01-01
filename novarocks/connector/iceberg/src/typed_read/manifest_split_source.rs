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
//! Splits of one table scan, produced while its later manifests are unread.
//!
//! All deletes of the snapshot are read first, because any of them can apply
//! to any file. Data manifests then run ahead of the splits taken from them.
//! Jobs advance on the runtime of the catalog generation, so they go on
//! between two batches. The source itself only starts jobs and cuts files.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorSplitSource;
use novarocks_connector_api::connector::read_stack::{
    ConnectorSplitBatch, DynamicFilterSnapshot, DynamicFilterTargets, SplitSourceProfile,
};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::ConnectorError;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::{JoinError, JoinSet};

use super::column_handle::invalid;
use super::table_handle::physical_domains;
use super::{
    IcebergColumnHandle, IcebergPlannedDataFile, IcebergReadSplit, IcebergTableHandle, SplitCutter,
};
use crate::iceberg::spec::SchemaRef;
use crate::manifest::scan_pruning::PartitionProjections;
use crate::read_snapshot::DeleteIndex;
use crate::read_snapshot::manifest_jobs::{JobCustody, ManifestJobs, job_failure};
use crate::read_snapshot::manifest_scan::{
    DataFiles, ManifestDeletes, ManifestReader, PinnedScan, ScanPruning, SelectedScan,
};
use crate::read_snapshot::owned_backing::ChargedIter;
use crate::read_snapshot::scoped_capture::ReadFailure;
use crate::resources::IcebergCatalogRuntime;
use crate::typed_boundary::IcebergTypedBoundary;
use crate::typed_boundary::file_selector::FileSelector;

/// Stop reading ahead once this many files wait to be cut. Iceberg Java's
/// `ParallelIterable` queues the same number, about 15 MB of file metadata at
/// its estimate of 500 bytes per file. Jobs already running still finish.
const READY_FILE_LIMIT: usize = 30_000;

/// Finished jobs one poll handles before it lets the caller look at its stop.
const JOBS_PER_POLL: usize = 64;

/// Everything a file is tested with. Every job of the scan shares it.
pub(crate) struct FileSelection {
    pub(crate) handle: IcebergTableHandle,
    pub(crate) schema: SchemaRef,
    pub(crate) dynamic_filter_targets: DynamicFilterTargets<IcebergColumnHandle>,
}

pub(crate) struct ManifestSplitSourceParams {
    pub(crate) scan: PinnedScan,
    pub(crate) projections: PartitionProjections,
    pub(crate) selection: FileSelection,
    pub(crate) cutter: SplitCutter,
    pub(crate) context: Arc<ConnectorRequestContext>,
    pub(crate) runtime: IcebergCatalogRuntime,
    /// Absent where the catalog reads manifests one at a time.
    pub(crate) jobs: Option<ManifestJobs>,
}

pub(crate) struct ManifestSplitSource {
    selection: Arc<FileSelection>,
    context: Arc<ConnectorRequestContext>,
    runtime: IcebergCatalogRuntime,
    jobs: Option<ManifestJobs>,
    ready_file_limit: usize,

    phase: Phase,
    running: JoinSet<Result<JobOutput, ConnectorError>>,
    /// Dropping it halts every job of this source.
    halt: Option<watch::Sender<()>>,
    /// This source's place in the queue for a slot, kept only while it waits.
    claim: Option<Pin<Box<dyn Future<Output = OwnedSemaphorePermit> + Send>>>,
    /// Files read and not yet cut, by the manifest they came from.
    ready: VecDeque<ChargedIter<IcebergPlannedDataFile>>,
    ready_files: usize,
    cutter: SplitCutter,
    profile: SplitSourceProfile,
}

enum Phase {
    /// No manifest work before the first batch, which brings the first
    /// dynamic filter.
    Unopened(Box<(PinnedScan, PartitionProjections)>),
    Selecting,
    Deletes {
        scan: DataScan,
        waiting: ChargedIter<usize>,
        read: Vec<(usize, ManifestDeletes)>,
    },
    Indexing(DataScan),
    Data {
        scan: DataScan,
        deletes: Arc<DeleteIndex>,
    },
    Finished,
    Failed(ConnectorError),
    Closed,
}

/// The part of the selection that outlives the deletes.
struct DataScan {
    reader: Arc<ManifestReader>,
    projections: Arc<PartitionProjections>,
    waiting: ChargedIter<usize>,
}

enum JobOutput {
    Selected(Box<SelectedScan>),
    Deletes(usize, ManifestDeletes),
    Indexed(Box<DeleteIndex>),
    Files(ChargedIter<IcebergPlannedDataFile>),
    Halted,
}

impl ManifestSplitSource {
    pub(crate) fn try_new(params: ManifestSplitSourceParams) -> Result<Self, ConnectorError> {
        let ManifestSplitSourceParams {
            scan,
            projections,
            selection,
            cutter,
            context,
            runtime,
            jobs,
        } = params;
        // A column declaration that differs from the frozen relation fails
        // here rather than in the first job.
        FileSelector::try_new(
            &selection.handle,
            &selection.schema,
            Some(projections.predicate()),
            &selection.dynamic_filter_targets.columns,
        )?;
        Ok(Self {
            selection: Arc::new(selection),
            context,
            runtime,
            jobs,
            ready_file_limit: READY_FILE_LIMIT,
            phase: Phase::Unopened(Box::new((scan, projections))),
            running: JoinSet::new(),
            halt: Some(watch::Sender::new(())),
            claim: None,
            ready: VecDeque::new(),
            ready_files: 0,
            cutter,
            profile: SplitSourceProfile::default(),
        })
    }

    fn poll_splits(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Poll<Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError>> {
        self.context.check_active()?;
        if dynamic_filter.current_predicate().is_none() {
            self.stop(Phase::Finished);
            return Poll::Ready(Ok(ConnectorSplitBatch::finished()));
        }
        let mut handled = 0;
        loop {
            while handled < JOBS_PER_POLL
                && let Poll::Ready(Some(ended)) = self.running.poll_join_next(cx)
            {
                self.accept(ended)?;
                handled += 1;
            }
            let started = self.start_jobs(cx, dynamic_filter)?;
            let held_back = self.ready_files >= self.ready_file_limit;
            let splits = self.cut(max_size, dynamic_filter)?;
            let last = self.has_delivered_every_file();
            if last {
                self.phase = Phase::Finished;
            }
            if last || !splits.is_empty() {
                return Poll::Ready(Ok(ConnectorSplitBatch::new(splits, last)));
            }
            if handled == JOBS_PER_POLL {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            // Jobs started just now do not know the waker yet, and files that
            // held back the next job may all have been pruned.
            if !started && !held_back {
                return Poll::Pending;
            }
        }
    }

    fn accept(
        &mut self,
        ended: Result<Result<JobOutput, ConnectorError>, JoinError>,
    ) -> Result<(), ConnectorError> {
        let output = ended.map_err(job_failure)??;
        match output {
            JobOutput::Selected(selected) => {
                let SelectedScan {
                    reader,
                    deletes,
                    data,
                    projections,
                    dynamic_projections,
                    pruned_static,
                    pruned_dynamic,
                } = *selected;
                self.cutter.keep_first_filter(dynamic_projections);
                self.profile.manifests_selected = count(deletes.len() + data.len());
                self.profile.manifests_pruned_static = pruned_static;
                self.profile.manifests_pruned_dynamic = pruned_dynamic;
                self.phase = Phase::Deletes {
                    scan: DataScan {
                        reader,
                        projections: Arc::new(projections),
                        waiting: data,
                    },
                    waiting: deletes,
                    read: Vec::new(),
                };
            }
            JobOutput::Deletes(position, deletes) => {
                let Phase::Deletes { read, .. } = &mut self.phase else {
                    unreachable!("the scan leaves this phase after its last delete manifest");
                };
                read.push((position, deletes));
            }
            JobOutput::Indexed(index) => {
                let Phase::Indexing(scan) = std::mem::replace(&mut self.phase, Phase::Selecting)
                else {
                    unreachable!("only this phase indexes the deletes");
                };
                self.phase = Phase::Data {
                    scan,
                    deletes: Arc::from(index),
                };
            }
            JobOutput::Files(files) => {
                self.ready_files += files.len();
                self.ready.push_back(files);
            }
            // The source stopped, and nobody asks for the result.
            JobOutput::Halted => {}
        }
        Ok(())
    }

    /// Start whatever may start now. When nothing did, the context is
    /// registered with everything that could change that.
    fn start_jobs(
        &mut self,
        cx: &mut Context<'_>,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<bool, ConnectorError> {
        let mut started = false;
        loop {
            match &mut self.phase {
                Phase::Unopened(_) => {
                    let Phase::Unopened(unopened) =
                        std::mem::replace(&mut self.phase, Phase::Selecting)
                    else {
                        unreachable!("matched above");
                    };
                    let (scan, projections) = *unopened;
                    let handle = &self.selection.handle;
                    let pruning = ScanPruning {
                        prunes_statically: handle.allows_static_manifest_pruning()
                            && !projections.predicate().is_all(),
                        projections,
                        dynamic_filter: Some(
                            physical_domains(
                                dynamic_filter.current_predicate(),
                                &self.selection.schema,
                            )?
                            .into_owned(),
                        ),
                    };
                    let halted = self.halted();
                    self.spawn(async move {
                        tokio::select! {
                            biased;
                            () = halted => Ok(JobOutput::Halted),
                            selected = scan.select(pruning) => {
                                selected.map(|selected| JobOutput::Selected(Box::new(selected)))
                            }
                        }
                    });
                    return Ok(true);
                }
                Phase::Deletes { waiting, .. } if waiting.len() != 0 => {
                    let Poll::Ready(custody) = self.poll_custody(cx) else {
                        return Ok(started);
                    };
                    let halted = self.halted();
                    let Phase::Deletes { scan, waiting, .. } = &mut self.phase else {
                        unreachable!("matched above");
                    };
                    let reader = Arc::clone(&scan.reader);
                    let position = waiting.next().expect("checked above");
                    self.spawn(async move {
                        let deletes = reader.read_deletes(position, custody, halted).await?;
                        Ok(deletes.map_or(JobOutput::Halted, |deletes| {
                            JobOutput::Deletes(position, deletes)
                        }))
                    });
                }
                Phase::Deletes { .. } if self.running.is_empty() => {
                    let Phase::Deletes { scan, read, .. } =
                        std::mem::replace(&mut self.phase, Phase::Selecting)
                    else {
                        unreachable!("matched above");
                    };
                    let reader = Arc::clone(&scan.reader);
                    self.phase = Phase::Indexing(scan);
                    self.spawn(async move {
                        let index = reader.index_deletes(read).await?;
                        Ok(JobOutput::Indexed(Box::new(index)))
                    });
                    return Ok(true);
                }
                Phase::Data { scan, .. }
                    if scan.waiting.len() != 0 && self.ready_files < self.ready_file_limit =>
                {
                    let Poll::Ready(custody) = self.poll_custody(cx) else {
                        return Ok(started);
                    };
                    let halted = self.halted();
                    let Phase::Data { scan, deletes } = &mut self.phase else {
                        unreachable!("matched above");
                    };
                    let position = scan.waiting.next().expect("checked above");
                    let reader = Arc::clone(&scan.reader);
                    let projections = Arc::clone(&scan.projections);
                    let deletes = Arc::clone(deletes);
                    let selection = Arc::clone(&self.selection);
                    self.spawn(async move {
                        let files = reader
                            .read_files(position, custody, halted, deletes, move |files| {
                                selection.plan(files, &projections)
                            })
                            .await?;
                        Ok(files.map_or(JobOutput::Halted, JobOutput::Files))
                    });
                }
                _ => return Ok(started),
            }
            started = true;
        }
    }

    /// The right to run one more manifest job.
    fn poll_custody(&mut self, cx: &mut Context<'_>) -> Poll<JobCustody> {
        let slot = match &self.jobs {
            Some(jobs) => {
                let claim = self.claim.get_or_insert_with(|| Box::pin(jobs.claim()));
                let slot = ready!(claim.as_mut().poll(cx));
                self.claim = None;
                Some(slot)
            }
            // The end of the running job wakes this source.
            None if !self.running.is_empty() => return Poll::Pending,
            None => None,
        };
        Poll::Ready(JobCustody::enter(&self.runtime, slot))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the source halts and joins every job before its close succeeds"
    )]
    fn spawn(
        &mut self,
        job: impl Future<Output = Result<JobOutput, ConnectorError>> + Send + 'static,
    ) {
        self.running.spawn_on(job, self.runtime.handle());
    }

    fn halted(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let halt = self.halt.as_ref().map(watch::Sender::subscribe);
        async move {
            if let Some(mut halt) = halt {
                // No value is ever sent, so this ends when the sender drops.
                let _ = halt.changed().await;
            }
        }
    }

    fn cut(
        &mut self,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<Vec<IcebergReadSplit>, ConnectorError> {
        let Self {
            cutter,
            ready,
            ready_files,
            ..
        } = self;
        let splits = cutter.cut(max_size, dynamic_filter, || {
            loop {
                if let Some(file) = ready.front_mut()?.next() {
                    *ready_files -= 1;
                    return Some(file);
                }
                ready.pop_front();
            }
        })?;
        Ok(splits.into_iter().map(IcebergReadSplit::Data).collect())
    }

    fn has_delivered_every_file(&self) -> bool {
        matches!(&self.phase, Phase::Data { scan, .. } if scan.waiting.len() == 0)
            && self.running.is_empty()
            && self.ready_files == 0
            && self.cutter.is_idle()
    }

    /// Start nothing more and forget what was not handed out. Running jobs
    /// give up their object reads, and closing joins them.
    fn stop(&mut self, phase: Phase) {
        self.phase = phase;
        self.halt = None;
        self.claim = None;
        self.ready.clear();
        self.ready_files = 0;
        self.cutter.abandon();
    }
}

impl FileSelection {
    /// Keep the files of one manifest that the scan has to read.
    fn plan(
        &self,
        files: DataFiles<'_>,
        projections: &PartitionProjections,
    ) -> Result<ChargedIter<IcebergPlannedDataFile>, ConnectorError> {
        let selector = FileSelector::try_new(
            &self.handle,
            &self.schema,
            Some(projections.predicate()),
            &self.dynamic_filter_targets.columns,
        )?;
        let mut planned = files.charged_vec();
        for file in files {
            let file = file?;
            let projection = file.partition_spec_id.map(|spec_id| {
                projections
                    .loaded(spec_id)
                    .expect("selection loaded the spec of every selected manifest")
            });
            let spec = projection.map(|projection| projection.spec());
            if let Some(file) = selector.select(file, spec, projection)? {
                planned.push(file).map_err(ReadFailure::into_connector)?;
            }
        }
        Ok(planned.into_iter())
    }
}

impl TypedConnectorSplitSource<IcebergTypedBoundary> for ManifestSplitSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        let files = self.cutter.profile();
        SplitSourceProfile {
            manifests_selected: self.profile.manifests_selected,
            manifests_pruned_static: self.profile.manifests_pruned_static,
            manifests_pruned_dynamic: self.profile.manifests_pruned_dynamic,
            ..files
        }
    }

    fn dynamic_filter_targets(&self) -> DynamicFilterTargets<IcebergColumnHandle> {
        self.selection.dynamic_filter_targets.clone()
    }

    fn next_batch(
        &mut self,
        _max_size: usize,
        _dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError> {
        Err(invalid(
            "Iceberg table scan needs a polling split coordinator",
        ))
    }

    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Poll<Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError>> {
        if max_size == 0 {
            return Poll::Ready(Err(invalid("connector split batch size must be positive")));
        }
        match &self.phase {
            Phase::Finished | Phase::Closed => {
                return Poll::Ready(Ok(ConnectorSplitBatch::finished()));
            }
            Phase::Failed(failure) => return Poll::Ready(Err(failure.clone())),
            _ => {}
        }
        let batch = ready!(self.poll_splits(cx, max_size, dynamic_filter));
        // The caller may not come back for a while. A slot granted in the
        // meantime would stay with this source without a job to use it.
        self.claim = None;
        if let Err(failure) = &batch {
            self.stop(Phase::Failed(failure.clone()));
        }
        Poll::Ready(batch)
    }

    fn is_finished(&self) -> bool {
        matches!(self.phase, Phase::Finished | Phase::Closed)
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        futures::executor::block_on(std::future::poll_fn(|cx| self.poll_close(cx)))
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.stop(Phase::Closed);
        // What a halted job returns no longer matters, only that it ended.
        while ready!(self.running.poll_join_next(cx)).is_some() {}
        Poll::Ready(Ok(()))
    }
}

fn count(manifests: usize) -> u64 {
    u64::try_from(manifests).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
