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

//! Read a pair of endpoints in phase order. Only the request driver can
//! service a scoped gate. An explicit window owns its own FileIO reads.

use super::*;
use crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure;
use crate::iceberg::spec::Manifest;
use crate::typed_boundary::ChangeWindowEndpointProjection;
use crate::typed_read::IcebergPlannedDataFile;

pub(crate) struct WindowRead<'a> {
    pub table: &'a Table,
    pub source: ObservationSource<'a>,
    pub original: Option<(&'a SnapshotIoGate, &'a CaptureScope<'a>)>,
}

pub(crate) struct EndpointFiles {
    pub files: Vec<IcebergPlannedDataFile>,
    pub specs: Option<ReferencedSpecInventory>,
    pub historical_equality_key: Option<i32>,
}

struct Headers {
    domain: Arc<ReadDomain>,
    list: ManifestList,
    selected: owned_backing::ChargedVec<usize>,
    inputs: Arc<ObservationInputs>,
    specs: Option<ReferencedSpecInventory>,
}

type Records = ManifestRecords<DataFile>;
type ManifestResult = Result<Records, ReadFailure>;
type BoundManifest = Result<(Records, Option<ManifestResult>), ReadFailure>;

/// Both endpoints use this table's spec definitions and the frozen To
/// interpretation. Equality of the entire descriptor includes inheritance,
/// sequence numbers, first row ID and key metadata.
struct Candidates {
    from: Vec<usize>,
    to: Vec<usize>,
    shared: Arc<HashSet<String>>,
}

impl Candidates {
    fn select(
        from: &Headers,
        to: &Headers,
        kind: ManifestContentType,
        omit_common: bool,
        check: impl Fn() -> Result<(), ReadFailure>,
    ) -> Result<Self, ReadFailure> {
        let mut by_path = HashMap::new();
        for &i in to.selected.as_slice() {
            check()?;
            let file = &to.list.entries()[i];
            if file.content == kind {
                by_path.insert(file.manifest_path.as_str(), file);
            }
        }
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut shared = HashSet::new();
        let same_schema = from.inputs.schema == to.inputs.schema;
        for &i in from.selected.as_slice() {
            check()?;
            let file = &from.list.entries()[i];
            if file.content != kind {
                continue;
            }
            if same_schema
                && by_path.get(file.manifest_path.as_str()) == Some(&file)
                && from.inputs.partition_types.get(&file.partition_spec_id)
                    == to.inputs.partition_types.get(&file.partition_spec_id)
            {
                shared.insert(file.manifest_path.clone());
                if omit_common {
                    continue;
                }
            }
            before.push(i);
        }
        for &i in to.selected.as_slice() {
            check()?;
            let file = &to.list.entries()[i];
            if file.content == kind && !(omit_common && shared.contains(&file.manifest_path)) {
                after.push(i);
            }
        }
        if omit_common {
            shared.clear();
        }
        Ok(Self {
            from: before,
            to: after,
            shared: Arc::new(shared),
        })
    }
}

#[derive(Clone)]
struct SecondBinding {
    paths: Arc<HashSet<String>>,
    inputs: Arc<ObservationInputs>,
}

/// Convert the original object while its entries are still available. The
/// second endpoint's result is consumed only at its own position in its list.
fn bind(
    inputs: &ObservationInputs,
    descriptor: &ManifestFile,
    body: Manifest,
    control: Option<&dyn ConnectorOperationControl>,
    capture: Option<&CaptureScope<'_>>,
    second: Option<&SecondBinding>,
) -> Result<(Records, Option<ManifestResult>), ReadFailure> {
    let (records, original) = inputs.records::<DataFile>(descriptor, body, control, capture)?;
    let other = second
        .filter(|b| b.paths.contains(&descriptor.manifest_path))
        .map(|b| {
            b.inputs
                .records::<DataFile>(
                    descriptor,
                    original.expect("window consumes the original entries"),
                    control,
                    capture,
                )
                .map(|(records, _)| records)
        });
    Ok((records, other))
}

impl WindowRead<'_> {
    fn control(&self) -> Option<&dyn ConnectorOperationControl> {
        self.source.control()
    }

    fn capture(&self) -> Option<&CaptureScope<'_>> {
        self.original.map(|(_, scope)| scope)
    }

    fn active(&self) -> Result<(), ReadFailure> {
        check_read_control(self.control())?;
        check_scoped_active(self.capture())
    }

    async fn headers(
        &self,
        domain: Arc<ReadDomain>,
        projected_from: bool,
    ) -> Result<Headers, ReadFailure> {
        self.active()?;
        let metadata = self.table.metadata();
        let snapshot = pinned_snapshot(metadata, &domain)?;
        let schema = Arc::new(domain.endpoint().schema().map_err(|e| e.to_string())?);
        #[cfg(test)]
        record("list", snapshot.manifest_list());
        let list = if let Some((gate, _)) = self.original {
            let bytes = gate.read(snapshot.manifest_list()).await?;
            crate::manifest::decode_manifest_list(&bytes, metadata)
                .map_err(|error| original_scan_failure(raw_read_failure(error)))?
        } else {
            crate::manifest::load_manifest_list(snapshot, self.table.file_io(), metadata)
                .await
                .map_err(|e| format!("load manifest list: {e}"))?
        };
        let selected = select_manifests(
            metadata,
            &domain,
            list.entries(),
            None,
            self.control(),
            self.capture(),
            ManifestPruning::default(),
        )
        .await?;
        // Record every referenced spec before any decision about body reads.
        let specs = if let Some((gate, _)) = self.original {
            let ObservationSource::Request { context, .. } = self.source else {
                unreachable!("scoped window request")
            };
            let mut inventory =
                ReferencedSpecInventory::for_original(context).map_err(original_scan_failure)?;
            inventory
                .reserve_slots(gate, selected.manifests.len(), || self.active())
                .await?;
            for &i in selected.manifests.as_slice() {
                self.active()?;
                inventory.record(list.entries()[i].partition_spec_id)?;
            }
            inventory.finish(|| self.active())?;
            Some(inventory)
        } else {
            None
        };
        let (field_names, _) = top_level_field_names(&schema, None)?;
        Ok(Headers {
            domain,
            list,
            selected: selected.manifests,
            specs,
            inputs: Arc::new(ObservationInputs {
                append_only: false,
                table: self.table.clone(),
                snapshot_id: snapshot.snapshot_id(),
                manifest_list: snapshot.manifest_list().to_owned(),
                schema,
                field_names,
                partition_types: selected.partition_types,
                governed: None,
                mv_content_target: false,
                historical_delete_schema: projected_from
                    .then(|| snapshot.schema(metadata))
                    .transpose()
                    .map_err(|e| e.to_string())?,
            }),
        })
    }

    async fn body(&self, file: &ManifestFile) -> Result<Manifest, ReadFailure> {
        self.active()?;
        #[cfg(test)]
        record(
            if file.content == ManifestContentType::Data {
                "data"
            } else {
                "deletes"
            },
            &file.manifest_path,
        );
        let result = if let Some((gate, _)) = self.original {
            let bytes = gate.read(&file.manifest_path).await?;
            super::manifest_decode::parse(&bytes, self.table.metadata().format_version())
                .map_err(|error| original_scan_failure(raw_read_failure(error)))
        } else {
            EncodedManifest::read(self.table, file, None)
                .await?
                .decode(self.table, &file.manifest_path)
        };
        #[cfg(test)]
        if result.is_ok() {
            record("decoded", &file.manifest_path);
        }
        result
    }

    async fn batch(
        &self,
        header: &Headers,
        positions: &[usize],
        second: Option<SecondBinding>,
    ) -> Vec<BoundManifest> {
        if positions.len() >= MIN_PARALLEL_MANIFESTS
            && let ObservationSource::Request {
                context,
                jobs: Some(jobs),
            } = self.source
        {
            return jobs
                .read_ordered(
                    context,
                    &header.inputs,
                    header.list.entries(),
                    positions,
                    move |inputs, file, body, control| {
                        bind(inputs, file, body, Some(control), None, second.as_ref())
                    },
                )
                .await;
        }
        let mut result = Vec::with_capacity(positions.len());
        for &position in positions {
            let file = &header.list.entries()[position];
            let bound = self.body(file).await.and_then(|body| {
                bind(
                    &header.inputs,
                    file,
                    body,
                    self.control(),
                    self.capture(),
                    second.as_ref(),
                )
            });
            let failed = bound.is_err();
            result.push(bound);
            if failed {
                break;
            }
        }
        result
    }

    async fn first(
        &self,
        from: &Headers,
        to: &Headers,
        plan: &Candidates,
    ) -> (Vec<ManifestResult>, HashMap<String, ManifestResult>) {
        let second = (!plan.shared.is_empty()).then(|| SecondBinding {
            inputs: to.inputs.clone(),
            paths: plan.shared.clone(),
        });
        let batch = self.batch(from, &plan.from, second).await;
        let mut first = Vec::with_capacity(batch.len());
        let mut pending = HashMap::new();
        for (&i, bound) in plan.from.iter().zip(batch) {
            first.push(bound.map(|(records, other)| {
                if let Some(result) = other {
                    pending.insert(from.list.entries()[i].manifest_path.clone(), result);
                }
                records
            }));
        }
        (first, pending)
    }

    async fn second(
        &self,
        to: &Headers,
        plan: &Candidates,
        mut pending: HashMap<String, ManifestResult>,
    ) -> Vec<ManifestResult> {
        let mut result = Vec::with_capacity(plan.to.len());
        let mut rest = plan.to.as_slice();
        while let Some(&position) = rest.first() {
            if let Err(e) = self.active() {
                result.push(Err(e));
                break;
            }
            if let Some(records) = pending.remove(&to.list.entries()[position].manifest_path) {
                result.push(records);
                rest = &rest[1..];
            } else {
                // Do not move a later read failure ahead of a shared entry.
                let count = rest
                    .iter()
                    .take_while(|&&i| !pending.contains_key(&to.list.entries()[i].manifest_path))
                    .count();
                let batch = self.batch(to, &rest[..count], None).await;
                result.extend(
                    batch
                        .into_iter()
                        .map(|bound| bound.map(|(records, _)| records)),
                );
                rest = &rest[count..];
            }
            if result.last().is_some_and(Result::is_err) {
                break;
            }
        }
        result
    }

    fn deletes(
        &self,
        header: &Headers,
        positions: &[usize],
        records: Vec<ManifestResult>,
        missing: &mut Option<i32>,
    ) -> Result<DeleteIndex, ReadFailure> {
        let mut deletes = owned_backing::ChargedVec::new(None);
        let mut failure = None;
        for (&i, records) in positions.iter().zip(records) {
            let records = match records {
                Ok(records) => records,
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            };
            let path = &header.list.entries()[i].manifest_path;
            deletes.push((Arc::from(path.as_str()), records.deletes))?;
        }
        let index = DeleteIndex::build(
            header.domain.clone(),
            deletes,
            owned_backing::ScanBacking::new(None),
            header
                .inputs
                .historical_delete_schema
                .as_deref()
                .map(|s| (s, missing)),
            || self.active(),
        )?;
        if let Some(failure) = failure {
            return Err(failure);
        }
        Ok(index)
    }

    fn data(
        &self,
        header: Headers,
        deletes: DeleteIndex,
        records: Vec<ManifestResult>,
        historical_equality_key: Option<i32>,
        projection: ChangeWindowEndpointProjection,
    ) -> Result<EndpointFiles, ReadFailure> {
        let mut files = Vec::new();
        for records in records {
            for data in records?.data {
                self.active()?;
                let file =
                    deletes.finish_file(data, &header.inputs.field_names, &[], self.control())?;
                files.push(projection.plan(file)?);
            }
        }
        Ok(EndpointFiles {
            files,
            specs: header.specs,
            historical_equality_key,
        })
    }

    // Design: ADR-0423 (docs/adr/ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md)
    pub(crate) async fn observe(
        &self,
        [from, to]: [Arc<ReadDomain>; 2],
        projected_from: bool,
    ) -> Result<[EndpointFiles; 2], ReadFailure> {
        let from = self.headers(from, projected_from).await?;
        let to = self.headers(to, false).await?;
        let mut historical = None;
        let deletes = Candidates::select(&from, &to, ManifestContentType::Deletes, false, || {
            self.active()
        })?;
        let (records, pending) = self.first(&from, &to, &deletes).await;
        let before = self.deletes(&from, &deletes.from, records, &mut historical)?;
        let records = self.second(&to, &deletes, pending).await;
        let after = self.deletes(&to, &deletes.to, records, &mut None)?;
        // Any delete source can require per-file applicability or target
        // validation. A historical equality key also requires a complete pair.
        let omit_common = deletes.from.is_empty() && deletes.to.is_empty() && historical.is_none();
        let data = Candidates::select(&from, &to, ManifestContentType::Data, omit_common, || {
            self.active()
        })?;
        let integers = crate::scalar_integer_domain::metadata_declarations(self.table.metadata())?;
        let projection = ChangeWindowEndpointProjection::new(&from.domain, &integers)?;
        let (records, pending) = self.first(&from, &to, &data).await;
        let left = self.data(from, before, records, historical, projection)?;
        let projection = ChangeWindowEndpointProjection::new(&to.domain, &integers)?;
        let records = self.second(&to, &data, pending).await;
        Ok([left, self.data(to, after, records, None, projection)?])
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use trace::{ReadTrace, record, record_receipt};

#[cfg(test)]
mod trace {
    use super::*;
    use std::sync::Mutex;
    type Event = (&'static str, String);

    #[derive(Clone, Default)]
    pub(crate) struct ReadTrace {
        events: Arc<Mutex<Vec<Event>>>,
        receipt: Arc<Mutex<Option<Receipt>>>,
    }
    pub(crate) struct Receipt {
        pub changes: Vec<String>,
        pub endpoints: [(i64, String); 2],
    }
    tokio::task_local! {static TRACE: ReadTrace;}

    impl ReadTrace {
        pub(crate) async fn observe<F: std::future::Future>(&self, operation: F) -> F::Output {
            TRACE.scope(self.clone(), operation).await
        }
        pub(crate) fn events(&self) -> Vec<Event> {
            self.events.lock().unwrap().clone()
        }
        pub(crate) fn receipt(&self) -> Receipt {
            self.receipt.lock().unwrap().take().unwrap()
        }
    }

    pub(crate) fn record(event: &'static str, path: &str) {
        let _ = TRACE.try_with(|trace| trace.events.lock().unwrap().push((event, path.to_owned())));
    }

    pub(crate) fn record_receipt(
        domains: &[Arc<ReadDomain>; 2],
        window: &crate::typed_read::WindowFiles,
    ) {
        let _ = TRACE.try_with(|trace| {
            let endpoints = domains.each_ref().map(|domain| {
                let endpoint = domain.endpoint();
                (
                    endpoint.snapshot_id(),
                    endpoint
                        .schema()
                        .unwrap()
                        .field_by_id(1)
                        .map(|field| field.name.clone())
                        .unwrap_or_default(),
                )
            });
            *trace.receipt.lock().unwrap() = Some(Receipt {
                changes: window.paths().into_iter().map(str::to_owned).collect(),
                endpoints,
            });
        });
    }
}
