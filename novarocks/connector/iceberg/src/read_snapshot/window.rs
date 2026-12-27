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

pub(crate) struct WindowRead<'a> {
    pub table: &'a Table,
    pub context: Option<&'a ConnectorRequestContext>,
    pub original: Option<(&'a SnapshotIoGate, &'a CaptureScope<'a>)>,
}

pub(crate) struct EndpointFiles {
    pub files: Vec<IcebergReadFile>,
    pub specs: Option<ReferencedSpecInventory>,
    pub historical_equality_key: Option<i32>,
}

struct Headers {
    domain: Arc<ReadDomain>,
    list: ManifestList,
    selected: owned_backing::ChargedVec<usize>,
    inputs: ObservationInputs,
    specs: Option<ReferencedSpecInventory>,
}

impl WindowRead<'_> {
    fn control(&self) -> Option<&dyn ConnectorOperationControl> {
        self.context.map(|c| c as &dyn ConnectorOperationControl)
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
        current_from: bool,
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
            let mut inventory =
                ReferencedSpecInventory::for_original(self.context.expect("scoped window request"))
                    .map_err(original_scan_failure)?;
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
            inputs: ObservationInputs {
                table: self.table.clone(),
                snapshot_id: snapshot.snapshot_id(),
                manifest_list: snapshot.manifest_list().to_owned(),
                schema,
                field_names,
                partition_types: selected.partition_types,
                governed: None,
                mv_content_target: false,
                historical_delete_schema: current_from
                    .then(|| snapshot.schema(metadata))
                    .transpose()
                    .map_err(|e| e.to_string())?,
            },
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
            crate::manifest::parse_manifest_checked(&bytes)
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

    async fn deletes(
        &self,
        header: &Headers,
        missing: &mut Option<i32>,
    ) -> Result<DeleteIndex, ReadFailure> {
        let mut deletes = owned_backing::ChargedVec::new(None);
        for &i in header.selected.as_slice() {
            let file = &header.list.entries()[i];
            if file.content == ManifestContentType::Deletes {
                let body = self.body(file).await?;
                let (records, _) = header.inputs.records::<DataFile>(
                    file,
                    body,
                    self.control(),
                    self.capture(),
                )?;
                deletes.push((Arc::from(file.manifest_path.as_str()), records.deletes))?;
            }
        }
        DeleteIndex::build(
            header.domain.clone(),
            deletes,
            owned_backing::ScanBacking::new(None),
            header
                .inputs
                .historical_delete_schema
                .as_deref()
                .map(|s| (s, missing)),
            || self.active(),
        )
    }

    async fn data(
        &self,
        header: Headers,
        deletes: DeleteIndex,
        historical_equality_key: Option<i32>,
    ) -> Result<EndpointFiles, ReadFailure> {
        let mut files = Vec::new();
        for &i in header.selected.as_slice() {
            let file = &header.list.entries()[i];
            if file.content == ManifestContentType::Data {
                let body = self.body(file).await?;
                let (records, _) = header.inputs.records::<DataFile>(
                    file,
                    body,
                    self.control(),
                    self.capture(),
                )?;
                for data in records.data {
                    self.active()?;
                    files.push(deletes.finish_file(
                        data,
                        &header.inputs.field_names,
                        &[],
                        self.control(),
                    )?);
                }
            }
        }
        Ok(EndpointFiles {
            files,
            specs: header.specs,
            historical_equality_key,
        })
    }

    pub(crate) async fn observe(
        &self,
        [from, to]: [Arc<ReadDomain>; 2],
        current_from: bool,
    ) -> Result<[EndpointFiles; 2], ReadFailure> {
        let from = self.headers(from, current_from).await?;
        let to = self.headers(to, false).await?;
        let mut historical = None;
        let before = self.deletes(&from, &mut historical).await?;
        let after = self.deletes(&to, &mut None).await?;
        Ok([
            self.data(from, before, historical).await?,
            self.data(to, after, None).await?,
        ])
    }
}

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
