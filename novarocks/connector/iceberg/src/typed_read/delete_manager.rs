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

//! Task/scan-owned execution of FE-normalized Iceberg delete closures.
//! Shared flights belong to their live waiters; completed applications belong
//! to this manager. No split becomes ready through a sequence watermark.

use super::column_handle::{IcebergColumnHandle, corrupt, unsupported};
use super::split::{IcebergDeleteFile, IcebergDeleteFileContent, IcebergFileFormat, IcebergSplit};
use crate::access_binding::IcebergReadBinding;
use crate::delete_file::{
    IcebergDeleteFileSpec, IcebergFileContent as PhysicalDeleteContent,
    IcebergFileFormat as PhysicalDeleteFormat, validate_delete_apply_cost,
};
use crate::delete_semantics::*;
use crate::file_reader::equality_delete::{EqualityColumnBinding, visit_bound_equality_batches};
use crate::file_reader::map_file_error;
use crate::iceberg::spec::{PartitionSpec, Schema};
use crate::position_delete::load_position_deletes_async_with_metrics;
use arrow::array::{Array, BooleanArray, UInt64Array};
use arrow::record_batch::RecordBatch;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared, WeakShared};
use novarocks_connector_api::connector::{ConnectorAllocator, ConnectorExecutionResources};
use novarocks_connector_types::ConnectorError;
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_fs::FileReadContext;
use roaring::RoaringTreemap;
use std::collections::{BTreeMap, HashMap, HashSet};

use std::result::Result;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeleteDomainBindings {
    Single(Arc<ReadDomain>),
    Window {
        from: Arc<ReadDomain>,
        to: Arc<ReadDomain>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EndpointDeleteClosure {
    pub read_domain: Arc<ReadDomain>,
    pub deletes: Arc<[IcebergDeleteFile]>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeleteEvaluationMode {
    ExcludeDeleted,
    VisibleDifference {
        from: EndpointDeleteClosure,
        to: EndpointDeleteClosure,
    },
}

type Flight<T> = Shared<BoxFuture<'static, Result<Arc<T>, ConnectorError>>>;
type WeakFlight<T> = WeakShared<BoxFuture<'static, Result<Arc<T>, ConnectorError>>>;
struct SharedLoad<T> {
    ready: tokio::sync::OnceCell<Result<Arc<T>, ConnectorError>>,
    flight: Mutex<Option<WeakFlight<T>>>,
}
impl<T> Default for SharedLoad<T> {
    fn default() -> Self {
        Self {
            ready: tokio::sync::OnceCell::new(),
            flight: Mutex::new(None),
        }
    }
}
impl<T: Send + Sync + 'static> SharedLoad<T> {
    async fn get(
        self: &Arc<Self>,
        context: FileReadContext,
        run: impl FnOnce() -> BoxFuture<'static, Result<T, ConnectorError>> + Send + 'static,
    ) -> Result<Arc<T>, ConnectorError> {
        context.check_active().map_err(map_file_error)?;
        if let Some(value) = self.ready.get() {
            return value.clone();
        }
        let flight: Flight<T> = {
            let mut slot = self.flight.lock().map_err(|e| corrupt(e.to_string()))?;
            if let Some(value) = self.ready.get() {
                return value.clone();
            }
            if let Some(flight) = slot.as_ref().and_then(WeakShared::upgrade) {
                flight
            } else {
                let cell = Arc::clone(self);
                let flight = async move {
                    let result = run().await.map(Arc::new);
                    // Stop/deadline is a demand outcome, not artifact corruption.
                    // Physical helper errors must not mask the owner's typed stop.
                    match context.check_active() {
                        Ok(()) => {
                            let _ = cell.ready.set(result.clone());
                            result
                        }
                        Err(stop) => Err(map_file_error(stop)),
                    }
                }
                .boxed()
                .shared();
                *slot = flight.downgrade();
                flight
            }
        };
        flight.await
    }
}

mod key_storage;
mod loading;
type EqualityUnion = key_storage::EqualityUnion<ConnectorAllocator>;
const UNION_SHARDS: usize = 32;
#[derive(Clone, Eq, Hash, PartialEq)]
struct UnionKey {
    domain: usize,
    scope: EqualityScope,
    group: EqualityFieldGroup,
}
#[derive(Clone, Eq, Hash, PartialEq)]
struct DecodeKey {
    address: DeleteContentAddress,
    format: DeleteFormat,
    size: u64,
    key_metadata: Arc<[u8]>,
    group: Option<EqualityFieldGroup>,
    target: Option<Arc<str>>,
}
#[derive(Clone, Eq, Hash, PartialEq)]
struct ApplicationKey {
    domain: usize,
    application: DeleteApplication,
    target: Option<Arc<str>>,
}
type Bitmap = Arc<RoaringTreemap>;
#[derive(Default)]
struct ManagerState {
    domains: HashMap<Arc<ReadDomain>, usize>,
    unions: HashMap<UnionKey, Arc<EqualityUnion>>,
    decodes: HashMap<DecodeKey, Arc<SharedLoad<Bitmap>>>,
    applications: HashMap<ApplicationKey, Arc<SharedLoad<Bitmap>>>,
    equality: HashMap<ApplicationKey, loading::Application>,
}
#[derive(Default)]
struct Counters {
    #[cfg(novarocks_dev_controls)]
    observed_groups: Mutex<HashMap<DecodeKey, usize>>,
    #[cfg(test)]
    pause_first_read: Option<Arc<tokio::sync::Notify>>,
    #[cfg(test)]
    pause_after_batch: Mutex<Option<Arc<tokio::sync::Notify>>>,
    reused: AtomicUsize,
    attempted: AtomicUsize,
    loaded: AtomicUsize,
    decoded_rows: AtomicUsize,
    merged: AtomicUsize,
    completed: AtomicUsize,
    row_key_batches: AtomicUsize,
    row_key_rows: AtomicUsize,
}
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct DeleteManagerDiagnostics {
    pub domains: Vec<DeleteDomainDiagnostics>,
    pub reused_applications: usize,
    pub key_payload_bytes: usize,
    pub physical_loads: usize,
    pub physical_load_attempts: usize,
    pub decoded_rows: usize,
    pub application_merges: usize,
    pub completed_applications: usize,
    pub applications: usize,
    pub buckets: usize,
    pub keys: usize,
    pub probes: usize,
    pub row_key_batches: usize,
    pub row_key_rows: usize,
    pub retained_key_bytes: usize,
    pub position_bitmap_bytes: usize,
}
/// Explicit snapshots only: these map/key capacity figures exclude allocator
/// bookkeeping and are observations, never a hard memory cap.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct DeleteDomainDiagnostics {
    pub snapshot_id: i64,
    pub applications: usize,
    pub completed_applications: usize,
    pub buckets: usize,
    pub keys: usize,
    pub probes: usize,
    pub retained_key_bytes: usize,
}
// Design: ADR-0164 (docs/adr/ADR-0164-iceberg-delete-closures-and-execution-unions.md)
pub struct DeleteManager {
    resources: Option<ConnectorExecutionResources>,
    binding: IcebergReadBinding,
    context: FileReadContext,
    state: Mutex<ManagerState>,
    counters: Arc<Counters>,
}
impl DeleteManager {
    pub fn new(binding: IcebergReadBinding, context: FileReadContext) -> Self {
        Self::with_resources(binding, context, None)
    }
    pub(super) fn with_resources(
        binding: IcebergReadBinding,
        context: FileReadContext,
        resources: Option<ConnectorExecutionResources>,
    ) -> Self {
        #[cfg(test)]
        let resources = resources.or_else(|| Some(tests::fixture_resources()));
        Self {
            resources,
            binding,
            context,
            state: Mutex::new(ManagerState::default()),
            counters: Arc::new(Counters::default()),
        }
    }
    pub fn loaded_artifacts(&self) -> Result<usize, ConnectorError> {
        Ok(self.counters.loaded.load(Ordering::Relaxed))
    }
    #[cfg(test)]
    pub(crate) fn diagnostics(&self) -> Result<DeleteManagerDiagnostics, ConnectorError> {
        let state = self.state.lock().map_err(|e| corrupt(e.to_string()))?;
        let mut d = DeleteManagerDiagnostics {
            physical_loads: self.counters.loaded.load(Ordering::Relaxed),
            physical_load_attempts: self.counters.attempted.load(Ordering::Relaxed),
            decoded_rows: self.counters.decoded_rows.load(Ordering::Relaxed),
            application_merges: self.counters.merged.load(Ordering::Relaxed),
            completed_applications: self.counters.completed.load(Ordering::Relaxed),
            applications: state.applications.len() + state.equality.len(),
            reused_applications: self.counters.reused.load(Ordering::Relaxed),
            buckets: state.unions.len(),
            row_key_batches: self.counters.row_key_batches.load(Ordering::Relaxed),
            row_key_rows: self.counters.row_key_rows.load(Ordering::Relaxed),
            ..Default::default()
        };
        d.domains = vec![DeleteDomainDiagnostics::default(); state.domains.len()];
        for (domain, id) in &state.domains {
            d.domains[*id].snapshot_id = domain.endpoint().snapshot_id();
        }
        for (key, load) in &state.applications {
            d.domains[key.domain].applications += 1;
            d.domains[key.domain].completed_applications +=
                usize::from(matches!(load.ready.get(), Some(Ok(_))));
        }
        for (key, app) in &state.equality {
            d.domains[key.domain].applications += 1;
            d.domains[key.domain].completed_applications +=
                usize::from(matches!(app.result.ready.get(), Some(Ok(()))));
        }
        for (key, union) in &state.unions {
            let domain = &mut d.domains[key.domain];
            domain.buckets += 1;
            let probes = union.probes.load(Ordering::Relaxed);
            domain.probes += probes;
            d.probes += probes;
            let usage = union.diagnostics()?;
            d.keys += usage.keys;
            domain.keys += usage.keys;
            let bytes = usage.record_capacity_bytes + usage.byte_capacity;
            d.retained_key_bytes += bytes;
            d.key_payload_bytes += usage.payload_bytes;
            domain.retained_key_bytes += bytes;
        }
        for load in state.decodes.values() {
            if let Some(Ok(bitmap)) = load.ready.get() {
                d.position_bitmap_bytes += bitmap.serialized_size();
            }
        }
        Ok(d)
    }
    #[cfg(test)]
    pub fn preview_hidden_columns(
        split: &IcebergSplit,
        schema: &Schema,
        bindings: &DeleteDomainBindings,
        mode: &DeleteEvaluationMode,
    ) -> Result<Vec<IcebergColumnHandle>, ConnectorError> {
        VerifiedDeletes::prepare(split, schema, bindings, mode, None)
            .now_or_never()
            .expect("synchronous preview")
            .map(|plan| plan.hidden)
    }

    #[cfg(test)]
    pub async fn open_split(
        &self,
        split: &IcebergSplit,
        schema: &Schema,
        bindings: &DeleteDomainBindings,
        mode: DeleteEvaluationMode,
    ) -> Result<SplitDeleteFilter, ConnectorError> {
        self.open_split_sized(
            split,
            schema,
            bindings,
            mode,
            crate::file_reader::default_parquet_reader_sizing(),
            &self.context,
            None,
        )
        .await
    }

    pub(super) async fn open_split_sized(
        &self,
        split: &IcebergSplit,
        schema: &Schema,
        bindings: &DeleteDomainBindings,
        mode: DeleteEvaluationMode,
        sizing: novarocks_fs::ReaderSizing,
        demand: &FileReadContext,
        verified: Option<VerifiedDeletes>,
    ) -> Result<SplitDeleteFilter, ConnectorError> {
        let stop = demand.bounded_cancellation();
        tokio::select! {
            biased;
            error = stop.ended() => Err(map_file_error(error)),
            result = self.prepare_filter(split, schema, bindings, mode, sizing, demand, verified) => result,
        }
    }

    async fn prepare_filter(
        &self,
        split: &IcebergSplit,
        schema: &Schema,
        bindings: &DeleteDomainBindings,
        mode: DeleteEvaluationMode,
        sizing: novarocks_fs::ReaderSizing,
        demand: &FileReadContext,
        verified: Option<VerifiedDeletes>,
    ) -> Result<SplitDeleteFilter, ConnectorError> {
        self.context.check_active().map_err(map_file_error)?;
        let VerifiedDeletes { sides, hidden } = match verified {
            Some(plan) => plan,
            None => VerifiedDeletes::prepare(split, schema, bindings, &mode, Some(demand)).await?,
        };
        let mut loaded = self.load_sides(split, sides, sizing, demand).await?;
        demand.check_active().map_err(map_file_error)?;
        let verdict = match mode {
            DeleteEvaluationMode::ExcludeDeleted => FilterVerdict::Exclude(loaded.remove(0)),
            DeleteEvaluationMode::VisibleDifference { .. } => FilterVerdict::Difference {
                from: loaded.remove(0),
                to: loaded.remove(0),
            },
        };
        let probe_groups = ProbeGroup::from_verdict(&verdict);
        Ok(SplitDeleteFilter {
            verdict,
            probe_groups,
            row_bindings: Mutex::new(None),
            counters: self.counters.clone(),
            data_file_path: Arc::from(split.path()),
            sequence: split
                .data_sequence_number()
                .ok_or_else(|| corrupt("Iceberg split requires data sequence"))?,
            hidden_columns: hidden,
        })
    }
}
async fn hidden_columns(
    sides: &[SidePlan],
    schema: &Schema,
    context: Option<&FileReadContext>,
) -> Result<Vec<IcebergColumnHandle>, ConnectorError> {
    let mut fields = HashSet::new();
    let mut columns = BTreeMap::new();
    let mut groups = HashSet::new();
    for side in sides {
        for (index, (_, fact)) in side.members.iter().enumerate() {
            if index % 128 == 0
                && let Some(context) = context
            {
                loading::cooperate(context).await?;
            }
            if let DeleteKind::Equality(group) = fact.kind()
                && groups.insert(group)
            {
                for (index, (id, _)) in group.fields().iter().enumerate() {
                    if index % 128 == 0
                        && let Some(context) = context
                    {
                        loading::cooperate(context).await?;
                    }
                    if fields.insert(*id) {
                        columns.insert(
                            top_level_schema_position(schema, *id)?,
                            IcebergColumnHandle::base_column_of(schema, *id)?,
                        );
                    }
                }
            }
        }
    }
    Ok(columns.into_values().collect())
}
struct BoundDomain {
    schema: Schema,
    partition_types: HashMap<i32, crate::iceberg::spec::StructType>,
    specs: HashMap<i32, PartitionSpec>,
    groups: HashMap<Vec<i32>, EqualityFieldGroup>,
}
impl BoundDomain {
    fn new(domain: &ReadDomain) -> Result<Self, ConnectorError> {
        let schema = domain
            .endpoint()
            .schema()
            .map_err(|e| corrupt(e.to_string()))?;
        let specs = domain
            .endpoint()
            .partition_spec_jsons()
            .iter()
            .map(|(id, json)| {
                let spec: PartitionSpec =
                    serde_json::from_str(json).map_err(|e| corrupt(e.to_string()))?;
                if *id != spec.spec_id() {
                    return Err(corrupt(
                        "Pinned partition spec ID differs from its definition",
                    ));
                }
                Ok((*id, spec))
            })
            .collect::<Result<HashMap<_, _>, ConnectorError>>()?;
        let partition_types = domain
            .endpoint()
            .partition_type_jsons()
            .keys()
            .map(|id| {
                domain
                    .endpoint()
                    .partition_type(*id)
                    .map(|ty| (*id, ty))
                    .map_err(|e| corrupt(e.to_string()))
            })
            .collect::<Result<HashMap<_, _>, _>>()?;
        Ok(Self {
            schema,
            partition_types,
            specs,
            groups: HashMap::new(),
        })
    }
    fn partition(&self, id: i32, json: &str) -> Result<TypedPartition, ConnectorError> {
        let spec = self
            .specs
            .get(&id)
            .ok_or_else(|| corrupt("Partition spec is not pinned by read domain"))?;
        let partition_type = self
            .partition_types
            .get(&id)
            .ok_or_else(|| corrupt("Partition storage type is not pinned by read domain"))?;
        let values = crate::delete_semantics::decode_partition_data_json_with_type(
            spec,
            partition_type,
            json,
        )
        .map_err(|e| corrupt(e.to_string()))?;
        TypedPartition::bind_type(spec, partition_type, &values).map_err(|e| corrupt(e.to_string()))
    }
    fn group(&mut self, ids: &[i32]) -> Result<EqualityFieldGroup, ConnectorError> {
        let mut canonical = ids.to_vec();
        canonical.sort_unstable();
        if canonical.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(corrupt("Equality field IDs contain duplicates"));
        }
        if let Some(group) = self.groups.get(&canonical) {
            return Ok(group.clone());
        }
        let group = EqualityFieldGroup::bind(&canonical, &self.schema)
            .map_err(|e| corrupt(e.to_string()))?;
        self.groups.insert(canonical, group.clone());
        Ok(group)
    }
}
struct SidePlan {
    domain: Arc<ReadDomain>,
    members: Vec<(IcebergDeleteFile, Arc<DeleteFact>)>,
}
fn ordinary_domain<'a>(
    split: &IcebergSplit,
    bindings: &'a DeleteDomainBindings,
) -> Result<&'a Arc<ReadDomain>, ConnectorError> {
    match bindings {
        DeleteDomainBindings::Single(domain) => Ok(domain),
        DeleteDomainBindings::Window { from, to } if split.read_domain() == from => Ok(from),
        DeleteDomainBindings::Window { to, .. } if split.read_domain() == to => Ok(to),
        _ => Err(corrupt(
            "Iceberg split domain is not pinned by its relation",
        )),
    }
}
/// Moved from this split's preparation to its own stream, never cached by path.
pub(super) struct VerifiedDeletes {
    sides: Vec<SidePlan>,
    pub(super) hidden: Vec<IcebergColumnHandle>,
}
impl VerifiedDeletes {
    pub(super) async fn prepare(
        split: &IcebergSplit,
        schema: &Schema,
        bindings: &DeleteDomainBindings,
        mode: &DeleteEvaluationMode,
        context: Option<&FileReadContext>,
    ) -> Result<Self, ConnectorError> {
        let sides = plan_sides(split, schema, bindings, mode, context).await?;
        let hidden = hidden_columns(&sides, schema, context).await?;
        Ok(Self { sides, hidden })
    }
}

async fn plan_sides(
    split: &IcebergSplit,
    schema: &Schema,
    bindings: &DeleteDomainBindings,
    mode: &DeleteEvaluationMode,
    context: Option<&FileReadContext>,
) -> Result<Vec<SidePlan>, ConnectorError> {
    use super::split::IcebergSplitDeletes;
    type Members<'a> =
        Box<dyn Iterator<Item = Result<IcebergDeleteFile, ConnectorError>> + Send + 'a>;
    let mut requests: Vec<(Arc<ReadDomain>, Arc<ReadDomain>, Members<'_>)> = Vec::new();
    match mode {
        DeleteEvaluationMode::ExcludeDeleted => requests.push((
            ordinary_domain(split, bindings)?.clone(),
            split.read_domain().clone(),
            match split.deletes() {
                IcebergSplitDeletes::Decoded(files) => Box::new(files.iter().cloned().map(Ok)),
                IcebergSplitDeletes::Planned(view) => Box::new(
                    view.members()
                        .map(|fact| IcebergDeleteFile::from_fact(fact)),
                ),
            },
        )),
        DeleteEvaluationMode::VisibleDifference { from, to } => {
            let DeleteDomainBindings::Window {
                from: expected_from,
                to: expected_to,
            } = bindings
            else {
                return Err(corrupt(
                    "Visibility difference requires independently pinned From/To domains",
                ));
            };
            requests.push((
                expected_from.clone(),
                from.read_domain.clone(),
                Box::new(from.deletes.iter().cloned().map(Ok)),
            ));
            requests.push((
                expected_to.clone(),
                to.read_domain.clone(),
                Box::new(to.deletes.iter().cloned().map(Ok)),
            ));
        }
    }
    let mut sides = Vec::new();
    for (expected, received, deletes) in requests {
        if expected != received {
            return Err(corrupt(
                "Iceberg received read domain differs from independently pinned relation",
            ));
        }
        let mut bound = BoundDomain::new(&received)?;
        if bound.schema != *schema {
            return Err(corrupt(
                "Iceberg relation schema differs from pinned read domain",
            ));
        }
        let mut applied = Vec::new();
        for delete in deletes {
            if applied.len() % 128 == 0
                && let Some(context) = context
            {
                loading::cooperate(context).await?;
            }
            applied.push(delete?);
        }
        validate_split_delete_cost(split, &applied)?;
        let data = DataFileFact::try_new(
            split.path(),
            DataSequenceNumber::try_new(
                split
                    .data_sequence_number()
                    .ok_or_else(|| corrupt("Iceberg data sequence is missing"))?,
            )
            .map_err(|e| corrupt(e.to_string()))?,
            bound.partition(split.partition_spec_id(), split.partition_data_json())?,
            split.file_record_count() as u64,
            FileMetrics::default(),
        )
        .map_err(|e| corrupt(e.to_string()))?;
        let mut members = Vec::new();
        let mut seen = HashSet::new();
        for (index, delete) in applied.into_iter().enumerate() {
            if index % 128 == 0
                && let Some(context) = context
            {
                loading::cooperate(context).await?;
            }
            let fact = Arc::new(bind_delete(&mut bound, &delete)?);
            if seen.insert(fact.application().clone()) {
                members.push((delete, fact));
            }
        }
        // Carry one original position source across chunks so that a
        // second DV or a mix of positions and a DV still fails validation.
        let mut prior = None;
        for start in (0..members.len().max(1)).step_by(128) {
            if let Some(context) = context {
                loading::cooperate(context).await?;
            }
            let part = &members[start..members.len().min(start + 128)];
            validate_normalized_closure(
                &expected,
                received.clone(),
                &data,
                prior
                    .clone()
                    .into_iter()
                    .chain(part.iter().map(|(_, fact)| fact.clone())),
            )
            .map_err(|e| corrupt(e.to_string()))?;
            if prior.is_none() {
                prior = part
                    .iter()
                    .find(|(_, f)| !matches!(f.kind(), DeleteKind::Equality(_)))
                    .map(|(_, f)| f.clone());
            }
        }
        sides.push(SidePlan {
            domain: received,
            members,
        });
    }
    Ok(sides)
}
fn bind_delete(
    bound: &mut BoundDomain,
    delete: &IcebergDeleteFile,
) -> Result<DeleteFact, ConnectorError> {
    if delete
        .decryption_data()
        .is_some_and(|data| !data.key_metadata().is_empty() || !data.aad_prefix().is_empty())
    {
        return Err(unsupported("Encrypted delete files are unsupported"));
    }
    let format = match delete.format() {
        IcebergFileFormat::Parquet => DeleteFormat::Parquet,
        IcebergFileFormat::Orc => DeleteFormat::Orc,
        IcebergFileFormat::Avro => DeleteFormat::Avro,
        IcebergFileFormat::Puffin => DeleteFormat::Puffin,
    };
    let kind = match delete.content() {
        IcebergDeleteFileContent::EqualityDeletes => {
            DeleteKind::Equality(bound.group(delete.equality_field_ids())?)
        }
        IcebergDeleteFileContent::PositionDeletes
            if delete.format() == IcebergFileFormat::Puffin =>
        {
            DeleteKind::DeletionVector {
                exact_target: Arc::from(
                    delete
                        .referenced_data_file()
                        .ok_or_else(|| corrupt("DV requires exact referenced target"))?,
                ),
            }
        }
        _ => DeleteKind::Position {
            exact_target: delete.referenced_data_file().map(Arc::from),
        },
    };
    let address = if let (Some(offset), Some(length)) =
        (delete.content_offset(), delete.content_size_in_bytes())
    {
        DeleteContentAddress::puffin(
            delete.path(),
            offset,
            length,
            delete.file_size_in_bytes() as u64,
        )
    } else {
        DeleteContentAddress::file(delete.path())
    }
    .map_err(|e| corrupt(e.to_string()))?;
    DeleteFact::try_new(DeleteFactParams {
        address,
        kind,
        sequence: DataSequenceNumber::try_new(delete.data_sequence_number())
            .map_err(|e| corrupt(e.to_string()))?,
        partition: bound.partition(delete.partition_spec_id(), delete.partition_data_json())?,
        read: DeleteReadFacts {
            format,
            file_size: delete.file_size_in_bytes() as u64,
            record_count: delete.record_count() as u64,
            key_metadata: Arc::from(
                delete
                    .decryption_data()
                    .map_or(&[][..], |d| d.key_metadata()),
            ),
        },
        metrics: FileMetrics::default(),
    })
    .map_err(|e| corrupt(e.to_string()))
}
struct ResolvedDeletes {
    positions: Arc<RoaringTreemap>,
    equality: Vec<Arc<EqualityUnion>>,
}
impl ResolvedDeletes {
    fn is_empty(&self) -> bool {
        self.positions.is_empty() && self.equality.is_empty()
    }
    fn position_mask(&self, positions: &UInt64Array) -> Vec<bool> {
        (0..positions.len())
            .map(|row| self.positions.contains(positions.value(row)))
            .collect()
    }
}
enum FilterVerdict {
    Exclude(ResolvedDeletes),
    Difference {
        from: ResolvedDeletes,
        to: ResolvedDeletes,
    },
}
struct ProbeGroup {
    group: EqualityFieldGroup,
    from: Vec<Arc<EqualityUnion>>,
    to: Vec<Arc<EqualityUnion>>,
}
impl ProbeGroup {
    fn from_verdict(verdict: &FilterVerdict) -> Vec<Self> {
        let mut groups = Vec::<Self>::new();
        let mut indices = HashMap::new();
        let mut add = |unions: &[Arc<EqualityUnion>], is_from: bool| {
            for union in unions {
                let index = *indices.entry(union.group.clone()).or_insert_with(|| {
                    let index = groups.len();
                    groups.push(Self {
                        group: union.group.clone(),
                        from: Vec::new(),
                        to: Vec::new(),
                    });
                    index
                });
                if is_from {
                    groups[index].from.push(union.clone());
                } else {
                    groups[index].to.push(union.clone());
                }
            }
        };
        match verdict {
            FilterVerdict::Exclude(to) => add(&to.equality, false),
            FilterVerdict::Difference { from, to } => {
                add(&from.equality, true);
                add(&to.equality, false);
            }
        }
        groups
    }
}
struct SplitRowBindings {
    schema: arrow::datatypes::SchemaRef,
    columns: Vec<Arc<EqualityColumnBinding>>,
}
pub struct SplitDeleteFilter {
    verdict: FilterVerdict,
    probe_groups: Vec<ProbeGroup>,
    row_bindings: Mutex<Option<SplitRowBindings>>,
    counters: Arc<Counters>,
    data_file_path: Arc<str>,
    sequence: i64,
    hidden_columns: Vec<IcebergColumnHandle>,
}
impl std::fmt::Debug for SplitDeleteFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitDeleteFilter")
            .field("data_file_path", &self.data_file_path)
            .finish_non_exhaustive()
    }
}
impl SplitDeleteFilter {
    pub fn required_hidden_columns(&self) -> &[IcebergColumnHandle] {
        &self.hidden_columns
    }
    pub fn is_empty(&self) -> bool {
        matches!(&self.verdict,FilterVerdict::Exclude(applied) if applied.is_empty())
    }
    pub fn evaluate(
        &self,
        batch: &RecordBatch,
        positions: &UInt64Array,
    ) -> Result<BooleanArray, ConnectorError> {
        if positions.len() != batch.num_rows() || positions.null_count() != 0 {
            return Err(corrupt("Iceberg absolute position count/null mismatch"));
        }
        let bindings = {
            let mut slot = self
                .row_bindings
                .lock()
                .map_err(|e| corrupt(e.to_string()))?;
            let schema = batch.schema();
            if let Some(bound) = slot.as_ref() {
                if !Arc::ptr_eq(&bound.schema, &schema) && bound.schema != schema {
                    return Err(corrupt(
                        "Iceberg split projected batch schema changed after binding",
                    ));
                }
            } else {
                let columns = self
                    .probe_groups
                    .iter()
                    .map(|group| {
                        EqualityColumnBinding::bind_materialized_page(schema.clone(), &group.group)
                            .map(Arc::new)
                            .map_err(corrupt)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                *slot = Some(SplitRowBindings { schema, columns });
            }
            slot.as_ref().expect("bound split columns").columns.clone()
        };
        let (mut from_mask, mut to_mask) = match &self.verdict {
            FilterVerdict::Exclude(to) => {
                (vec![false; batch.num_rows()], to.position_mask(positions))
            }
            FilterVerdict::Difference { from, to } => {
                (from.position_mask(positions), to.position_mask(positions))
            }
        };
        // Retain only one field group's keys at a time, shared by all scopes/endpoints.
        for (group, columns) in self.probe_groups.iter().zip(bindings) {
            let mut rows = columns
                .rows_after_schema_validation(batch)
                .map_err(corrupt)?;
            self.counters
                .row_key_batches
                .fetch_add(1, Ordering::Relaxed);
            self.counters
                .row_key_rows
                .fetch_add(batch.num_rows(), Ordering::Relaxed);
            for row in 0..batch.num_rows() {
                let key = key_storage::Key::new(rows.key(row).map_err(corrupt)?);
                for union in &group.from {
                    from_mask[row] |= union.deletes(key, self.sequence)?;
                }
                for union in &group.to {
                    to_mask[row] |= union.deletes(key, self.sequence)?;
                }
            }
        }
        let keep: Vec<bool> = match &self.verdict {
            FilterVerdict::Exclude(_) => to_mask.into_iter().map(|v| !v).collect(),
            FilterVerdict::Difference { .. } => {
                if from_mask
                    .iter()
                    .zip(&to_mask)
                    .any(|(from, to)| *from && !*to)
                {
                    return Err(unsupported(
                        "Iceberg change window makes a previously deleted row visible",
                    ));
                }
                from_mask
                    .into_iter()
                    .zip(to_mask)
                    .map(|(from, to)| !from && to)
                    .collect()
            }
        };
        Ok(BooleanArray::from(keep))
    }
}

fn top_level_schema_position(
    table_schema: &Schema,
    field_id: i32,
) -> Result<usize, ConnectorError> {
    table_schema
        .as_struct()
        .fields()
        .iter()
        .position(|field| field.id == field_id)
        .ok_or_else(|| {
            corrupt(format!(
                "iceberg field id {field_id} is not a top-level field of the frozen table schema"
            ))
        })
}

/// Project one frozen delete descriptor onto the crate's physical read spec.
fn physical_delete_spec(
    delete: &IcebergDeleteFile,
) -> Result<IcebergDeleteFileSpec, ConnectorError> {
    let length = u64::try_from(delete.file_size_in_bytes()).map_err(|_| {
        corrupt(format!(
            "iceberg delete file {} has a negative file size",
            delete.path()
        ))
    })?;
    let file_format = match delete.format() {
        IcebergFileFormat::Parquet => PhysicalDeleteFormat::Parquet,
        IcebergFileFormat::Puffin => PhysicalDeleteFormat::Puffin,
        IcebergFileFormat::Orc | IcebergFileFormat::Avro => {
            return Err(unsupported(format!(
                "iceberg delete file {} is neither parquet nor puffin",
                delete.path()
            )));
        }
    };
    let file_content = match delete.content() {
        IcebergDeleteFileContent::PositionDeletes => PhysicalDeleteContent::PositionDeletes,
        IcebergDeleteFileContent::EqualityDeletes => PhysicalDeleteContent::EqualityDeletes,
    };
    Ok(IcebergDeleteFileSpec {
        path: delete.path().to_string(),
        file_format,
        file_content,
        length: Some(length),
        content_offset: delete.content_offset(),
        content_size_in_bytes: delete.content_size_in_bytes(),
        referenced_data_file: delete.referenced_data_file().map(str::to_string),
    })
}

/// Reuse the crate's single delete-apply cost bound.
///
/// Restating the 1024-file / 512-MiB limits here would create a second
/// authority that could drift from the one every other reader is admitted
/// against. The projection below carries only what the bound reads -- the data
/// file's identity and each attached delete's size -- and is handed to nothing
/// else.
///
/// Each independently pinned endpoint is admitted against the existing bound.
/// Window domains retain separate unions; their summed memory/work is reported
/// explicitly rather than disguised as one incomplete closure.
fn validate_split_delete_cost(
    split: &IcebergSplit,
    applied: &[IcebergDeleteFile],
) -> Result<(), ConnectorError> {
    let mut delete_files = Vec::with_capacity(applied.len());
    for delete in applied {
        let file_format = match delete.format() {
            IcebergFileFormat::Parquet => crate::scan_model::IcebergDeleteFileFormat::Parquet,
            IcebergFileFormat::Puffin => crate::scan_model::IcebergDeleteFileFormat::Puffin,
            IcebergFileFormat::Orc | IcebergFileFormat::Avro => {
                return Err(unsupported(format!(
                    "iceberg delete file {} is neither parquet nor puffin",
                    delete.path()
                )));
            }
        };
        let file_content = match delete.content() {
            IcebergDeleteFileContent::PositionDeletes => {
                crate::scan_model::IcebergDeleteFileContent::Position
            }
            IcebergDeleteFileContent::EqualityDeletes => {
                crate::scan_model::IcebergDeleteFileContent::Equality
            }
        };
        delete_files.push(crate::scan_model::IcebergDeleteFileInfo {
            path: delete.path().to_string(),
            file_format,
            file_content,
            length: Some(delete.file_size_in_bytes()),
            content_offset: delete.content_offset(),
            content_size_in_bytes: delete.content_size_in_bytes(),
            sequence_number: Some(delete.data_sequence_number()),
            partition_spec_id: Some(delete.partition_spec_id()),
            partition_data_json: Some(delete.partition_data_json().to_string()),
            record_count: Some(delete.record_count()),
            partition_key: None,
            referenced_data_file: delete.referenced_data_file().map(str::to_string),
            equality_column_names: Vec::new(),
            equality_field_ids: delete.equality_field_ids().to_vec(),
        });
    }
    validate_delete_apply_cost(&crate::scan_model::IcebergDataFileInfo {
        path: split.path().to_string(),
        size: split.file_size(),
        row_count: Some(split.file_record_count()),
        column_stats: None,
        partition_spec_id: Some(split.partition_spec_id()),
        partition_key: None,
        first_row_id: split.file_first_row_id(),
        data_sequence_number: split.data_sequence_number(),
        ivm_change_op: None,
        included_positions: None,
        delete_files,
        manifest_path: None,
        partition_values: Vec::new(),
    })
}

#[cfg(test)]
mod tests;
