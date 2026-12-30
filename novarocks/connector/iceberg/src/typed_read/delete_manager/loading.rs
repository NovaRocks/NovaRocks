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

//! The manager retains outcomes, never the file reader. A waiter owns only
//! the applications it actually needs and can poll their shared physical read.
use super::*;
use futures::{StreamExt, stream::FuturesUnordered};
use novarocks_fs::FileReadTurn;
use std::sync::{OnceLock, Weak};

type Outcome = Result<(), ConnectorError>;
type Read = Shared<BoxFuture<'static, Outcome>>;
type Pending = FuturesUnordered<BoxFuture<'static, Result<bool, ConnectorError>>>;

tokio::task_local! {
    // Installed only for a poll, including when an existing reader changes drivers.
    static POLLER: Option<FileReadTurn>;
}

fn current_turn() -> Option<BoxFuture<'static, ()>> {
    let wait = POLLER
        .try_with(|turn| turn.as_ref().and_then(|turn| turn()))
        .ok()??;
    // Charge this poll and discard the caller's turn before suspending.
    wait.now_or_never()
        .is_none()
        .then(|| tokio::task::yield_now().boxed())
}

pub(super) async fn cooperate(context: &FileReadContext) -> Outcome {
    context.check_active().map_err(map_file_error)?;
    if let Some(yielded) = context.turn.as_ref().and_then(|turn| turn()) {
        yielded.await;
    }
    context.check_active().map_err(map_file_error)
}

#[derive(Default)]
pub(super) struct Completion {
    pub(super) ready: OnceLock<Outcome>,
    changed: tokio::sync::Notify,
}
impl Completion {
    fn publish(&self, result: Outcome) {
        if self.ready.set(result).is_ok() {
            self.changed.notify_waiters();
        }
    }
}

#[derive(Default)]
pub(super) struct Application {
    pub(super) result: Arc<Completion>,
    demand: Weak<Demand>,
}

struct Demand {
    read: Arc<Read>,
    result: Arc<Completion>,
}
// An application can fail before its siblings. Register all notifications,
// but poll the physical reader only once on behalf of this driver.
async fn drive(demands: Vec<Arc<Demand>>, owned: bool) -> Result<bool, ConnectorError> {
    let outcomes = futures::future::try_join_all(demands.iter().map(|demand| async move {
        let changed = demand.result.changed.notified();
        if demand.result.ready.get().is_none() {
            changed.await;
        }
        demand
            .result
            .ready
            .get()
            .expect("published before notification")
            .clone()
    }));
    tokio::select! {
        biased;
        result = outcomes => { result?; },
        read = demands[0].read.as_ref().clone() => {
            read?;
            for demand in &demands {
                demand.result.ready.get().ok_or_else(|| corrupt(
                    "Iceberg physical read ended without an application result"
                ))?.clone()?;
            }
        },
    }
    Ok(owned)
}

// The strong demands keep their physical identity stable until registration.
type Joined = HashMap<usize, Vec<Arc<Demand>>>;

struct Candidate {
    key: ApplicationKey,
    union: Arc<EqualityUnion>,
    sequence: i64,
}
struct Group {
    decode: DecodeKey,
    delete: IcebergDeleteFile,
    applications: Vec<Candidate>,
}
struct Target {
    result: Arc<Completion>,
    interest: Arc<OnceLock<Weak<Demand>>>,
    union: Arc<EqualityUnion>,
    sequence: i64,
}

// Design: ADR-0347 (docs/adr/ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md)
struct PhysicalRead {
    decode: DecodeKey,
    context: FileReadContext,
    binding: IcebergReadBinding,
    counters: Arc<Counters>,
    resources: ConnectorExecutionResources,
    targets: Vec<Target>,
    columns: OnceLock<EqualityColumnBinding>,
}

impl PhysicalRead {
    #[cfg(novarocks_dev_controls)]
    fn observe(&self, group: usize, phase: &str, ready: usize) {
        let Some(slot) = self.binding.test_observation() else {
            return;
        };
        let Some(scope) = self
            .binding
            .request_context()
            .and_then(|context| context.range_scope())
        else {
            return;
        };
        slot.reader(scope, || {
            let (hi, lo, attempt, task_hi, task_lo, node) = scope.parts();
            let Ok(mut groups) = self.counters.observed_groups.lock() else { return; };
            let next = groups.len();
            let decode = *groups.entry(self.decode.clone()).or_insert(next);
            drop(groups);
            let mut seen = HashSet::new();
            let mut blocks = 0;
            let mut payload = 0;
            for target in &self.targets {
                if seen.insert(Arc::as_ptr(&target.union)) && let Ok(usage)=target.union.diagnostics() {
                    blocks += usage.record_capacity_bytes + usage.byte_capacity;
                    payload += usage.payload_bytes;
                }
            }
            println!("{} execution_id={hi}:{lo} attempt={attempt} task={task_hi}:{task_lo} plan_node={node} group={group} decode={decode} phase={phase} ready={ready} blocks={blocks} payload={payload}",
                novarocks_observation_markers::ICEBERG_EQUALITY_INDEX);
        });
    }

    async fn merge(&self, batch: RecordBatch) -> Outcome {
        #[cfg(test)]
        self.counters
            .max_equality_columns
            .fetch_max(batch.num_columns(), Ordering::Relaxed);
        self.counters
            .decoded_rows
            .fetch_add(batch.num_rows(), Ordering::Relaxed);
        let group = &self.targets[0].union.group;
        if self.columns.get().is_none() {
            let columns = EqualityColumnBinding::bind(batch.schema(), group)
                .map_err(crate::file_reader::corrupt_delete_content)?;
            let _ = self.columns.set(columns);
        }
        let columns = self.columns.get().expect("first batch bound");
        columns
            .validate_schema(&batch.schema())
            .map_err(crate::file_reader::corrupt_delete_content)?;
        let mut rows = columns
            .rows_after_schema_validation(&batch)
            .map_err(crate::file_reader::corrupt_delete_content)?;
        for row in 0..batch.num_rows() {
            if row % 256 == 0 {
                cooperate(&self.context).await?;
                self.resources.checkpoint()?;
            }
            let key = key_storage::Key::new(
                rows.key(row)
                    .map_err(crate::file_reader::corrupt_delete_content)?,
            );
            for target in &self.targets {
                if target
                    .interest
                    .get()
                    .expect("installed demand")
                    .strong_count()
                    == 0
                    || target.result.ready.get().is_some()
                {
                    continue;
                }
                if let Err(error) = target.union.merge(key, target.sequence, || {
                    self.context.check_active().map_err(map_file_error)?;
                    self.resources.checkpoint().map(|_| ())
                }) {
                    self.context.check_active().map_err(map_file_error)?;
                    self.resources.checkpoint()?;
                    if matches!(
                        error.kind(),
                        ConnectorErrorKind::Interrupted
                            | ConnectorErrorKind::Cancelled
                            | ConnectorErrorKind::DeadlineExceeded
                    ) {
                        return Err(error);
                    }
                    if let Some(_live) = target.interest.get().expect("installed demand").upgrade()
                    {
                        target.result.publish(Err(error));
                    }
                }
            }
        }
        #[cfg(test)]
        {
            let pause = self.counters.pause_after_batch.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.notified().await;
            }
        }
        Ok(())
    }

    async fn run(self, delete: IcebergDeleteFile, read_options: DeleteReadOptions) -> Outcome {
        self.context.check_active().map_err(map_file_error)?;
        self.resources.checkpoint()?;
        let _group = self.counters.attempted.fetch_add(1, Ordering::Relaxed) + 1;
        #[cfg(novarocks_dev_controls)]
        self.observe(_group, "open", 0);
        #[cfg(test)]
        if _group == 1
            && let Some(pause) = &self.counters.pause_first_read
        {
            pause.notified().await;
        }
        let result = async {
            let access = self
                .binding
                .resolve_file_input(
                    delete.path(),
                    &self.context,
                    self.decode
                        .live
                        .map(|(uuid, id)| novarocks_fs::FileReference::Snapshot(uuid, id)),
                )
                .await?;
            let spec = physical_delete_spec(&delete)?;
            #[cfg(test)]
            let _reader = self.counters.observe_equality_reader();
            visit_bound_equality_batches(
                &spec,
                &self.targets[0].union.group,
                &access,
                &self.context,
                read_options,
                |batch| self.merge(batch),
            )
            .await
        }
        .await;
        self.context.check_active().map_err(map_file_error)?;
        self.resources.checkpoint()?;
        if let Err(error) = &result {
            if matches!(
                error.kind(),
                ConnectorErrorKind::Interrupted
                    | ConnectorErrorKind::Cancelled
                    | ConnectorErrorKind::DeadlineExceeded
            ) {
                return result;
            }
        } else {
            self.counters.loaded.fetch_add(1, Ordering::Relaxed);
        }
        let mut _ready = 0usize;
        for target in &self.targets {
            if target.result.ready.get().is_some() {
                continue;
            }
            if let Some(_live) = target.interest.get().expect("installed demand").upgrade() {
                self.context.check_active().map_err(map_file_error)?;
                self.resources.checkpoint()?;
                if result.is_ok() {
                    _ready += 1;
                    self.counters.merged.fetch_add(1, Ordering::Relaxed);
                    self.counters.completed.fetch_add(1, Ordering::Relaxed);
                }
                target.result.publish(result.clone());
            }
        }
        #[cfg(novarocks_dev_controls)]
        self.observe(
            _group,
            if result.is_ok() { "complete" } else { "failed" },
            _ready,
        );
        Ok(())
    }
}

impl Application {
    // Upgrade before inspecting the result: a failed upgrade implies that
    // no owner of the old read can publish after this check.
    fn join(&self, joined: &mut Joined, counters: &Counters) -> Result<bool, ConnectorError> {
        let shared = self.demand.upgrade();
        if let Some(outcome) = self.result.ready.get() {
            outcome.clone()?;
        } else if let Some(demand) = shared {
            joined
                .entry(Arc::as_ptr(&demand.read) as usize)
                .or_default()
                .push(demand);
        } else {
            return Ok(false);
        }
        counters.reused.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }
}

impl DeleteManager {
    fn resources(&self) -> Result<&ConnectorExecutionResources, ConnectorError> {
        self.resources.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg equality index requires admitted Task resources",
            )
        })
    }

    fn start(
        &self,
        group: Group,
        read_options: DeleteReadOptions,
        pending: &Pending,
        joined: &mut Joined,
    ) -> Result<bool, ConnectorError> {
        let mut state = self.state.lock().map_err(|e| corrupt(e.to_string()))?;
        let mut targets = Vec::new();
        let mut interests = Vec::new();
        for candidate in group.applications {
            let app = &state.equality[&candidate.key];
            if app.join(joined, &self.counters)? {
                continue;
            }
            let interest = Arc::new(OnceLock::new());
            targets.push(Target {
                result: app.result.clone(),
                interest: interest.clone(),
                union: candidate.union,
                sequence: candidate.sequence,
            });
            interests.push((candidate.key, interest));
        }
        if targets.is_empty() {
            return Ok(false);
        }
        let mut context = self.context.clone();
        context.turn = Some(Arc::new(current_turn));
        let read = PhysicalRead {
            decode: group.decode,
            context,
            binding: self.binding.clone(),
            counters: self.counters.clone(),
            resources: self.resources()?.clone(),
            targets,
            columns: OnceLock::new(),
        }
        .run(group.delete, read_options)
        .boxed()
        .shared();
        let read = Arc::new(read);
        let mut owned = Vec::new();
        for (key, interest) in interests {
            let app = state
                .equality
                .get_mut(&key)
                .expect("registered application");
            let demand = Arc::new(Demand {
                result: app.result.clone(),
                read: read.clone(),
            });
            app.demand = Arc::downgrade(&demand);
            assert!(interest.set(app.demand.clone()).is_ok());
            owned.push(demand);
        }
        pending.push(drive(owned, true).boxed());
        Ok(true)
    }

    pub(super) async fn load_sides(
        &self,
        split: &IcebergSplit,
        sides: Vec<SidePlan>,
        read_options: DeleteReadOptions,
        demand: &FileReadContext,
    ) -> Result<Vec<ResolvedDeletes>, ConnectorError> {
        let mut loaded = Vec::new();
        let mut groups = Vec::<Group>::new();
        let mut index = HashMap::new();
        let mut positions = Vec::new();
        let mut applications = HashSet::new();
        let mut pending = Pending::new();
        let mut joined = Joined::new();
        for side in sides {
            let uuid = *side.domain.endpoint().table_uuid().as_bytes();
            let domain = {
                let mut state = self.state.lock().map_err(|e| corrupt(e.to_string()))?;
                let next = state.domains.len();
                *state.domains.entry(side.domain).or_insert(next)
            };
            let mut unions = Vec::new();
            let mut seen = HashSet::new();
            for (ordinal, (delete, fact)) in side.members.into_iter().enumerate() {
                if ordinal % 64 == 0 {
                    cooperate(demand).await?;
                }
                let group = match fact.kind() {
                    DeleteKind::Equality(group) => Some(group.clone()),
                    _ => None,
                };
                let target = group.is_none().then(|| Arc::from(split.path()));
                let decode = DecodeKey {
                    live: delete.added_snapshot_id().map(|id| (uuid, id)),
                    address: fact.address().clone(),
                    format: fact.read().format,
                    size: fact.read().file_size,
                    key_metadata: fact.read().key_metadata.clone(),
                    group: group.clone(),
                    target: target.clone(),
                };
                let key = ApplicationKey {
                    domain,
                    application: fact.application().clone(),
                    target,
                };
                let Some(group) = group else {
                    positions.push((loaded.len(), delete, decode, key));
                    continue;
                };
                let bucket = UnionKey {
                    domain,
                    scope: fact.equality_scope(),
                    group,
                };
                let resources = self.resources()?;
                let union = {
                    let mut state = self.state.lock().map_err(|e| corrupt(e.to_string()))?;
                    let union = state
                        .unions
                        .entry(bucket)
                        .or_insert_with_key(|k| {
                            Arc::new(EqualityUnion::new(
                                k.group.clone(),
                                ConnectorAllocator::new(resources.clone()),
                            ))
                        })
                        .clone();
                    if seen.insert(Arc::as_ptr(&union) as usize) {
                        unions.push(union.clone());
                    }
                    if !applications.insert(key.clone())
                        || state
                            .equality
                            .entry(key.clone())
                            .or_default()
                            .join(&mut joined, &self.counters)?
                    {
                        continue;
                    }
                    union
                };
                let entry = *index.entry(decode).or_insert_with_key(|_decode| {
                    groups.push(Group {
                        decode: _decode.clone(),
                        delete,
                        applications: Vec::new(),
                    });
                    groups.len() - 1
                });
                groups[entry].applications.push(Candidate {
                    key,
                    union,
                    sequence: fact.sequence().get(),
                });
            }
            loaded.push(ResolvedDeletes {
                positions: Arc::default(),
                equality: unions,
            });
        }
        let mut groups = groups.into_iter();
        let mut active = false;
        POLLER
            .scope(demand.turn.clone(), async {
                loop {
                    cooperate(demand).await?;
                    if !active && let Some(group) = groups.next() {
                        active = self.start(group, read_options, &pending, &mut joined)?;
                        if !active {
                            continue;
                        }
                    }
                    for (_, demands) in joined.drain() {
                        pending.push(drive(demands, false).boxed());
                    }
                    let Some(done) = pending.next().await else {
                        break;
                    };
                    if done? {
                        active = false;
                    }
                }
                Ok::<_, ConnectorError>(())
            })
            .await?;
        for (side, delete, decode, key) in positions {
            cooperate(demand).await?;
            let bitmap = self
                .position(split, delete, decode, key, read_options)
                .await?;
            let existing = &mut loaded[side].positions;
            if existing.is_empty() {
                *existing = bitmap;
            } else if !Arc::ptr_eq(existing, &bitmap) {
                *Arc::make_mut(existing) |= bitmap.as_ref();
            }
        }
        Ok(loaded)
    }

    async fn position(
        &self,
        split: &IcebergSplit,
        delete: IcebergDeleteFile,
        decode_key: DecodeKey,
        application_key: ApplicationKey,
        read_options: DeleteReadOptions,
    ) -> Result<Bitmap, ConnectorError> {
        let live = decode_key.live;
        let (decode, application) = {
            let mut state = self.state.lock().map_err(|e| corrupt(e.to_string()))?;
            let decode = state.decodes.entry(decode_key).or_default().clone();
            let application = state
                .applications
                .entry(application_key)
                .or_default()
                .clone();
            (decode, application)
        };
        let binding = self.binding.clone();
        let context = self.context.clone();
        let counters = self.counters.clone();
        let data_path = split.path().to_owned();
        let position = application
            .get(context.clone(), move || {
                async move {
                    let load_context = context.clone();
                    let loaded = counters.clone();
                    let bitmap = decode
                        .get(context.clone(), move || {
                            async move {
                                loaded.attempted.fetch_add(1, Ordering::Relaxed);
                                let access = binding
                                    .resolve_file_input(
                                        delete.path(),
                                        &load_context,
                                        live.map(|(uuid, id)| {
                                            novarocks_fs::FileReference::Snapshot(uuid, id)
                                        }),
                                    )
                                    .await?;
                                let spec = physical_delete_spec(&delete)?;
                                let (bitmap, _) = load_position_deletes_async_with_metrics(
                                    std::slice::from_ref(&spec),
                                    &data_path,
                                    &access,
                                    &load_context,
                                    (read_options.sizing, read_options.options),
                                    |rows| {
                                        loaded.decoded_rows.fetch_add(rows, Ordering::Relaxed);
                                    },
                                )
                                .await?;
                                loaded.loaded.fetch_add(1, Ordering::Relaxed);
                                Ok(Arc::new(bitmap))
                            }
                            .boxed()
                        })
                        .await?;
                    context.check_active().map_err(map_file_error)?;
                    counters.completed.fetch_add(1, Ordering::Relaxed);
                    Ok(bitmap.as_ref().clone())
                }
                .boxed()
            })
            .await?;
        Ok(position.as_ref().clone())
    }
}
