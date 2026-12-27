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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::{
    BucketView, DataFileFact, DeleteFact, DeleteSet, Exclusions, FrozenBucket, LoadStorage,
    LoadView, PositionSource,
};
use crate::delete_semantics::{CanonicalScalar, DeleteKind, TypedPartition};

fn project_once<T, U: Clone>(
    known: &mut HashMap<usize, U>,
    original: &Arc<T>,
    project: impl FnOnce(&T) -> U,
) -> U {
    known
        .entry(Arc::as_ptr(original).addr())
        .or_insert_with(|| project(original))
        .clone()
}

/// All inputs coexist before any replacement. Original Arc addresses are
/// therefore unique for this one projection, including shared suffixes.
#[derive(Default)]
struct WindowDeletes {
    views: HashMap<usize, LoadView>,
    data: HashMap<usize, Arc<DataFileFact>>,
    buckets: HashMap<usize, (usize, Arc<FrozenBucket>)>,
    deletes: HashMap<usize, Arc<DeleteFact>>,
}

/// Freeze only the changed files' logical and execution views, and report the
/// retained heap once across all files and both sides of visibility changes.
pub(crate) fn project_window_deletes<'a, E>(
    views: impl IntoIterator<Item = &'a mut LoadView>,
    mut active: impl FnMut() -> Result<(), E>,
) -> Result<usize, E> {
    let mut window = WindowDeletes::default();
    let mut pending = Vec::new();
    for view in views {
        active()?;
        let set = view.logical();
        let positions = match set.position() {
            PositionSource::Files(files) => files.as_slice(),
            PositionSource::None | PositionSource::OneDv(_) => &[],
        };
        for suffix in set.equality().iter().chain(positions) {
            let (start, _) = window
                .buckets
                .entry(Arc::as_ptr(suffix.bucket()).addr())
                .or_insert_with(|| (suffix.start(), Arc::clone(suffix.bucket())));
            *start = (*start).min(suffix.start());
        }
        pending.push(view);
    }
    for (start, bucket) in window.buckets.values_mut() {
        *bucket = Arc::new(bucket.for_window(*start, |fact| {
            active()?;
            Ok::<_, E>(project_once(&mut window.deletes, fact, |fact| {
                Arc::new(fact.for_window())
            }))
        })?);
    }
    for view in pending {
        active()?;
        *view = window.project(view);
    }
    Ok(window.retained_bytes())
}

impl WindowDeletes {
    fn project(&mut self, original: &LoadView) -> LoadView {
        let Self {
            views,
            data,
            buckets,
            deletes,
        } = self;
        // DeleteSet::load_view allocates one logical Arc per pruning decision.
        project_once(views, &original.logical, |set| {
            let suffixes = |views: &[BucketView]| {
                views
                    .iter()
                    .map(|view| {
                        let (start, bucket) = &buckets[&Arc::as_ptr(view.bucket()).addr()];
                        BucketView::new(Arc::clone(bucket), view.start() - *start)
                    })
                    .collect()
            };
            let equality = suffixes(&set.equality);
            let position = match &set.position {
                PositionSource::None => PositionSource::None,
                PositionSource::Files(files) => PositionSource::Files(suffixes(files)),
                PositionSource::OneDv(dv) => {
                    PositionSource::OneDv(project_once(deletes, dv, |fact| {
                        Arc::new(fact.for_window())
                    }))
                }
            };
            let data = project_once(data, &set.data, |file| Arc::new(file.for_window()));
            LoadView {
                logical: Arc::new(DeleteSet::new(
                    Arc::clone(&set.domain),
                    data,
                    position,
                    equality,
                    set.cost,
                )),
                exclusions: original.exclusions.clone(),
                decision: original.decision,
                cost: original.cost,
                excluded_descriptor_variable_bytes: original.excluded_descriptor_variable_bytes,
                storage: LoadStorage::None,
            }
        })
    }

    /// Count projected heap payloads once across both endpoints. The window
    /// owner accounts for the inline LoadViews and the read domains separately.
    fn retained_bytes(&self) -> usize {
        let mut heap = WindowHeap::default();
        for view in self.views.values() {
            let set = view.logical();
            heap.add(size_of::<DeleteSet>());
            heap.add(
                set.equality
                    .capacity()
                    .saturating_mul(size_of::<BucketView>()),
            );
            if let PositionSource::Files(files) = set.position() {
                heap.add(files.capacity().saturating_mul(size_of::<BucketView>()));
            }
            match &view.exclusions {
                Exclusions::None => {}
                Exclusions::Sparse(indices) => heap.shared(indices.as_ref()),
                Exclusions::Bitmap { words, .. } => heap.shared(words.as_ref()),
            }
        }
        for file in self.data.values() {
            heap.add(size_of::<DataFileFact>());
            heap.shared(file.path());
            heap.partition(file.partition());
        }
        for (_, bucket) in self.buckets.values() {
            // The key shares its partition, path or field group with a member.
            heap.add(bucket.window_storage_bytes());
        }
        for fact in self.deletes.values() {
            heap.add(size_of::<DeleteFact>());
            heap.shared(fact.address().path());
            heap.shared(fact.read().key_metadata.as_ref());
            heap.partition(fact.partition());
            match fact.kind() {
                DeleteKind::Position { exact_target: None } => {}
                DeleteKind::Position {
                    exact_target: Some(path),
                }
                | DeleteKind::DeletionVector { exact_target: path } => heap.shared(path.as_ref()),
                DeleteKind::Equality(group) => heap.shared(group.fields()),
            }
        }
        heap.bytes
    }
}

#[derive(Default)]
struct WindowHeap {
    bytes: usize,
    shared: HashSet<usize>,
}

impl WindowHeap {
    fn add(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    // All slices here are entire Arc payloads held by the projected views.
    fn shared<T: ?Sized>(&mut self, payload: &T) {
        if size_of_val(payload) != 0
            && self
                .shared
                .insert(std::ptr::from_ref(payload).cast::<()>().addr())
        {
            self.add(size_of_val(payload));
        }
    }

    fn partition(&mut self, partition: &TypedPartition) {
        self.shared(partition.fields());
        self.shared(partition.values());
        for value in partition.values().iter().flatten() {
            match value {
                CanonicalScalar::String(text) => self.shared(text.as_ref()),
                CanonicalScalar::Binary(bytes) => self.shared(bytes.as_ref()),
                _ => {}
            }
        }
    }
}
