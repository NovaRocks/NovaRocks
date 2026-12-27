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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::facts::{PartitionTypeBinding, validate_partition_binding};
use super::{
    BucketView, DataFileFact, DataSequenceNumber, DeleteFact, DeleteKind, DeleteObservation,
    DeleteSemanticsError as Error, DeleteSemanticsErrorKind as Kind, DeleteSet, EqualityFieldGroup,
    EqualityScope, PositionSource, ReadDomain, Result, TypedPartition,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct EqualityBucketKey {
    pub scope: EqualityScope,
    pub fields: EqualityFieldGroup,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum BucketKind {
    Equality(EqualityBucketKey),
    PartitionPositions(TypedPartition),
    PathPositions(Arc<str>),
}

impl BucketKind {
    fn for_member(fact: &DeleteFact) -> Self {
        match fact.kind() {
            DeleteKind::Equality(fields) => Self::Equality(EqualityBucketKey {
                scope: fact.equality_scope(),
                fields: fields.clone(),
            }),
            DeleteKind::Position {
                exact_target: Some(path),
            } => Self::PathPositions(Arc::clone(path)),
            DeleteKind::Position { exact_target: None } => {
                Self::PartitionPositions(fact.partition().clone())
            }
            DeleteKind::DeletionVector { .. } => unreachable!("DVs have no bucket"),
        }
    }
}

/// One immutable sequence-sorted allocation shared by all file suffixes.
#[derive(Debug)]
pub struct FrozenBucket {
    kind: BucketKind,
    members: Box<[Arc<DeleteFact>]>,
    descriptor_variable_prefix: Box<[usize]>,
}

impl FrozenBucket {
    /// The union of all referenced suffixes starts at the smallest offset.
    /// Exclusion indices are relative to each view, so member order must stay
    /// intact. Borrow the key's shared payloads from a surviving member.
    pub(super) fn for_window<E>(
        &self,
        start: usize,
        project: impl FnMut(&Arc<DeleteFact>) -> std::result::Result<Arc<DeleteFact>, E>,
    ) -> std::result::Result<Self, E> {
        let members = self.members[start..]
            .iter()
            .map(project)
            .collect::<std::result::Result<Box<[_]>, E>>()?;
        let base = self.descriptor_variable_prefix[start];
        Ok(Self {
            kind: BucketKind::for_member(&members[0]),
            members,
            descriptor_variable_prefix: self.descriptor_variable_prefix[start..]
                .iter()
                .map(|bytes| bytes - base)
                .collect(),
        })
    }

    pub(super) fn window_storage_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(size_of_val(self.members.as_ref()))
            .saturating_add(size_of_val(self.descriptor_variable_prefix.as_ref()))
    }

    fn new(kind: BucketKind, mut members: Vec<Arc<DeleteFact>>) -> Arc<Self> {
        members.sort_by(|a, b| {
            a.sequence()
                .cmp(&b.sequence())
                .then_with(|| a.address().path().cmp(b.address().path()))
        });
        let mut descriptor_variable_prefix = Vec::with_capacity(members.len() + 1);
        descriptor_variable_prefix.push(0usize);
        for member in &members {
            descriptor_variable_prefix.push(
                descriptor_variable_prefix
                    .last()
                    .unwrap()
                    .saturating_add(member.descriptor_variable_bytes()),
            );
        }
        Arc::new(Self {
            kind,
            members: members.into_boxed_slice(),
            descriptor_variable_prefix: descriptor_variable_prefix.into_boxed_slice(),
        })
    }
    pub fn kind(&self) -> &BucketKind {
        &self.kind
    }
    pub fn members(&self) -> &[Arc<DeleteFact>] {
        &self.members
    }
    pub(crate) fn descriptor_variable_suffix_bytes(&self, start: usize) -> usize {
        self.descriptor_variable_prefix[self.members.len()]
            .saturating_sub(self.descriptor_variable_prefix[start])
    }

    fn suffix(
        self: &Arc<Self>,
        sequence: DataSequenceNumber,
        cost: &mut CandidateLookupCost,
    ) -> Option<BucketView> {
        let strict = matches!(self.kind, BucketKind::Equality(_));
        cost.bucket_lookups += 1;
        let start = self.members.partition_point(|fact| {
            cost.sequence_comparisons += 1;
            if strict {
                fact.sequence() <= sequence
            } else {
                fact.sequence() < sequence
            }
        });
        if start == self.members.len() {
            return None;
        }
        cost.view_count += 1;
        cost.candidate_members += self.members.len() - start;
        Some(BucketView::new(Arc::clone(self), start))
    }
}

#[derive(Debug)]
struct PathPositionBucket {
    bucket: Arc<FrozenBucket>,
    /// The last member with a partition distinct from the newest member's.
    last_conflict: Option<usize>,
}

impl PathPositionBucket {
    fn new(bucket: Arc<FrozenBucket>) -> Self {
        let members = bucket.members();
        let last_conflict = members.last().and_then(|newest| {
            members
                .iter()
                .rposition(|member| member.partition() != newest.partition())
        });
        Self {
            bucket,
            last_conflict,
        }
    }

    fn suffix(
        &self,
        data: &DataFileFact,
        cost: &mut CandidateLookupCost,
    ) -> Result<Option<BucketView>> {
        let Some(view) = self.bucket.suffix(data.sequence(), cost) else {
            return Ok(None);
        };
        let members = self.bucket.members();
        validate_exact_partition(data, &members[members.len() - 1])?;
        if let Some(conflict) = self.last_conflict
            && conflict >= view.start()
        {
            validate_exact_partition(data, &members[conflict])?;
        }
        Ok(Some(view))
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CandidateLookupCost {
    pub bucket_lookups: usize,
    pub sequence_comparisons: usize,
    pub view_count: usize,
    pub candidate_members: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CandidateIndexSize {
    pub member_references: usize,
    pub buckets: usize,
    pub deletion_vector_targets: usize,
}

/// Complete metadata index for one pinned endpoint. Building it validates all
/// observed DVs before any data-file statistics or sequence suffix can hide a
/// duplicate. It owns no per-data expanded delete lists.
#[derive(Debug)]
// Design: ADR-0164 (docs/adr/ADR-0164-iceberg-delete-closures-and-execution-unions.md)
pub struct DeleteCandidateIndex {
    domain: Arc<ReadDomain>,
    partition_bindings: BTreeMap<i32, PartitionTypeBinding>,
    global_equality: Vec<Arc<FrozenBucket>>,
    partition_equality: HashMap<TypedPartition, Vec<Arc<FrozenBucket>>>,
    partition_positions: HashMap<TypedPartition, Arc<FrozenBucket>>,
    path_positions: HashMap<Arc<str>, PathPositionBucket>,
    deletion_vectors: HashMap<Arc<str>, Arc<DeleteFact>>,
    size: CandidateIndexSize,
}

impl DeleteCandidateIndex {
    pub(crate) fn scan_backing_bytes(manifests: usize, deletes: usize) -> Option<u64> {
        use novarocks_scalar_types::owned_resources::{
            hashmap::fresh_table_layout, layout::arc_layout,
        };
        use std::alloc::Layout;

        fn table<K, V>(len: usize) -> Option<usize> {
            let current = fresh_table_layout::<K, V>(len)
                .ok()?
                .request_bytes_upper_bound;
            current.checked_mul(2)
        }
        fn vec_growth<T>(len: usize) -> Option<usize> {
            if len == 0 {
                return Some(0);
            }
            let capacity = len.max(4).checked_next_power_of_two()?;
            Layout::array::<T>(capacity).ok()?.size().checked_mul(2)
        }

        let observation = table::<Arc<str>, ()>(manifests)?
            .checked_add(table::<Arc<str>, ()>(deletes)?)?
            .checked_add(vec_growth::<Arc<DeleteFact>>(deletes)?)?;
        if deletes == 0 {
            return u64::try_from(observation).ok();
        }
        let tables = [
            table::<EqualityFieldGroup, ()>(deletes)?,
            table::<BucketKind, Vec<Arc<DeleteFact>>>(deletes)?,
            table::<Arc<str>, Arc<DeleteFact>>(deletes)?,
            table::<TypedPartition, Vec<Arc<FrozenBucket>>>(deletes)?,
            table::<TypedPartition, Arc<FrozenBucket>>(deletes)?,
            table::<Arc<str>, PathPositionBucket>(deletes)?,
        ]
        .into_iter()
        .try_fold(0usize, usize::checked_add)?;
        let buckets = arc_layout(Layout::new::<FrozenBucket>())
            .ok()?
            .size()
            .checked_mul(deletes)?;
        // A nonempty group holds at least one member; its source Vec starts
        // with at most four slots per member and may overlap its replacement.
        let member_cells = Layout::array::<Arc<DeleteFact>>(deletes.checked_mul(8)?)
            .ok()?
            .size();
        let prefix_cells = Layout::array::<usize>(deletes.checked_mul(2)?).ok()?.size();
        let group_cells = Layout::array::<Arc<FrozenBucket>>(deletes.checked_mul(8)?)
            .ok()?
            .size();
        [
            observation,
            tables,
            buckets,
            member_cells,
            prefix_cells,
            group_cells,
        ]
        .into_iter()
        .try_fold(0usize, usize::checked_add)
        .and_then(|bytes| u64::try_from(bytes).ok())
    }

    pub fn try_new(domain: Arc<ReadDomain>, observation: DeleteObservation) -> Result<Self> {
        match Self::try_new_checked(domain, observation, || {
            Ok::<(), std::convert::Infallible>(())
        }) {
            Ok(value) => Ok(value),
            Err(super::ConstructionFailure::Semantic(error)) => Err(error),
            Err(super::ConstructionFailure::Original(never)) => match never {},
        }
    }
    pub(crate) fn try_new_checked<E>(
        domain: Arc<ReadDomain>,
        observation: DeleteObservation,
        active: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, super::ConstructionFailure<E>> {
        Self::from_observed_facts_checked(domain, observation.facts, active)
    }

    /// Combine facts from precisely the selected, independently closed sources.
    /// Preserve multiplicity across sources so two live DVs for one target fail.
    pub(crate) fn from_observed_facts_checked<E>(
        domain: Arc<ReadDomain>,
        facts: impl IntoIterator<Item = Arc<DeleteFact>>,
        active: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, super::ConstructionFailure<E>> {
        Self::from_observed_facts_for_projection(domain, facts, None, active)
    }

    /// The planning-only From observation may establish that a historical
    /// key is needed. Such an index cannot authorize a scan. It still closes
    /// the complete observation, including duplicates and applicability.
    pub(crate) fn from_observed_facts_for_projection<E>(
        domain: Arc<ReadDomain>,
        facts: impl IntoIterator<Item = Arc<DeleteFact>>,
        mut history: Option<(&crate::iceberg::spec::Schema, &mut Option<i32>)>,
        mut active: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, super::ConstructionFailure<E>> {
        active().map_err(super::ConstructionFailure::Original)?;
        let schema = domain.endpoint().schema()?;
        let partition_bindings = domain.endpoint().bind_partition_specs()?;
        let mut validated_groups = HashSet::new();
        let mut groups: HashMap<BucketKind, Vec<Arc<DeleteFact>>> = HashMap::new();
        let mut deletion_vectors = HashMap::new();
        for fact in facts {
            active().map_err(super::ConstructionFailure::Original)?;
            validate_partition_binding(&partition_bindings, fact.partition())?;
            match fact.kind() {
                DeleteKind::Equality(fields) if validated_groups.insert(fields.clone()) => {
                    let (binding, missing) = EqualityFieldGroup::binding_schema(
                        fields.fields().iter().map(|&(id, _)| id),
                        &schema,
                        history.as_ref().map(|(schema, _)| *schema),
                    );
                    fields.validate_schema(binding)?;
                    if let Some(id) = missing
                        && let Some((_, first)) = &mut history
                    {
                        first.get_or_insert(id);
                    }
                }
                DeleteKind::DeletionVector { exact_target } => {
                    if deletion_vectors
                        .insert(Arc::clone(exact_target), fact)
                        .is_some()
                    {
                        return Err(Error::new(
                            Kind::MultipleDeletionVectors,
                            "closed observation contains multiple DVs for one target",
                        )
                        .into());
                    }
                    continue;
                }
                DeleteKind::Equality(_) | DeleteKind::Position { .. } => {}
            }
            groups
                .entry(BucketKind::for_member(&fact))
                .or_default()
                .push(fact);
        }
        let mut result = Self {
            domain,
            partition_bindings,
            global_equality: Vec::new(),
            partition_equality: HashMap::new(),
            partition_positions: HashMap::new(),
            path_positions: HashMap::new(),
            size: CandidateIndexSize {
                deletion_vector_targets: deletion_vectors.len(),
                ..Default::default()
            },
            deletion_vectors,
        };
        for (kind, members) in groups {
            active().map_err(super::ConstructionFailure::Original)?;
            result.size.member_references += members.len();
            result.size.buckets += 1;
            let bucket = FrozenBucket::new(kind.clone(), members);
            match kind {
                BucketKind::Equality(EqualityBucketKey {
                    scope: EqualityScope::Global,
                    ..
                }) => result.global_equality.push(bucket),
                BucketKind::Equality(EqualityBucketKey {
                    scope: EqualityScope::Partition(partition),
                    ..
                }) => result
                    .partition_equality
                    .entry(partition)
                    .or_default()
                    .push(bucket),
                BucketKind::PartitionPositions(partition) => {
                    result.partition_positions.insert(partition, bucket);
                }
                BucketKind::PathPositions(path) => {
                    result
                        .path_positions
                        .insert(path, PathPositionBucket::new(bucket));
                }
            }
        }
        fn order(buckets: &mut [Arc<FrozenBucket>]) {
            buckets.sort_by(|a, b| {
                let (BucketKind::Equality(a), BucketKind::Equality(b)) = (a.kind(), b.kind())
                else {
                    unreachable!("only equality buckets are ordered")
                };
                a.fields
                    .fields()
                    .iter()
                    .map(|(id, _)| id)
                    .cmp(b.fields.fields().iter().map(|(id, _)| id))
            });
        }
        order(&mut result.global_equality);
        for buckets in result.partition_equality.values_mut() {
            active().map_err(super::ConstructionFailure::Original)?;
            order(buckets);
        }
        active().map_err(super::ConstructionFailure::Original)?;
        Ok(result)
    }

    pub fn domain(&self) -> &Arc<ReadDomain> {
        &self.domain
    }
    pub const fn size(&self) -> CandidateIndexSize {
        self.size
    }

    /// O(relevant buckets × log(bucket length)) metadata lookup, plus O(B)
    /// view storage. Expanding the view for inline wire remains a separate cost.
    pub fn for_data(&self, data: &DataFileFact) -> Result<DeleteSet> {
        self.for_data_with(data, || Arc::new(data.clone()))
    }

    pub(crate) fn for_owned_data(&self, data: Arc<DataFileFact>) -> Result<DeleteSet> {
        self.for_data_with(&data, || Arc::clone(&data))
    }

    pub(crate) fn scan_view_bytes(&self, data: &DataFileFact) -> Option<usize> {
        let equality = self.global_equality.len().checked_add(
            self.partition_equality
                .get(data.partition())
                .map_or(0, Vec::len),
        )?;
        let equality = if equality == 0 {
            0
        } else {
            // Vec grows before publishing a new candidate view. Cover old
            // and new storage as well as the separately produced load view.
            equality
                .max(4)
                .checked_next_power_of_two()?
                .checked_mul(2)?
        };
        let position = if self.deletion_vectors.contains_key(data.path()) {
            0
        } else {
            2
        };
        std::alloc::Layout::array::<BucketView>(equality.checked_add(position)?)
            .ok()
            .map(|layout| layout.size())
    }

    fn for_data_with(
        &self,
        data: &DataFileFact,
        retain: impl FnOnce() -> Arc<DataFileFact>,
    ) -> Result<DeleteSet> {
        validate_partition_binding(&self.partition_bindings, data.partition())?;
        let mut cost = CandidateLookupCost::default();
        let position = if let Some(dv) = self.deletion_vectors.get(data.path()) {
            validate_exact_dv(data, dv)?;
            cost.candidate_members += 1;
            PositionSource::OneDv(Arc::clone(dv))
        } else {
            let mut views = Vec::with_capacity(2);
            if let Some(bucket) = self.path_positions.get(data.path())
                && let Some(view) = bucket.suffix(data, &mut cost)?
            {
                views.push(view);
            }
            if let Some(bucket) = self.partition_positions.get(data.partition())
                && let Some(view) = bucket.suffix(data.sequence(), &mut cost)
            {
                views.push(view);
            }
            if views.is_empty() {
                PositionSource::None
            } else {
                PositionSource::Files(views)
            }
        };
        let mut equality = Vec::new();
        for bucket in self.global_equality.iter().chain(
            self.partition_equality
                .get(data.partition())
                .into_iter()
                .flatten(),
        ) {
            if let Some(view) = bucket.suffix(data.sequence(), &mut cost) {
                equality.push(view);
            }
        }
        Ok(DeleteSet::new(
            Arc::clone(&self.domain),
            retain(),
            position,
            equality,
            cost,
        ))
    }
}

fn validate_exact_partition(data: &DataFileFact, delete: &DeleteFact) -> Result<()> {
    let data_partition = data.partition();
    let delete_partition = delete.partition();
    if data_partition != delete_partition {
        return Err(Error::new(
            Kind::InvalidPartition,
            format!(
                "Iceberg exact-path delete {} partition differs from target {} (delete spec {}, data spec {})",
                delete.address().path(),
                data.path(),
                delete_partition.spec_id(),
                data_partition.spec_id(),
            ),
        ));
    }
    Ok(())
}

fn validate_exact_dv(data: &DataFileFact, dv: &DeleteFact) -> Result<()> {
    if dv.sequence() < data.sequence() {
        return Err(Error::new(
            Kind::DeletionVectorOlderThanData,
            format!(
                "DV sequence {} is older than exact target {} sequence {}",
                dv.sequence().get(),
                data.path(),
                data.sequence().get()
            ),
        ));
    }
    validate_exact_partition(data, dv)
}

/// Pure semantic membership. Raw observation validation happens first; this
/// predicate must not be used to filter malformed raw metadata into validity.
pub fn delete_applies(data: &DataFileFact, delete: &DeleteFact) -> Result<bool> {
    match delete.kind() {
        DeleteKind::Equality(_) => Ok(delete.sequence() > data.sequence()
            && (delete.partition().is_unpartitioned() || delete.partition() == data.partition())),
        DeleteKind::Position { .. } if delete.sequence() < data.sequence() => Ok(false),
        DeleteKind::Position { exact_target: None } => Ok(delete.partition() == data.partition()),
        DeleteKind::Position {
            exact_target: Some(target),
        } => {
            if target.as_ref() != data.path() {
                return Ok(false);
            }
            validate_exact_partition(data, delete)?;
            Ok(true)
        }
        DeleteKind::DeletionVector { exact_target } => {
            if exact_target.as_ref() != data.path() {
                return Ok(false);
            }
            validate_exact_dv(data, delete)?;
            Ok(true)
        }
    }
}

#[derive(Clone, Debug)]
pub enum ValidatedPositionSource {
    None,
    Files(Vec<Arc<DeleteFact>>),
    OneDv(Arc<DeleteFact>),
}

#[derive(Clone, Debug)]
pub struct ValidatedClosure {
    pub position: ValidatedPositionSource,
    pub equality: Vec<Arc<DeleteFact>>,
}

/// BE admission: validates exactly the received normalized members, including
/// the exclusive position shape. It cannot prove FE completeness and never
/// repairs a mixed closure, re-plans statistics, or silently drops a member
/// that fails scope/sequence/target binding. Exact normalized recall is safe.
pub fn validate_normalized_closure(
    domain: &ReadDomain,
    data: &DataFileFact,
    members: impl IntoIterator<Item = Arc<DeleteFact>>,
) -> Result<ValidatedClosure> {
    let schema = domain.endpoint().schema()?;
    let partition_bindings = domain.endpoint().bind_partition_specs()?;
    validate_partition_binding(&partition_bindings, data.partition())?;
    let mut seen = HashSet::new();
    let mut validated_groups = HashSet::new();
    let mut positions = Vec::new();
    let mut equality = Vec::new();
    let mut dv = None;
    for fact in members {
        validate_partition_binding(&partition_bindings, fact.partition())?;
        if !seen.insert(fact.application().clone()) {
            continue;
        }
        if !delete_applies(data, &fact)? {
            return Err(Error::new(
                Kind::InvalidClosure,
                "received delete member does not apply to this data file",
            ));
        }
        match fact.kind() {
            DeleteKind::Equality(fields) => {
                if validated_groups.insert(fields.clone()) {
                    fields.validate_schema(&schema)?;
                }
                equality.push(fact);
            }
            DeleteKind::Position { .. } => positions.push(fact),
            DeleteKind::DeletionVector { .. } => {
                if dv.replace(fact).is_some() {
                    return Err(Error::new(
                        Kind::MultipleDeletionVectors,
                        "normalized closure contains distinct DVs",
                    ));
                }
            }
        }
    }
    let position = match (dv, positions.is_empty()) {
        (Some(_), false) => {
            return Err(Error::new(
                Kind::InvalidClosure,
                "normalized closure mixes DV and position files",
            ));
        }
        (Some(dv), true) => ValidatedPositionSource::OneDv(dv),
        (None, false) => ValidatedPositionSource::Files(positions),
        (None, true) => ValidatedPositionSource::None,
    };
    Ok(ValidatedClosure { position, equality })
}
