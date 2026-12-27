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

//! Physical properties for Cascades optimizer.

use crate::column_id::ColumnId;

#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub(crate) struct ColumnIdSet {
    columns: Vec<ColumnId>,
}

impl ColumnIdSet {
    #[allow(dead_code)]
    pub(crate) fn new() -> Self {
        Self {
            columns: Vec::new(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn single(column: ColumnId) -> Self {
        Self::from_columns([column])
    }

    pub(crate) fn from_columns<I>(columns: I) -> Self
    where
        I: IntoIterator<Item = ColumnId>,
    {
        let mut columns: Vec<ColumnId> = columns
            .into_iter()
            .filter(|id| *id != ColumnId::UNSET)
            .collect();
        columns.sort_unstable();
        columns.dedup();
        Self { columns }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.columns.len()
    }

    pub(crate) fn contains(&self, column: ColumnId) -> bool {
        self.columns.binary_search(&column).is_ok()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.columns.iter().copied()
    }

    pub(crate) fn min_column(&self) -> Option<ColumnId> {
        self.columns.first().copied()
    }

    pub(crate) fn union(&self, other: &Self) -> Self {
        Self::from_columns(self.iter().chain(other.iter()))
    }

    pub(crate) fn is_subset(&self, other: &Self) -> bool {
        self.iter().all(|id| other.contains(id))
    }

    #[allow(dead_code)]
    pub(crate) fn intersects(&self, other: &Self) -> bool {
        self.iter().any(|id| other.contains(id))
    }
}

impl FromIterator<ColumnId> for ColumnIdSet {
    fn from_iter<T: IntoIterator<Item = ColumnId>>(iter: T) -> Self {
        Self::from_columns(iter)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct EquivalenceClasses {
    classes: Vec<ColumnIdSet>,
}

impl EquivalenceClasses {
    pub(crate) fn classes(&self) -> &[ColumnIdSet] {
        &self.classes
    }

    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.classes.is_empty()
    }

    pub(crate) fn merge_pair(&mut self, left: ColumnId, right: ColumnId) {
        if left == ColumnId::UNSET || right == ColumnId::UNSET || left == right {
            return;
        }

        let mut matched = Vec::new();
        for (idx, class) in self.classes.iter().enumerate() {
            if class.contains(left) || class.contains(right) {
                matched.push(idx);
            }
        }

        match matched.as_slice() {
            [] => self.classes.push(ColumnIdSet::from_columns([left, right])),
            [idx] => {
                let merged = self.classes[*idx].union(&ColumnIdSet::from_columns([left, right]));
                self.classes[*idx] = merged;
            }
            _ => {
                let mut merged = ColumnIdSet::from_columns([left, right]);
                for idx in matched.iter().rev() {
                    let class = self.classes.remove(*idx);
                    merged = merged.union(&class);
                }
                self.classes.push(merged);
                self.normalize();
            }
        }
    }

    pub(crate) fn extend_from(&mut self, other: &Self) {
        for class in other.classes() {
            let ids: Vec<ColumnId> = class.iter().collect();
            if let Some((&first, rest)) = ids.split_first() {
                for id in rest {
                    self.merge_pair(first, *id);
                }
            }
        }
        self.normalize();
    }

    pub(crate) fn class_containing(&self, column: ColumnId) -> Option<&ColumnIdSet> {
        self.classes.iter().find(|class| class.contains(column))
    }

    pub(crate) fn retain_subset_of(&mut self, output_columns: &ColumnIdSet) {
        self.classes = self
            .classes
            .iter()
            .map(|class| {
                ColumnIdSet::from_columns(class.iter().filter(|id| output_columns.contains(*id)))
            })
            .filter(|class| class.len() >= 2)
            .collect();
        self.normalize();
    }

    pub(crate) fn normalize(&mut self) {
        self.classes
            .sort_by_key(|class| class.min_column().unwrap_or(ColumnId::UNSET));
        self.classes.dedup();
    }
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) struct PhysicalPropertySet {
    pub distribution: DistributionSpec,
    pub ordering: OrderingSpec,
}

impl PhysicalPropertySet {
    pub fn any() -> Self {
        Self {
            distribution: DistributionSpec::Any,
            ordering: OrderingSpec::Any,
        }
    }

    pub fn gather() -> Self {
        Self {
            distribution: DistributionSpec::Gather,
            ordering: OrderingSpec::Any,
        }
    }

    pub fn broadcast() -> Self {
        Self {
            distribution: DistributionSpec::Broadcast,
            ordering: OrderingSpec::Any,
        }
    }

    pub fn satisfies(&self, required: &PhysicalPropertySet) -> bool {
        self.distribution.satisfies(&required.distribution)
            && self.ordering.satisfies(&required.ordering)
    }

    // Design: ADR-0370 (docs/adr/ADR-0370-report-actual-partitions-and-bind-equivalent-join-keys.md)
    /// Only partitioned joins can rebind comparisons to equivalent input columns.
    /// Keep the delivered key sequence intact for extraction and for other consumers.
    pub(crate) fn distribution_satisfies_in_group(
        &self,
        required: &Self,
        group: Option<&super::memo::LogicalProperties>,
    ) -> bool {
        if self.distribution.satisfies(&required.distribution) {
            return true;
        }
        let (
            DistributionSpec::HashPartitioned {
                cols: actual,
                source,
            },
            DistributionSpec::HashPartitioned {
                cols: wanted,
                source: requested @ (HashSource::ShuffleJoin | HashSource::VariantJoin),
            },
            Some(group),
        ) = (&self.distribution, &required.distribution, group)
        else {
            return false;
        };
        let output_type = |id| {
            group
                .output_columns
                .iter()
                .find(|col| col.column_id == id)
                .map(|col| &col.value_type)
        };
        source.hash_compatible(*requested)
            && actual.len() == wanted.len()
            && actual.iter().zip(wanted).all(|(&a, &b)| {
                if a == b {
                    return true;
                }
                if !group
                    .equivalence_classes
                    .class_containing(a)
                    .is_some_and(|class| class.contains(b))
                {
                    return false;
                }
                let (Some(left), Some(right)) = (output_type(a), output_type(b)) else {
                    return false;
                };
                left.data_type() == right.data_type()
                    && left.value_type().kind() == right.value_type().kind()
            })
    }
}

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub(crate) enum HashSource {
    ShuffleAgg,
    ShuffleJoin,
    ShuffleSet,
    MapGrouping,
    MapSet,
    VariantJoin,
    VariantGrouping,
}

impl HashSource {
    pub(super) fn algorithm(self) -> novarocks_scalar_types::PartitionHashAlgorithm {
        use novarocks_scalar_types::PartitionHashAlgorithm;
        match self {
            Self::ShuffleAgg | Self::ShuffleJoin | Self::ShuffleSet => {
                PartitionHashAlgorithm::ExchangeV1
            }
            Self::MapGrouping | Self::MapSet => PartitionHashAlgorithm::ExchangeV2,
            Self::VariantJoin => PartitionHashAlgorithm::VariantV1,
            Self::VariantGrouping => PartitionHashAlgorithm::VariantGroupingV1,
        }
    }

    fn hash_compatible(self, required: Self) -> bool {
        self.algorithm() == required.algorithm()
    }

    fn allows_subset(self) -> bool {
        matches!(self, Self::ShuffleAgg | Self::MapGrouping)
    }
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) enum DistributionSpec {
    /// Requirement only. A single copy on one instance or any compatible
    /// non-empty subset of these keys keeps complete SQL partitions together.
    Window(Vec<ColumnId>),
    Any,
    Gather,
    Broadcast,
    HashPartitioned {
        cols: Vec<ColumnId>,
        source: HashSource,
    },
}

impl DistributionSpec {
    pub(crate) fn shuffle_agg<I>(cols: I) -> Self
    where
        I: IntoIterator<Item = ColumnId>,
    {
        Self::hash_partitioned(cols, HashSource::ShuffleAgg)
    }

    #[cfg(test)]
    pub(crate) fn shuffle_join<I>(cols: I) -> Self
    where
        I: IntoIterator<Item = ColumnId>,
    {
        Self::hash_partitioned(cols, HashSource::ShuffleJoin)
    }

    pub(crate) fn hash_partitioned<I>(cols: I, source: HashSource) -> Self
    where
        I: IntoIterator<Item = ColumnId>,
    {
        let mut normalized = Vec::new();
        for col in cols {
            if col == ColumnId::UNSET || normalized.contains(&col) {
                continue;
            }
            normalized.push(col);
        }
        if normalized.is_empty() {
            DistributionSpec::Any
        } else {
            DistributionSpec::HashPartitioned {
                cols: normalized,
                source,
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn hash_cols(&self) -> Option<&[ColumnId]> {
        match self {
            DistributionSpec::HashPartitioned { cols, .. } => Some(cols.as_slice()),
            _ => None,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn hash_source(&self) -> Option<HashSource> {
        match self {
            DistributionSpec::HashPartitioned { source, .. } => Some(*source),
            _ => None,
        }
    }

    pub fn satisfies(&self, required: &DistributionSpec) -> bool {
        match required {
            DistributionSpec::Window(keys) => match self {
                Self::Gather => true,
                Self::HashPartitioned { cols, source } => {
                    source.hash_compatible(HashSource::ShuffleAgg)
                        && !cols.is_empty()
                        && hash_cols_subset(cols, keys)
                }
                _ => false,
            },
            DistributionSpec::Any => true,
            DistributionSpec::Gather => matches!(self, DistributionSpec::Gather),
            DistributionSpec::Broadcast => matches!(self, DistributionSpec::Broadcast),
            DistributionSpec::HashPartitioned {
                cols: required_cols,
                source: required_source,
            } => {
                let DistributionSpec::HashPartitioned {
                    cols: provided_cols,
                    source: provided_source,
                } = self
                else {
                    return false;
                };
                provided_source.hash_compatible(*required_source)
                    && if required_source.allows_subset() {
                        hash_cols_subset(provided_cols, required_cols)
                    } else {
                        provided_cols == required_cols
                    }
            }
        }
    }
}

fn hash_cols_subset(left: &[ColumnId], right: &[ColumnId]) -> bool {
    left.iter().all(|col| right.contains(col))
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) enum OrderingSpec {
    Any,
    Required(Vec<SortKey>),
}

impl OrderingSpec {
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) fn from_sort_keys<I>(items: I) -> Self
    where
        I: IntoIterator<Item = SortKey>,
    {
        let keys: Vec<SortKey> = items.into_iter().collect();
        if keys.is_empty() {
            OrderingSpec::Any
        } else {
            OrderingSpec::Required(keys)
        }
    }

    pub fn satisfies(&self, required: &OrderingSpec) -> bool {
        match required {
            OrderingSpec::Any => true,
            OrderingSpec::Required(req_keys) => {
                if let OrderingSpec::Required(my_keys) = self {
                    // Provided ordering must be a prefix-or-equal match
                    my_keys.len() >= req_keys.len()
                        && my_keys.iter().zip(req_keys).all(|(m, r)| m == r)
                } else {
                    false
                }
            }
        }
    }
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) struct SortKey {
    pub column: ColumnId,
    pub asc: bool,
    pub nulls_first: bool,
}

#[cfg(test)]
mod tests;
