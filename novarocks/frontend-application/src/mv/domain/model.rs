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

use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MvStorageEngine {
    /// Legacy persisted state only. Native DDL rejects this value; future
    /// StarRocks support must be represented by an external connector.
    #[cfg(test)]
    StarRocks,
    Iceberg,
}

impl MvStorageEngine {
    pub(crate) fn as_sql_str(self) -> &'static str {
        match self {
            #[cfg(test)]
            Self::StarRocks => "starrocks",
            Self::Iceberg => "iceberg",
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn backend_name(self) -> &'static str {
        match self {
            #[cfg(test)]
            Self::StarRocks => "starrocks",
            Self::Iceberg => "iceberg",
        }
    }

    #[cfg(test)]
    pub(crate) fn from_sql_str(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "starrocks" => Err(
                "materialized view storage_engine='starrocks' is no longer supported; use storage_engine='iceberg'"
                    .to_string(),
            ),
            "iceberg" => Ok(Self::Iceberg),
            _ => Err(format!(
                "unknown materialized view storage_engine `{value}`"
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RefreshMode {
    Noop,
    Full,
    Incremental,
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    Rebuild,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct MvPartitionKey {
    pub spec_version: novarocks_mv_application::persistence::identity::PartitionSpecVersion,
    pub fields: Vec<MvPartitionKeyField>,
}

impl MvPartitionKey {
    pub(crate) fn new(
        spec_version: novarocks_mv_application::persistence::identity::PartitionSpecVersion,
        fields: Vec<MvPartitionKeyField>,
    ) -> Self {
        Self {
            spec_version,
            fields,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct MvPartitionKeyField {
    pub partition_field_id: novarocks_mv_application::persistence::identity::FieldIdentity,
    pub value: MvPartitionValue,
}

impl MvPartitionKeyField {
    pub(crate) fn new(
        partition_field_id: novarocks_mv_application::persistence::identity::FieldIdentity,
        value: MvPartitionValue,
    ) -> Self {
        Self {
            partition_field_id,
            value,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MvPartitionValue {
    Null,
    String(String),
}

/// Optional partition predicate that the aggregate target state loader and
/// the iceberg MV target locator share. `None` means "do not prune"; an
/// `AllowList` means "drop FileScanTasks whose target partition key is not in
/// this set". The empty allow-list is a legitimate state (no partition is
/// affected); callers MUST NOT silently treat it as "no filter".
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "Retained for staged materialized-view integration and recovery wiring."
)]
pub(crate) enum TargetPartitionFilter {
    None,
    AllowList(BTreeSet<MvPartitionKey>),
}

impl TargetPartitionFilter {
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn matches(&self, key: &MvPartitionKey) -> bool {
        match self {
            Self::None => true,
            Self::AllowList(set) => set.contains(key),
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn allow_list_len(&self) -> Option<usize> {
        match self {
            Self::None => None,
            Self::AllowList(set) => Some(set.len()),
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn is_allow_list(&self) -> bool {
        matches!(self, Self::AllowList(_))
    }
}

impl std::fmt::Display for TargetPartitionFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            Self::AllowList(set) => write!(f, "AllowList({} keys)", set.len()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AffectedTargetPartitions {
    Unpartitioned,
    Known {
        partitions: BTreeSet<MvPartitionKey>,
    },
    NotDerived {
        reason: String,
    },
}

impl AffectedTargetPartitions {
    pub(crate) fn known<I: IntoIterator<Item = MvPartitionKey>>(partitions: I) -> Self {
        Self::Known {
            partitions: partitions.into_iter().collect(),
        }
    }

    pub(crate) fn not_derived(reason: impl Into<String>) -> Self {
        Self::NotDerived {
            reason: reason.into(),
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn not_derived_reason(&self) -> Option<&str> {
        match self {
            Self::NotDerived { reason } => Some(reason.as_str()),
            Self::Unpartitioned | Self::Known { .. } => None,
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn is_not_derived(&self) -> bool {
        matches!(self, Self::NotDerived { .. })
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn partition_count(&self) -> usize {
        match self {
            Self::Unpartitioned | Self::NotDerived { .. } => 0,
            Self::Known { partitions } => partitions.len(),
        }
    }

    /// Convert to a `TargetPartitionFilter` for file-scan pruning. `Known`
    /// becomes an `AllowList`; `Unpartitioned` and `NotDerived` become `None`
    /// (no pruning). Pruning is an optimization: a `NotDerived` outcome must
    /// never restrict the scan. The empty `Known` set legitimately produces an
    /// empty `AllowList` (nothing affected), which the locator honors by
    /// scanning zero files.
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn to_target_partition_filter(&self) -> TargetPartitionFilter {
        match self {
            Self::Known { partitions } => TargetPartitionFilter::AllowList(partitions.clone()),
            Self::Unpartitioned | Self::NotDerived { .. } => TargetPartitionFilter::None,
        }
    }
}

/// Identifies a state column's role within its logical aggregate.
///
/// Cardinality contract: one opaque `Single` state per aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "Retained for staged materialized-view integration and recovery wiring."
)]
pub(crate) enum AggregateStateRole {
    /// Single opaque VARBINARY state column.
    Single,
    /// Hidden row-count state used only to decide whether a group has been fully retracted.
    RetractionCount,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(value: &str) -> MvPartitionKey {
        MvPartitionKey::new(
            novarocks_mv_application::persistence::identity::PartitionSpecVersion::try_new(vec![7])
                .unwrap(),
            vec![MvPartitionKeyField::new(
                novarocks_mv_application::persistence::identity::FieldIdentity::try_new(vec![9])
                    .unwrap(),
                MvPartitionValue::String(value.to_string()),
            )],
        )
    }

    #[test]
    fn leaf_model_preserves_partition_and_filter_contracts() {
        assert!(TargetPartitionFilter::None.matches(&key("any")));
        let empty = TargetPartitionFilter::AllowList(BTreeSet::new());
        assert!(empty.is_allow_list());
        assert_eq!(empty.allow_list_len(), Some(0));
        assert!(!empty.matches(&key("any")));
    }

    #[test]
    fn affected_partition_filter_contract_is_exact() {
        assert!(matches!(
            AffectedTargetPartitions::Unpartitioned.to_target_partition_filter(),
            TargetPartitionFilter::None
        ));
        assert!(matches!(
            AffectedTargetPartitions::not_derived("missing").to_target_partition_filter(),
            TargetPartitionFilter::None
        ));
        let known = AffectedTargetPartitions::known(std::iter::empty());
        assert_eq!(known.to_target_partition_filter().allow_list_len(), Some(0));
    }

    #[test]
    fn mv_storage_engine_errors_remain_exact() {
        assert_eq!(
            MvStorageEngine::from_sql_str("ICEBERG"),
            Ok(MvStorageEngine::Iceberg)
        );
        assert_eq!(
            MvStorageEngine::from_sql_str("starrocks").unwrap_err(),
            "materialized view storage_engine='starrocks' is no longer supported; use storage_engine='iceberg'"
        );
        assert_eq!(
            MvStorageEngine::from_sql_str("other").unwrap_err(),
            "unknown materialized view storage_engine `other`"
        );
    }
}
