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

use crate::mv::domain::model::RefreshMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BaseSnapshotPolicy {
    SingleBase,
    AllBasesRequired,
    JoinPair,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BaseSnapshotStatus {
    pub(crate) fqn: String,
    pub(crate) previous_snapshot_id: Option<i64>,
    pub(crate) current_snapshot_id_before_pin: Option<i64>,
}

impl BaseSnapshotStatus {
    pub(crate) fn new(
        fqn: impl Into<String>,
        previous_snapshot_id: Option<i64>,
        current_snapshot_id_before_pin: Option<i64>,
    ) -> Self {
        Self {
            fqn: fqn.into(),
            previous_snapshot_id,
            current_snapshot_id_before_pin,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RefreshDecision {
    FirstRefresh,
    MetadataOnly,
    Incremental,
    FailFast { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutableRefreshDecision {
    NoChange,
    FirstRefresh,
    MetadataOnly,
    Incremental,
}

impl ExecutableRefreshDecision {
    pub(crate) fn from_refresh_decision(decision: RefreshDecision) -> Result<Self, String> {
        match decision {
            RefreshDecision::FirstRefresh => Ok(Self::FirstRefresh),
            RefreshDecision::MetadataOnly => Ok(Self::MetadataOnly),
            RefreshDecision::Incremental => Ok(Self::Incremental),
            RefreshDecision::FailFast { reason } => Err(reason),
        }
    }

    pub(crate) fn mode(self) -> RefreshMode {
        match self {
            Self::NoChange | Self::MetadataOnly => RefreshMode::Noop,
            Self::FirstRefresh => RefreshMode::Full,
            Self::Incremental => RefreshMode::Incremental,
        }
    }
}

pub(crate) fn decide_refresh(
    policy: BaseSnapshotPolicy,
    statuses: &[BaseSnapshotStatus],
    label: &str,
) -> RefreshDecision {
    let valid = match policy {
        BaseSnapshotPolicy::SingleBase => statuses.len() == 1,
        BaseSnapshotPolicy::AllBasesRequired => !statuses.is_empty(),
        BaseSnapshotPolicy::JoinPair => statuses.len() == 2,
    };
    if !valid {
        return RefreshDecision::FailFast {
            reason: format!(
                "{label} refresh received {} base statuses for {policy:?}",
                statuses.len()
            ),
        };
    }
    // A missing snapshot is a valid empty relation, but cannot delimit a delta.
    if statuses
        .iter()
        .any(|s| s.previous_snapshot_id.is_none() || s.current_snapshot_id_before_pin.is_none())
    {
        RefreshDecision::FirstRefresh
    } else if statuses
        .iter()
        .all(|s| s.previous_snapshot_id == s.current_snapshot_id_before_pin)
    {
        RefreshDecision::MetadataOnly
    } else {
        RefreshDecision::Incremental
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_delta_requires_two_concrete_endpoints_per_occurrence() {
        let base = BaseSnapshotStatus::new("left", Some(4), Some(4));
        for policy in [
            BaseSnapshotPolicy::JoinPair,
            BaseSnapshotPolicy::AllBasesRequired,
        ] {
            for (before, after, expected) in [
                (None, None, RefreshDecision::FirstRefresh),
                (None, Some(8), RefreshDecision::FirstRefresh),
                (Some(8), None, RefreshDecision::FirstRefresh),
                (Some(8), Some(8), RefreshDecision::MetadataOnly),
                (Some(8), Some(9), RefreshDecision::Incremental),
            ] {
                let right = BaseSnapshotStatus::new("right", before, after);
                assert_eq!(
                    decide_refresh(policy, &[base.clone(), right], "mv"),
                    expected
                );
            }
        }
        assert!(matches!(
            decide_refresh(BaseSnapshotPolicy::JoinPair, &[base], "mv"),
            RefreshDecision::FailFast { .. }
        ));
    }
}
