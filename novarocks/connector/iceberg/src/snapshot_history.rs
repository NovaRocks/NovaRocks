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

//! Iceberg's parent links and the format-defined effect of each snapshot.

use novarocks_connector_api::connector::{
    ConnectorMvSourceChoice, ConnectorMvSourceEvidence, ConnectorMvSourceWindow,
    ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::iceberg::spec::{Operation, Snapshot, TableMetadata};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SnapshotDataEffect {
    Preserves,
    Adds,
    Removes,
    MayAddAndRemove,
}

pub(crate) struct SnapshotHistory<'a> {
    metadata: &'a TableMetadata,
    next_id: Option<i64>,
}

pub(crate) struct SnapshotHistoryStep<'a> {
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) data_effect: SnapshotDataEffect,
}

impl<'a> SnapshotHistory<'a> {
    pub(crate) const fn new(metadata: &'a TableMetadata, descendant: i64) -> Self {
        Self {
            metadata,
            next_id: Some(descendant),
        }
    }

    /// Check this identity before asking for the next body. A parent link can
    /// prove arrival at an ancestor whose snapshot body has expired.
    pub(crate) const fn next_id(&self) -> Option<i64> {
        self.next_id
    }
}

impl<'a> Iterator for SnapshotHistory<'a> {
    type Item = SnapshotHistoryStep<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let snapshot = self.metadata.snapshot_by_id(self.next_id.take()?)?;
        self.next_id = snapshot.parent_snapshot_id();
        let data_effect = match snapshot.summary().operation {
            Operation::Replace => SnapshotDataEffect::Preserves,
            Operation::Append => SnapshotDataEffect::Adds,
            Operation::Delete => SnapshotDataEffect::Removes,
            Operation::Overwrite => SnapshotDataEffect::MayAddAndRemove,
        };
        Some(SnapshotHistoryStep {
            snapshot,
            data_effect,
        })
    }
}

/// Status uses parent links. Time uses main switches, including fast-forwards
/// over snapshots that were never themselves current.
pub(crate) fn source_evidence(
    metadata: &TableMetadata,
    from: Option<i64>,
    to: i64,
    choice: ConnectorMvSourceChoice<'_>,
    partial: bool,
    context: &ConnectorRequestContext,
) -> Result<ConnectorMvSourceEvidence, ConnectorError> {
    let mut evidence = lineage(metadata, from, to, partial, context)?;
    let cutoff = match choice {
        ConnectorMvSourceChoice::Current | ConnectorMvSourceChoice::Branch("main") => None,
        ConnectorMvSourceChoice::TimestampMillis(ms) => Some(ms),
        ConnectorMvSourceChoice::Branch(_)
        | ConnectorMvSourceChoice::Tag(_)
        | ConnectorMvSourceChoice::Snapshot(_) => return Ok(evidence),
    };
    // Iceberg accepts small clock skew. Do not binary-search this log or
    // assign a switch time to a path whose chronological order is unknown.
    let switches = || {
        // A time pointer can only observe the first switch at each millisecond.
        // Current and main follow the full log, including same-tick switches.
        let mut previous = None;
        metadata.history().iter().filter(move |entry| {
            let Some(ms) = cutoff else { return true };
            let time = entry.timestamp_ms();
            time <= ms && previous.replace(time) != Some(time)
        })
    };
    let mut previous_ms = None;
    let mut last = None;
    for entry in switches() {
        context.check_active()?;
        if previous_ms.is_some_and(|ms| ms > entry.timestamp_ms()) {
            return Ok(evidence);
        }
        previous_ms = Some(entry.timestamp_ms());
        last = Some(entry.snapshot_id);
    }
    if from == Some(to) || last != Some(to) {
        return Ok(evidence);
    }

    let start = if let Some(from) = from {
        // A rollback may have made the same snapshot current more than once.
        // Without the occurrence used by the original read there is no clock.
        let mut start = None;
        for (index, entry) in switches().enumerate() {
            context.check_active()?;
            if entry.snapshot_id == from && start.replace(index + 1).is_some_and(|end| end != index)
            {
                return Ok(evidence);
            }
        }
        let Some(index) = start else {
            return Ok(evidence);
        };
        index
    } else {
        // A truncated log cannot date the first transition out of an empty table.
        let Some(initial) = switches().next() else {
            return Ok(evidence);
        };
        let Some(first) = metadata.snapshot_by_id(initial.snapshot_id) else {
            evidence.missing_body |= partial;
            return Ok(evidence);
        };
        if first.parent_snapshot_id().is_some() {
            return Ok(evidence);
        }
        evidence.first_switch_ms = Some(initial.timestamp_ms);
        evidence.first_change_ms = evidence.first_switch_ms;
        return Ok(evidence);
    };
    evidence.first_switch_ms = switches().nth(start).map(|entry| entry.timestamp_ms);
    if evidence.relation != ConnectorMvSourceWindow::Advanced {
        return Ok(evidence);
    }
    let mut previous = from;
    for entry in switches().skip(start) {
        context.check_active()?;
        let step = lineage(metadata, previous, entry.snapshot_id, partial, context)?;
        match step.relation {
            ConnectorMvSourceWindow::Equivalent => previous = Some(entry.snapshot_id),
            ConnectorMvSourceWindow::Advanced => {
                evidence.first_change_ms = Some(entry.timestamp_ms);
                break;
            }
            ConnectorMvSourceWindow::Unproven => {
                evidence.missing_body |= step.missing_body;
                break;
            }
        }
    }
    Ok(evidence)
}

pub(crate) fn lineage(
    metadata: &TableMetadata,
    from: Option<i64>,
    to: i64,
    partial: bool,
    context: &ConnectorRequestContext,
) -> Result<ConnectorMvSourceEvidence, ConnectorError> {
    let mut history = SnapshotHistory::new(metadata, to);
    let mut evidence = ConnectorMvSourceEvidence::new(ConnectorMvSourceWindow::Unproven);
    let mut remaining = metadata.snapshots().len();
    while history.next_id() != from {
        context.check_active()?;
        let expected = history.next_id();
        let Some(step) = history.next() else {
            evidence.missing_body = partial && expected.is_some();
            return Ok(evidence);
        };
        remaining = remaining.checked_sub(1).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "cycle in Iceberg snapshot history",
            )
        })?;
        evidence.observed_change |= step.data_effect != SnapshotDataEffect::Preserves;
    }
    evidence.relation = if evidence.observed_change || from.is_none() {
        ConnectorMvSourceWindow::Advanced
    } else {
        ConnectorMvSourceWindow::Equivalent
    };
    Ok(evidence)
}
