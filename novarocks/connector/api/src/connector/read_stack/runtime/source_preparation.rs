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

//! One original source preparation, projected by its exact read generation.
//!
//! This process-local receipt retains Connector facts, not an access grant or
//! executable callback. Attempts still obtain their own access and
//! perform the observations required by the selected immutable endpoints.

use super::{OpaquePayload, SchemaTableName};
use crate::connector::{
    ConnectorChangeWindowFacts, ConnectorError, ConnectorErrorKind, ConnectorExactSemanticRevision,
    ConnectorProcessLocalPayload, ConnectorTableHandle, ConnectorTableMetadata,
    ConnectorTableObjectId,
};
use novarocks_connector_types::{
    ConnectorExactPartitionSliceOutcome, ConnectorExactPartitionSliceVolume,
    ConnectorExactSourcePartitionSlice, ConnectorReadBinding, ConnectorReadChangeWindow,
    ConnectorReadSourceProjection, ConnectorReadSourceSelection,
};
use std::sync::Arc;

/// The original object's pin and exact revisions. A snapshot selection has no
/// From revision; an empty source retains its original SkipEmpty disposition
/// instead of manufacturing snapshot zero or a change window.
#[derive(Clone, Debug)]
pub struct ConnectorReadSourcePreparationRequest {
    name: SchemaTableName,
    observed_table: ConnectorTableHandle,
    observed_source_facts: ConnectorProcessLocalPayload,
    object_id: ConnectorTableObjectId,
    selection: ConnectorReadSourceSelection,
    use_current_schema: bool,
    append_scan: Option<(bool, bool)>,
    from_revision: Option<ConnectorExactSemanticRevision>,
    to_revision: ConnectorExactSemanticRevision,
    exact_partition_slice: Option<ConnectorExactSourcePartitionSlice>,
}

impl ConnectorReadSourcePreparationRequest {
    pub fn snapshot(
        name: SchemaTableName,
        observed_table: ConnectorTableHandle,
        observed_source_facts: ConnectorProcessLocalPayload,
        object_id: ConnectorTableObjectId,
        snapshot_id: i64,
        revision: ConnectorExactSemanticRevision,
    ) -> Self {
        Self {
            name,
            observed_table,
            observed_source_facts,
            object_id,
            selection: ConnectorReadSourceSelection::Snapshot(snapshot_id),
            use_current_schema: false,
            append_scan: None,
            from_revision: None,
            to_revision: revision,
            exact_partition_slice: None,
        }
    }

    /// A historical change window uses the schema selected by its upper snapshot.
    pub fn change_window(
        name: SchemaTableName,
        observed_table: ConnectorTableHandle,
        observed_source_facts: ConnectorProcessLocalPayload,
        object_id: ConnectorTableObjectId,
        window: ConnectorReadChangeWindow,
        from_revision: ConnectorExactSemanticRevision,
        to_revision: ConnectorExactSemanticRevision,
    ) -> Self {
        Self {
            name,
            observed_table,
            observed_source_facts,
            object_id,
            selection: ConnectorReadSourceSelection::ChangeWindow(window),
            use_current_schema: false,
            append_scan: None,
            from_revision: Some(from_revision),
            to_revision,
            exact_partition_slice: None,
        }
    }

    /// Project both endpoints through the original Current observation, even
    /// if the upper snapshot predates a metadata-only schema change.
    pub fn current_change_window(
        name: SchemaTableName,
        observed_table: ConnectorTableHandle,
        observed_source_facts: ConnectorProcessLocalPayload,
        object_id: ConnectorTableObjectId,
        window: ConnectorReadChangeWindow,
        from_revision: ConnectorExactSemanticRevision,
        to_revision: ConnectorExactSemanticRevision,
    ) -> Self {
        Self {
            use_current_schema: true,
            ..Self::change_window(
                name,
                observed_table,
                observed_source_facts,
                object_id,
                window,
                from_revision,
                to_revision,
            )
        }
    }

    /// Request an append-file scan on the selected change window.
    /// Policy-affected inputs cannot substitute a signed endpoint difference.
    pub fn with_append_scan(
        mut self,
        policy_affected: bool,
        require_physical_stability: bool,
    ) -> Result<Self, ConnectorError> {
        if !matches!(
            self.selection,
            ConnectorReadSourceSelection::ChangeWindow(_)
        ) || self.append_scan.is_some()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "append scan requires an original change window",
            ));
        }
        self.append_scan = Some((policy_affected, require_physical_stability));
        Ok(self)
    }

    /// Whether policy affects the window, and whether new files must retain
    /// their physical identity through subsequent rewrites.
    pub const fn append_scan(&self) -> Option<(bool, bool)> {
        self.append_scan
    }

    pub fn current_at_snapshot(
        name: SchemaTableName,
        observed_table: ConnectorTableHandle,
        observed_source_facts: ConnectorProcessLocalPayload,
        object_id: ConnectorTableObjectId,
        snapshot_id: i64,
        revision: ConnectorExactSemanticRevision,
    ) -> Self {
        Self {
            selection: ConnectorReadSourceSelection::CurrentAtSnapshot(snapshot_id),
            use_current_schema: true,
            ..Self::snapshot(
                name,
                observed_table,
                observed_source_facts,
                object_id,
                snapshot_id,
                revision,
            )
        }
    }

    /// Retain the original To projection when narrowing a prepared window.
    pub fn to_snapshot_request(&self) -> Self {
        let prepare = if self.uses_current_schema() {
            Self::current_at_snapshot
        } else {
            Self::snapshot
        };
        prepare(
            self.name().clone(),
            self.observed_table().clone(),
            self.observed_source_facts().clone(),
            self.object_id().clone(),
            self.selection().to_snapshot_id(),
            self.to_revision().clone(),
        )
    }

    /// Freeze a restricted To read under the original snapshot and observation.
    pub fn with_exact_partition_slice(
        mut self,
        slice: ConnectorExactSourcePartitionSlice,
    ) -> Result<Self, ConnectorError> {
        if !matches!(
            self.selection,
            ConnectorReadSourceSelection::Snapshot(_)
                | ConnectorReadSourceSelection::CurrentAtSnapshot(_)
        ) || self.exact_partition_slice.is_some()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "exact source partition slice requires an original unsliced snapshot request",
            ));
        }
        self.exact_partition_slice = Some(slice);
        Ok(self)
    }

    pub const fn exact_partition_slice(&self) -> Option<&ConnectorExactSourcePartitionSlice> {
        self.exact_partition_slice.as_ref()
    }

    pub const fn name(&self) -> &SchemaTableName {
        &self.name
    }

    /// The exact observation which authored this pin. A later Current lookup
    /// cannot replace its schema fallback, defaults or interpretation facts.
    /// The original caller retains the full metadata and its storage lifetime.
    pub const fn observed_table(&self) -> &ConnectorTableHandle {
        &self.observed_table
    }

    /// Non-secret original observation facts. The Connector validates their
    /// exact generation, private type and agreement with observed_table before
    /// using them; these facts never authorize a metadata or storage request.
    pub const fn observed_source_facts(&self) -> &ConnectorProcessLocalPayload {
        &self.observed_source_facts
    }

    pub const fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }

    pub const fn selection(&self) -> ConnectorReadSourceSelection {
        self.selection
    }

    /// The schema choice is part of this request, independent of whether
    /// its To snapshot happens to be the current head.
    pub const fn uses_current_schema(&self) -> bool {
        self.use_current_schema
    }

    pub const fn from_revision(&self) -> Option<&ConnectorExactSemanticRevision> {
        self.from_revision.as_ref()
    }

    pub const fn to_revision(&self) -> &ConnectorExactSemanticRevision {
        &self.to_revision
    }
}

// Design: ADR-0207 (docs/adr/ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md)
#[derive(Clone)]
pub struct ConnectorPreparedSourceRead {
    binding: ConnectorReadBinding,
    request: ConnectorReadSourcePreparationRequest,
    window_facts: Option<ConnectorChangeWindowFacts>,
    payload: OpaquePayload,
    append_only: bool,
    to_metadata: Arc<ConnectorTableMetadata>,
    exact_partition_slice: Option<ConnectorExactPartitionSliceOutcome>,
}

impl ConnectorPreparedSourceRead {
    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    pub const fn request(&self) -> &ConnectorReadSourcePreparationRequest {
        &self.request
    }

    /// Only a change-window selection carries window facts.
    pub const fn window_facts(&self) -> Option<&ConnectorChangeWindowFacts> {
        self.window_facts.as_ref()
    }

    /// Complete catalog projection of the selected To schema. Its column
    /// ordinals, defaults, nominal declarations and execution bindings share
    /// the same original author; consumers never splice in Current facts.
    pub fn to_metadata(&self) -> &ConnectorTableMetadata {
        &self.to_metadata
    }

    pub const fn exact_partition_slice_volume(&self) -> Option<ConnectorExactPartitionSliceVolume> {
        match self.exact_partition_slice {
            Some(ConnectorExactPartitionSliceOutcome::Proven(volume)) => Some(volume),
            _ => None,
        }
    }

    pub(crate) fn new<T: Send + Sync + 'static>(
        binding: ConnectorReadBinding,
        request: ConnectorReadSourcePreparationRequest,
        window_facts: Option<ConnectorChangeWindowFacts>,
        to_metadata: Arc<ConnectorTableMetadata>,
        exact_partition_slice: Option<ConnectorExactPartitionSliceOutcome>,
        append_only: bool,
        facts: T,
    ) -> Self {
        Self {
            binding,
            request,
            window_facts,
            payload: OpaquePayload::new(facts),
            append_only,
            to_metadata,
            exact_partition_slice,
        }
    }

    pub(crate) fn facts<T: 'static>(&self) -> Option<&T> {
        self.payload.downcast_ref()
    }

    /// Check the actual prepared projection before opening or estimating a
    /// read. An append-file Delta needs no readable historical lower bound.
    pub fn permits(&self, projection: ConnectorReadSourceProjection) -> bool {
        if projection == ConnectorReadSourceProjection::From && self.append_only {
            return false;
        }
        if self.exact_partition_slice == Some(ConnectorExactPartitionSliceOutcome::NotAligned) {
            return false;
        }
        self.window_facts
            .as_ref()
            .map_or(projection == ConnectorReadSourceProjection::To, |facts| {
                facts.permits(projection)
            })
    }
}

impl std::fmt::Debug for ConnectorPreparedSourceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorPreparedSourceRead")
            .field("binding", &self.binding)
            .field("selection", &self.request.selection)
            .field("use_current_schema", &self.request.use_current_schema)
            .field("window_facts", &self.window_facts)
            .finish_non_exhaustive()
    }
}

pub type ConnectorPreparedSourceReadFuture<'a> = futures::future::BoxFuture<
    'a,
    Result<ConnectorPreparedSourceRead, crate::connector::ConnectorError>,
>;

/// Existing execution-time authors borrowed by one real split opening. This
/// packet grants no new capacity or I/O authority and never crosses the wire.
/// A Connector requires it for reads carrying prepared-source provenance.
#[derive(Clone)]
pub struct ConnectorReadSplitPreparation {
    cpu: Arc<dyn crate::connector::ConnectorMetadataCpuPort>,
    original: crate::connector::ConnectorOriginalResultScope,
}
impl ConnectorReadSplitPreparation {
    pub fn new(
        cpu: Arc<dyn crate::connector::ConnectorMetadataCpuPort>,
        original: crate::connector::ConnectorOriginalResultScope,
    ) -> Self {
        Self { cpu, original }
    }
    pub fn cpu(&self) -> &Arc<dyn crate::connector::ConnectorMetadataCpuPort> {
        &self.cpu
    }
    pub fn original(&self) -> &crate::connector::ConnectorOriginalResultScope {
        &self.original
    }
}
