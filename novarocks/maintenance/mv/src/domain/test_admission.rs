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

#[cfg(test)]
pub(crate) use crate::test_admission::{
    AdmittingManagement, catalog_properties, publication_admission,
};
use novarocks_connector_api::connector::document_storage::{
    ConnectorSnapshotOperation, KeyedDocumentView, KeyedSnapshotObservation,
};

pub use crate::persistence::test_support::{KeyedProjectionFixture, sample_keyed_projection};

/// Project the paired publication of a fixture with one appended snapshot.
pub fn fixture_head_snapshot(
    view: &KeyedDocumentView,
    snapshot_id: i64,
) -> Option<KeyedSnapshotObservation> {
    (view.current_snapshot == Some(snapshot_id)).then(|| KeyedSnapshotObservation {
        snapshot_id,
        parent: None,
        operation: ConnectorSnapshotOperation::Append,
        refresh_state: view.current_refresh_state.clone(),
        refresh_state_digest: None,
        records: view.current_records.clone(),
        slot_storage_effect_digest: None,
        full_refresh_stage_witness: None,
        managed_repartition_effect: None,
    })
}
