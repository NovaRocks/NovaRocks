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

use super::*;
use crate::mv::domain::maintenance::OwnedStorage;
use novarocks_connector_types::{ConnectorMutationOperationId, ConnectorStorageLocation};
use novarocks_mv::{activity::MvActivityGate, persistence::keyed_documents::keyed_view_fixture};
use novarocks_query::sql::table_procedure::TableProcedureKind;

struct Documents {
    descriptor: CatalogConnectorBinding,
    epoch: LocalConnectorBindingEpoch,
    current: Mutex<KeyedDocumentView>,
    snapshots: AtomicUsize,
}

impl ConnectorDocumentStorageObservation for Documents {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }

    fn project_keyed_documents_from_observed(
        &self,
        request: &KeyedDocumentDefinitionRequest,
        table: &ConnectorTableMetadata,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        let current = self.current.lock().unwrap();
        assert_eq!(request.target, current.table);
        assert_eq!(table.identity, current.table);
        Ok(current.clone())
    }

    fn project_keyed_snapshot(
        &self,
        _: &ConnectorTableMetadata,
        snapshot_id: i64,
        include_private_records: bool,
        _: &ConnectorRequestContext,
    ) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError> {
        self.snapshots.fetch_add(1, Ordering::Relaxed);
        assert!(include_private_records);
        if snapshot_id == 10 {
            // The refs-only observation has the head but not its parent.
            return Ok(None);
        }
        let mut head = crate::mv::domain::test_admission::fixture_head_snapshot(
            &self.current.lock().unwrap(),
            snapshot_id,
        )
        .unwrap();
        head.operation = ConnectorSnapshotOperation::Replace;
        head.parent = Some(10);
        Ok(Some(head))
    }

    fn observe_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        panic!("ownership must project from the original table")
    }

    fn observe_full_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
        panic!("ownership must not read historical documents")
    }

    fn decode_keyed_slot_change_evidence(
        &self,
        _: KeyedDocumentObservationRequest,
        _: ExternalMutationEvidence,
    ) -> Result<UnknownCommitEvidence, ConnectorError> {
        panic!("unexpected mutation")
    }

    fn resolve_keyed_commit(
        &self,
        _: KeyedDocumentObservationRequest,
        _: UnknownCommitEvidence,
    ) -> Result<CommitConclusion, ConnectorError> {
        panic!("unexpected mutation")
    }

    fn discover_documents(
        &self,
        _: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        panic!("maintenance must not perform discovery")
    }
}

#[tokio::test]
async fn maintenance_keeps_current_ownership_without_completing_a_replace_chain() {
    let resolver = fixture(None, Some(None));
    let binding = Arc::try_unwrap(resolver.binding).ok().unwrap();
    let (_, mut current, mut public) = keyed_view_fixture(Some(20), true);
    current.owner.incarnation = binding.incarnation();
    current.table.table =
        mv_storage_table_name(ConnectorMutationOperationId::from_bytes([1; 16])).into();
    let ConnectorObjectKind::MaterializedView { storage_table } = &mut public.kind else {
        unreachable!()
    };
    storage_table.name = current.table.table.clone();
    public.metadata_location = Some(ConnectorStorageLocation("s3://bucket/v/v1.json".into()));
    current.current_refresh_state = Ok(None);
    current.current_records.clear();
    *resolver.counts.public_mv.lock().unwrap() = Some(public.clone());
    let documents = Arc::new(Documents {
        descriptor: binding.descriptor().clone(),
        epoch: binding.incarnation(),
        current: Mutex::new(current),
        snapshots: AtomicUsize::default(),
    });
    let storage = ConnectorDocumentStorageBinding::try_new(
        binding.descriptor().clone(),
        binding.incarnation(),
        Some(documents.clone()),
        None,
    )
    .unwrap();
    let planning = ConnectorControlPlanningPin::new(
        Arc::new(binding.try_with_document_storage(Some(storage)).unwrap()),
        || {},
    );
    let gate = MvActivityGate::default();
    let owned = OwnedStorage::resolve(
        planning.clone(),
        public.clone(),
        context(),
        TableProcedureKind::RemoveOrphanFiles,
        gate.begin().unwrap(),
    )
    .await
    .unwrap();
    let [result] = owned.targets() else {
        panic!("expected only the result table")
    };
    assert!(gate.protects(result.table(), result.object()));
    let new_location = ConnectorStorageLocation("s3://bucket/v/v2.json".into());
    {
        let mut held = resolver.counts.public_mv.lock().unwrap();
        let changed = held.as_mut().unwrap();
        changed.version.version_id += 1;
        changed.metadata_location = Some(new_location.clone());
    }
    let (scope, snapshot) = owned.recheck(result).await.unwrap();
    assert_eq!(snapshot, result.observed_snapshot());
    let scope = scope.unwrap();
    assert_eq!(scope.view_metadata, new_location);
    assert!(scope.peer.is_none());
    assert_eq!(documents.snapshots.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.completions.load(Ordering::Relaxed), 0);

    observe_public_view_storage(&planning, &public, context(), None)
        .await
        .unwrap();
    assert_eq!(documents.snapshots.load(Ordering::Relaxed), 2);
    assert_eq!(resolver.counts.completions.load(Ordering::Relaxed), 1);

    documents.current.lock().unwrap().versions.clear();
    assert!(owned.recheck(result).await.is_err());
    assert_eq!(resolver.counts.completions.load(Ordering::Relaxed), 1);
    assert!(gate.protects(result.table(), result.object()));
    drop(owned);
    assert!(!gate.has_active_activity());
}
