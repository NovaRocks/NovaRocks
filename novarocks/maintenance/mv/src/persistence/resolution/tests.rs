// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;
use crate::persistence::keyed_documents::{
    MvCurrentDataEligibility, MvKeyedDocumentProjection, build_view_keyed_versions,
    keyed_view_fixture, resolve_current_view_documents,
    resolve_current_view_documents_with_history, resolve_view_documents_at_snapshot,
};
use bytes::Bytes;
use novarocks_connector_api::connector::KeyedDocumentView;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

fn snapshot(
    id: i64,
    operation: ConnectorSnapshotOperation,
    view: &KeyedDocumentView,
) -> KeyedSnapshotObservation {
    KeyedSnapshotObservation {
        snapshot_id: id,
        parent: Some(id - 1),
        operation,
        refresh_state: view.current_refresh_state.clone(),
        refresh_state_digest: None,
        records: view.current_records.clone(),
        slot_storage_effect_digest: None,
        managed_repartition_effect: None,
    }
}

#[test]
fn foreign_standard_reader_stops_at_the_real_carrier_and_native_reader_requires_p() {
    let mut seen = Vec::new();
    let state = ConnectorMvRefreshState {
        view_uuid: uuid::Uuid::from_bytes([5; 16]),
        view_version_id: 3,
        refresh_start_timestamp_ms: 12,
        source_states: Vec::new(),
    };
    let mut observe = |id| {
        seen.push(id);
        let (operation, refresh_state) = match id {
            11 => (ConnectorSnapshotOperation::Replace, None),
            10 => (ConnectorSnapshotOperation::Append, Some(state.clone())),
            _ => panic!("an older summary must not be requested"),
        };
        Ok(Some(KeyedSnapshotObservation {
            snapshot_id: id,
            parent: Some(id - 1),
            operation,
            refresh_state: Ok(refresh_state),
            refresh_state_digest: None,
            records: Vec::new(),
            slot_storage_effect_digest: None,
            managed_repartition_effect: None,
        }))
    };
    let standard = resolve_standard_publication(Some(11), &mut observe).unwrap();
    assert_eq!(standard.scan_snapshot, Some(11));
    assert_eq!(standard.visited, vec![11, 10]);
    let publication = standard.resolution.unwrap();
    assert_eq!(publication.carrier_snapshot, 10);
    assert_eq!(publication.refresh_state, state);
    assert!(matches!(
        resolve_refresh_state(Some(11), observe, true),
        Err(MvDocumentError::Contract(_))
    ));
    assert_eq!(seen, [11, 10, 11, 10]);

    let (_, view, _) = keyed_view_fixture(Some(12), false);
    let changed = resolve_standard_publication(Some(12), |id| {
        assert_eq!(id, 12);
        Ok(Some(snapshot(
            id,
            ConnectorSnapshotOperation::Overwrite,
            &view,
        )))
    })
    .unwrap();
    assert!(matches!(
        changed.resolution,
        Err(MvPublicationUnavailable::ContentChange)
    ));
    assert_eq!(changed.visited, [12]);
}

#[test]
fn native_reader_uses_the_scan_head_and_the_carriers_own_binding() {
    let (catalog, mut view, public) = keyed_view_fixture(Some(19), true);
    let published = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    let carrier = snapshot(17, ConnectorSnapshotOperation::Append, &view);
    let mut root = published.versions.binding_document.clone();
    root.occurrences[0].paths[0].read_declaration = Some(Bytes::from_static(b"new reading"));
    root.view.as_mut().unwrap().policy_applied = true;
    let current = build_view_keyed_versions(
        &published.interpretation,
        root,
        published.versions.mapping_document.clone(),
        None,
    )
    .unwrap();
    assert_ne!(
        current.binding.identity(),
        published.versions.binding.identity()
    );
    view.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = current.binding.identity();
    view.versions
        .extend(current.versions().into_iter().map(|v| (v.identity(), v)));
    view.current_records.clear();
    view.current_refresh_state = Ok(None);
    let read = |view: &KeyedDocumentView| {
        resolve_current_view_documents_with_history(view.clone(), catalog.clone(), &public, |id| {
            Ok(Some(match id {
                19 | 18 => {
                    let mut copy = snapshot(id, ConnectorSnapshotOperation::Replace, view);
                    copy.records.clone_from(&carrier.records);
                    if id == 19 {
                        copy.refresh_state = Err(ConnectorError::new(
                            ConnectorErrorKind::CorruptData,
                            "broken copy",
                        ));
                    }
                    copy
                }
                17 => carrier.clone(),
                _ => panic!("the publication ends the search"),
            }))
        })
    };
    let observed = read(&view).unwrap();
    assert_eq!(observed.scan_snapshot, Some(19));
    assert_eq!(observed.publication_snapshot, Some(17));
    assert_eq!(observed.publication_snapshot_path, [19, 18, 17]);
    assert_eq!(observed.publication_unavailable, None);
    assert_eq!(
        observed.public_view.root_binding,
        current.binding.identity()
    );
    assert_eq!(observed.versions, published.versions);
    assert!(
        current
            .binding_document
            .view
            .as_ref()
            .unwrap()
            .policy_applied
    );
    assert!(
        !observed
            .versions
            .binding_document
            .view
            .as_ref()
            .unwrap()
            .policy_applied
    );
    assert_eq!(
        observed.servable_publication(),
        published.publication.as_ref()
    );
    let projection = MvKeyedDocumentProjection::try_from_current(observed).unwrap();
    assert_eq!(projection.publication_snapshot(), Some(19));
    assert_eq!(projection.publication_carrier_snapshot(), Some(17));
    assert_eq!(
        projection.data_eligibility(),
        MvCurrentDataEligibility::Servable
    );

    view.versions.remove(&published.versions.binding.identity());
    assert!(
        read(&view).is_err(),
        "a different current root cannot replace a missing B"
    );
}

#[test]
fn a_partial_or_corrupt_pair_never_looks_for_an_older_publication() {
    let (catalog, view, public) = keyed_view_fixture(Some(19), true);
    let read = |damaged: &KeyedDocumentView| {
        resolve_current_view_documents_with_history(
            damaged.clone(),
            catalog.clone(),
            &public,
            |id| {
                assert_eq!(
                    id, 19,
                    "the reader must not join fragments across snapshots"
                );
                Ok(Some(snapshot(
                    id,
                    ConnectorSnapshotOperation::Overwrite,
                    damaged,
                )))
            },
        )
    };
    let mut damaged = view.clone();
    damaged.current_refresh_state = Ok(None);
    assert!(
        matches!(read(&damaged), Err(MvDocumentError::Contract(message)) if message.contains("no matching refresh-state"))
    );
    let mut damaged = view.clone();
    damaged.current_records.clear();
    assert!(
        matches!(read(&damaged), Err(MvDocumentError::Contract(message)) if message.contains("no matching private publication"))
    );
    let mut damaged = view.clone();
    damaged
        .current_records
        .push(view.current_records[0].clone());
    assert!(
        matches!(read(&damaged), Err(MvDocumentError::Contract(message)) if message.contains("duplicate"))
    );
    let mut damaged = view.clone();
    damaged.current_records[0].payload = Bytes::from_static(&[3, 1]);
    assert!(matches!(read(&damaged), Err(MvDocumentError::Codec(_))));
    let mut damaged = view.clone();
    damaged
        .current_refresh_state
        .as_mut()
        .unwrap()
        .as_mut()
        .unwrap()
        .source_states
        .clear();
    assert!(matches!(read(&damaged), Err(MvDocumentError::Contract(_))));
    let mut damaged = view.clone();
    let original = ConnectorError::new(ConnectorErrorKind::CorruptData, "invalid refresh-state");
    damaged.current_refresh_state = Err(original.clone());
    assert!(matches!(read(&damaged), Err(MvDocumentError::Connector(error)) if error == original));

    let mut unrelated = view;
    let mut record = unrelated.current_records[0].clone();
    record.owner = "another.owner".into();
    unrelated.current_records.push(record.clone());
    record.owner = MV_DOCUMENT_OWNER.into();
    record.name = "other-record".into();
    unrelated.current_records.push(record);
    assert!(read(&unrelated).unwrap().servable_publication().is_some());
}

#[test]
fn content_changes_and_expired_history_retain_distinct_absence_and_the_visited_path() {
    let (catalog, mut view, public) = keyed_view_fixture(Some(19), false);
    view.before_first_data_publication = false;
    for (operation, reason) in [
        (
            ConnectorSnapshotOperation::Append,
            MvPublicationUnavailable::ContentChange,
        ),
        (
            ConnectorSnapshotOperation::Delete,
            MvPublicationUnavailable::ContentChange,
        ),
        (
            ConnectorSnapshotOperation::Overwrite,
            MvPublicationUnavailable::ContentChange,
        ),
        (
            ConnectorSnapshotOperation::Replace,
            MvPublicationUnavailable::MissingSnapshot(17),
        ),
    ] {
        let observed = resolve_current_view_documents_with_history(
            view.clone(),
            catalog.clone(),
            &public,
            |id| {
                Ok(match id {
                    19 => Some(snapshot(id, ConnectorSnapshotOperation::Replace, &view)),
                    18 => Some(snapshot(id, operation, &view)),
                    17 if operation == ConnectorSnapshotOperation::Replace => None,
                    _ => panic!("a content change ends the search"),
                })
            },
        )
        .unwrap();
        assert_eq!(observed.scan_snapshot, Some(19));
        assert_eq!(observed.publication_snapshot, None);
        assert_eq!(observed.publication_snapshot_path, [19, 18]);
        assert_eq!(observed.publication_unavailable, Some(reason));
        assert_eq!(
            observed.applicable_publication(),
            &ApplicablePublication::Unattributed
        );
        assert!(!observed.is_before_first_view_publication());
        assert!(observed.servable_publication().is_none());
        assert!(observed.requires_unattributed_full_refresh());
        let projection = MvKeyedDocumentProjection::try_from_current(observed).unwrap();
        assert_eq!(
            projection.data_eligibility(),
            MvCurrentDataEligibility::Unattributed
        );
    }
}

#[test]
fn a_historical_gap_does_not_borrow_the_heads_publication() {
    let (catalog, view, public) = keyed_view_fixture(Some(19), true);
    let observed = resolve_view_documents_at_snapshot(view, catalog, &public, 17, |id| {
        assert_eq!(id, 17);
        Ok(None)
    })
    .unwrap();
    assert_eq!(observed.scan_snapshot, Some(17));
    assert_eq!(observed.view.current_snapshot, Some(19));
    assert!(observed.publication_snapshot_path.is_empty());
    assert_eq!(
        observed.publication_unavailable,
        Some(MvPublicationUnavailable::MissingSnapshot(17))
    );
    assert!(observed.servable_publication().is_none());
    assert!(MvKeyedDocumentProjection::try_from_current(observed).is_err());
}

#[test]
fn an_observation_failure_is_not_an_expired_snapshot() {
    let (catalog, view, public) = keyed_view_fixture(Some(19), false);
    for kind in [
        ConnectorErrorKind::Cancelled,
        ConnectorErrorKind::PermissionDenied,
        ConnectorErrorKind::Unavailable,
        ConnectorErrorKind::DeadlineExceeded,
        ConnectorErrorKind::CorruptData,
    ] {
        let original =
            KeyedDocumentReadError::Invalid(ConnectorError::new(kind, "observation failed"));
        let result = resolve_current_view_documents_with_history(
            view.clone(),
            catalog.clone(),
            &public,
            |id| match id {
                19 => Ok(Some(snapshot(
                    id,
                    ConnectorSnapshotOperation::Replace,
                    &view,
                ))),
                18 => Err(original.clone()),
                _ => panic!("observation failure ends the search"),
            },
        );
        assert!(matches!(result, Err(MvDocumentError::KeyedStorage(error)) if error == original));
    }
}

#[test]
fn reset_is_an_empty_bound_generation_and_stops_the_search() {
    let (catalog, mut view, public) = keyed_view_fixture(Some(19), true);
    let published = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    let mut binding = published.versions.binding_document.clone();
    binding.view.as_mut().unwrap().reset_operation_id = Some([7; 16]);
    let reset = build_view_keyed_versions(
        &published.interpretation,
        binding,
        published.versions.mapping_document.clone(),
        None,
    )
    .unwrap();
    let identity = reset.binding.identity();
    view.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = identity;
    view.versions
        .extend(reset.versions().into_iter().map(|v| (v.identity(), v)));
    let record = ConnectorSnapshotRecord {
        owner: MV_DOCUMENT_OWNER.into(),
        name: MV_STORAGE_RESET_RECORD_NAME.into(),
        binding: Some(identity),
        payload: Bytes::new(),
    };
    view.current_records.push(record.clone());
    assert!(matches!(
        resolve_current_view_documents(view.clone(), catalog.clone(), &public),
        Err(MvDocumentError::Contract(_))
    ));
    view.current_records = vec![record];
    view.current_refresh_state = Ok(None);
    let read = |view: &KeyedDocumentView| {
        resolve_current_view_documents_with_history(view.clone(), catalog.clone(), &public, |id| {
            assert_eq!(id, 19);
            Ok(Some(snapshot(id, ConnectorSnapshotOperation::Delete, view)))
        })
    };
    assert!(read(&view).is_err(), "reset cannot retain data files");
    view.current_snapshot_file_totals.data_files = Some(0);
    let observed = read(&view).unwrap();
    assert_eq!(
        observed.publication_unavailable,
        Some(MvPublicationUnavailable::Reset { binding: identity })
    );
    assert_eq!(observed.publication_snapshot_path, [19]);
    assert!(observed.is_before_first_view_publication());
    assert!(!observed.is_never_published());
    assert!(observed.servable_publication().is_none());

    view.current_records[0].binding = Some(published.versions.binding.identity());
    assert!(read(&view).is_err());
    view.current_records[0].binding = None;
    assert!(read(&view).is_err());
    view.current_records[0].binding = Some(identity);
    view.current_records[0].payload = Bytes::from_static(&[1]);
    assert!(read(&view).is_err());
}

#[test]
fn only_authoritative_initial_history_can_prove_never_published() {
    for head in [None, Some(17)] {
        let (catalog, mut view, public) = keyed_view_fixture(head, false);
        let observed = resolve_current_view_documents_with_history(
            view.clone(),
            catalog.clone(),
            &public,
            |id| {
                assert_eq!(Some(id), head);
                let mut initial = snapshot(id, ConnectorSnapshotOperation::Replace, &view);
                initial.parent = None;
                Ok(Some(initial))
            },
        )
        .unwrap();
        assert_eq!(observed.scan_snapshot, head);
        assert_eq!(
            observed.publication_snapshot_path,
            head.into_iter().collect::<Vec<_>>()
        );
        assert_eq!(
            observed.publication_unavailable,
            Some(if head.is_some() {
                MvPublicationUnavailable::NoParent
            } else {
                MvPublicationUnavailable::NoSnapshot
            })
        );
        assert!(observed.is_before_first_view_publication());
        assert_eq!(
            observed.applicable_publication(),
            &ApplicablePublication::NeverPublished(observed.root_binding_revision()),
        );
        assert!(observed.servable_publication().is_none());
        if head.is_some() {
            let missing =
                resolve_current_view_documents_with_history(
                    view.clone(),
                    catalog.clone(),
                    &public,
                    |id| {
                        Ok((id == 17)
                            .then(|| snapshot(id, ConnectorSnapshotOperation::Replace, &view)))
                    },
                )
                .unwrap();
            assert_eq!(
                missing.publication_unavailable,
                Some(MvPublicationUnavailable::MissingSnapshot(16))
            );
            assert!(!missing.is_never_published());
            for files in [None, Some(1)] {
                view.current_snapshot_file_totals.data_files = files;
                assert_eq!(
                    resolve_current_view_documents(view.clone(), catalog.clone(), &public)
                        .unwrap()
                        .applicable_publication(),
                    &ApplicablePublication::Unattributed,
                );
            }
        }
        view.current_snapshot_file_totals.data_files = Some(0);
        view.before_first_data_publication = false;
        assert_eq!(
            resolve_current_view_documents(view, catalog, &public)
                .unwrap()
                .applicable_publication(),
            &ApplicablePublication::Unattributed,
        );
    }
}
