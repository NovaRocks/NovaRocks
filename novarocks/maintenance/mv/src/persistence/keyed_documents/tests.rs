// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

pub(crate) use super::keyed_view_fixture as fixture;
use super::*;
use novarocks_connector_types::{
    LakePublicationMarkerHeader, LakePublicationNextAction, LakePublicationTarget,
};
#[test]
fn pending_release_requires_the_original_refusal_and_exact_attempt_and_scope() {
    use crate::persistence::identity::{NativeDataVersion, ObjectIdentity, PublicationIdentity};
    use crate::publication::{MvRefreshPublicationIntent, MvRefreshPublicationTechnique};

    let uuid = uuid::Uuid::now_v7();
    let object_bytes = uuid.to_string().into_bytes();
    let mut documents = crate::persistence::test_support::MvDocumentFixture::new();
    documents.interpretation.target.object_id =
        ObjectIdentity::try_new(object_bytes.clone()).unwrap();
    documents.object_id = ConnectorTableObjectId::try_new(Bytes::from(object_bytes)).unwrap();
    let (catalog, mut view, public) = keyed_view_from_fixture(documents, Some(17), true);
    let previous = resolve_current_view_documents(view.clone(), catalog.clone(), &public)
        .unwrap()
        .publication
        .unwrap()
        .publication_id;
    let attempt = novarocks_connector_types::testkit::lake_publication_id();
    let admission = crate::test_admission::publication_admission(
        view.table.instance_id.as_str(),
        &view.table.namespace,
        &view.table.table,
        attempt,
        &view.object_id,
    );
    view.owner = admission.owner().clone();
    let intent = MvRefreshPublicationIntent::try_new(
        attempt,
        view.object_id.clone(),
        Some(17),
        admission,
        MvRefreshPublicationTechnique::Incremental,
        vec![
            crate::publication::MvRefreshPublicationBase::try_new(
                0,
                "ice.sales.base".into(),
                view.object_id.clone(),
                Some(3),
                Some(4),
            )
            .unwrap(),
        ],
        "definition".into(),
        view.table.instance_id.as_str().into(),
        view.table.namespace.to_string(),
        view.table.table.to_string(),
    )
    .unwrap();
    let pending = |publication: PublicationIdentity, attempt: [u8; 16]| {
        let rev = DocumentRevision::from_canonical_bytes(b"scope");
        Marker::Pending {
            publication,
            evidence: PendingEvidence {
                attempt,
                refresh_identity: uuid::Uuid::now_v7(),
                source_windows: vec![SourceVersionWindow {
                    occurrence: 0,
                    from: NativeDataVersion::try_new(vec![1]).unwrap(),
                    to: NativeDataVersion::try_new(vec![2]).unwrap(),
                }],
                storage_uuid: *uuid.as_bytes(),
                baseline_snapshot: 17,
                record_carrier: 17,
                binding_ref: DocumentIdentity::from_bytes([7; 32]),
                view_uuid: [9; 16],
                view_version_id: 1,
                refresh_start_ms: 20,
                mapping_revision: rev,
                verification_requirement: PendingVerificationRequirement::content_locate(10, 20)
                    .unwrap(),
            },
        }
        .encode()
        .unwrap()
    };
    let (orig_key, orig_value) = pending(previous.clone(), attempt.to_bytes());
    let (other_key, other_value) = pending(previous.clone(), [3; 16]);
    view.markers.extend([
        (orig_key.clone(), orig_value),
        (other_key.clone(), other_value),
    ]);
    let terminal = |id, disposition| {
        LakePublicationTerminal::new(
            LakePublicationMarkerHeader::new(id, LakePublicationFamily::MaterializedViewRefresh),
            LakePublicationTarget::try_new(
                view.table.instance_id.as_str().into(),
                view.table.namespace.to_string(),
                Some(view.table.table.to_string()),
                None,
            )
            .unwrap(),
            disposition,
            LakePublicationNextAction::InspectPublishedState,
            None,
        )
    };
    assert!(
        pending_release_for_publication(
            &view,
            &intent,
            &previous,
            &terminal(attempt, LakePublicationDisposition::CommitUnknown),
        )
        .unwrap()
        .is_none()
    );
    assert!(
        pending_release_for_publication(
            &view,
            &intent,
            &previous,
            &terminal(
                novarocks_connector_types::testkit::lake_publication_id(),
                LakePublicationDisposition::KnownUncommitted
            ),
        )
        .unwrap()
        .is_none()
    );
    let refused = terminal(attempt, LakePublicationDisposition::KnownUncommitted);
    let release = pending_release_for_publication(&view, &intent, &previous, &refused)
        .unwrap()
        .expect("only the definitively refused original attempt releases");
    let release_key = release.markers.keys().next().unwrap().clone();
    view.markers.extend(release.markers);
    assert!(
        pending_release_for_publication(&view, &intent, &previous, &refused)
            .unwrap()
            .is_none()
    );
    let current = resolve_current_view_documents(view, catalog, &public).unwrap();
    assert_eq!(
        released_pending_marker_keys(&current).unwrap(),
        BTreeSet::from([orig_key, release_key]),
    );
    assert!(current.view.markers.contains_key(&other_key));
}

#[test]
fn strict_recovery_uses_exact_historical_publication_for_unattributed_current() {
    use crate::persistence::exact_revision::{
        persist_exact_connector_revision, restore_persisted_object,
    };
    use crate::persistence::test_support::{
        observed_current_keyed, union_all_keyed_projection_fixture,
    };

    let storage_uuid = uuid::Uuid::now_v7();
    let mut fixture = union_all_keyed_projection_fixture(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
        2,
        2,
        0,
    );
    fixture.object_id =
        ConnectorTableObjectId::try_new(Bytes::from(storage_uuid.to_string())).unwrap();
    fixture.interpretation.apply_key = None;
    fixture.interpretation.branches.clear();
    fixture.interpretation.target.fields.retain(|field| {
        matches!(
            field.logical_identity,
            PhysicalFieldLogicalIdentity::Output(_)
        )
    });
    let published = fixture.build().unwrap();
    let publication = published.publication().unwrap();
    let catalog = CatalogHandle::new(
        published.source_revision().target.instance_id.clone(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let mut current = observed_current_keyed(&published, catalog.clone()).view;
    let public = crate::persistence::test_support::fixture_public_view(
        &current.table,
        published.definition(),
        &published.versions().binding_document,
        published.interpretation(),
    );
    let records = std::mem::take(&mut current.current_records);
    current.current_refresh_state = Ok(None);
    current.current_snapshot = Some(18);
    current.metadata_version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata-18"), Some(18)).unwrap();
    let evidence = PendingEvidence {
        attempt: novarocks_connector_types::testkit::lake_publication_id().to_bytes(),
        refresh_identity: uuid::Uuid::now_v7(),
        source_windows: publication
            .inputs
            .iter()
            .map(|input| {
                let object = restore_persisted_object(&input.object_id).unwrap();
                let to = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                    ConnectorProviderId::parse("iceberg").unwrap(),
                    &object,
                    Some(19),
                )
                .unwrap();
                SourceVersionWindow {
                    occurrence: input.relation_occurrence_id,
                    from: input.native_data_version.clone(),
                    to: persist_exact_connector_revision(&to).unwrap().1,
                }
            })
            .collect(),
        storage_uuid: *storage_uuid.as_bytes(),
        baseline_snapshot: 17,
        record_carrier: 17,
        binding_ref: published.versions().binding.identity(),
        view_uuid: public.version.uuid,
        view_version_id: public.version.version_id,
        refresh_start_ms: 20,
        mapping_revision: revision(published.versions().mapping.identity()),
        verification_requirement: PendingVerificationRequirement::content_locate(10, 20).unwrap(),
    };
    current.markers.extend([Marker::Pending {
        publication: publication.publication_id.clone(),
        evidence: evidence.clone(),
    }
    .encode()
    .unwrap()]);
    let observed =
        resolve_current_view_documents(current.clone(), catalog.clone(), &public).unwrap();
    assert_eq!(
        observed.applicable_publication(),
        &ApplicablePublication::Unattributed
    );
    let full = FullKeyedDocumentView {
        token: FullObservationToken::try_new(
            current.owner.clone(),
            current.table.clone(),
            current.object_id.clone(),
            current.metadata_version.clone(),
            Bytes::from_static(b"full-observation"),
        )
        .unwrap(),
        snapshots: [16, 17, 18]
            .into_iter()
            .map(|snapshot_id| KeyedSnapshotObservation {
                snapshot_id,
                parent: Some(snapshot_id - 1),
                operation: ConnectorSnapshotOperation::Append,
                refresh_state: Ok(if snapshot_id == 18 {
                    None
                } else {
                    publication.refresh_state.clone()
                }),
                refresh_state_digest: None,
                records: if snapshot_id == 18 {
                    Vec::new()
                } else {
                    records.clone()
                },
                slot_storage_effect_digest: None,
                full_refresh_stage_witness: None,
                managed_repartition_effect: None,
            })
            .collect(),
        refs: BTreeMap::from([("main".into(), 18)]),
        diagnostics: Vec::new(),
        current,
    };
    let baseline = resolve_historical_keyed_publication(&full, 17).unwrap();
    let recovery = baseline
        .for_strict_recovery(&observed, &publication.publication_id, &evidence)
        .unwrap();
    assert_eq!(recovery.baseline_publication(), publication);
    let mut newer_view = observed.clone();
    newer_view.public_view.version.version_id += 1;
    let error = baseline
        .for_strict_recovery(&newer_view, &publication.publication_id, &evidence)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot replay the original view version and requires an explicit rebuild")
    );
    let projection = MvKeyedDocumentProjection::try_from_current(observed.clone()).unwrap();
    assert!(projection.publication().is_none());
    assert_eq!(
        projection.data_eligibility(),
        Some(MvCurrentDataEligibility::StrictRecovery)
    );
    recovery.validate_current_projection(&projection).unwrap();
    assert!(
        resolve_historical_keyed_publication(&full, 16)
            .unwrap()
            .for_strict_recovery(&observed, &publication.publication_id, &evidence)
            .is_err()
    );

    let mut foreign = full.current;
    foreign.metadata_version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"foreign-metadata-18"), Some(18))
            .unwrap();
    let foreign = resolve_current_view_documents(foreign, catalog, &public).unwrap();
    assert!(
        baseline
            .for_strict_recovery(&foreign, &publication.publication_id, &evidence)
            .is_err()
    );
    assert!(
        recovery
            .validate_current_projection(
                &MvKeyedDocumentProjection::try_from_current(foreign).unwrap()
            )
            .is_err()
    );
}

#[test]
fn copied_record_projects_its_current_carrier_and_c_revision_ignores_writer() {
    let (catalog, view, public) = fixture(Some(17), true);
    let first = resolve_current_view_documents(view.clone(), catalog.clone(), &public).unwrap();
    let mut later = view;
    later.current_snapshot = Some(18);
    later.metadata_version =
        ConnectorCommittedVersion::try_new(Bytes::from_static(b"metadata-later"), Some(18))
            .unwrap();
    later
        .slots
        .get_mut(&configuration_slot_name().unwrap())
        .unwrap()
        .writer = Some(18);
    later.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().dangling = true;
    let second = resolve_current_view_documents(later, catalog, &public).unwrap();
    assert_eq!(first.configuration_revision, second.configuration_revision);
    assert_eq!(first.publication_revision, second.publication_revision);
    assert_eq!(second.publication_snapshot, Some(18));
    assert_eq!(first.publication, second.publication);
}
#[test]
fn current_nonaggregate_publication_allows_dangling_root_repair() {
    use crate::persistence::test_support::{
        observed_current_keyed, union_all_keyed_projection_fixture,
    };

    let published = union_all_keyed_projection_fixture(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(17),
        2,
        2,
        0,
    )
    .build()
    .unwrap();
    let catalog = CatalogHandle::new(
        published.source_revision().target.instance_id.clone(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let mut view = observed_current_keyed(&published, catalog.clone()).view;
    let public = crate::persistence::test_support::fixture_public_view(
        &view.table,
        published.definition(),
        published.binding(),
        published.interpretation(),
    );
    let root = view.roots.get_mut(MV_DOCUMENT_OWNER).unwrap();
    root.identity = DocumentIdentity::from_bytes([42; 32]);
    root.dangling = true;

    let current = resolve_current_view_documents(view, catalog, &public).unwrap();
    assert!(current.servable_publication().is_some());
    assert_eq!(current.root_aggregate_state_binding().unwrap(), None);
}

#[test]
fn p_frame_matches_the_shared_independent_golden() {
    let r = ConnectorSnapshotRecord {
        owner: MV_DOCUMENT_OWNER.into(),
        name: "publication".into(),
        binding: Some(
            DocumentIdentity::parse_hex(
                "b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e",
            )
            .unwrap(),
        ),
        payload: Bytes::from_static(b"abc"),
    };
    assert_eq!(
        snapshot_record_frame(&r),
        b"2.b4e51690c34c67348567bf924b8bb5d41ed7f2dc43621d985e352facb425b17e.YWJj"
    );
}
#[test]
fn p04_union_documents_cross_legacy_sizes_and_keep_exact_current_facts() {
    use crate::persistence::test_support::{
        observed_current_keyed, union_all_keyed_projection_fixture,
    };
    // Component proof of the case's shape; the runner still
    // owns CREATE/publication/refresh/restart validation.
    let fixture = union_all_keyed_projection_fixture(
        crate::product::MvTarget::from_parts(Some("ice"), "sales", "capacity_mv"),
        Some(17),
        370,
        10,
        16_384,
    );
    let expected_definition = fixture.definition.clone();
    let expected_inputs = fixture.publication.as_ref().unwrap().inputs.clone();
    let facts = fixture.build().unwrap();
    let d = facts.definition();
    let b = facts.binding();
    let items = b.occurrences.len()
        + b.outputs.len()
        + b.occurrences.iter().map(|r| r.paths.len()).sum::<usize>()
        + b.outputs
            .iter()
            .map(|o| o.source_fields.len())
            .sum::<usize>();
    assert_eq!(b.occurrences.len(), 370);
    assert_eq!(b.outputs.len(), 10);
    assert_eq!(items, 4_450);
    assert_eq!(d, &expected_definition);
    assert!(d.query.effective_sql.len() > 65_536);
    assert!(
        !facts
            .versions()
            .binding
            .references()
            .contains_key("definition")
    );
    assert_eq!(b.outputs[0].source_fields.len(), 370);
    assert!(facts.interpretation().branches.is_empty());
    assert_eq!(facts.interpretation().target.fields.len(), b.outputs.len());
    let publication = facts.publication().unwrap();
    assert_eq!(publication.inputs, expected_inputs);
    assert_eq!(publication.logical_result_rows, Some(740));
    let payload = encode_publication_payload(publication, b).unwrap();
    assert_eq!(payload.len(), 25);
    let standard = publication.refresh_state.as_ref().unwrap();
    assert_eq!(standard.source_states.len(), 1);
    assert_eq!(
        decode_publication_payload_with_state(
            &payload,
            facts.versions().definition_revision(),
            facts.versions().interpretation_revision(),
            &facts.versions().binding_document,
            standard,
        )
        .unwrap(),
        *publication
    );
    let set = keyed_publication_document_set(facts.versions(), publication).unwrap();
    assert_eq!(set.records.len(), 1);
    assert_eq!(snapshot_record_frame(&set.records[0]).len(), 101);
    let catalog = CatalogHandle::new(
        facts.source_revision().target.instance_id.clone(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let restored =
        MvKeyedDocumentProjection::try_from_current(observed_current_keyed(&facts, catalog))
            .unwrap();
    assert_eq!(restored, facts);
    assert_eq!(
        restored.definition().query.effective_sql.as_bytes(),
        expected_definition.query.effective_sql.as_bytes(),
    );
    for (before, after) in facts
        .versions()
        .versions()
        .iter()
        .zip(restored.versions().versions())
    {
        assert_eq!(before.identity(), after.identity());
        assert_eq!(before.content(), after.content());
    }
    let projection = StoredKeyedMvProjection {
        mv_id: 7,
        facts: facts.clone(),
    };
    let encoded_projection = crate::state_store_repository::codec::encode_keyed_projection(
        uuid::Uuid::from_u128(7),
        &projection,
    )
    .unwrap();
    assert!(encoded_projection.as_bytes().len() > 65_536);
    eprintln!(
        "P04 component documents: occurrences={}, outputs={}, items={}, sql_bytes={}, L_bytes={}, B_bytes={}, P_bytes={}, record_frame_bytes={}, projection_bytes={}",
        b.occurrences.len(),
        b.outputs.len(),
        items,
        d.query.effective_sql.len(),
        facts.versions().interpretation.content().len(),
        facts.versions().binding.content().len(),
        payload.len(),
        snapshot_record_frame(&set.records[0]).len(),
        encoded_projection.as_bytes().len(),
    );
}

#[test]
fn semantic_definition_identity_covers_the_document_header() {
    let f = super::super::test_support::MvDocumentFixture::new();
    let d = definition_version(&f.definition).unwrap();
    assert_ne!(
        d.identity().to_bytes().as_slice(),
        DocumentRevision::from_canonical_bytes(d.content()).as_bytes()
    );
    assert_eq!(
        definition_revision(&f.definition).unwrap(),
        revision(d.identity())
    );
    let (_, view, _) = fixture(None, false);
    let b = &view.versions[&view.roots[MV_DOCUMENT_OWNER].identity];
    assert_eq!(b.references().len(), 2);
    assert!(
        view.versions[&b.references()["interpretation"]]
            .references()
            .is_empty()
    );
}
