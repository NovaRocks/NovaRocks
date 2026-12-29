// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

pub(crate) use super::keyed_view_fixture as fixture;
use super::*;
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
        published.source_revision().target.catalog_name.clone(),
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
    assert_eq!(payload.len(), 29 + expected_inputs.len() * 4);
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
    assert_eq!(set.records[0].payload.as_ref(), payload.as_slice());
    // "2.", the B identity in hexadecimal, ".", then unpadded base64url.
    assert_eq!(
        snapshot_record_frame(&set.records[0]).len(),
        2 + 64 + 1 + (payload.len() * 4).div_ceil(3)
    );
    let catalog = CatalogHandle::new(
        facts.source_revision().target.catalog_name.clone(),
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
    eprintln!(
        "P04 component documents: occurrences={}, outputs={}, items={}, sql_bytes={}, L_bytes={}, B_bytes={}, P_bytes={}, record_frame_bytes={}",
        b.occurrences.len(),
        b.outputs.len(),
        items,
        d.query.effective_sql.len(),
        facts.versions().interpretation.content().len(),
        facts.versions().binding.content().len(),
        payload.len(),
        snapshot_record_frame(&set.records[0]).len(),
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

#[test]
fn binding_the_confirmed_view_changes_only_the_uuid_and_preserves_unpublished_storage() {
    let (catalog, mut storage, public) = fixture(None, false);
    let previous = storage.roots[MV_DOCUMENT_OWNER].identity;
    let initial = &storage.versions[&previous];
    let mut expected = decode_binding(initial.content()).unwrap();
    assert_eq!(expected.view.as_ref().unwrap().view_uuid, None);
    let bound = bind_unpublished(initial, public.version.uuid).unwrap();
    expected.view.as_mut().unwrap().view_uuid = Some(public.version.uuid);
    assert_eq!(decode_binding(bound.content()).unwrap(), expected);
    assert_eq!(bound.references(), initial.references());
    assert_ne!(bound.identity(), previous);
    assert!(bind_unpublished(&bound, [88; 16]).is_err());
    let root = bound.identity();
    storage.versions.insert(root, bound);
    storage.roots.get_mut(MV_DOCUMENT_OWNER).unwrap().identity = root;
    let current =
        resolve_current_view_documents(storage.clone(), catalog.clone(), &public).unwrap();
    assert_eq!(current.public_view.root_binding, root);
    assert!(current.is_never_published());
    assert!(current.servable_publication().is_none());
    let mut replaced = public;
    replaced.version.uuid[0] ^= 1;
    assert!(resolve_current_view_documents(storage, catalog, &replaced).is_err());
}
