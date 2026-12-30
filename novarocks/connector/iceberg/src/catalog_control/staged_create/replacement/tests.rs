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
use crate::commit::overwrite::preparer_tests::Fixture;
use crate::iceberg::spec::{NestedField, PrimitiveType, Transform};

fn proposed(version: FormatVersion) -> PreparedStagedTable {
    let nested = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
        2,
        "nested",
        Type::Primitive(PrimitiveType::String),
    ))]));
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(1, "details", nested)),
            Arc::new(NestedField::optional(
                3,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                4,
                "category",
                Type::Primitive(PrimitiveType::Int),
            )),
        ])
        .build()
        .unwrap();
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(4, "category", Transform::Identity)
        .unwrap()
        .build();
    PreparedStagedTable {
        requested_location: None,
        final_metadata_path: None,
        format_version: version,
        properties: BTreeMap::new(),
        schema,
        partition_spec: Some(spec),
        sort_order: None,
    }
}

#[tokio::test]
async fn replacement_reuses_names_allocates_siblings_first_and_detaches_only_main() {
    let fixture = Fixture::new();
    let old = fixture.metadata_with_data_and_delete_manifests().await;
    let head = old.current_snapshot_id().unwrap();
    let branch = old.refs()["main"].clone();
    let old = old
        .into_builder(None)
        .set_ref("audit", branch)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let (change, next) = layout(&old, proposed(FormatVersion::V3)).unwrap();
    assert_eq!(next.uuid(), old.uuid());
    assert_eq!(next.location(), old.location());
    assert!(next.current_snapshot_id().is_none());
    assert_eq!(next.refs()["audit"].snapshot_id, head);
    assert!(next.snapshot_by_id(head).is_some());
    assert_eq!(
        next.schema_by_id(old.current_schema_id()).unwrap(),
        old.current_schema()
    );
    let current = next.current_schema();
    assert_eq!(current.field_id_by_name("id"), Some(1));
    assert_eq!(current.field_id_by_name("details"), Some(2));
    assert_eq!(current.field_id_by_name("category"), Some(3));
    assert_eq!(current.field_id_by_name("details.nested"), Some(4));
    assert_eq!(next.default_partition_spec().fields()[0].source_id, 3);
    for requirement in &change.requirements {
        requirement.check(Some(&old)).unwrap();
    }
    let mut replay = old.into_builder(None);
    for update in change.updates {
        replay = update.apply(replay).unwrap();
    }
    let replay = replay.build().unwrap().metadata;
    assert_eq!(replay.current_schema(), current);
    assert_eq!(
        replay.default_partition_spec(),
        next.default_partition_spec()
    );
    assert!(replay.current_snapshot_id().is_none());
    assert_eq!(replay.refs()["audit"].snapshot_id, head);
}

#[tokio::test]
async fn a_replacement_cannot_move_the_table_or_downgrade_the_format() {
    let fixture = Fixture::new();
    let metadata = fixture.metadata(FormatVersion::V3);
    assert!(layout(&metadata, proposed(FormatVersion::V2)).is_err());
    let mut other = proposed(FormatVersion::V3);
    other.requested_location = Some("s3://warehouse/other".into());
    let Err(error) = layout(&metadata, other) else {
        panic!("location must match")
    };
    assert!(InvalidTableProperty::from_connector_error(&error).is_some());
}

#[tokio::test]
async fn a_replacement_does_not_follow_a_recreated_or_changed_table() {
    let fixture = Fixture::new();
    let metadata = fixture.metadata(FormatVersion::V3);
    let original = ConnectorReplacementTarget::Existing {
        uuid: metadata.uuid(),
        snapshot_id: metadata.current_snapshot_id(),
    };
    validate_original(&original, &metadata).unwrap();
    let changed = metadata
        .clone()
        .into_builder(None)
        .set_properties(HashMap::from([("note".into(), "edited".into())]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    validate_original(&original, &changed).unwrap();
    let advanced = ConnectorReplacementTarget::Existing {
        uuid: metadata.uuid(),
        snapshot_id: Some(15),
    };
    assert_eq!(
        validate_original(&advanced, &metadata).unwrap_err().kind(),
        super::super::ConnectorMutationFailureKind::Conflict
    );
    assert!(validate_original(&ConnectorReplacementTarget::Absent, &metadata).is_err());
    let recreated = ConnectorReplacementTarget::Existing {
        uuid: uuid::Uuid::now_v7(),
        snapshot_id: metadata.current_snapshot_id(),
    };
    assert!(validate_original(&recreated, &metadata).is_err());
}

#[tokio::test]
async fn empty_replacement_freezes_one_new_root_against_the_original_main() {
    use crate::commit::fast_append::FastAppendPreparer;
    use crate::commit::recovery::{CreateOrigin, FrozenPublicationFacts};
    use crate::commit::staging::{StagingBase, StagingEngine};
    let fixture = Fixture::new();
    let old = fixture.metadata_with_data_and_delete_manifests().await;
    let old_head = old.current_snapshot_id().unwrap();
    let (change, preview) = layout(&old, proposed(FormatVersion::V3)).unwrap();
    let id = crate::iceberg::TableIdent::new(
        crate::iceberg::NamespaceIdent::new("db".into()),
        "t".into(),
    );
    let token = fixture.operation.token();
    let intent = intent(&id, &old, token, "replace-1".into()).unwrap();
    assert!(!intent.permits_conflict_retry());
    let attempt = fixture.operation.begin_attempt().unwrap();
    let path = format!(
        "file://{}/base.metadata.json",
        fixture.directory.path().display()
    );
    let mut engine = StagingEngine::begin(
        StagingBase::Existing {
            metadata: old.clone(),
            metadata_location: path.clone(),
        },
        &intent,
        &attempt,
    )
    .unwrap();
    engine.stage_change(change).unwrap();
    engine.stage(&FastAppendPreparer).await.unwrap();
    let after = engine.metadata();
    let new_head = after.current_snapshot().unwrap();
    let new_id = new_head.snapshot_id();
    assert_ne!(new_id, old_head);
    assert_eq!(new_head.parent_snapshot_id(), None);
    assert!(after.snapshot_by_id(old_head).is_some());
    assert_eq!(new_head.schema_id(), Some(preview.current_schema_id()));
    assert_eq!(after.next_row_id(), old.next_row_id());
    assert_eq!(after.last_sequence_number(), old.last_sequence_number() + 1);
    let frozen = engine.freeze().unwrap();
    assert_eq!(frozen.ref_snapshot_after("main"), Some(new_id));
    assert!(
        frozen
            .requirements()
            .contains(&TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: Some(old_head),
            })
    );
    for requirement in frozen.requirements() {
        requirement.check(Some(&old)).unwrap();
    }
    use crate::commit::publication_descriptor::{AttributionPlan, PublicationDescriptor};
    assert!(
        matches!(PublicationDescriptor::frozen(&frozen).unwrap().attribution,
        AttributionPlan::Snapshot{snapshot_id,marker_value,..} if snapshot_id==new_id && marker_value=="replace-1")
    );
    let facts = FrozenPublicationFacts::from_request(&frozen, &fixture.operation).unwrap();
    facts
        .validate_create_target(
            token,
            &id,
            &preview,
            CreateOrigin::Replace(Some(old_head), &path),
            Some(new_id),
        )
        .unwrap();
    assert!(
        facts
            .validate_create_target(
                token,
                &id,
                &preview,
                CreateOrigin::Replace(None, &path),
                Some(new_id)
            )
            .is_err()
    );
    assert!(
        facts
            .validate_create_target(token, &id, &preview, CreateOrigin::Staged, Some(new_id))
            .is_err()
    );
}
