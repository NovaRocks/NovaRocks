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
#[test]
fn rewrite_summary_carries_exact_record_bytes_and_refuses_malformed_current_record() {
    let record = novarocks_connector_api::connector::ConnectorSnapshotRecord {
        owner: "example.application".into(),
        name: "state".into(),
        binding: None,
        payload: bytes::Bytes::from_static(b"opaque-state"),
    };
    let key = crate::document_storage::keyed::keys::record_key(&record.owner, &record.name);
    let value = crate::document_storage::keyed::record::encode_record(&record).unwrap();
    let mut previous = Summary {
        operation: Operation::Append,
        additional_properties: HashMap::from([(key.clone(), value.clone())]),
    };
    let rewritten = finalize_snapshot_summary(HashMap::new(), Some(&previous)).unwrap();
    assert_eq!(rewritten.get(&key), Some(&value));
    previous
        .additional_properties
        .insert(key, "malformed".into());
    assert!(finalize_snapshot_summary(HashMap::new(), Some(&previous),).is_err());
}

struct RewriteArtifacts {
    io: FileIO,
    token: crate::commit::model::OperationToken,
    attempt: Mutex<crate::commit::model::AttemptToken>,
    ledger: Mutex<crate::commit::model::ArtifactLedger>,
    stage_ids: Mutex<BTreeMap<usize, i64>>,
    reuse: Mutex<crate::commit::model::ManifestReuseIndex>,
}
impl RewriteArtifacts {
    fn new() -> Self {
        let token = crate::commit::model::OperationToken::from_write(
            novarocks_connector_types::ConnectorWriteOperationId::from_bytes([41; 16]),
        );
        Self {
            io: FileIO::new_with_memory(),
            token,
            attempt: Mutex::new(crate::commit::model::AttemptToken::new(token, 0)),
            ledger: Mutex::new(crate::commit::model::ArtifactLedger::new(token)),
            stage_ids: Mutex::new(BTreeMap::new()),
            reuse: Mutex::new(crate::commit::model::ManifestReuseIndex::default()),
        }
    }
}
impl crate::commit::model::ArtifactWriter for RewriteArtifacts {
    fn rewrite_reuse_backing_bytes(&self, stage: usize) -> crate::iceberg::Result<u64> {
        self.reuse.lock().unwrap().rewrite_backing_bytes(stage)
    }
    fn find_reusable_rewrite(
        &self,
        stage: usize,
        encoding: &[u8],
        latest: &[ManifestFile],
    ) -> crate::iceberg::Result<Option<ManifestRewriteReuse>> {
        self.reuse.lock().unwrap().find_rewrite(
            &self.ledger.lock().unwrap(),
            stage,
            encoding,
            latest,
        )
    }
    fn remember_reusable_rewrite(
        &self,
        stage: usize,
        result: ManifestRewriteReuse,
    ) -> crate::iceberg::Result<()> {
        self.reuse
            .lock()
            .unwrap()
            .remember_rewrite(&self.ledger.lock().unwrap(), stage, result)
    }
    fn file_io(&self) -> &FileIO {
        &self.io
    }
    fn stage_snapshot_id(
        &self,
        stage: usize,
        metadata: &crate::iceberg::spec::TableMetadata,
    ) -> crate::iceberg::Result<i64> {
        let mut ids = self.stage_ids.lock().unwrap();
        Ok(*ids
            .entry(stage)
            .or_insert_with(|| crate::commit::staging::new_snapshot_id(metadata)))
    }
    fn allocate(
        &self,
        kind: crate::commit::model::ArtifactKind,
    ) -> crate::iceberg::Result<crate::commit::model::ObjectIdentity> {
        use crate::commit::model::*;
        let mut ledger = self.ledger.lock().unwrap();
        let object = ObjectIdentity::new(format!(
            "memory://rewrite/staged-{}.{}",
            ledger.records().count(),
            kind.extension()
        ))?;
        ledger.register(ArtifactRecord::produced(
            object.clone(),
            self.attempt_token(),
            kind,
        ))?;
        Ok(object)
    }
    fn attempt_token(&self) -> crate::commit::model::AttemptToken {
        *self.attempt.lock().unwrap()
    }
    fn check_active(&self) -> crate::iceberg::Result<()> {
        Ok(())
    }
    fn snapshot_artifacts(
        &self,
        lists: &[crate::commit::model::ObjectIdentity],
        statistics: &[crate::commit::model::ObjectIdentity],
    ) -> crate::iceberg::Result<crate::commit::model::AttemptArtifacts> {
        self.ledger
            .lock()
            .unwrap()
            .snapshot_for_request(self.attempt_token(), lists, statistics)
    }

    fn record_manifest(
        &self,
        object: &crate::commit::model::ObjectIdentity,
        added_paths: &[String],
        existing_paths: &[String],
        replaces: &[String],
    ) -> crate::iceberg::Result<()> {
        let mut ledger = self.ledger.lock().unwrap();
        // This callback follows the successful FileIO write in the fixture.
        let written = ledger.records().any(|record| {
            record.object == *object
                && record.write_state == crate::commit::model::ArtifactWriteState::Written
        });
        if !written {
            ledger.confirm_written_for_test(object)?;
        }
        ledger.record_manifest(object, added_paths, existing_paths, replaces)
    }

    fn record_manifest_list(
        &self,
        object: &crate::commit::model::ObjectIdentity,
        snapshot_id: i64,
        paths: &[String],
    ) -> crate::iceberg::Result<()> {
        let mut ledger = self.ledger.lock().unwrap();
        // This callback follows the successful FileIO write in the fixture.
        let written = ledger.records().any(|record| {
            record.object == *object
                && record.write_state == crate::commit::model::ArtifactWriteState::Written
        });
        if !written {
            ledger.confirm_written_for_test(object)?;
        }
        ledger.record_manifest_list(object, snapshot_id, paths)
    }
}

#[tokio::test]
async fn staged_rewrite_carries_record_closure_with_base_cas_and_reuses_operation_manifests() {
    exercise_record_carry(false).await;
}

#[tokio::test]
async fn managed_rewrite_preserves_distinct_binding_and_publication_through_expiration() {
    exercise_record_carry(true).await;
}

async fn exercise_record_carry(managed: bool) {
    use crate::commit::model::*;
    use crate::commit::mv_view_version_carry::{
        VERSION_CARRY_WITNESS, VersionCarryPreparer, ViewVersionConfirmation,
    };
    use crate::commit::publication_descriptor::{AttributionPlan, PublicationDescriptor};
    use crate::commit::staging::{StagingBase, StagingEngine};
    use crate::document_storage::keyed::{envelope, keys, record};
    use crate::document_storage::{observation, refresh_state};
    use crate::iceberg::spec::*;
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorDocumentVersion, ConnectorMvVersionCarry, ConnectorSnapshotRecord,
        DocumentIdentity,
    };
    use novarocks_connector_types::ConnectorDocumentFormat;
    use novarocks_connector_types::ConnectorStorageTableIdentifier;
    use novarocks_connector_types::{
        CatalogName, ConnectorMutationOperationId, LocalConnectorBindingEpoch,
        LocalConnectorBindingKey,
    };

    let artifacts = RewriteArtifacts::new();
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap();
    let version = |name: &str, refs, payload: &'static [u8]| {
        ConnectorDocumentVersion::try_new(
            "novarocks.mv",
            name,
            ConnectorDocumentFormat::try_new("novarocks.mv", name, 1).unwrap(),
            refs,
            Bytes::from_static(payload),
        )
        .unwrap()
    };
    let d = version("definition", vec![], b"definition");
    let l = version(
        "interpretation",
        vec![("definition".into(), d.identity())],
        b"layout",
    );
    let b = version(
        "binding",
        vec![
            ("definition".into(), d.identity()),
            ("interpretation".into(), l.identity()),
        ],
        b"binding",
    );
    let mut expected_closure = [&d, &l, &b]
        .into_iter()
        .map(|version| {
            (
                keys::version_key(version.identity()),
                envelope::encode_version(version).unwrap(),
            )
        })
        .collect::<HashMap<_, _>>();
    let root = keys::root_key("novarocks.mv");
    let mut setup = expected_closure.clone();
    setup.insert(root.clone(), DocumentIdentity::from_bytes([9; 32]).to_hex());
    expected_closure.insert(root.clone(), b.identity().to_hex());
    let mut expected_records = [
        ConnectorSnapshotRecord {
            owner: "novarocks.mv".into(),
            name: "publication".into(),
            binding: Some(b.identity()),
            payload: Bytes::from_static(b"publication"),
        },
        ConnectorSnapshotRecord {
            owner: "novarocks.test".into(),
            name: "annotation".into(),
            binding: None,
            payload: Bytes::from_static(b"annotation"),
        },
    ]
    .into_iter()
    .map(|entry| {
        (
            keys::record_key(&entry.owner, &entry.name),
            record::encode_record(&entry).unwrap(),
        )
    })
    .collect::<HashMap<_, _>>();
    expected_records.insert(
        crate::document_storage::refresh_state::SUMMARY_KEY.into(),
        r#"{"view-uuid":"05050505-0505-0505-0505-050505050505","view-version-id":7,"refresh-start-timestamp-ms":123,"source-states":[]}"#.into(),
    );
    let current_binding = if managed {
        let current = version(
            "binding",
            vec![
                ("definition".into(), d.identity()),
                ("interpretation".into(), l.identity()),
            ],
            b"new management binding",
        );
        let key = keys::version_key(current.identity());
        setup.insert(key.clone(), envelope::encode_version(&current).unwrap());
        setup.insert(root.clone(), current.identity().to_hex());
        expected_closure.insert(key, envelope::encode_version(&current).unwrap());
        expected_closure.remove(&root);
        current.identity()
    } else {
        b.identity()
    };
    let base = TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "memory://rewrite/table".into(),
        FormatVersion::V2,
        setup,
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let target = TableTarget {
        ident: TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
        uuid: Some(base.uuid()),
    };
    let seed_intent = OperationIntent::new(OperationIntentParts {
        target: target.clone(),
        target_ref: "main".into(),
        start: None,
        changes: FileChanges::default(),
        dependencies: vec![Dependency::NoRead],
        protocol: crate::commit::model::CommitProtocol::Legacy,
        shape: RequestShape::SnapshotProducing,
        summary: BTreeMap::new(),
        token: artifacts.token,
    })
    .unwrap();
    let mut sources = Vec::new();
    // Real Avro files feed the production preparer; this is staging evidence,
    // not a catalog send or backend-runtime publication claim.
    for index in 0..2 {
        let mut writer = ManifestWriterBuilder::new(
            artifacts
                .io
                .new_output(format!("memory://rewrite/source-{index}.avro"))
                .unwrap(),
            Some(77),
            base.current_schema().clone(),
            base.default_partition_spec().as_ref().clone(),
        )
        .build_v2_data();
        writer
            .add_existing_file(
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(format!("memory://rewrite/data-{index}.parquet"))
                    .file_format(DataFileFormat::Parquet)
                    .partition(Struct::empty())
                    .partition_spec_id(0)
                    .record_count(1)
                    .file_size_in_bytes(10)
                    .build()
                    .unwrap(),
                77,
                1,
                Some(1),
            )
            .unwrap();
        sources.push(writer.write_manifest_file().await.unwrap());
    }
    let base_location = "memory://rewrite/table/metadata/base.metadata.json";
    let existing = |metadata| StagingBase::Existing {
        metadata,
        metadata_location: base_location.into(),
    };
    let mut seed = StagingEngine::begin(existing(base), &seed_intent, &artifacts).unwrap();
    let mut seed_summary = expected_records.clone();
    seed_summary.insert("added-data-files".into(), "2".into());
    seed_summary.insert("added-records".into(), "2".into());
    let change = crate::commit::overwrite::prepare_snapshot_change(
        &seed.view(),
        &seed_intent,
        77,
        Operation::Append,
        sources,
        seed_summary,
        false,
    )
    .await
    .unwrap();
    seed.stage_change(change).unwrap();
    let pre_replace_version =
        observation::committed_version_from_metadata(seed.metadata(), Some(base_location)).unwrap();
    let committed_manifests = crate::manifest::load_manifest_list(
        seed.metadata().current_snapshot().unwrap(),
        &artifacts.io,
        seed.metadata(),
    )
    .await
    .unwrap();
    let annotation = keys::record_key("novarocks.test", "annotation");
    let external_replacement = crate::commit::overwrite::prepare_snapshot_change(
        &seed.view(),
        &seed_intent,
        78,
        Operation::Replace,
        committed_manifests.entries().to_vec(),
        HashMap::from([(annotation.clone(), expected_records[&annotation].clone())]),
        false,
    )
    .await
    .unwrap();
    seed.stage_change(external_replacement).unwrap();
    if managed {
        let change = crate::commit::overwrite::prepare_snapshot_change(
            &seed.view(),
            &seed_intent,
            79,
            Operation::Replace,
            committed_manifests.entries().to_vec(),
            HashMap::from([(annotation.clone(), expected_records[&annotation].clone())]),
            false,
        )
        .await
        .unwrap();
        seed.stage_change(change).unwrap();
    }
    let parent = seed.metadata().clone();
    let parent_id = parent.current_snapshot_id();
    if managed {
        assert_eq!(
            crate::commit::slot_change::result_publication_path(&parent, || Ok(()))
                .unwrap()
                .protected(),
            std::collections::BTreeSet::from([77, 78, 79])
        );
    }
    let intent = OperationIntent::new(OperationIntentParts {
        target,
        target_ref: "main".into(),
        start: parent.current_snapshot().map(|snapshot| StartSnapshot {
            snapshot_id: snapshot.snapshot_id(),
            sequence_number: snapshot.sequence_number(),
        }),
        changes: FileChanges::default(),
        dependencies: vec![Dependency::RefUnchanged],
        protocol: crate::commit::model::CommitProtocol::Legacy,
        shape: RequestShape::SnapshotProducing,
        summary: BTreeMap::new(),
        token: artifacts.token,
    })
    .unwrap();
    let preparer = RewriteManifestsPreparer {
        result_maintenance: managed,
        ..RewriteManifestsPreparer::new()
    };
    if managed {
        let mut broken = serde_json::to_value(&parent).unwrap();
        broken["properties"]
            .as_object_mut()
            .unwrap()
            .remove(&keys::version_key(b.identity()));
        let mut engine = StagingEngine::begin(
            existing(serde_json::from_value(broken).unwrap()),
            &intent,
            &artifacts,
        )
        .unwrap();
        assert!(engine.stage(&preparer).await.is_err());
    }
    let mut paths = Vec::new();
    let mut lists = Vec::new();
    for attempt in 1..=2 {
        *artifacts.attempt.lock().unwrap() = AttemptToken::new(artifacts.token, attempt);
        let mut engine =
            StagingEngine::begin(existing(parent.clone()), &intent, &artifacts).unwrap();
        engine.stage(&preparer).await.unwrap();
        let after = engine.metadata().clone();
        let snapshot = after.current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Replace);
        assert_eq!(snapshot.parent_snapshot_id(), parent_id);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get(&annotation), expected_records.get(&annotation));
        assert!(!summary.contains_key(&keys::record_key("novarocks.mv", "publication")));
        assert!(!summary.contains_key(refresh_state::SUMMARY_KEY));
        assert_eq!(
            after.properties().get(&root),
            Some(&current_binding.to_hex())
        );
        let list = crate::manifest::load_manifest_list(snapshot, &artifacts.io, &after)
            .await
            .unwrap();
        assert_eq!(list.entries().len(), 1);
        if managed {
            use crate::commit::snapshot_lifecycle_helpers::retention::RetentionPlan;
            let path = crate::commit::slot_change::result_publication_path(&after, || Ok(()))
                .unwrap()
                .protected();
            assert_eq!(
                path,
                std::collections::BTreeSet::from([77, 78, 79, snapshot.snapshot_id()])
            );
            let cutoff = snapshot.timestamp_ms() + 1;
            let plan = RetentionPlan::compute_execute(&after, cutoff, cutoff, 1, path).unwrap();
            let mut builder = after.clone().into_builder(None);
            for update in plan.updates() {
                builder = update.apply(builder).unwrap();
            }
            let cold: TableMetadata = serde_json::from_value(
                serde_json::to_value(builder.build().unwrap().metadata).unwrap(),
            )
            .unwrap();
            for id in [77, 78, 79] {
                assert!(cold.snapshot_by_id(id).is_some());
            }
            let carried =
                crate::commit::slot_change::carry_for_rewrite(&cold, || Ok(()), true).unwrap();
            assert_eq!(carried.properties, expected_closure);
            assert_eq!(
                carried.summary,
                HashMap::from([(annotation.clone(), expected_records[&annotation].clone())])
            );
            assert_eq!(cold.properties()[&root], current_binding.to_hex());
            // With a single small manifest, checking the same closure needs no commit.
            use crate::commit::staging::Preparer;
            let unchanged = StagingEngine::begin(existing(cold), &intent, &artifacts).unwrap();
            assert!(
                preparer
                    .prepare(&unchanged.view(), &intent)
                    .await
                    .unwrap()
                    .updates
                    .is_empty()
            );
        }
        paths.push(list.entries()[0].manifest_path.clone());
        lists.push(snapshot.manifest_list().to_string());
        let merged = ObjectIdentity::new(paths.last().unwrap().clone()).unwrap();
        let request = engine.freeze().unwrap();
        let expected = std::collections::BTreeSet::from([
            merged,
            ObjectIdentity::new(snapshot.manifest_list().to_owned()).unwrap(),
        ]);
        assert_eq!(
            request
                .artifacts()
                .references()
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
            expected
        );
        assert!(
            request
                .requirements()
                .contains(&TableRequirement::UuidMatch {
                    uuid: parent.uuid()
                })
        );
        let cas = TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".into(),
            snapshot_id: parent_id,
        };
        assert_eq!(request.requirements().iter().filter(|requirement|
            matches!(requirement, TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == "main")
        ).collect::<Vec<_>>(), vec![&cas]);
        assert!(cas.check(Some(&parent)).is_ok());
        assert!(cas.check(Some(&after)).is_err());
        assert!(request.updates().iter().any(|update| matches!(update,
            TableUpdate::SetProperties { updates } if updates == &expected_closure)));
    }
    assert_eq!(
        paths[0], paths[1],
        "The operation reuses its merged manifest"
    );
    assert_ne!(lists[0], lists[1], "Each attempt owns a new manifest-list");
    assert_eq!(
        artifacts
            .ledger
            .lock()
            .unwrap()
            .records()
            .filter(|entry| entry.object.path() == paths[0])
            .count(),
        1
    );

    if managed {
        return;
    }
    let owner = LocalConnectorBindingKey {
        catalog_name: CatalogName::parse("rewrite-test").unwrap(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
    };
    let view = ViewVersionConfirmation::capture(
        owner.clone(),
        [5; 16],
        ConnectorStorageTableIdentifier {
            namespace: vec![Arc::from("db")].into(),
            name: "t".into(),
            catalog: None,
        },
        7,
        8,
        ConnectorMutationOperationId::from_bytes([23; 16]),
    );
    let mut forged_view = view.clone();
    forged_view.template_version_id = 6;
    assert!(ViewVersionConfirmation::check(&forged_view, &owner).is_err());
    ViewVersionConfirmation::check(&view, &owner).unwrap();
    let publication_key = keys::record_key("novarocks.mv", "publication");
    let original_state =
        refresh_state::decode(&expected_records[refresh_state::SUMMARY_KEY]).unwrap();
    let carry = ConnectorMvVersionCarry {
        view,
        publication_snapshot: 77,
        publication: record::decode_record(&publication_key, &expected_records[&publication_key])
            .unwrap(),
        refresh_state: original_state.clone(),
    };
    let carry_intent = OperationIntent::new(OperationIntentParts {
        target: intent.target().clone(),
        target_ref: "main".into(),
        start: intent.start(),
        changes: FileChanges::default(),
        dependencies: Vec::new(),
        protocol: CommitProtocol::MvAlterProperties {
            slots: Default::default(),
        },
        shape: RequestShape::SnapshotProducing,
        summary: BTreeMap::new(),
        token: artifacts.token,
    })
    .unwrap();
    let mut engine =
        StagingEngine::begin(existing(parent.clone()), &carry_intent, &artifacts).unwrap();
    let error = engine
        .stage(&VersionCarryPreparer {
            expected_metadata: pre_replace_version,
            carry: carry.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::iceberg::ErrorKind::CatalogCommitConflicts
    );
    assert_eq!(engine.metadata().current_snapshot_id(), Some(78));

    *artifacts.attempt.lock().unwrap() = AttemptToken::new(artifacts.token, 3);
    let mut engine =
        StagingEngine::begin(existing(parent.clone()), &carry_intent, &artifacts).unwrap();
    engine
        .stage(&VersionCarryPreparer {
            expected_metadata: observation::committed_version_from_metadata(
                &parent,
                Some(base_location),
            )
            .unwrap(),
            carry,
        })
        .await
        .unwrap();
    let after = engine.metadata().clone();
    let snapshot = after.current_snapshot().unwrap();
    assert_eq!(snapshot.parent_snapshot_id(), Some(78));
    assert_eq!(snapshot.summary().operation, Operation::Append);
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get(&publication_key),
        expected_records.get(&publication_key)
    );
    let mut updated_state = original_state;
    updated_state.view_version_id = 8;
    assert_eq!(
        refresh_state::decode(
            &snapshot.summary().additional_properties[refresh_state::SUMMARY_KEY]
        )
        .unwrap(),
        updated_state
    );
    let request = engine.freeze().unwrap();
    let attribution = PublicationDescriptor::frozen(&request).unwrap().attribution;
    assert!(
        matches!(&attribution, AttributionPlan::Snapshot { marker_key, .. } if marker_key == VERSION_CARRY_WITNESS)
    );
    assert!(attribution.observe_table_metadata(&parent).is_none());
    let observed = attribution.observe_table_metadata(&after).unwrap();
    assert!(attribution.matches_observation(&observed));
}
