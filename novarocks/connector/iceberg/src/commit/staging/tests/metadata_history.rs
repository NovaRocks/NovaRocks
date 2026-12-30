// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::catalog::glue::{GlueBaseline, candidate};
use novarocks_failure_types::{FailureProjection, connector_reason::ICEBERG_INVALID_METADATA};
use novarocks_resource_api::stop::StopSource;
use serde_json::json;

const M0: &str = "s3://bucket/old/v7.metadata.json";
const A: &str = "s3://bucket/old/v5.metadata.json";
const B: &str = "s3://bucket/old/v6.metadata.json";
const LIMIT: &str = "write.metadata.previous-versions-max";
const DELETE: &str = "write.metadata.delete-after-commit.enabled";

fn baseline() -> Arc<GlueBaseline> {
    Arc::new(GlueBaseline {
        version: Some("42".into()),
        owner: None,
        location: None,
    })
}

fn with_history(paths: &[&str]) -> TableMetadata {
    let mut doc = serde_json::to_value(fixture(FormatVersion::V2)).unwrap();
    doc["metadata-log"] = json!(
        paths
            .iter()
            .enumerate()
            .map(|(index, path)| json!({
                "metadata-file": path, "timestamp-ms": 1_690_000_000_000_i64 + index as i64
            }))
            .collect::<Vec<_>>()
    );
    serde_json::from_value(doc).unwrap()
}

fn properties(values: &[(&str, &str)]) -> TableUpdate {
    TableUpdate::SetProperties {
        updates: values
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn alter(base: &TableMetadata, path: &str, values: &[(&str, &str)]) -> GlueCommit {
    let stop = StopSource::new();
    freeze_observed_change(
        intent(RequestShape::MetadataOnly).target().ident.clone(),
        "main",
        base,
        path,
        RequestShape::MetadataOnly,
        AttemptToken::new(token(), 1),
        change(vec![properties(values)]),
        &artifactless_context(&stop),
        Some(baseline()),
    )
    .unwrap()
    .glue
    .unwrap()
}

fn check_history(base: &TableMetadata, commit: &GlueCommit) {
    let log = commit.metadata.metadata_log();
    assert_eq!(log.len(), 2);
    assert_eq!(log[0], base.metadata_log()[1]);
    assert_eq!(log[1].metadata_file, M0);
    assert_eq!(log[1].timestamp_ms, base.last_updated_ms());
    assert_eq!(commit.expired, [A]);
    assert!(
        commit
            .location
            .starts_with("s3://bucket/table/metadata/00008-")
    );
}

#[tokio::test]
async fn append_and_alter_freeze_only_the_last_complete_replay() {
    let base = with_history(&[A, B]);
    let ddl = alter(&base, M0, &[(LIMIT, "2"), (DELETE, "true")]);
    check_history(&base, &ddl);
    assert!(ddl.metadata.current_snapshot().is_none());

    let writer = TestWriter::new();
    let intent = intent(RequestShape::SnapshotProducing);
    let mut engine = StagingEngine::begin(
        StagingBase::Glue {
            metadata: base.clone(),
            metadata_location: M0.into(),
            baseline: baseline(),
        },
        &intent,
        &writer,
    )
    .unwrap();
    engine
        .stage_change(change(vec![properties(&[(LIMIT, "1"), (DELETE, "true")])]))
        .unwrap();
    engine
        .stage(&AppendObserver {
            expected_parent: None,
            expected_spec: 0,
            new_id: 11,
        })
        .await
        .unwrap();
    engine
        .stage_change(change(vec![properties(&[(LIMIT, "2")])]))
        .unwrap();
    // This rejected change would otherwise replace the selected history.
    assert!(
        engine
            .stage_change(change(vec![
                properties(&[(LIMIT, "1")]),
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ]))
            .is_err()
    );
    let commit = engine.freeze().unwrap().glue.unwrap();
    check_history(&base, &commit);
    assert_ne!(ddl.location, commit.location);
    assert_eq!(
        commit.metadata.current_snapshot().unwrap().snapshot_id(),
        11
    );
}

#[test]
fn trimming_does_not_backfill_deletions_or_delete_retained_paths() {
    let first = alter(&with_history(&[A, B]), M0, &[(LIMIT, "2")]);
    assert_eq!(first.metadata.metadata_log().len(), 2);
    assert!(first.expired.is_empty());
    let second = alter(&first.metadata, &first.location, &[(DELETE, "true")]);
    assert_eq!(second.expired, [B]);
    let duplicate = alter(
        &with_history(&[A, A, B, A]),
        M0,
        &[(LIMIT, "2"), (DELETE, "true")],
    );
    assert_eq!(duplicate.expired, [B]);
    let one = alter(
        &with_history(&[A, A, B]),
        M0,
        &[(LIMIT, "1"), (DELETE, "TRUE")],
    );
    assert_eq!(one.expired, [A, B]);
    assert_eq!(one.metadata.metadata_log().len(), 1);
    assert_eq!(one.metadata.metadata_log()[0].metadata_file, M0);

    let paths = (0..100)
        .map(|n| format!("s3://bucket/archive/v{n}.metadata.json"))
        .collect::<Vec<_>>();
    let default = alter(
        &with_history(&paths.iter().map(String::as_str).collect::<Vec<_>>()),
        M0,
        &[(DELETE, "true")],
    );
    assert_eq!(default.metadata.metadata_log().len(), 100);
    assert_eq!(default.expired, [paths[0].as_str()]);
}

#[tokio::test]
async fn frozen_location_uses_new_properties_and_matches_the_encoded_document() {
    let base = with_history(&[A, B]);
    let plain = alter(
        &base,
        "s3://bucket/old/00007-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.gz",
        &[("owner", "new")],
    );
    assert!(
        plain
            .location
            .starts_with("s3://bucket/table/metadata/00008-")
    );
    assert!(!plain.location.ends_with(".gz.metadata.json"));
    let bytes = candidate::encode(&plain.metadata, &plain.location)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<TableMetadata>(&bytes).unwrap(),
        *plain.metadata
    );

    let compressed = alter(
        &base,
        M0,
        &[
            ("write.metadata.path", "s3://bucket/new/"),
            ("write.metadata.compression-codec", "gzip"),
        ],
    );
    assert!(compressed.location.starts_with("s3://bucket/new/00008-"));
    assert!(compressed.location.ends_with(".gz.metadata.json"));
    let bytes = candidate::encode(&compressed.metadata, &compressed.location)
        .await
        .unwrap();
    let decoded: TableMetadata =
        serde_json::from_reader(flate2::read::GzDecoder::new(bytes.as_ref())).unwrap();
    assert_eq!(decoded, *compressed.metadata);
}

#[test]
fn only_native_updates_require_a_parseable_pointer() {
    let base = fixture(FormatVersion::V2);
    let stop = StopSource::new();
    let freeze = |glue, updates| {
        freeze_observed_change(
            intent(RequestShape::MetadataOnly).target().ident.clone(),
            "main",
            &base,
            "s3://bucket/metadata/custom.json",
            RequestShape::MetadataOnly,
            AttemptToken::new(token(), 1),
            change(updates),
            &artifactless_context(&stop),
            glue,
        )
    };
    let update = properties(&[("owner", "new")]);
    assert!(freeze(None, vec![update.clone()]).unwrap().glue.is_none());
    assert!(freeze(Some(baseline()), vec![]).unwrap().glue.is_none());
    let error = freeze(Some(baseline()), vec![update]).unwrap_err();
    let failure = crate::commit::attempt::before_send_failure(&error);
    assert_eq!(failure.failure_fact().reason(), ICEBERG_INVALID_METADATA);
    assert!(candidate::next_location(&base, "v2147483647.metadata.json").is_err());
}

#[tokio::test]
async fn native_create_freezes_version_zero_with_the_initial_append() {
    let base = fixture(FormatVersion::V2);
    let intent = intent(RequestShape::Create);
    let writer = TestWriter::new();
    let mut engine = StagingEngine::begin(
        StagingBase::Create {
            native: true,
            staged: StagedCreateIdentity::new(token(), Arc::new(base.clone())),
            initialization_updates: initialization(&base),
        },
        &intent,
        &writer,
    )
    .unwrap();
    engine
        .stage_change(change(append(engine.metadata(), 11)))
        .unwrap();
    let request = engine.freeze().unwrap();
    assert!(request.glue.is_none());
    let (metadata, location) = request.create_metadata.unwrap();
    assert!(location.starts_with("s3://bucket/table/metadata/00000-"));
    assert!(metadata.metadata_log().is_empty());
    assert_eq!(metadata.current_snapshot().unwrap().snapshot_id(), 11);
}

#[test]
fn attribution_requires_an_exact_pointer_or_a_successor_in_the_same_table() {
    use crate::commit::publication_descriptor::GluePublication;
    let current = with_history(&[M0]);
    let facts = GluePublication {
        table_uuid: current.uuid(),
        location: "s3://bucket/old/v8.metadata.json".into(),
        snapshot: current.current_snapshot_id(),
        previous: Some(M0.into()),
        version: Some("42".into()),
        expired: vec![],
    };
    assert!(facts.confirms(&current, Some(&facts.location)));
    assert!(!facts.confirms(&current, Some(M0)));
    let successor = with_history(&[M0, &facts.location]);
    assert!(facts.confirms(&successor, Some("s3://bucket/old/v9.metadata.json")));
    let other = GluePublication {
        table_uuid: uuid::Uuid::new_v4(),
        ..facts
    };
    assert!(!other.confirms(&successor, Some(&other.location)));
}
