// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::iceberg::spec::{FormatVersion, ManifestList, NestedField, PrimitiveType, Schema, Type};
use std::io::Read;

fn creation(version: FormatVersion) -> TableCreation {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .unwrap();
    TableCreation::builder()
        .name("orders".to_owned())
        .schema(schema)
        .location("s3://warehouse/db/orders".to_owned())
        .format_version(version)
        .build()
}

#[test]
fn database_precedes_warehouse_and_only_generated_names_are_escaped() {
    let table = CatalogTableName::new("sales", "空 格:foo/#%}'[");
    let warehouse = Some("s3://warehouse/");
    let database = Some("s3://database");
    assert_eq!(
        generated_location(&table, database, warehouse, false).unwrap(),
        "s3://database/空 格%3Afoo%2F%23%25}%27%5B"
    );
    let generated = generated_location(&table, None, warehouse, true).unwrap();
    let suffix = generated
        .strip_prefix("s3://warehouse/sales.db/空 格%3Afoo%2F%23%25}%27%5B-")
        .unwrap();
    assert_eq!(suffix.len(), 32);
    assert!(Uuid::parse_str(suffix).is_ok());
    assert!(generated_location(&table, None, None, true).is_err());
    assert!(escaped_name("...").is_err());
}

#[tokio::test]
async fn first_document_and_manifest_list_describe_the_same_empty_append() {
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        for compressed in [false, true] {
            let mut input = creation(version);
            let root = if compressed {
                input.properties.insert(
                    "write.metadata.path".into(),
                    "s3://separate/metadata/".into(),
                );
                input
                    .properties
                    .insert("write.metadata.compression-codec".into(), "gzip".into());
                "s3://separate/metadata/"
            } else {
                "s3://warehouse/db/orders/metadata/"
            };
            let (initial, list, document) = encode_empty(input).await.unwrap();
            let name = initial
                .metadata_location
                .strip_prefix(root)
                .unwrap()
                .strip_prefix("00000-")
                .unwrap();
            let json = if compressed {
                assert!(name.ends_with(".gz.metadata.json"));
                let mut json = Vec::new();
                flate2::read::GzDecoder::new(&document[..])
                    .read_to_end(&mut json)
                    .unwrap();
                json
            } else {
                assert!(name.ends_with(".metadata.json") && !name.ends_with(".gz.metadata.json"));
                document.to_vec()
            };
            let file_id = Uuid::parse_str(name.split_once('.').unwrap().0).unwrap();
            assert_ne!(file_id, initial.metadata.uuid());
            let metadata: TableMetadata = serde_json::from_slice(&json).unwrap();
            assert_eq!(metadata.uuid(), initial.metadata.uuid());
            assert_eq!(metadata.format_version(), version);
            assert!(metadata.metadata_log().is_empty());
            assert_eq!(metadata.snapshots().len(), 1);
            let snapshot = metadata.current_snapshot().unwrap();
            assert_eq!(metadata.history().len(), 1);
            assert_eq!(metadata.history()[0].snapshot_id, snapshot.snapshot_id());
            assert_eq!(
                metadata.snapshot_for_ref("main").unwrap().snapshot_id(),
                snapshot.snapshot_id()
            );
            assert_eq!(snapshot.parent_snapshot_id(), None);
            assert_eq!(
                snapshot.summary().operation,
                crate::iceberg::spec::Operation::Append
            );
            assert_eq!(
                snapshot.summary().additional_properties["added-records"],
                "0"
            );
            assert_eq!(
                snapshot.summary().additional_properties["total-records"],
                "0"
            );
            assert_eq!(snapshot.manifest_list(), initial.manifest_list);
            assert!(snapshot.manifest_list().starts_with(root));
            assert!(
                ManifestList::parse_with_version(&list, version)
                    .unwrap()
                    .entries()
                    .is_empty()
            );
            if version == FormatVersion::V3 {
                assert_eq!(snapshot.row_range(), Some((0, 0)));
            }
        }
    }
}

#[cfg(unix)]
fn local_binding() -> IcebergReadBinding {
    use novarocks_fs::{
        FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
    };
    use std::sync::Arc;
    let runtime = tokio::runtime::Handle::current();
    IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    )
}

#[cfg(unix)]
#[tokio::test]
async fn ordinary_create_installs_only_the_two_files_for_its_candidate() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let binding = local_binding();
    crate::catalog::create_location::check_empty(root, &binding)
        .await
        .unwrap();
    let mut input = creation(FormatVersion::V2);
    input.location = Some(root.into());
    let candidate = prepare_empty(input, &binding).await.unwrap();
    let document = std::fs::read(&candidate.metadata_location).unwrap();
    let loaded: TableMetadata = serde_json::from_slice(&document).unwrap();
    assert_eq!(loaded.uuid(), candidate.metadata.uuid());
    let manifest_list = loaded.current_snapshot().unwrap().manifest_list();
    assert_eq!(manifest_list, candidate.manifest_list);
    let bytes = std::fs::read(manifest_list).unwrap();
    assert!(
        ManifestList::parse_with_version(&bytes, loaded.format_version())
            .unwrap()
            .entries()
            .is_empty()
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join("metadata"))
            .unwrap()
            .count(),
        2
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_nonempty_directory_and_an_existing_file_are_not_taken_over() {
    let binding = local_binding();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let path = dir.path().join("existing");
    std::fs::write(&path, b"existing").unwrap();
    assert!(
        crate::catalog::create_location::check_empty(root, &binding)
            .await
            .is_err()
    );
    assert!(
        put_new(
            path.to_str().unwrap(),
            Bytes::from_static(b"other"),
            &binding
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"existing");
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);
}
