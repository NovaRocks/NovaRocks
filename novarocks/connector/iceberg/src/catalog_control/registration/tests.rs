// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_failure_types::FailureProjection;

#[test]
fn discovery_retains_only_the_unique_numeric_maximum() {
    let mut latest = Latest::default();
    for path in [
        "metadata/version-hint.text",
        "metadata/00009-abcd.metadata.json",
        "nested/v9.metadata.json",
        "nested/10-abcdef-123.gz.metadata.json",
        "metadata/v7.metadata.json",
        "metadata/v11.metadata.json.gz",
    ] {
        latest.consider(path.to_owned()).unwrap();
    }
    assert_eq!(
        latest.finish().unwrap(),
        "nested/10-abcdef-123.gz.metadata.json"
    );
}

#[test]
fn discovery_rejects_ambiguous_unknown_and_missing_versions() {
    let mut tied = Latest::default();
    tied.consider("v8.metadata.json".into()).unwrap();
    tied.consider("00008-cd.gz.metadata.json".into()).unwrap();
    let mut invalid = Latest::default();
    invalid.consider("v8.metadata.json".into()).unwrap();
    for error in [
        Latest::default().finish().unwrap_err(),
        tied.finish().unwrap_err(),
        invalid
            .consider("unknown.metadata.json".into())
            .unwrap_err(),
    ] {
        assert_eq!(
            error.failure_fact().reason(),
            connector_reason::ICEBERG_INVALID_METADATA
        );
    }
}

#[test]
fn location_equivalence_preserves_scheme_case_and_internal_slashes() {
    let original = comparable("s3://bucket/table");
    assert_eq!(original, comparable("s3a://bucket/table///"));
    assert_eq!(original, comparable("s3n://bucket/table/"));
    for other in [
        "bucket/table",
        "s3://bucket//table",
        "S3://bucket/table",
        "s3://bucket/Table",
        "s3://other/table",
    ] {
        assert_ne!(original, comparable(other));
    }
    assert_eq!(comparable("file:///dir"), comparable("file:///dir/"));
}

#[test]
fn malformed_metadata_and_broken_compression_remain_invalid_metadata() {
    for bytes in [&b"{\"bad\":true}"[..], &[0x1f, 0x8b]] {
        assert_eq!(
            decode(bytes, "s3://bucket/table")
                .unwrap_err()
                .failure_fact()
                .reason(),
            connector_reason::ICEBERG_INVALID_METADATA
        );
    }
}
