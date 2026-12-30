// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use crate::iceberg::spec::{MetadataLog, TableMetadata};

/// The builder already trimmed the log, regardless of the deletion setting.
/// Only paths leaving this log in this commit may be retired after confirmation.
pub(super) fn removals(metadata: &TableMetadata, expired: &[MetadataLog]) -> Vec<String> {
    if expired.is_empty()
        || !metadata
            .properties()
            .get("write.metadata.delete-after-commit.enabled")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    {
        return Vec::new();
    }
    // A path can appear more than once, including in the surviving suffix.
    let mut seen: HashSet<_> = metadata
        .metadata_log()
        .iter()
        .map(|entry| entry.metadata_file.as_str())
        .collect();
    expired
        .iter()
        .filter(|entry| seen.insert(entry.metadata_file.as_str()))
        .map(|entry| entry.metadata_file.clone())
        .collect()
}
