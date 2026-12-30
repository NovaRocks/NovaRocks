// SPDX-License-Identifier: Apache-2.0

//! Native metadata locations and encoding. Publication owns the conditional put.

use bytes::Bytes;
use uuid::Uuid;

use crate::catalog_control::maintenance_error::invalid_metadata;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::TableMetadata;
use crate::iceberg::{Error, ErrorKind, MetadataLocation, Result};

/// Trino 484 IcebergUtil.parseVersion accepts both Hadoop and regular names,
/// including a compression extension on either side of ".metadata.json".
fn version(file: &str) -> Option<i32> {
    fn extension(value: &str) -> bool {
        !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
    }
    let (prefix, suffix) = file.split_once(".metadata.json")?;
    if !suffix.is_empty() && !suffix.strip_prefix('.').is_some_and(extension) {
        return None;
    }
    let stem = match prefix.split_once('.') {
        Some((stem, codec)) if extension(codec) => stem,
        Some(_) => return None,
        None => prefix,
    };
    let digits = if let Some(digits) = stem.strip_prefix('v') {
        digits
    } else {
        let (digits, id) = stem.split_once('-')?;
        if !id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        {
            return None;
        }
        digits
    };
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

pub(crate) fn next_location(metadata: &TableMetadata, previous: &str) -> Result<String> {
    let number = previous
        .rsplit('/')
        .next()
        .and_then(version)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| {
            let message = "Invalid Iceberg metadata file name or version";
            Error::new(ErrorKind::DataInvalid, message).with_source(invalid_metadata(message))
        })?;
    let root = metadata.metadata_location()?;
    let suffix = metadata.metadata_compression_codec()?.suffix()?;
    Ok(format!(
        "{}/{number:05}-{}{suffix}.metadata.json",
        root.trim_end_matches('/'),
        Uuid::new_v4(),
    ))
}

/// Let the same Iceberg writer as CREATE serialize and check the frozen codec.
pub(crate) async fn encode(metadata: &TableMetadata, location: &str) -> Result<Bytes> {
    let target = location.parse::<MetadataLocation>()?;
    let memory = FileIO::new_with_memory();
    metadata.write_to(&memory, &target).await?;
    memory.new_input(location)?.read().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_matches_trino_regular_and_hadoop_file_names() {
        for file in [
            "00007-abcdef-1234.metadata.json",
            "7-AF.gz.metadata.json",
            "7-a.metadata.json.gz",
            "v7.metadata.json",
            "v7.gz.metadata.json",
            "v7.metadata.json.gz",
        ] {
            assert_eq!(version(file), Some(7), "{file}");
        }
        for file in [
            "7.metadata.json",
            "7-XYZ.metadata.json",
            "v+7.metadata.json",
            "v7-.metadata.json",
            "v7..metadata.json",
            "v7.metadata.json.gz.bak",
            "v2147483648.metadata.json",
            "v7.json",
        ] {
            assert_eq!(version(file), None, "{file}");
        }
    }
}
