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

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use novarocks_connector_iceberg::catalog_config::IcebergEcsStorageScopes;
use novarocks_fs::AliyunEcsStorageScope;

use super::references::{ReferenceShape, References};

pub const ICEBERG_METADATA_SCOPE_FILE: &str = "s3.metadata.scope-prefixes-file";
pub const ICEBERG_DATA_SCOPE_FILE: &str = "s3.data.scope-prefixes-file";

/// Freeze the two scope files for both the definition digest and local
/// authorization. Paths are relative to the extension entry's directory.
pub fn prepare_iceberg_ecs_scopes(
    extension: &Path,
    metadata_path: &str,
    data_path: &str,
) -> Result<IcebergEcsStorageScopes> {
    let metadata = locate_scope(extension, ICEBERG_METADATA_SCOPE_FILE, metadata_path)?;
    let data = if metadata_path == data_path {
        metadata.clone()
    } else {
        locate_scope(extension, ICEBERG_DATA_SCOPE_FILE, data_path)?
    };
    let metadata_scope = read_scope(extension, ICEBERG_METADATA_SCOPE_FILE, &metadata)?;
    let data_scope = if metadata == data {
        metadata_scope.clone()
    } else {
        read_scope(extension, ICEBERG_DATA_SCOPE_FILE, &data)?
    };
    Ok(IcebergEcsStorageScopes {
        metadata: metadata_scope,
        data: data_scope,
    })
}

fn locate_scope(extension: &Path, key: &str, configured_path: &str) -> Result<PathBuf> {
    let source = || format!("{} property {key}", extension.display());
    if configured_path.is_empty()
        || References::scan(configured_path).shape() != ReferenceShape::Literal
    {
        bail!("{} requires a nonempty literal path", source());
    }
    let directory = extension.parent().unwrap_or_else(|| Path::new("."));
    fs::canonicalize(directory.join(configured_path))
        .with_context(|| format!("{} scope file cannot be resolved", source()))
}

fn read_scope(extension: &Path, key: &str, path: &Path) -> Result<AliyunEcsStorageScope> {
    let source = || format!("{} property {key}", extension.display());
    let metadata = fs::metadata(path)
        .with_context(|| format!("{} scope file cannot be inspected", source()))?;
    if !metadata.is_file() {
        bail!("{} scope file must be a regular file", source());
    }
    let bytes =
        fs::read(path).with_context(|| format!("{} scope file cannot be read", source()))?;
    let prefixes: Vec<String> = serde_json::from_slice(&bytes).map_err(|_| {
        anyhow::anyhow!("{} scope file must be a UTF-8 JSON string array", source())
    })?;
    AliyunEcsStorageScope::try_new(&prefixes)
        .map_err(|_| anyhow::anyhow!("{} scope file contains invalid S3 prefixes", source()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn uses_one_scope_for_the_same_file_and_freezes_the_original_contents() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let extension = root.path().join("lake.properties");
        let first_scope = root.path().join("first.json");
        let next_scope = root.path().join("next.json");
        let active = root.path().join("scope.json");
        let replacement = root.path().join("replacement");
        fs::write(&first_scope, br#"["s3://lake/b/","s3://lake/a/"]"#).unwrap();
        fs::write(&next_scope, br#"["s3://lake/next/"]"#).unwrap();
        symlink(&first_scope, &active).unwrap();

        let first =
            prepare_iceberg_ecs_scopes(&extension, "scope.json", first_scope.to_str().unwrap())
                .unwrap();
        assert!(std::ptr::eq(
            first.metadata.prefixes(),
            first.data.prefixes()
        ));
        assert_eq!(
            first
                .metadata
                .prefixes()
                .iter()
                .map(|prefix| prefix.as_str())
                .collect::<Vec<_>>(),
            ["s3://lake/a/", "s3://lake/b/"],
        );

        symlink(next_scope, &replacement).unwrap();
        fs::rename(replacement, active).unwrap();
        let next = prepare_iceberg_ecs_scopes(&extension, "scope.json", "scope.json").unwrap();
        assert_eq!(next.metadata.prefixes()[0].as_str(), "s3://lake/next/");
        assert_eq!(first.metadata.prefixes()[0].as_str(), "s3://lake/a/");
    }

    #[test]
    fn rejects_private_path_references_and_invalid_scope_documents_without_echoing_values() {
        let root = tempfile::tempdir().unwrap();
        let extension = root.path().join("lake.properties");
        let scope = root.path().join("scope.json");
        fs::write(&scope, br#"["private-prefix-canary"]"#).unwrap();

        let reference =
            prepare_iceberg_ecs_scopes(&extension, "dir/${ENV:PRIVATE_PATH_CANARY}", "scope.json")
                .unwrap_err()
                .to_string();
        assert!(
            reference.contains("literal path") && reference.contains(ICEBERG_METADATA_SCOPE_FILE)
        );
        assert!(!reference.contains("PRIVATE_PATH_CANARY"));

        let invalid = prepare_iceberg_ecs_scopes(&extension, "scope.json", "scope.json")
            .unwrap_err()
            .to_string();
        assert!(invalid.contains("invalid S3 prefixes"));
        assert!(!invalid.contains("private-prefix-canary"));

        fs::write(&scope, b"true").unwrap();
        let invalid = prepare_iceberg_ecs_scopes(&extension, "scope.json", "scope.json")
            .unwrap_err()
            .to_string();
        assert!(invalid.contains("UTF-8 JSON string array"));
    }
}
