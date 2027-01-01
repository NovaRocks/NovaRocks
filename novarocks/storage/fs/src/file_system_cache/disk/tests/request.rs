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

use super::super::DiskScope;
use crate::{FileGeneration, FileIdentity};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId,
};

#[test]
fn scope_and_generation_precede_page_lookup() {
    let catalog = CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([1; 32]),
    );
    let scope = DiskScope::stable(&catalog, &[2; 32]);
    let file = FileIdentity::new("s3://bucket/data", 120, None);
    let domain = StorageAccessDomainId::from_bytes([3; 32]);
    assert!(scope.identify(domain, &file, 64).is_none());
    let generation = |snapshot| {
        file.clone()
            .with_generation(FileGeneration::immutable([4; 16], snapshot))
    };
    let key = |s: &DiskScope| s.identify(domain, &generation(42), 64).unwrap();
    let first = key(&scope);
    let conditional = |reference| {
        let pinned = file
            .clone()
            .with_generation(FileGeneration::for_test_condition(reference));
        scope.identify(domain, &pinned, 64).unwrap()
    };
    let object = conditional(crate::FileReference::ConditionalObject);
    assert_ne!(
        object,
        conditional(crate::FileReference::Snapshot([4; 16], 42))
    );
    assert_ne!(object, conditional(crate::FileReference::Metadata));
    assert_eq!(first, key(&DiskScope::stable(&catalog, &[2; 32])));
    assert_ne!(first, key(&DiskScope::stable(&catalog, &[9; 32])));
    assert_ne!(first.page(0), first.page(1));
    assert!(first.page(0).persistent);
    assert_ne!(first, scope.identify(domain, &generation(43), 64).unwrap());
    assert_ne!(first, scope.identify(domain, &generation(42), 128).unwrap());
    assert_ne!(
        first,
        scope
            .identify(
                StorageAccessDomainId::from_bytes([8; 32]),
                &generation(42),
                64
            )
            .unwrap()
    );
    let installed = DiskScope::installed(&catalog);
    assert_eq!(key(&installed), key(&installed.clone()));
    assert_ne!(key(&installed), key(&DiskScope::installed(&catalog)));
    assert!(!key(&installed).page(0).persistent);
}

#[test]
fn disk_ages_round_independently_of_explicit_disable() {
    use super::super::DiskConfig;
    use std::time::Duration;

    for (millis, seconds) in [(0, 0), (200, 0), (500, 1), (1499, 1), (1500, 2)] {
        let config = DiskConfig {
            directories: Vec::new(),
            page_size: 65536,
            ttl: Duration::from_millis(millis),
        };
        assert_eq!(config.ttl.is_zero(), millis == 0);
        assert_eq!(config.effective_ttl(), Duration::from_secs(seconds));
    }
}

#[tokio::test]
async fn bound_location_and_generation_survive_reader_aliases() {
    use crate::{FileCancellation, FsAccessResolver};

    let root = tempfile::tempdir().unwrap();
    let scope = DiskScope::installed(&CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([7; 32]),
    ));
    let bind = |name: &str| {
        let path = root.path().join(name);
        std::fs::write(&path, b"abcd").unwrap();
        FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([11; 32]),
                path.to_string_lossy(),
                None,
            )
            .unwrap()
            .bind(
                0,
                FileIdentity::new("alias", 4, None)
                    .with_generation(FileGeneration::immutable([1; 16], 42)),
            )
            .unwrap()
    };
    let original = bind("one");
    let next = bind("two");
    assert_ne!(scope.file(&original, 64), scope.file(&next, 64));
    let same = original
        .clone()
        .pin_generation([1; 16], 42, &FileCancellation::new())
        .await
        .unwrap();
    assert_eq!(scope.file(&original, 64), scope.file(&same, 64));
    assert!(
        original
            .pin_generation([1; 16], 43, &FileCancellation::new())
            .await
            .is_err()
    );
}

#[test]
fn relative_paths_are_resolved_in_the_original_operator() {
    use crate::{FsAccessResolver, PreparedFileInput};
    use bytes::BytesMut;
    let root = tempfile::tempdir().unwrap();
    let bind = |name: &str, contents: &[u8]| {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("part");
        std::fs::write(&path, contents).unwrap();
        FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([7; 32]),
                path.to_string_lossy(),
                None,
            )
            .unwrap()
            .bind_location(
                "part",
                FileIdentity::new("alias", 4, None)
                    .with_generation(FileGeneration::immutable([1; 16], 1)),
            )
            .unwrap()
    };
    let first = bind("a", b"1234");
    let second = bind("b", b"5678");
    let scope = DiskScope::installed(&CatalogHandle::new(
        CatalogName::parse("lake").unwrap(),
        CatalogVersion::from_bytes([7; 32]),
    ));
    assert_ne!(scope.file(&first, 65536), scope.file(&second, 65536));
    let private = PreparedFileInput::new(&first, 0, BytesMut::from(&b"1234"[..])).unwrap();
    assert!(private.validate_for(&second).is_err());
}
