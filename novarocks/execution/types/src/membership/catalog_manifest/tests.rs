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

fn handle(name: &str, version_byte: u8) -> CatalogHandle {
    CatalogHandle::new(
        ConnectorInstanceId::try_from_canonical(name).unwrap(),
        CatalogVersion::from_bytes([version_byte; CATALOG_VERSION_BYTES]),
    )
}

fn read(manifest: &CatalogManifest, limit: usize) -> VerifiedCatalogManifest {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let mut reader = CatalogManifestReader::new(process, manifest.root());
    loop {
        let page = manifest.page(process, reader.next_offset(), limit).unwrap();
        assert!(page.bytes.len() <= limit);
        match reader.accept_page(page).unwrap() {
            CatalogManifestProgress::NeedPage(next) => {
                assert!(!page.last);
                assert_eq!(next.next_offset(), page.offset + page.bytes.len() as u64);
                reader = next;
            }
            CatalogManifestProgress::Verified(manifest) => {
                assert!(page.last);
                assert_eq!(manifest.process_id(), process);
                return manifest;
            }
        }
    }
}

#[test]
fn canonical_root_is_independent_of_input_order_and_page_boundaries() {
    let first = handle(" café ", 1);
    let second = handle("lake", 2);
    let manifest = CatalogManifest::try_from_handles([second.clone(), first.clone()]).unwrap();
    assert_eq!(
        manifest.root().as_bytes(),
        &[
            0x5d, 0xdf, 0xb2, 0x47, 0x6f, 0x44, 0xd4, 0xca, 0x0c, 0x97, 0x8d, 0x73, 0xee, 0x30,
            0x0d, 0x58, 0x58, 0x42, 0xe8, 0x5d, 0xee, 0x4e, 0x39, 0x35, 0x62, 0x09, 0xc2, 0x23,
            0x8e, 0x1f, 0xf4, 0xe2,
        ],
    );
    let expected = [first, second];
    for limit in [1, 7, 8, 10, 13, 40, 46, 90, usize::MAX] {
        let received = read(&manifest, limit);
        assert_eq!(received.handles(), expected);
        assert_eq!(received.root(), manifest.root());
        assert!(received.contains(&expected[1]));
        assert!(!received.contains(&handle("lake", 3)));
    }
    let reversed = CatalogManifest::try_from_handles(expected).unwrap();
    assert_eq!(reversed.root(), manifest.root());
}

#[test]
fn empty_manifest_works_with_no_payload_budget() {
    let empty = CatalogManifest::try_from_handles([]).unwrap();
    assert!(read(&empty, 0).handles().is_empty());
    let process = novarocks_cluster_types::testkit::worker_process_id();
    assert!(matches!(
        empty.page(process, 1, 0),
        Err(CatalogManifestError::UnexpectedOffset)
    ));

    let nonempty = CatalogManifest::try_from_handles([handle("lake", 1)]).unwrap();
    assert!(matches!(
        nonempty.page(process, 0, 0),
        Err(CatalogManifestError::EmptyPage)
    ));
    let last = nonempty.page(process, 0, usize::MAX).unwrap();
    assert!(matches!(
        nonempty.page(process, last.bytes.len() as u64, 1),
        Err(CatalogManifestError::UnexpectedOffset)
    ));
}

#[test]
fn a_large_name_can_span_many_pages() {
    let large = handle(&"湖".repeat(2048), 9);
    let manifest = CatalogManifest::try_from_handles([large.clone()]).unwrap();
    assert_eq!(read(&manifest, 31).handles(), [large]);
}

#[test]
fn rejects_replacement_process_root_and_missing_or_repeated_offsets() {
    let manifest = CatalogManifest::try_from_handles([handle("lake", 2)]).unwrap();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let root = manifest.root();
    let page = manifest.page(process, 0, 8).unwrap();
    for (invalid, error) in [
        (
            CatalogManifestPage {
                process_id: novarocks_cluster_types::testkit::worker_process_id(),
                ..page
            },
            CatalogManifestError::UnexpectedProcess,
        ),
        (
            CatalogManifestPage {
                root: CatalogManifestRoot::from_bytes([0; CATALOG_MANIFEST_ROOT_BYTES]),
                ..page
            },
            CatalogManifestError::UnexpectedRoot,
        ),
        (
            CatalogManifestPage { offset: 8, ..page },
            CatalogManifestError::UnexpectedOffset,
        ),
        (
            CatalogManifestPage { bytes: &[], ..page },
            CatalogManifestError::EmptyPage,
        ),
        (
            CatalogManifestPage { last: true, ..page },
            CatalogManifestError::TruncatedEntry,
        ),
    ] {
        assert!(matches!(
            CatalogManifestReader::new(process, root).accept_page(invalid),
            Err(actual) if actual == error
        ));
    }
    let CatalogManifestProgress::NeedPage(reader) = CatalogManifestReader::new(process, root)
        .accept_page(page)
        .unwrap()
    else {
        panic!("an incomplete catalog must require another page");
    };
    assert!(matches!(
        reader.accept_page(page),
        Err(CatalogManifestError::UnexpectedOffset)
    ));
}

#[test]
fn final_page_must_match_the_advertised_root() {
    let first = handle("first", 1);
    let source = CatalogManifest::try_from_handles([first.clone(), handle("second", 2)]).unwrap();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let root = source.root();
    let length_before_second =
        NAME_LENGTH_BYTES + first.catalog_name().as_str().len() + CATALOG_VERSION_BYTES;
    let prefix = source.page(process, 0, length_before_second).unwrap();
    assert!(!prefix.last);
    assert!(matches!(
        CatalogManifestReader::new(process, root).accept_page(CatalogManifestPage {
            last: true,
            ..prefix
        }),
        Err(CatalogManifestError::DigestMismatch)
    ));
    let full = source.page(process, 0, usize::MAX).unwrap();
    let mut modified = full.bytes.to_vec();
    *modified.last_mut().unwrap() ^= 1;
    assert!(matches!(
        CatalogManifestReader::new(process, root).accept_page(CatalogManifestPage {
            bytes: &modified,
            ..full
        }),
        Err(CatalogManifestError::DigestMismatch)
    ));
}

#[test]
fn valid_digest_never_authorizes_noncanonical_entries() {
    let process_id = novarocks_cluster_types::testkit::worker_process_id();
    let a = CatalogManifest::try_from_handles([handle("a", 1)]).unwrap();
    let b = CatalogManifest::try_from_handles([handle("b", 2)]).unwrap();
    let mut uppercase = a.bytes.clone();
    uppercase[NAME_LENGTH_BYTES] = b'A';
    let mut malformed_utf8 = a.bytes.clone();
    malformed_utf8[NAME_LENGTH_BYTES] = 0xff;
    for (bytes, error) in [
        (
            [&a.bytes[..], &a.bytes[..]].concat(),
            CatalogManifestError::NonIncreasingNames,
        ),
        (
            [&b.bytes[..], &a.bytes[..]].concat(),
            CatalogManifestError::NonIncreasingNames,
        ),
        (uppercase, CatalogManifestError::InvalidName),
        (malformed_utf8, CatalogManifestError::InvalidName),
        (
            0_u64.to_be_bytes().to_vec(),
            CatalogManifestError::InvalidName,
        ),
        (
            u64::MAX.to_be_bytes().to_vec(),
            CatalogManifestError::InvalidEntryLength,
        ),
    ] {
        let mut digest = Sha256::new_with_prefix(MANIFEST_DOMAIN);
        digest.update(&bytes);
        let root = CatalogManifestRoot::from_bytes(digest.finalize().into());
        assert!(matches!(
            CatalogManifestReader::new(process_id, root).accept_page(CatalogManifestPage {
                process_id,
                root,
                offset: 0,
                bytes: &bytes,
                last: true,
            }),
            Err(actual) if actual == error
        ));
    }
    assert!(matches!(
        CatalogManifest::try_from_handles([handle("a", 1), handle("a", 2)]),
        Err(CatalogManifestError::NonIncreasingNames)
    ));
}
