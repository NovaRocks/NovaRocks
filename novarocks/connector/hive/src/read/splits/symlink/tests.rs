// SPDX-License-Identifier: Apache-2.0

//! Observe the private reference order and the metadata shared by duplicates.
use super::*;

#[test]
fn references_keep_raw_keys_lengths_and_times_across_manifest_files() {
    let mut m = Manifest::default();
    let stop = FileCancellation::new();
    m.append(b"s3://x/p//f\r\ns3://x/p/f\rs3://x/p//f\n", &stop)
        .unwrap();
    m.append(b"s3a://y/ space \ns3://x/p/empty", &stop).unwrap();
    assert_eq!(m.parents.len(), 3);
    for (parent, name, size, modified_ms) in [
        ("s3a://y/", " space ", 3, -1),
        ("s3://x/p/", "f", 11, 52),
        ("s3://x/p//", "f", 7, 51),
        ("s3://x/p/", "empty", 0, 20),
    ] {
        let path = format!("{parent}{name}");
        let slot = m.parents[parent][&path];
        m.statuses[slot] = Some(Status {
            path,
            size,
            modified_ms,
        });
    }
    let rows: Vec<_> = m
        .references()
        .map(|s| {
            let s = s.unwrap();
            (s.size, s.modified_ms)
        })
        .collect();
    assert_eq!(rows, [(7, 51), (11, 52), (7, 51), (3, -1), (0, 20)]);
}

#[test]
fn empty_invalid_missing_and_cancelled_references_are_distinct() {
    let stop = FileCancellation::new();
    for bad in [
        b"\n".as_slice(),
        b"relative",
        b"file:///local",
        b"s3://bucket",
        b"s3://x/p/",
        b" s3://x/file",
        b"s3://x/../f",
        b"s3://x/\xff",
        b"s3://x/f\n\n",
    ] {
        assert!(Manifest::default().append(bad, &stop).is_err());
    }
    let mut m = Manifest::default();
    m.append(b"", &stop).unwrap();
    assert!(m.order.is_empty());
    m.append(b"s3://x/missing", &stop).unwrap();
    assert!(m.references().next().unwrap().is_err());
    stop.cancel();
    assert!(Manifest::default().append(b"s3://x/f", &stop).is_err());
}
