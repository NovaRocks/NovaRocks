// SPDX-License-Identifier: Apache-2.0

//! Check raw paths and split boundaries before dispatch.
use super::*;

#[test]
fn visible_objects_are_relative_to_the_unmodified_root() {
    let root = prefix("s3a://bucket/_data//");
    assert!(visible(&root, "s3a://bucket/_data//part%2Fone"));
    for name in ["", "_SUCCESS", ".crc", "nested/part", "/part"] {
        assert!(!visible(&root, &format!("{root}{name}")));
    }
    assert!(!visible(&root, "s3a://bucket/_data/part"));
}
#[test]
fn split_ranges_are_contiguous_and_share_the_tail() {
    let mb = 1024 * 1024;
    let mut file = File {
        path: "s3://bucket/part".into(),
        size: 300 * mb + 1,
        start: 0,
    };
    let mut start = 0;
    for len in [120 * mb, 90 * mb, 90 * mb + 1] {
        let split = file.take([7; 16]);
        assert_eq!((split.start, split.length), (start, len));
        start += len;
    }
    assert_eq!(start, file.size);
    assert_eq!(length(1), 1);
    assert_eq!(length(120 * mb), 120 * mb);
    assert_eq!(length(120 * mb + 1), 60 * mb);
}
