// SPDX-License-Identifier: Apache-2.0

//! Check raw paths and split boundaries before dispatch.
use super::*;

#[test]
fn visible_objects_are_relative_to_the_unmodified_root() {
    let root = prefix("s3a://bucket/_data//");
    assert!(visible(&root, "s3a://bucket/_data//part%2Fone", false));
    assert!(visible(&root, &format!("{root}nested//part"), true));
    for name in ["_hidden/part", "a/.hidden/part", "a/_b", "a/.crc"] {
        assert!(!visible(&root, &format!("{root}{name}"), true));
    }
    for name in ["", "_SUCCESS", ".crc", "nested/part", "/part"] {
        assert!(!visible(&root, &format!("{root}{name}"), false));
    }
    assert!(!visible(&root, "s3a://bucket/_data/part", false));
}
#[test]
fn split_ranges_are_contiguous_and_share_the_tail() {
    let mb = 1024 * 1024;
    let mut file = File {
        partition: None,
        path: "s3://bucket/part".into(),
        size: 300 * mb + 1,
        modified_ms: 72,
        start: 0,
    };
    let mut start = 0;
    for len in [120 * mb, 90 * mb, 90 * mb + 1] {
        let split = file.take([7; 16]);
        assert_eq!(
            (split.start, split.length, split.modified_ms),
            (start, len, 72)
        );
        start += len;
    }
    assert_eq!(start, file.size);
    assert_eq!(length(1), 1);
    assert_eq!(length(120 * mb), 120 * mb);
    assert_eq!(length(120 * mb + 1), 60 * mb);
}

#[test]
fn listing_uses_the_coordinator_reactor_on_a_plain_connector_thread() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let handle = runtime.handle().clone();
    let expected = handle.id();
    let files = futures::stream::once(async move {
        assert_eq!(tokio::runtime::Handle::current().id(), expected);
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        Err(Error::new(Kind::Unavailable, "test listing failed"))
    });
    let mut source = Source {
        runtime: handle,
        id: [0; 16],
        files: Some(Box::pin(files)),
        file: None,
        stop: FileCancellation::new(),
        failure: None,
    };
    assert!(tokio::runtime::Handle::try_current().is_err());
    let result = futures::executor::block_on(futures::future::poll_fn(|cx| source.poll(cx, 1)));
    assert!(result.is_err());
    assert!(tokio::runtime::Handle::try_current().is_err());
}

#[test]
fn glacier_filters_distinguish_restored_files_in_both_archive_classes() {
    use crate::properties::GlacierFilter::*;
    use novarocks_fs::S3Archive::*;
    for class in [
        None,
        Some(Glacier { restored: false }),
        Some(DeepArchive { restored: false }),
        Some(Glacier { restored: true }),
        Some(DeepArchive { restored: true }),
    ] {
        assert!(All.allows(class));
        assert_eq!(NonGlacier.allows(class), class.is_none());
        assert_eq!(
            NonGlacierAndRestored.allows(class),
            matches!(
                class,
                None | Some(Glacier { restored: true } | DeepArchive { restored: true })
            )
        );
    }
}
