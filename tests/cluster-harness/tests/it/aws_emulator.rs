// SPDX-License-Identifier: Apache-2.0

use novarocks_cluster_harness::aws_emulator::AwsEmulator;
use serde_json::json;
use std::{fs, time::Duration};

#[test]
fn rejects_missing_or_mutable_inputs_before_resource_creation() {
    let root = tempfile::tempdir().unwrap();
    let result = root.path().join("result.json");
    for images in [
        json!({}),
        json!({"aws-emulator":{"image_id":"latest","version":"x","platform":"linux/amd64"}}),
    ] {
        fs::write(&result, json!({"images":images}).to_string()).unwrap();
        assert!(AwsEmulator::start(root.path(), &result, Duration::from_secs(1)).is_err());
        assert!(
            novarocks_cluster_harness::resource_registration::list(root.path())
                .unwrap()
                .is_empty()
        );
    }
}
