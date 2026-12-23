// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

use super::*;
use std::fs::File;
use std::time::Duration;

#[test]
fn probe_and_cleanup_observe_the_original_payload_group_exit() {
    for mode in ["encoding-conformance", "cleanup"] {
        let root = tempfile::tempdir().unwrap();
        let original_work = Instant::now() + Duration::from_secs(5);
        let original_complete = original_work + Duration::from_secs(5);
        let mut command = ManagedCommand::new("sh");
        command.args(["-c", "exit 0"]);
        let capture_deadline =
            bind_probe_lifecycle(&mut command, mode, original_work, original_complete);
        assert_eq!(capture_deadline, original_complete);
        let outcome = novarocks_test_support::capture_command_until(
            command,
            File::create(root.path().join("stdout")).unwrap(),
            File::create(root.path().join("stderr")).unwrap(),
            capture_deadline,
        )
        .unwrap();
        assert!(outcome.output.status.success());
        assert!(!outcome.timed_out && outcome.failures.is_empty());
        assert!(outcome.group_exit_observed(), "{mode}");
        outcome.release_diagnostics().unwrap();
    }
}

#[test]
fn original_exit_and_failure_origins_must_agree_before_client_collection() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("cleanup.json"),
        json!({"complete":false, "errors":[], "awaiting_original_cluster_exit":true}).to_string(),
    )
    .unwrap();
    for sources in [
        vec!["assertion"],
        vec!["service"],
        vec!["preparation", "cleanup"],
    ] {
        let failures = sources
            .iter()
            .map(|source| json!({"source":source, "phase":"probe"}))
            .collect::<Vec<_>>();
        fs::write(
            root.path().join("result.json"),
            json!({"exit":1,"status":"FAIL","failures":failures}).to_string(),
        )
        .unwrap();
        let error = client_result(root.path(), Some(1)).unwrap_err();
        assert_eq!(
            serde_json::to_value(failures::causes(&error)).unwrap(),
            json!(failures)
        );
        let error = client_result(root.path(), Some(0)).unwrap_err();
        assert_eq!(failures::causes(&error)[0].source, Source::Unknown);
    }
}

#[cfg(unix)]
#[test]
fn first_cleanup_is_not_replaced_by_a_later_success() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("result.json"),
        json!({"exit":1,"status":"FAIL","failures":[{"source":"assertion","phase":"rows"}]})
            .to_string(),
    )
    .unwrap();
    fs::write(
        root.path().join("cleanup.json"),
        json!({"complete":false,"errors":["close failed"]}).to_string(),
    )
    .unwrap();
    let error = client_result(root.path(), Some(1)).unwrap_err();
    fs::write(
        root.path().join("cleanup.json"),
        json!({"complete":true,"errors":[]}).to_string(),
    )
    .unwrap();
    assert_eq!(
        failures::causes(&error)
            .iter()
            .map(|f| f.source)
            .collect::<Vec<_>>(),
        [Source::Assertion, Source::Cleanup]
    );
}
