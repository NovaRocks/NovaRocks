// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

use super::*;

#[test]
fn first_terminal_evidence_is_written_before_the_original_cursor_is_released() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("handoff");
    let deadline = Instant::now() + Duration::from_secs(3);
    for accepted in [true, false] {
        let root = root.join(accepted.to_string());
        fs::create_dir_all(root.parent().unwrap()).unwrap();
        let result = supervise(
            &root,
            || {
                publish(&root, "action", &json!({"id":"original"}))?;
                let release = if accepted { "confirmed" } else { "abort" };
                let receipt: Value = wait_json(&root, release, deadline, &AtomicBool::new(false))?;
                if accepted {
                    assert_eq!(receipt["id"], "original");
                    assert!(root.join("first-terminal.json").is_file());
                } else {
                    assert!(
                        receipt["cause"]
                            .as_str()
                            .unwrap()
                            .contains("without terminal evidence")
                    );
                    assert!(!root.join("confirmed.json").exists());
                }
                publish(&root, "cursor-closed", &json!({"id":"original"}))
            },
            |exited| {
                let action: ClientAction = wait_json(&root, "action", deadline, exited)?;
                assert_eq!(action.id, "original");
                assert!(!root.join("cursor-closed.json").exists());
                ensure!(
                    accepted,
                    "original explicit cancel returned without terminal evidence"
                );
                publish(
                    &root,
                    "first-terminal",
                    &json!({"query_id":"original","state":"FAILED"}),
                )?;
                publish(&root, "confirmed", &json!({"id":"original"}))
            },
        );
        assert_eq!(result.is_ok(), accepted);
        assert!(root.join("cursor-closed.json").is_file());
    }
}

#[test]
fn an_early_original_client_exit_releases_the_observer_with_a_failure() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("handoff");
    let deadline = Instant::now() + Duration::from_secs(3);
    let error = supervise(
        &root,
        || Ok(()),
        |exited| wait_json::<Value>(&root, "action", deadline, exited).map(|_| ()),
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("original client exited before action"));
    assert!(root.join("abort.json").is_file());
}

#[test]
fn backend_evidence_requires_live_work_and_observations_for_all_three_backends() {
    let backend = |available, tasks, positions| {
        json!({"execution_quiescence_available":available, "execution_quiescence":{
            "active_tasks":tasks,"root_data_positions":positions
        }})
    };
    let idle = backend(1, 0, 0);
    let sample = |work| {
        json!({
            "coordinator_active":{"statement":2,"background":0},
            "coordinator_governance":{"admitted_queries":1},
            "backends":[idle,work,idle]
        })
    };
    assert!(!original_be_work(&sample(idle.clone()), false));
    assert!(original_be_work(&sample(backend(1, 1, 0)), false));
    assert!(!original_be_work(&sample(backend(1, 1, 0)), true));
    assert!(!original_be_work(&sample(backend(1, 0, 3)), true));
    assert!(original_be_work(&sample(backend(1, 1, 3)), true));
    assert!(!original_be_work(&sample(backend(0, 1, 3)), true));
    let mut competing = sample(backend(1, 1, 3));
    competing["coordinator_governance"]["admitted_queries"] = json!(2);
    assert!(!original_be_work(&competing, true));
    competing["coordinator_governance"]["admitted_queries"] = json!(1);
    competing["coordinator_active"]["background"] = json!(1);
    assert!(!original_be_work(&competing, true));
}

#[test]
fn client_failure_before_begin_is_not_overwritten_by_observer_exit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("handoff");
    let error = supervise(
        &root,
        || -> Result<()> {
            Err(Source::Preparation
                .at("client")
                .attach(anyhow::anyhow!("missing input")))
        },
        |exited| {
            wait_json::<Value>(
                &root,
                "begin",
                Instant::now() + Duration::from_secs(3),
                exited,
            )
            .map(drop)
        },
    )
    .unwrap_err();
    assert_eq!(
        failures::causes(&error),
        vec![Source::Preparation.at("client")]
    );
    let status: Value =
        serde_json::from_slice(&fs::read(root.join("observer.json")).unwrap()).unwrap();
    assert_eq!(status["status"], "client-exited-before-begin");
    assert!(root.join("abort.json").exists());
}
