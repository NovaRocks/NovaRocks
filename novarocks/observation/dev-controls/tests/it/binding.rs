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

#[cfg(novarocks_dev_controls)]
mod statement {
    use novarocks_dev_controls::target_binding::{
        StatementExecutionBinding, StatementInputNomination, StatementTaskBinding,
        StatementWorkNomination,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use std::io;

    #[test]
    fn statement_input_extends_only_the_same_internal_session_and_coordinator() {
        let process = novarocks_cluster_types::testkit::coordinator_process_id().to_string();
        let input = StatementInputNomination {
            target_session_id: "role-session".into(),
            target_launch_id: "role-launch".into(),
            statement_run_token: "selected".into(),
            coordinator_process_id: process.clone(),
            session_key: 7,
            sql_sha256: [1; 32],
        };
        let work = StatementWorkNomination {
            target_session_id: "role-session".into(),
            statement_run_token: "selected".into(),
            coordinator_process_id: process,
            session_key: 7,
            statement_generation: 9,
        };
        input.validate_statement(&work).unwrap();
        for field in 0..4 {
            let mut other = work.clone();
            match field {
                0 => other.session_key += 1,
                1 => {
                    other.coordinator_process_id =
                        novarocks_cluster_types::testkit::coordinator_process_id().to_string()
                }
                2 => other.statement_run_token.push_str("-other"),
                _ => other.target_session_id.push_str("-other"),
            }
            assert!(input.validate_statement(&other).is_err());
        }
        assert!(
            StatementInputNomination {
                session_key: 0,
                ..input
            }
            .validate()
            .is_err()
        );
        assert!(
            StatementWorkNomination {
                statement_generation: 0,
                ..work
            }
            .validate()
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn nomination_is_exact_private_and_cannot_be_republished_for_another_generation() {
        use std::os::unix::fs::DirBuilderExt;
        let root = std::env::temp_dir().join(format!("g2-target-{}", std::process::id()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let path = root.join("binding.json");
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let execution =
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(3).unwrap()).unwrap();
        let binding = StatementExecutionBinding::new(
            "target-session".into(),
            "statement-one".into(),
            2,
            process,
            execution,
        )
        .unwrap();
        binding.write_private(&path).unwrap();
        let read = StatementExecutionBinding::read_private(&path).unwrap();
        assert_eq!(read.execution().unwrap(), execution);
        assert_eq!(read.process().unwrap(), process);
        assert_eq!(read.target_session_id, "target-session");
        assert_eq!(read.statement_run_token, "statement-one");
        let replacement = StatementExecutionBinding::new(
            "other-session".into(),
            "statement-two".into(),
            2,
            novarocks_cluster_types::testkit::worker_process_id(),
            execution,
        )
        .unwrap();
        assert!(replacement.write_private(&path).is_err());
        assert_eq!(
            StatementExecutionBinding::read_private(&path)
                .unwrap()
                .process()
                .unwrap(),
            process
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publication_is_complete_private_and_never_clobbers() {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        use std::sync::Barrier;

        let root = std::env::temp_dir().join(format!(
            "g2-target-concurrent-{}",
            novarocks_cluster_types::testkit::worker_process_id()
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let path = root.join("binding.json");
        let execution =
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(3).unwrap()).unwrap();
        let first = StatementExecutionBinding::new(
            "first-session".into(),
            "first-statement".into(),
            0,
            novarocks_cluster_types::testkit::worker_process_id(),
            execution,
        )
        .unwrap();
        let second = StatementExecutionBinding::new(
            "second-session".into(),
            "second-statement".into(),
            0,
            novarocks_cluster_types::testkit::worker_process_id(),
            execution,
        )
        .unwrap();
        assert_eq!(
            StatementExecutionBinding::read_private(&path)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        let start = Barrier::new(3);
        std::thread::scope(|scope| {
            let one = scope.spawn(|| {
                start.wait();
                first.write_private(&path)
            });
            let two = scope.spawn(|| {
                start.wait();
                second.write_private(&path)
            });
            start.wait();
            // Observe actual publication; incomplete JSON is never retried.
            while !one.is_finished() || !two.is_finished() {
                match StatementExecutionBinding::read_private(&path) {
                    Ok(binding) => assert!(binding == first || binding == second),
                    Err(error) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
                }
                std::thread::yield_now();
            }
            let outcomes = [one.join().unwrap(), two.join().unwrap()];
            assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
            let loser = outcomes
                .iter()
                .find_map(|result| result.as_ref().err())
                .unwrap();
            assert_eq!(loser.kind(), io::ErrorKind::AlreadyExists);
        });
        let winner = StatementExecutionBinding::read_private(&path).unwrap();
        assert!(winner == first || winner == second);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        assert!(first.write_private(&path).is_err());
        assert_eq!(
            StatementExecutionBinding::read_private(&path).unwrap(),
            winner
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn selected_task_record_is_private_exact_and_requires_a_remote_destination() {
        let root = std::env::temp_dir().join(format!(
            "g2-selected-task-{}",
            novarocks_cluster_types::testkit::worker_process_id()
        ));
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let path = root.join("selected.task.json");
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let statement = StatementExecutionBinding::new(
            "selected-session".into(),
            "selected-statement".into(),
            2,
            process,
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap(),
        )
        .unwrap();
        let stage = novarocks_execution_types::StageId::new(3).unwrap();
        let task = novarocks_execution_types::TaskId::new(4).unwrap();
        assert!(StatementTaskBinding::new(statement.clone(), stage, task, process).is_err());
        let selected = StatementTaskBinding::new(
            statement,
            stage,
            task,
            novarocks_cluster_types::testkit::worker_process_id(),
        )
        .unwrap();
        selected.write_private(&path).unwrap();
        assert_eq!(StatementTaskBinding::read_private(&path).unwrap(), selected);
        assert!(selected.write_private(&path).is_err());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut wrong = selected.clone();
        wrong.task_id = 0;
        assert!(wrong.write_private(&root.join("invalid.json")).is_err());
        assert_eq!(StatementTaskBinding::read_private(&path).unwrap(), selected);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn malformed_or_foreign_fields_never_turn_into_a_valid_exact_target() {
        let binding = StatementExecutionBinding::new(
            "session".into(),
            "statement".into(),
            0,
            novarocks_cluster_types::testkit::worker_process_id(),
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap(),
        )
        .unwrap();
        let mut wrong = binding.clone();
        wrong.attempt_id = 0;
        assert!(wrong.validate().is_err());
        wrong = binding.clone();
        wrong.worker_process_id = "not-a-process".into();
        assert!(wrong.validate().is_err());
        wrong = binding.clone();
        wrong.statement_run_token = "../../another".into();
        assert!(wrong.validate().is_err());
        let mut value = serde_json::to_value(binding).unwrap();
        value["activate"] = "any-query".into();
        assert!(serde_json::from_value::<StatementExecutionBinding>(value).is_err());
    }
}

#[cfg(all(unix, novarocks_dev_controls))]
#[test]
fn authenticated_role_receipt_publication_never_replaces_the_original() {
    use novarocks_dev_controls::session::SessionRole;
    use novarocks_dev_controls::target_binding::RoleProcessReceipt;
    use novarocks_dev_controls::testkit::PrivateRoot;
    use std::os::unix::fs::PermissionsExt;
    let root = PrivateRoot::create();
    let path = root.path().join("process.json");
    let first = RoleProcessReceipt {
        schema_version: 1,
        session_id: "ordinary-runner-session".into(),
        launch_id: "original-backend-launch".into(),
        role: SessionRole::Worker,
        process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
    };
    let replacement = RoleProcessReceipt {
        process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
        ..first.clone()
    };
    first.write_private(&path).unwrap();
    assert_eq!(
        replacement.write_private(&path).unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(RoleProcessReceipt::read_private(&path).unwrap(), first);
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
}
