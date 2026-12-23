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

use crate::types::QueryExecution;
use novarocks_cluster_harness::reference_inputs::ResolvedReference;
use std::collections::HashMap;
use std::process::Command;
use std::time::Instant;

/// Returns true if the SQL step is a shell command (starts with "shell:")
pub fn is_shell_step(sql: &str) -> bool {
    sql.trim_start().starts_with("shell:")
}

/// Execute a shell step and preserve its process outcome separately from stdout.
///
/// Successful steps retain the historical `"<exit_code>\n<stdout>"` result text so
/// existing text assertions and golden files continue to see the same value.
#[cfg(test)]
pub fn execute_shell_step(sql: &str) -> (bool, Option<QueryExecution>, String) {
    execute_shell_step_observed_with_inputs(sql, None, &HashMap::new(), None)
}

#[cfg(test)]
fn execute_shell_step_until(sql: &str, deadline: Option<Instant>) -> ShellExecution {
    execute_shell_step_observed_with_inputs(sql, deadline, &HashMap::new(), None)
}

type ShellExecution = (bool, Option<QueryExecution>, String);

const REFERENCE_VARIABLES: [&str; 5] = [
    "NOVA_TRINO_REFERENCE_IMAGE",
    "NOVA_TRINO_JDBC_DRIVER",
    "NOVA_TRINO_REFERENCE_COORDINATOR_ETC",
    "NOVA_TRINO_REFERENCE_WORKER_ETC",
    "NOVA_TRINO_REFERENCE_PYTHON",
];

/// The selected batch supplies endpoint and helper inputs. Reference image
/// acquisition and all fixture setup remain outside the child command.
pub(crate) fn execute_shell_step_observed_with_inputs(
    sql: &str,
    deadline: Option<Instant>,
    environment: &HashMap<String, String>,
    reference: Option<&ResolvedReference>,
) -> ShellExecution {
    let inputs = ShellInputs {
        environment,
        reference,
    };
    execute_shell_step_core(sql, deadline, None, inputs).0
}

/// Publication steps observe the local helper process group within the
/// caller's application deadline. Remote settlement remains separate.
pub(crate) fn execute_shell_step_with_inputs_and_group_observation(
    sql: &str,
    work_deadline: Instant,
    complete_deadline: Instant,
    environment: &HashMap<String, String>,
    reference: Option<&ResolvedReference>,
) -> (ShellExecution, bool) {
    execute_shell_step_core(
        sql,
        Some(work_deadline),
        Some(complete_deadline),
        ShellInputs {
            environment,
            reference,
        },
    )
}

#[derive(Clone, Copy)]
struct ShellInputs<'a> {
    environment: &'a HashMap<String, String>,
    reference: Option<&'a ResolvedReference>,
}

impl ShellInputs<'_> {
    fn reference_vars(&self) -> impl Iterator<Item = (&'static str, &std::ffi::OsStr)> {
        let reference = self.reference;
        [
            reference
                .and_then(|r| r.trino_image.as_ref())
                .and_then(|image| image.image_id.as_deref())
                .map(|id| (REFERENCE_VARIABLES[0], std::ffi::OsStr::new(id))),
            reference
                .and_then(|r| r.trino_jdbc_driver.as_ref())
                .map(|driver| (REFERENCE_VARIABLES[1], driver.path.as_os_str())),
            reference
                .and_then(|r| r.trino_helm_directories.as_ref())
                .map(|directories| (REFERENCE_VARIABLES[2], directories.coordinator.as_os_str())),
            reference
                .and_then(|r| r.trino_helm_directories.as_ref())
                .map(|directories| (REFERENCE_VARIABLES[3], directories.worker.as_os_str())),
            reference
                .and_then(|r| r.trino_python_client.as_ref())
                .map(|python| (REFERENCE_VARIABLES[4], python.path.as_os_str())),
        ]
        .into_iter()
        .flatten()
    }
}

fn execute_shell_step_core(
    sql: &str,
    deadline: Option<Instant>,
    complete_deadline: Option<Instant>,
    inputs: ShellInputs<'_>,
) -> (ShellExecution, bool) {
    let cmd = sql
        .trim_start()
        .strip_prefix("shell:")
        .expect("shell step")
        .trim();
    let Some(deadline) = deadline else {
        let mut command = Command::new("sh");
        command.arg("-c").arg(cmd).envs(inputs.environment);
        for key in REFERENCE_VARIABLES {
            command.env_remove(key);
        }
        command.envs(inputs.reference_vars());
        return (execute_command(&mut command), false);
    };

    #[cfg(not(unix))]
    {
        let _ = (deadline, complete_deadline);
        return (
            (
                false,
                None,
                "bounded shell commands require Unix process ownership".into(),
            ),
            false,
        );
    }

    #[cfg(unix)]
    {
        let started = Instant::now();
        let directory = match tempfile::Builder::new()
            .prefix("nr-sql-shell-")
            .tempdir_in("/tmp")
        {
            Ok(directory) => directory,
            Err(error) => {
                return (
                    (false, None, format!("prepare shell output: {error}")),
                    false,
                );
            }
        };
        let mut command = novarocks_test_support::ManagedCommand::new("sh");
        if let Some(complete_deadline) = complete_deadline {
            command.terminate_at(deadline, complete_deadline);
        }
        command.arg("-c").arg(cmd).envs(inputs.environment);
        for key in REFERENCE_VARIABLES {
            command.env_remove(key);
        }
        command.envs(inputs.reference_vars());
        let capture = (|| -> anyhow::Result<_> {
            use std::os::unix::fs::OpenOptionsExt;
            let stdout = std::fs::OpenOptions::new()
                .write(true)
                .read(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.path().join("stdout"))?;
            let stderr = std::fs::OpenOptions::new()
                .write(true)
                .read(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.path().join("stderr"))?;
            novarocks_test_support::capture_command_until(command, stdout, stderr, deadline)
        })();
        let outcome = match capture {
            Ok(outcome) => outcome,
            Err(error) => {
                let path = directory.keep();
                return (
                    (
                        false,
                        None,
                        format!(
                            "bounded shell command failed: {error:#}; original output retained at {}",
                            path.display()
                        ),
                    ),
                    false,
                );
            }
        };
        let group_exit_observed = outcome.group_exit_observed();
        let timed_out = outcome.timed_out || Instant::now() >= deadline;
        let failures = &outcome.failures;
        let result = render_command_output(&outcome.output, started.elapsed());
        if timed_out || !failures.is_empty() {
            let path = directory.keep();
            return (
                (
                    false,
                    result.1,
                    format!(
                        "shell original deadline expired={timed_out}; cleanup={failures:?}; actual output retained at {}",
                        path.display()
                    ),
                ),
                group_exit_observed,
            );
        }
        if !result.0 {
            let path = directory.keep();
            return (
                (
                    false,
                    result.1,
                    format!(
                        "{}\nactual shell output retained at {}",
                        result.2,
                        path.display()
                    ),
                ),
                group_exit_observed,
            );
        }
        if let Err(error) = outcome.release_diagnostics() {
            return (
                (
                    false,
                    result.1,
                    format!("release successful shell diagnostics: {error:#}"),
                ),
                group_exit_observed,
            );
        }
        (result, group_exit_observed)
    }
}

fn render_command_output(
    out: &std::process::Output,
    elapsed: std::time::Duration,
) -> (bool, Option<QueryExecution>, String) {
    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let text = if stdout.is_empty() {
        code.to_string()
    } else {
        format!("{code}\n{stdout}")
    };
    let block = crate::golden::execution::shell_block(&text);
    let text_output = crate::golden::execution::blocks_text(std::slice::from_ref(&block))
        .expect("shell text is always representable");
    let projected = crate::results::project_golden_blocks(std::slice::from_ref(&block))
        .expect("shell result projection");
    let execution = QueryExecution {
        shell_result: Some(block),
        result_statements: Vec::new(),
        typed_results: Vec::new(),
        text_output,
        header: projected.header,
        rows: projected.rows,
        elapsed,
    };
    if out.status.success() {
        (true, Some(execution), String::new())
    } else {
        (
            false,
            Some(execution),
            format!(
                "shell command exited with status {code}\nstdout:\n{}\nstderr:\n{}",
                stdout.trim_end(),
                stderr.trim_end()
            ),
        )
    }
}

fn execute_command(command: &mut Command) -> (bool, Option<QueryExecution>, String) {
    let started = Instant::now();
    let result = command.output();
    let elapsed = started.elapsed();

    match result {
        Ok(out) => render_command_output(&out, elapsed),
        Err(err) => (false, None, format!("failed to start shell command: {err}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_cluster_harness::reference_inputs::TrinoImageRef;
    use std::time::Duration;

    #[test]
    fn declared_reference_and_selected_endpoints_are_child_local() {
        let reference = ResolvedReference {
            trino_image: Some(TrinoImageRef {
                alias: "declared-image".into(),
                image_id: Some("sha256:bound".into()),
                version: "test-version".into(),
            }),
            ..Default::default()
        };
        let sql = "shell: printf '%s/%s' \"${NOVA_TRINO_REFERENCE_IMAGE:-absent}\" \"$NOVA_ENV_COMPOSE_PROJECT\"";
        let env = |name: &str| {
            HashMap::from([
                ("NOVA_ENV_COMPOSE_PROJECT".into(), name.into()),
                ("NOVA_TRINO_REFERENCE_IMAGE".into(), "ambient-image".into()),
            ])
        };
        let supplied =
            execute_shell_step_observed_with_inputs(sql, None, &env("shared"), Some(&reference));
        assert!(supplied.0, "{}", supplied.2);
        assert_eq!(supplied.1.unwrap().text_output, "0\nsha256:bound/shared");
        let unrelated = execute_shell_step_observed_with_inputs(
            sql,
            Some(Instant::now() + Duration::from_secs(5)),
            &env("exclusive"),
            None,
        );
        assert!(unrelated.0, "{}", unrelated.2);
        assert_eq!(unrelated.1.unwrap().text_output, "0\nabsent/exclusive");
    }

    #[cfg(unix)]
    #[test]
    fn local_group_exit_and_business_status_are_both_preserved() {
        let work = Instant::now() + Duration::from_secs(5);
        let complete = work + Duration::from_secs(5);
        let (business, local_group) = execute_shell_step_with_inputs_and_group_observation(
            "shell: sleep 30 & exit 17",
            work,
            complete,
            &HashMap::new(),
            None,
        );
        assert!(!business.0);
        assert!(business.2.contains("status 17"), "{}", business.2);
        assert!(
            local_group,
            "the monitor must observe the background group gone"
        );
    }

    #[cfg(unix)]
    #[test]
    fn leader_exit_without_group_observation_stays_unknown() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let environment = HashMap::new();
        let (business, group) = execute_shell_step_core(
            "shell: exit 17",
            Some(deadline),
            None,
            ShellInputs {
                environment: &environment,
                reference: None,
            },
        );
        assert!(!business.0);
        assert!(!group);
    }

    #[test]
    fn successful_shell_step_preserves_stdout_as_result_text() {
        let (ok, execution, error) = execute_shell_step("shell: printf 'SHELL_OK\\n'");

        assert!(ok, "{error}");
        assert!(error.is_empty());
        assert_eq!(
            execution.expect("successful execution").text_output,
            "0\nSHELL_OK"
        );
    }

    #[test]
    fn failed_shell_step_reports_status_stdout_and_stderr() {
        let (ok, execution, error) = execute_shell_step(
            "shell: printf 'stdout evidence\\n'; printf 'stderr evidence\\n' >&2; exit 7",
        );

        assert!(!ok);
        assert_eq!(
            execution.expect("failed execution is retained").text_output,
            "7\nstdout evidence"
        );
        assert!(error.contains("status 7"), "{error}");
        assert!(error.contains("stdout evidence"), "{error}");
        assert!(error.contains("stderr evidence"), "{error}");
    }

    #[test]
    fn shell_start_failure_is_reported() {
        let mut command =
            std::process::Command::new("/definitely-not-an-executable-novarocks-sql-runner");
        let (ok, execution, error) = super::execute_command(&mut command);

        assert!(!ok);
        assert!(execution.is_none());
        assert!(error.contains("failed to start shell command"), "{error}");
    }
}

#[cfg(all(test, unix))]
mod bounded_tests {
    use super::*;
    use std::time::Duration;
    #[test]
    fn foreground_golden_is_identical_with_complete_large_stdout_and_stderr() {
        let sql = "shell: printf 'head\n'; i=0; while [ $i -lt 12000 ]; do printf x; printf y >&2; i=$((i+1)); done; printf tail";
        let ordinary = execute_shell_step(sql);
        let bounded = execute_shell_step_until(sql, Some(Instant::now() + Duration::from_secs(5)));
        assert!(ordinary.0 && bounded.0, "{}", bounded.2);
        assert_eq!(
            ordinary.1.unwrap().text_output,
            bounded.1.unwrap().text_output
        );
    }
    #[test]
    fn nonzero_and_signal_status_remain_failures_with_original_diagnostics() {
        let result = execute_shell_step_until(
            "shell: printf 'OUT'; printf 'ERR' >&2; exit 7",
            Some(Instant::now() + Duration::from_secs(2)),
        );
        assert!(!result.0);
        assert_eq!(result.1.unwrap().text_output, "7\nOUT");
        assert!(result.2.contains("status 7") && result.2.contains("ERR"));
        let signal = execute_shell_step_until(
            "shell: kill -TERM $$",
            Some(Instant::now() + Duration::from_secs(2)),
        );
        assert!(!signal.0);
        assert_eq!(signal.1.unwrap().text_output, "-1");
    }
    #[test]
    fn expired_clock_never_spawns_and_timeout_stops_the_owned_group() {
        // This fixture exercises a short payload deadline. Establish its
        // invocation lease before starting that clock; a failed first lease
        // must never be adopted by later tests in the same native invocation.
        novarocks_test_support::ensure_run_retention(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let directory = tempfile::TempDir::new().unwrap();
        let marker = directory.path().join("spawned");
        let sql = format!("shell: printf created > '{}'", marker.display());
        let result = execute_shell_step_until(&sql, Some(Instant::now()));
        assert!(!result.0);
        assert!(!marker.exists());
        let later = directory.path().join("late-descendant");
        let sql = format!(
            "shell: (sleep 0.3; printf late > '{}') & wait",
            later.display()
        );
        let began = Instant::now();
        let deadline = began + Duration::from_millis(50);
        let result = execute_shell_step_until(&sql, Some(deadline));
        assert!(!result.0 && result.2.contains("deadline"), "{}", result.2);
        assert!(began.elapsed() < Duration::from_secs(2));
        std::thread::sleep(Duration::from_millis(400));
        assert!(
            !later.exists(),
            "the created descendant must not outlive actual group cleanup"
        );
    }
}
