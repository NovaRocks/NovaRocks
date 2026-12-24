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

//! Exercise both dormant kernels on the same execution host and resource set.

use super::*;
use crate::worker_task_execution::tests::node_fixture::RpcNodePreparation;
use novarocks_execution_types::{root_lifetime::RootRetentionClose, root_result::RootReadOutcome};
use novarocks_result_types::{FrozenRootOutput, RootOutputKind};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_worker::{
    PreparationWork, PreparedTask, TaskIngressRetirement, TaskPreparer, TaskTerminalIntent,
};
use std::sync::mpsc;

/// Run the test gate from the real compiler, after package decoding and
/// connector validation, with both Tasks holding their own memory scopes.
pub(in super::super) fn pause_lowering(
    original: &dyn PureCompileControl,
    hook: Option<Box<dyn FnOnce() + Send>>,
) -> impl PureCompileControl + '_ {
    struct Gate<'a> {
        original: &'a dyn PureCompileControl,
        hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }
    impl PureCompileControl for Gate<'_> {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            if phase == CompilePhase::LowerProgram {
                let hook = self.hook.lock().unwrap().take();
                if let Some(pause) = hook {
                    pause();
                }
            }
            self.original.checkpoint(phase, units)
        }
    }
    Gate {
        original,
        hook: Mutex::new(hook),
    }
}

fn finish_count(task: TaskIdentity, prepared: Arc<dyn PreparedTask>, rows: u64) {
    let installed = prepared.take_installation();
    installed
        .validate_task(&consistent_descriptor(task))
        .unwrap();
    let (_, channel, _) = installed.into_parts();
    let channel = channel.expect("prepared CountOnly output");
    channel.mark_node_execution_owned().unwrap();
    let stopped = prepared.take_stopped();
    assert_eq!(
        prepared.start(),
        novarocks_execution::runtime::task::handle::StartOutcome::Submitted
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), stopped)
            .await
            .unwrap()
            .unwrap()
    });
    assert!(result.is_ok(), "{result:?}");
    let outcome = prepared.retire_execution(result);
    assert!(outcome.normal_close_validated);
    assert!(matches!(
        outcome.intent,
        TaskTerminalIntent::SuccessfulProduction { .. }
    ));
    prepared
        .retire_receiver(TaskIngressRetirement::PreserveNormalClose)
        .unwrap();
    let delivery = runtime
        .block_on(channel.read(&bounded_read(task, RootOutputKind::CountOnly)))
        .unwrap();
    assert!(
        matches!(delivery.reply().outcome, RootReadOutcome::End(end) if end.output_rows == rows)
    );
    drop(delivery);
    channel.close(RootRetentionClose::NodeExecutionReleased);
}

fn run_pair(query: i64, fail_second: bool) {
    let facts = Arc::new(StubNodeExecutionFacts::default());
    let mut host = host(facts.clone());
    let programs = Arc::new(Mutex::new(std::collections::HashMap::new()));
    host.test_prepared_program = Some(programs.clone());
    establish_fixture_resources(&host.queries, facts.as_ref(), execution(query)).unwrap();
    let resources = facts.node_execution_resources(execution(query)).unwrap();
    let host = Arc::new(host);
    let tasks = [identity(query, 1, 1), identity(query, 1, 2)];
    let ports = tasks.map(RpcNodePreparation::new);
    let (entered, waiting) = mpsc::sync_channel(2);
    let mut release = Vec::new();
    let wake = Arc::new(novarocks_worker::ThreadExitWake::default());
    let mut joins = Vec::new();
    let started = Arc::new(Mutex::new(Vec::new()));
    for (i, task) in tasks.into_iter().enumerate() {
        let original = &ports[i];
        let work = PreparationWork::for_test(
            Arc::new(consistent_descriptor(task)),
            Body::bounded_root(FrozenRootOutput::CountOnly, &[1, 2, 3][..i + 1]).input(),
            original.stop_view(),
            original.execution_control(),
            std::task::Waker::from(wake.clone()),
        );
        let (send, resume) = mpsc::sync_channel(1);
        release.push(send);
        let entered = entered.clone();
        host.before_lowering.lock().unwrap().insert(
            task,
            Box::new(move || {
                entered.send(task).unwrap();
                resume
                    .recv_timeout(Duration::from_secs(10))
                    .expect("both compilers entered");
            }),
        );
        if fail_second && i == 1 {
            facts.before_feedback.lock().unwrap().insert(
                task,
                Box::new(|| panic!("injected failure after dormant receiver installation")),
            );
        }
        let started = started.clone();
        host.before_running.lock().unwrap().insert(
            task,
            Box::new(move || {
                started.lock().unwrap().push(task);
            }),
        );
        let host = host.clone();
        joins.push(std::thread::spawn(move || {
            host.prepare(work, &StopSource::new().view())
        }));
    }
    let entered = (0..2)
        .map(|_| waiting.recv_timeout(Duration::from_secs(10)).unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(entered, BTreeSet::from(tasks));
    assert_eq!(resources.active_tasks(), 2);
    assert!(programs.lock().unwrap().is_empty());
    for sender in release {
        sender.send(()).unwrap();
    }
    // Recover the second preparation first. Neither its failure nor a
    // successful sibling retirement can remove the first Task's receiver.
    let second = joins.pop().unwrap().join().unwrap();
    let first = joins
        .pop()
        .unwrap()
        .join()
        .unwrap()
        .unwrap_or_else(|e| panic!("{}", e.failure));
    {
        let programs = programs.lock().unwrap();
        assert!(tasks.iter().all(|task| programs.contains_key(task)));
    }
    if fail_second {
        let Err(failure) = second else {
            panic!("injected preparation panic must fail the original Task");
        };
        assert!(host.task_runtime(tasks[1]).is_some());
        ports[1].report_failure(failure.failure.into_failure());
        let mut rollback = failure.rollback.expect("retained partial installation");
        wake.drive(|cx| rollback.poll_rollback(cx));
    } else {
        finish_count(
            tasks[1],
            second.unwrap_or_else(|e| panic!("{}", e.failure)),
            2,
        );
    }
    assert!(host.task_runtime(tasks[1]).is_none());
    assert!(host.task_runtime(tasks[0]).is_some());
    assert_eq!(resources.active_tasks(), 1);
    finish_count(tasks[0], first, 1);
    let expected = if fail_second {
        vec![tasks[0]]
    } else {
        vec![tasks[1], tasks[0]]
    };
    assert_eq!(*started.lock().unwrap(), expected);
    assert_eq!(resources.active_tasks(), 0);
    assert!(host.tasks.lock().unwrap().is_empty());
    assert_eq!(
        facts.feedback_carriers.lock().unwrap().len(),
        expected.len()
    );
    facts.release_query_context_for_test(execution(query));
}

#[test]
fn same_node_prepares_both_tasks_before_either_starts() {
    run_pair(92101, false);
}

#[test]
fn preparation_panic_rolls_back_only_its_own_dormant_kernel_and_root() {
    run_pair(92102, true);
}
