// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::coordination::writer::tests::task;
use std::sync::{
    Barrier,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::oneshot;

#[test]
fn withdrawal_and_dequeue_transfer_one_input_and_preserve_the_successor() {
    let queue = Arc::new(Queue::default());

    let race = Barrier::new(2);
    let (reply, first) = oneshot::channel();
    let (next, second) = oneshot::channel();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    queue.enqueue(
        task(1),
        17,
        Box::new(move |decision| match decision {
            PreparationDispatch::Withdrawn => reply.send(()).unwrap(),
            PreparationDispatch::Run(_charge) => {
                observed.fetch_add(1, Ordering::SeqCst);
                panic!("first compile")
            }
            PreparationDispatch::Closed => panic!("unexpected closure"),
        }),
    );
    queue.enqueue(
        task(2),
        23,
        Box::new(move |decision| {
            assert!(matches!(decision, PreparationDispatch::Run(_)));
            next.send(()).unwrap();
            panic!("successor compile")
        }),
    );
    thread::scope(|s| {
        s.spawn(|| {
            race.wait();
            queue.clone().serve()
        });
        race.wait();
        queue.withdraw(task(1));
        queue.close();
    });
    let entered = usize::from(first.blocking_recv().is_err());
    second.blocking_recv().unwrap();
    let usage = queue.usage();
    assert_eq!(calls.load(Ordering::SeqCst), entered);
    assert_eq!(usage.exited, 1 + calls.load(Ordering::SeqCst) as u64);
    assert_eq!(usage.withdrawn + usage.exited, 2);
    assert_eq!(
        (
            usage.running,
            usage.waiting,
            usage.retained_bytes,
            usage.waiting_bytes
        ),
        (0, 0, 0, 0)
    );
}
#[test]
fn withdrawal_returns_charges_before_the_last_input_is_destroyed() {
    struct Capture(Arc<Queue>);
    impl Drop for Capture {
        fn drop(&mut self) {
            let usage = self.0.usage();
            assert_eq!(
                (usage.waiting, usage.waiting_bytes, usage.withdrawn),
                (0, 0, 1)
            );
        }
    }
    let queue = Arc::new(Queue::default());
    let capture = Capture(queue.clone());
    let (reply, rx) = oneshot::channel();
    queue.enqueue(
        task(1),
        23,
        Box::new(move |decision| {
            assert!(matches!(decision, PreparationDispatch::Withdrawn));
            assert!(reply.send(capture).is_ok());
        }),
    );
    queue.withdraw(task(1));
    drop(rx.blocking_recv().unwrap());
}

#[test]
fn rollback_releases_the_thread_but_holds_bytes_until_the_job_drops_it() {
    let queue = Arc::new(Queue::default());
    let (tx, rx) = oneshot::channel();
    queue.enqueue(
        task(1),
        23,
        Box::new(move |decision| {
            let PreparationDispatch::Run(running) = decision else {
                panic!("expected compilation")
            };
            assert!(tx.send(running.pending_rollback()).is_ok());
        }),
    );
    queue.close();
    queue.clone().serve();
    let held = rx.blocking_recv().unwrap();
    let active = queue.usage();
    assert_eq!(
        (
            active.running,
            active.disposing,
            active.retained_bytes,
            active.exited
        ),
        (0, 1, 23, 0)
    );
    drop(held);
    let done = queue.usage();
    assert_eq!(
        (
            done.running,
            done.disposing,
            done.retained_bytes,
            done.exited
        ),
        (0, 0, 0, 1)
    );
    let (tx, rx) = oneshot::channel();
    queue.enqueue(
        task(2),
        23,
        Box::new(move |decision| {
            tx.send(matches!(decision, PreparationDispatch::Closed))
                .unwrap();
        }),
    );
    assert!(rx.blocking_recv().unwrap());
    assert_eq!(queue.usage().waiting_bytes, 0);
}
