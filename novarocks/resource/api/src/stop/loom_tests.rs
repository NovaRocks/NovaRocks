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

//! Exercise the production registration, replacement and removal critical
//! sections with a racing stop. Only the signal lock and bit use Loom.
use super::*;
use loom::sync::atomic::AtomicUsize;
use std::task::Wake;

#[derive(Default)]
struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn race(replace: bool, unregister: bool) {
    loom::model(move || {
        let source = StopSource::new();
        let mut wait = source.view().stopped();
        let first = Arc::new(Counter::default());
        let second = Arc::new(Counter::default());
        if replace {
            let waker = Waker::from(first.clone());
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        let other = source.clone();
        let stop = loom::thread::spawn(move || other.request_stop());
        let waker = Waker::from(second.clone());
        let result = wait.as_mut().poll(&mut Context::from_waker(&waker));
        if unregister {
            drop(wait);
        }
        stop.join().unwrap();
        let original = first.0.load(Ordering::Relaxed);
        let current = second.0.load(Ordering::Relaxed);
        assert!(original + current <= 1);
        if result.is_pending() && !unregister {
            assert_eq!(current, 1);
        }
        assert!(source.is_stopped());
        assert!(source.signal.waiters.lock().unwrap().is_empty());
    });
}

#[test]
fn register_and_stop() {
    race(false, false);
}
#[test]
fn replace_and_stop() {
    race(true, false);
}
#[test]
fn unregister_and_stop() {
    race(true, true);
}
