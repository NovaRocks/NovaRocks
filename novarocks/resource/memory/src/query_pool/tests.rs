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

#[cfg(loom)]
mod loom;

#[cfg(not(loom))]
#[test]
fn growth_refusal_rechecks_the_attempt_after_a_concurrent_report_and_refund() {
    use super::{AttemptMemoryLimit, GrowthError, LocalMemoryManager, MemoryConsumer};
    use crate::{ExternalRef, sync::Arc};
    let manager = LocalMemoryManager::for_worker(200, 0, 100).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut operation = task.growth();
    operation.set_bytes(90).unwrap();
    let pool = query.pool();
    assert!(pool.try_credit(11));
    let before = query.0.bytes.try_credit(11).unwrap_err();
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                query.report(&attempt, 20);
                query.report(&attempt, -20);
            })
            .join()
            .unwrap();
    });
    pool.report(-11);
    let cause = task.check_limit().unwrap_err();
    assert_eq!((cause.allocated_bytes, cause.delta_bytes), (90, 20));
    for optional in [true, false] {
        assert_eq!(
            operation.refuse(101, optional, before),
            Err(GrowthError::Exceeded(cause))
        );
    }
    assert_eq!(pool.accounted_bytes(), 90);
    assert_eq!(pool.outstanding_growth_bytes(), 90);
    drop(operation);
    assert_eq!(pool.accounted_bytes(), 0);
}
