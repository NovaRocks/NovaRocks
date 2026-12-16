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

use super::*;
use crate::runtime::query_memory::{OperatorMemory, test_task_memory_scope};

#[test]
fn query_memory_instance_observations_survive_exit_and_do_not_sum() {
    let task = test_task_memory_scope(1024);
    let measurements = TaskExecutionMeasurements::default();
    let row = measurements
        .driver_operator(2, "Aggregate", "Aggregate")
        .unwrap();
    let peak = || measurements.operator_snapshot().0[0].peak_memory_bytes();
    assert_eq!(peak(), None);
    let first = OperatorMemory::new(task.clone(), Some(row.clone()));
    assert_eq!(peak(), Some(0));
    let child = first.scope().unwrap();
    assert!(child.same_scope(first.scope().unwrap()));
    assert_eq!(peak(), Some(0));
    let second = OperatorMemory::new(task.clone(), Some(row));
    let second_child = second.scope().unwrap();
    assert!(!child.same_scope(second_child));
    let mut held = child.open_child("Nested").unwrap().growth();
    held.set_bytes(64).unwrap();
    let mut other = second_child.growth();
    other.set_bytes(32).unwrap();
    let unmapped = OperatorMemory::new(task.clone(), None);
    let mut unobserved = unmapped.scope().unwrap().growth();
    unobserved.set_bytes(128).unwrap();
    assert_eq!(task.accounted_bytes(), 224);
    assert_eq!(peak(), Some(64));
    drop((first, second, other, unmapped, unobserved));
    assert_eq!(task.accounted_bytes(), 64);
    std::thread::spawn(move || drop(held)).join().unwrap();
    assert_eq!(task.accounted_bytes(), 0);
    assert_eq!(peak(), Some(64));
}
