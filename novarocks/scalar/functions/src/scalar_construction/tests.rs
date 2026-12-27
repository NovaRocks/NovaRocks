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

//! Observe label layout and push admission inside the private solver.
use super::*;

#[test]
fn scalar_construction_column_label_observes_only_the_written_bytes() {
    let mut events = Vec::new();
    let mut observe = |request| {
        events.push(request);
        Ok::<_, ()>(())
    };
    let mut creation =
        ScalarConstruction::new(ValueTypeStorageLifetime::pure(), Some(&mut observe));
    assert_eq!(creation.col_name(9).unwrap(), "col10");
    assert!(matches!(
        creation.col_name(usize::MAX),
        Err(Failure::Layout(_))
    ));
    assert!(
        matches!(events.as_slice(), [ValueConstructionRequest::Work(2), ValueConstructionRequest::Exact(layout)] if layout.size() == "col10".len())
    );
}

#[test]
fn scalar_construction_push_refusal_precedes_growth_and_preserves_values() {
    let mut values = vec![17_u16];
    let old_capacity = values.capacity();
    let mut deny = |request| {
        assert!(
            matches!(request, ValueConstructionRequest::Exact(layout) if layout == Layout::array::<u16>(4).unwrap())
        );
        Err("refused")
    };
    let mut creation = ScalarConstruction::new(ValueTypeStorageLifetime::pure(), Some(&mut deny));
    assert!(matches!(
        creation.push(&mut values),
        Err(Failure::Observer("refused"))
    ));
    assert_eq!(values, [17]);
    assert_eq!(values.capacity(), old_capacity);
}
