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

mod demand_retirement;
mod failure;
mod fixtures;
mod memory;
mod multiplicity;
mod preparation;
mod stage_completion;

/// Return a live source and observe its private range settlement separately
/// from the Driver's input edge and the downstream sink's delivery count.
pub(crate) fn two_intersect_ranges(
    rows: usize,
) -> (
    Box<dyn crate::exec::pipeline::operator::Operator>,
    impl Fn() -> bool,
) {
    use arrow::{array::Int32Array, datatypes::DataType};
    use novarocks_local_program::SetOpKind;
    use novarocks_scalar_types::FunctionValueType;
    use std::sync::Arc;

    let fixture = fixtures::Fixture::new(
        SetOpKind::Intersect,
        &FunctionValueType::new(DataType::Int32, false),
        1,
    );
    let split = i32::try_from(rows).unwrap();
    let prefix = Arc::new(Int32Array::from_iter_values(0..split));
    let tail = Arc::new(Int32Array::from(vec![split]));
    fixture.input(0, prefix.clone());
    fixture.input(1, tail.clone());
    fixture.finalize(&mut fixture.workers());
    fixture.probe(0, 0, prefix);
    fixture.probe(0, 1, tail);
    (fixture.tail_operator(), move || {
        fixture.frame.tails_drained().unwrap()
    })
}
