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

//! Observe the live winner capacity after each synchronous replacement.
use super::*;

struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("MIN never waits")
    }
}

#[test]
fn decreasing_equal_width_min_retains_one_winner_and_ignores_losers() {
    let mut state = BytesExtremaState { value: None };
    let input: ArrayRef = Arc::new(arrow_array::StringArray::from(
        (0..1024)
            .rev()
            .map(|number| format!("{number:01024}"))
            .collect::<Vec<_>>(),
    ));
    let mut work = EvaluationCheckpoints::new(&Control);
    let declaration = FunctionValueType::new(DataType::Utf8, false);
    let mut first = None;
    for row in 0..input.len() {
        let selected = read_selected_bytes(&input, row, &DataType::Utf8, &mut work).unwrap();
        let next = replacement(
            &state,
            selected,
            ExtremaOperation::Min,
            &declaration,
            &mut work,
        )
        .unwrap();
        assert!(next.is_some());
        state.value = next;
        assert_eq!(
            state.retained_bytes(),
            *first.get_or_insert(state.retained_bytes())
        );
    }
    let selected = read_selected_bytes(&input, 0, &DataType::Utf8, &mut work).unwrap();
    assert!(
        replacement(
            &state,
            selected,
            ExtremaOperation::Min,
            &declaration,
            &mut work
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(state.value.unwrap(), vec![b'0'; 1024]);
}
