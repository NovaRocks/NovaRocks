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

//! Inspect allocation requests from the internal namespace sender.

use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _phase: CompilePhase, _units: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn input_derived_projection_accounts_for_wide_scalar_type_tables() {
    use crate::physical_type_v2::encode_borrowed_type_namespaces_sources_in;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, FunctionValueType};
    const ROOTS: u32 = 2000;
    let roots = (0..ROOTS)
        .map(|id| (id, FunctionValueType::new(DataType::Int64, true)))
        .collect::<Vec<_>>();
    let inputs = roots.iter().map(|(id, ty)| (*id, ty)).collect::<Vec<_>>();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    let mut last = None;
    let table = encode_borrowed_type_namespaces_sources_in(
        &inputs,
        &[],
        &[],
        &[],
        std::mem::size_of_val(roots.as_slice()),
        None,
        &mut |facts| {
            last = Some(*facts);
            Ok(())
        },
        &mut work,
    )
    .expect("the source determines the wide scalar type table");
    work.finish().unwrap();
    assert_eq!(table.as_wire().value_types.len(), ROOTS as usize);
    let facts = last.expect("the sender admitted its type projection");
    assert!(
        facts.allocation_requests_upper_bound < 4 * ROOTS as usize + 1024,
        "{facts:?}"
    );
}
