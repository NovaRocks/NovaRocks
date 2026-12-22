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

//! Compare sparse aliases and independent immutable pool backings.

use super::super::*;
use arrow_array::{Array, Int64Array};
use novarocks_constant_types::{ConstantPolicy, ConstantPool};
use novarocks_scalar_types::{CompilePhase, FunctionValueType, PureCompileControl};
use std::sync::{Arc, Mutex};

struct Control {
    refusal: Option<(usize, CompileControlError)>,
    calls: Mutex<Vec<(CompilePhase, u32)>>,
}
impl Control {
    fn good() -> Self {
        Self {
            refusal: None,
            calls: Mutex::new(Vec::new()),
        }
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut calls = self.calls.lock().unwrap();
        let position = calls.len();
        calls.push((phase, units));
        match self.refusal.clone() {
            Some((at, cause)) if at == position => Err(cause),
            _ => Ok(()),
        }
    }
}
fn pool() -> ConstantPool {
    let array = Int64Array::from(vec![11, 42, 71]);
    let field = Field::new("actual_source", DataType::Int64, false).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "provider.id".to_owned(),
            "source-42".to_owned(),
        )]),
    );
    let policy = ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 4096,
        max_retained_buffer_bytes: 1024 * 1024,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1024 * 1024,
        max_library_validation_work: 1024 * 1024,
        max_library_validation_bytes: 1024 * 1024,
    };
    ConstantPool::try_new(
        Arc::new(field),
        FunctionValueType::new(DataType::Int64, false),
        array.to_data(),
        policy,
        CompilePhase::Validate,
        &Control::good(),
    )
    .unwrap()
}
#[test]
fn sparse_aliases_share_the_original_backing_but_equal_pools_can_be_independent() {
    let original = pool();
    let mut aliases = crate::ConstantPools::empty();
    aliases
        .insert(crate::ConstantPoolId::new(0), original.clone())
        .unwrap();
    aliases
        .insert(crate::ConstantPoolId::new(u32::MAX), original.clone())
        .unwrap();
    assert!(
        aliases
            .entries()
            .values()
            .all(|pool| pool.backing_identity() == original.backing_identity())
    );
    let separate = pool();
    assert_ne!(original.backing_identity(), separate.backing_identity());
    assert!(
        original
            .value(1)
            .unwrap()
            .equals_observed(
                &separate.value(1).unwrap(),
                CompilePhase::Validate,
                &Control::good()
            )
            .unwrap()
    );
}
