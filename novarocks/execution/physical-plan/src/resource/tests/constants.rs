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

//! Inspect backing deduplication and per-entry charges at the original resource boundary.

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
    fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.calls.lock().unwrap().clone()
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
            "connector.id".to_owned(),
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
fn measured(
    pools: &crate::ConstantPools,
    control: &dyn PureCompileControl,
) -> Result<CutResourceUsage, CompileControlError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut usage = CutResourcePreflight::new();
    usage.add_constants_observed(pools, &mut work)?;
    work.finish()?;
    Ok(CutResourceUsage {
        items: usage.usage.items,
        bytes: usage.usage.bytes,
    })
}

#[test]
fn constant_backing_aliases_charge_sparse_entries_and_one_actual_owner() {
    let original = pool();
    let facts = original.resource_facts();
    let mut aliases = crate::ConstantPools::empty();
    aliases
        .insert(crate::ConstantPoolId::new(0), original.clone())
        .unwrap();
    aliases
        .insert(crate::ConstantPoolId::new(u32::MAX), original.clone())
        .unwrap();
    let usage = measured(&aliases, &Control::good()).unwrap();
    let owner_items = facts.rows + facts.array_nodes + facts.buffer_count;
    let owner_bytes = facts.retained_buffer_capacity_bytes + facts.metadata_bytes;
    assert_eq!(usage.items, 2 + usize::try_from(owner_items).unwrap());
    assert_eq!(usage.bytes, usize::try_from(owner_bytes).unwrap());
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
    aliases
        .insert(crate::ConstantPoolId::new(7), separate)
        .unwrap();
    let usage = measured(&aliases, &Control::good()).unwrap();
    assert_eq!(usage.items, 3 + 2 * usize::try_from(owner_items).unwrap());
    assert_eq!(usage.bytes, 2 * usize::try_from(owner_bytes).unwrap());
}

#[test]
fn constant_resources_share_existing_fragment_items_and_bytes_exact_boundary() {
    let p = pool();
    let mut pools = crate::ConstantPools::empty();
    pools.insert(crate::ConstantPoolId::new(0), p).unwrap();
    let facts = measured(&pools, &Control::good()).unwrap();
    // Each axis reaches/refuses its own envelope. The first refusal is
    // allowed to stop accounting the other axis before visiting backings.
    for item_axis in [true, false] {
        for extra in [0, 1] {
            let control = Control::good();
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
            let mut usage = CutResourcePreflight::new();
            if item_axis {
                usage.add_items(MAX_FRAGMENT_DYNAMIC_ITEMS - facts.items + extra);
            } else {
                usage.add_bytes(MAX_FRAGMENT_DYNAMIC_BYTES - facts.bytes + extra);
            }
            usage.add_constants_observed(&pools, &mut work).unwrap();
            let mut errors = ValidationContext::new();
            let counted = usage.validate("package.resources", &mut errors);
            work.finish().unwrap();
            if item_axis {
                assert_eq!(counted.items, MAX_FRAGMENT_DYNAMIC_ITEMS + extra);
            } else {
                assert_eq!(counted.bytes, MAX_FRAGMENT_DYNAMIC_BYTES + extra);
            }
            assert_eq!(errors.len(), extra);
            if extra == 1 {
                assert!(errors[0].message().contains(if item_axis {
                    "dynamic items"
                } else {
                    "dynamic bytes"
                }));
            }
        }
    }
}

#[test]
fn constant_table_count_refuses_before_backing_deduplication_scratch() {
    let original = pool();
    let mut pools = crate::ConstantPools::empty();
    pools
        .insert(crate::ConstantPoolId::new(0), original.clone())
        .unwrap();
    pools
        .insert(crate::ConstantPoolId::new(u32::MAX), original)
        .unwrap();
    let control = Control::good();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let mut usage = ResourceUsage::limited(MAX_PLAN_DYNAMIC_ITEMS, MAX_PLAN_DYNAMIC_BYTES);
    usage.add_items(MAX_PLAN_DYNAMIC_ITEMS - 1);
    add_constant_pool_usage(&pools, &mut usage, &mut work).unwrap();
    work.finish().unwrap();
    assert_eq!(usage.items, MAX_PLAN_DYNAMIC_ITEMS + 1);
    assert_eq!(usage.bytes, 0);
    // Only the completed O(1) table-length addition was performed. No
    // backing deduplication visit (and therefore no tree insertion) ran.
    assert_eq!(
        control.trace(),
        vec![(CompilePhase::Validate, 0), (CompilePhase::Validate, 1)]
    );
}

#[test]
fn constant_resource_deduplication_preserves_original_quantum_and_three_causes() {
    let original = pool();
    let mut pools = crate::ConstantPools::empty();
    for id in 0..320 {
        pools
            .insert(crate::ConstantPoolId::new(id), original.clone())
            .unwrap();
    }
    let baseline = Control::good();
    let usage = measured(&pools, &baseline).unwrap();
    let facts = original.resource_facts();
    assert_eq!(
        usage.items,
        320 + usize::try_from(facts.rows + facts.array_nodes + facts.buffer_count).unwrap()
    );
    let trace = baseline.trace();
    assert!(trace.iter().any(|(_, units)| *units == 256));
    for at in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                refusal: Some((at, cause.clone())),
                calls: Mutex::new(Vec::new()),
            };
            assert!(matches!(measured(&pools, &control), Err(actual) if actual == cause));
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}
