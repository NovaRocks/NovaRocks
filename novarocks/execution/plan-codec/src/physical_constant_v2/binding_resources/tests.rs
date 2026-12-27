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

//! Check the internal cost of binding an admitted pool.

use super::*;
use arrow::array::{Array, Int64Array};
use novarocks_constant_types::ConstantPolicy;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    arrow_fields_exact_borrowed_observed,
};
use std::{collections::HashMap, sync::Mutex};

const SOURCE: usize = 1024 * 1024;
const WORK: usize = 128 * 1024 * 1024;
const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Encode);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "callback after primary refusal");
        }
        trace.push(units);
        match self.refusal.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

fn pool() -> ConstantPool {
    // Preserve a map that really had many entries before deletion. Neither
    // its current len nor public capacity is an invoice for bucket backing.
    let mut metadata = HashMap::with_capacity(256);
    for index in 0..256 {
        metadata.insert(format!("deleted-{index}"), "value".into());
    }
    metadata.retain(|key, _| key == "deleted-0");
    metadata.insert("k".repeat(2051), "v".repeat(3073));
    let field = Arc::new(Field::new("original", DataType::Int64, true).with_metadata(metadata));
    let policy = ConstantPolicy {
        max_rows: 16,
        max_array_nodes: 16,
        max_logical_elements: 256,
        max_retained_buffer_bytes: 1024 * 1024,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 8,
        max_metadata_bytes: 65536,
        max_library_validation_work: 32 * 1024 * 1024,
        max_library_validation_bytes: 32 * 1024 * 1024,
    };
    ConstantPool::try_new(
        field,
        FunctionValueType::new(DataType::Int64, true),
        Int64Array::from(vec![Some(7), None]).to_data(),
        policy,
        CompilePhase::Encode,
        &Control::default(),
    )
    .unwrap()
}

fn run(
    pool: &ConstantPool,
    field: &Arc<Field>,
    source: usize,
    maximum: usize,
    control: &Control,
) -> Result<ConstantBindingResourceFacts, PhysicalConstantCodecError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Encode)?;
    let result = preflight_constant_binding_resources(pool, field, source, maximum, &mut work);
    // The surrounding namespace owns this finish, including ordinary
    // numerical refusals. The borrowed helper creates no second scope.
    super::super::finish(work, result)
}

#[test]
fn binding_resources_original_arc_skips_only_full_field_comparison() {
    let pool = pool();
    let copied = Arc::new(pool.field().clone());
    let same = run(&pool, pool.field_ref(), SOURCE, WORK, &Control::default()).unwrap();
    let distinct = run(&pool, &copied, SOURCE, WORK, &Control::default()).unwrap();
    assert!(!same.compare_full_field);
    assert!(distinct.compare_full_field);
    assert!(same.work_upper_bound() < distinct.work_upper_bound());
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    assert!(
        arrow_fields_exact_borrowed_observed::<TypeCodecError>(pool.field(), &copied, || work
            .step()
            .map_err(TypeCodecError::from),)
        .unwrap()
    );
    work.finish().unwrap();
}

#[test]
fn binding_resources_deleted_map_uses_trusted_source_invoice_and_exact_work_cap() {
    let pool = pool();
    let copied = Arc::new(pool.field().clone());
    let facts = run(&pool, &copied, SOURCE, WORK, &Control::default()).unwrap();
    assert!(
        run(
            &pool,
            &copied,
            SOURCE,
            facts.work_upper_bound(),
            &Control::default()
        )
        .is_ok()
    );
    assert!(matches!(
        run(
            &pool,
            &copied,
            SOURCE,
            facts.work_upper_bound() - 1,
            &Control::default()
        ),
        Err(PhysicalConstantCodecError::Type(
            TypeCodecError::InvalidShape(_)
        ))
    ));
    let larger = run(&pool, &copied, SOURCE + 4096, WORK, &Control::default()).unwrap();
    assert_eq!(larger.work_upper_bound(), facts.work_upper_bound());
    assert!(matches!(
        run(&pool, &copied, 0, WORK, &Control::default()),
        Err(PhysicalConstantCodecError::Type(
            TypeCodecError::InvalidShape(_)
        ))
    ));
}

#[test]
fn binding_resources_success_and_ordinary_tail_keep_every_original_control_prefix() {
    let pool = pool();
    let copied = Arc::new(pool.field().clone());
    for maximum in [WORK, 0] {
        let recording = Control::default();
        let result = run(&pool, &copied, SOURCE, maximum, &recording);
        assert_eq!(result.is_ok(), maximum != 0);
        let expected = recording.trace.lock().unwrap().clone();
        for stop in 0..expected.len() {
            for cause in CAUSES {
                let refusing = Control {
                    refusal: Some((stop, cause.clone())),
                    ..Control::default()
                };
                assert!(matches!(
                    run(&pool, &copied, SOURCE, maximum, &refusing),
                    Err(PhysicalConstantCodecError::Control(actual)) if actual == cause
                ));
                assert_eq!(*refusing.trace.lock().unwrap(), expected[..=stop]);
            }
        }
    }
}

#[test]
fn caller_binding_initial_control_precedes_actual_field_work() {
    let pool = pool();
    for pending in [0, 254, 255] {
        for cause in CAUSES {
            let control = Control {
                refusal: Some((1, cause.clone())),
                ..Control::default()
            };
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
            for _ in 0..pending {
                work.step().unwrap();
            }
            let result = preflight_constant_binding_resources_in(
                &pool,
                pool.field_ref(),
                SOURCE,
                0,
                &mut |_| panic!("parent called after control refusal"),
                &mut work,
            );
            assert!(matches!(
                result,
                Err(PhysicalConstantCodecError::Control(actual)) if actual == cause
            ));
            assert_eq!(*control.trace.lock().unwrap(), vec![0, pending]);
        }
    }
}

#[test]
fn caller_binding_snapshot_replays_exact_work_and_source_floor_stays_ordinary() {
    let pool = pool();
    let copied = Arc::new(pool.field().clone());
    let plain = run(&pool, &copied, SOURCE, WORK, &Control::default()).unwrap();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut last = 0;
    let actual = preflight_constant_binding_resources_in(
        &pool,
        &copied,
        SOURCE,
        plain.work_upper_bound(),
        &mut |prefix| {
            assert!(prefix >= last);
            last = prefix;
            Ok(())
        },
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert_eq!(last, plain.work_upper_bound());
    assert_eq!(actual.work_upper_bound(), plain.work_upper_bound());
    assert!(actual.compare_full_field);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let result = preflight_constant_binding_resources_in(
        &pool,
        &copied,
        0,
        WORK,
        &mut |_| Ok(()),
        &mut work,
    );
    assert!(matches!(
        result,
        Err(PhysicalConstantCodecError::Type(
            TypeCodecError::InvalidShape(_)
        ))
    ));
    work.finish().unwrap();
}
