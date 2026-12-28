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
use crate::aggregate_fold_tests::Compile;
use crate::aggregate_fold_window::observed;
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use crate::aggregate_window_adapter::stream::tests::Segments;
use arrow_array::{ArrayRef, Float64Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{FunctionValueType, WindowArgument, WindowInputView};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::sync::Arc;

fn exercise(
    f: impl FnOnce(&mut Distinct, &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure>,
) {
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    observed(&control, |work, _| {
        let mut keys = Distinct::new(HostAggregateAllocator::try_new(host.clone())?);
        f(&mut keys, work)
    })
    .unwrap();
    clean(&host);
}

fn prepare(t: DataType) -> PreparedKeyOperations {
    let mut compile =
        CompileCheckpoints::try_new(&Compile, CompilePhase::FunctionSpecialization).unwrap();
    let key = key::prepare(
        &FunctionValueType::from_legacy_declared_projection(t, true),
        &mut compile,
    )
    .unwrap();
    compile.finish().unwrap();
    key
}

#[test]
fn clearing_empty_frames_releases_the_host_allocator() {
    exercise(|keys, _| {
        for _ in 0..3 {
            keys.begin_clear();
            assert!(keys.clear_step());
        }
        Ok(())
    });
}

#[test]
fn contributions_follow_caller_order_across_pages_and_reset() {
    exercise(|keys, work| {
        let ops = [prepare(DataType::Int64), prepare(DataType::Int64)];
        let input = Segments::new(
            &[
                Arc::new(Int64Array::from(vec![3, 1, 1, 1])),
                Arc::new(Int64Array::from(vec![0, 0, 1, 0])),
            ],
            &[],
            2,
        );
        let mut visit =
            |keys: &mut Distinct, positions: &[usize]| -> Result<Vec<usize>, KernelFailure> {
                let mut seen = Vec::new();
                for &p in positions {
                    let change = keys.update(
                        &ops,
                        |i| input.value(WindowArgument::Logical(i), p),
                        Change::Add,
                        work,
                    )?;
                    if change != Contribution::Repeated {
                        seen.push(p);
                    }
                }
                Ok(seen)
            };
        assert_eq!(visit(keys, &[1, 2, 0, 3])?, [1, 2, 0]);
        keys.begin_clear();
        for _ in 0..3 {
            assert!(!keys.clear_step());
        }
        assert!(keys.clear_step());
        assert_eq!(visit(keys, &[0, 1, 2, 3])?, [0, 1, 2]);
        Ok(())
    });
}

#[test]
fn canonical_keys_outlive_the_source_and_preserve_sql_float_identity() {
    exercise(|keys, work| {
        let ops = [prepare(DataType::Float64)];
        for (x, expected) in [
            (0., Contribution::FirstOrLast),
            (-0., Contribution::Repeated),
            (f64::NAN, Contribution::FirstOrLast),
            (f64::from_bits(0x7ff8000000000001), Contribution::Repeated),
        ] {
            let column: ArrayRef = Arc::new(Float64Array::from(vec![x]));
            let weak = Arc::downgrade(&column);
            assert_eq!(
                keys.update(&ops, |_| Ok((&column, 0)), Change::Add, work)?,
                expected
            );
            drop(column);
            assert!(weak.upgrade().is_none());
        }
        Ok(())
    });
}

#[test]
fn full_bytes_resolve_collisions_through_growth_and_deletion() {
    exercise(|keys, work| {
        let mut update = |k: u32, change| {
            let mut bytes = Bytes::new_in(keys.keys.allocator().clone());
            bytes.extend_from_slice(&k.to_le_bytes());
            keys.update_key(bytes, 42, change, work)
        };
        for k in 0..256 {
            assert_eq!(update(k, Change::Add)?, Contribution::FirstOrLast);
        }
        for k in (0..256).rev() {
            assert_eq!(update(k, Change::Add)?, Contribution::Repeated);
            assert_eq!(update(k, Change::Remove)?, Contribution::Repeated);
            assert_eq!(update(k, Change::Remove)?, Contribution::FirstOrLast);
        }
        assert!(keys.keys.is_empty());
        Ok(())
    });
}
