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

use super::{owner, stock};
use novarocks_functions::ConstantPool;
use novarocks_physical_plan::ConstantPoolId;
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_constant_v2::{
    PhysicalConstantCodecError, prepare_constant_record_write_in,
};
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::constant::{Receipt, Stage, fixtures, limits, source, workflow};
use novarocks_query::statement_error::StatementError;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};

fn original(pool: &ConstantPool) -> Receipt {
    let control = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let token = prepare_constant_record_write_in(
        ConstantPoolId::new(u32::MAX),
        7,
        27,
        pool,
        source(pool),
        limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    let record = token.emit_in(&mut |_| Ok(()), &mut work).unwrap();
    work.finish().unwrap();
    (
        record.id,
        record.value_type_id,
        record.source_field_id,
        record.compression,
        record.arrow_ipc,
    )
}
#[test]
fn sql_dependency_constant_host_abort_full_flat_recursive_bytes_metadata_and_ordinals() {
    for pool in fixtures() {
        let before = original(&pool);
        let actual = owner();
        let task = actual.test_query();
        let scope = task.statement.clone();
        let authority = actual.clone();
        let mut held = None;
        let mut stages = Vec::new();
        let after = workflow(&pool, &Control::new(None), &mut |stage, facts| {
            stages.push(stage);
            stock(
                &mut held,
                &authority,
                &scope,
                facts.new_allocation_request_bytes_upper_bound,
            )
            .map_err(AdmissionRefusal::Host)
        })
        .unwrap();
        assert_eq!(after, before);
        assert!(stages.contains(&Stage::Prepare));
        assert!(stages.contains(&Stage::Emit));
        assert!(authority.results.snapshot().retained_bytes > 0);
        drop(after);
        drop(held);
        assert_eq!(authority.results.snapshot().retained_bytes, 0);
    }
}
#[test]
fn sql_dependency_constant_host_abort_every_prepare_callback_preserves_nominal_first_cause() {
    for pool in [fixtures().remove(0), fixtures().remove(2)] {
        let actual = owner();
        let foreign = owner();
        let task = actual.test_query();
        let scope = task.statement.clone();
        let authority = actual.clone();
        let cause = stock(&mut None, &foreign, &task.statement, 1).unwrap_err();
        assert_eq!(cause, StatementError::Conflict);
        let mut count = 0;
        workflow(&pool, &Control::new(None), &mut |stage, _| {
            if stage == Stage::Prepare {
                count += 1;
            }
            Ok::<_, AdmissionRefusal<&StatementError>>(())
        })
        .unwrap();
        for at in 1..=count {
            let mut seen = 0;
            let mut held = None;
            let mut emitted = false;
            let error = workflow(&pool, &Control::new(None), &mut |stage, facts| {
                if stage == Stage::Emit {
                    emitted = true;
                    panic!("emit after preparation refusal");
                }
                seen += 1;
                assert!(seen <= at);
                if seen == at {
                    return Err(AdmissionRefusal::Host(&cause));
                }
                stock(
                    &mut held,
                    &authority,
                    &scope,
                    facts.new_allocation_request_bytes_upper_bound,
                )
                .unwrap();
                Ok(())
            })
            .err()
            .unwrap();
            assert!(matches!(error,ProjectionFailure::Host(error) if std::ptr::eq(error,&cause)));
            assert_eq!(seen, at);
            assert!(!emitted);
            drop(held);
            assert_eq!(authority.results.snapshot().retained_bytes, 0);
        }
    }
}
#[test]
fn sql_dependency_constant_host_abort_every_emit_callback_consumes_one_original_token() {
    for pool in [fixtures().remove(0), fixtures().remove(2)] {
        let actual = owner();
        let foreign = owner();
        let task = actual.test_query();
        let scope = task.statement.clone();
        let authority = actual.clone();
        let cause = stock(&mut None, &foreign, &task.statement, 1).unwrap_err();
        let mut count = 0;
        workflow(&pool, &Control::new(None), &mut |stage, _| {
            if stage == Stage::Emit {
                count += 1;
            }
            Ok::<_, AdmissionRefusal<&StatementError>>(())
        })
        .unwrap();
        for at in 1..=count {
            let mut seen = 0;
            let mut held = None;
            let error = workflow(&pool, &Control::new(None), &mut |stage, facts| {
                if stage == Stage::Emit {
                    seen += 1;
                    assert!(seen <= at);
                    if seen == at {
                        return Err(AdmissionRefusal::Host(&cause));
                    }
                }
                stock(
                    &mut held,
                    &authority,
                    &scope,
                    facts.new_allocation_request_bytes_upper_bound,
                )
                .unwrap();
                Ok(())
            })
            .err()
            .unwrap();
            assert!(matches!(error,ProjectionFailure::Host(error) if std::ptr::eq(error,&cause)));
            assert_eq!(seen, at);
            drop(held);
            assert_eq!(authority.results.snapshot().retained_bytes, 0);
        }
    }
}

#[test]
fn sql_dependency_constant_host_abort_only_actual_capacity_uses_original_control_projection() {
    let pool = fixtures().remove(0);
    let actual = owner();
    let authority = actual.clone();
    let mut cause = None;
    let mut calls = 0;
    let error = workflow(&pool, &Control::new(None), &mut |_, _| {
        calls += 1;
        let raw = Vec::<u8>::new().try_reserve(usize::MAX).unwrap_err();
        cause = Some(raw);
        Err::<(), AdmissionRefusal<StatementError>>(AdmissionRefusal::Control(
            CompileControlError::ResourceExhausted,
        ))
    })
    .err()
    .unwrap();
    assert!(matches!(
        error,
        ProjectionFailure::Codec(PhysicalConstantCodecError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(calls, 1);
    assert!(cause.is_some());
    assert_eq!(authority.results.snapshot().retained_bytes, 0);
}
