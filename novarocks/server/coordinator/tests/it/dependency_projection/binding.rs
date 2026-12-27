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
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_binding_v2::BindingCodecError;
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::binding::workflow;
use novarocks_query::statement_error::StatementError;
use novarocks_scalar_types::CompileControlError;
use std::convert::Infallible;

#[test]
fn sql_dependency_binding_host_abort_original_full_emission_and_payload_retention() {
    let original = workflow(&Control::new(None), true, false, &mut |_| {
        Ok::<_, AdmissionRefusal<Infallible>>(())
    })
    .unwrap();
    let actual = owner();
    let task = actual.test_query();
    let scope = task.statement.clone();
    let authority = actual.clone();
    let mut held = None;
    let mut callbacks = 0;
    let selected = workflow(&Control::new(None), false, false, &mut |facts| {
        callbacks += 1;
        stock(
            &mut held,
            &authority,
            &scope,
            facts.request_bytes_upper_bound,
        )
        .map_err(AdmissionRefusal::Host)
    })
    .unwrap();
    assert_eq!(selected, original);
    assert!(callbacks > 10);
    assert!(authority.results.snapshot().retained_bytes > 0);
    drop(held);
    assert_eq!(authority.results.snapshot().retained_bytes, 0);
}

#[test]
fn sql_dependency_binding_host_abort_every_real_admission_keeps_nominal_cause_and_rolls_back() {
    let actual = owner();
    let foreign = owner();
    let task = actual.test_query();
    let scope = task.statement.clone();
    let authority = actual.clone();
    let cause = stock(&mut None, &foreign, &task.statement, 1).unwrap_err();
    assert_eq!(cause, StatementError::Conflict);
    let mut total = 0;
    workflow(&Control::new(None), false, false, &mut |_| {
        total += 1;
        Ok::<_, AdmissionRefusal<&StatementError>>(())
    })
    .unwrap();
    for refused in 1..=total {
        let mut held = None;
        let mut calls = 0;
        let control = Control::new(None);
        let error = workflow(&control, false, false, &mut |facts| {
            calls += 1;
            assert!(calls <= refused, "host callback after first refusal");
            if calls == refused {
                return Err(AdmissionRefusal::Host(&cause));
            }
            stock(
                &mut held,
                &authority,
                &scope,
                facts.request_bytes_upper_bound,
            )
            .unwrap();
            Ok(())
        })
        .err()
        .unwrap();
        assert!(matches!(error,ProjectionFailure::Host(error) if std::ptr::eq(error,&cause)));
        assert_eq!(calls, refused);
        drop(held);
        assert_eq!(authority.results.snapshot().retained_bytes, 0);
        assert_eq!(foreign.results.snapshot().retained_bytes, 0);
    }
}

#[test]
fn sql_dependency_binding_host_abort_only_actual_capacity_uses_original_control_projection() {
    let actual = owner();
    let authority = actual.clone();
    let mut original_cause = None;
    let mut calls = 0;
    let error = workflow(&Control::new(None), false, false, &mut |_| {
        calls += 1;
        let cause = Vec::<u8>::new().try_reserve(usize::MAX).unwrap_err();
        original_cause = Some(cause);
        Err::<(), AdmissionRefusal<StatementError>>(AdmissionRefusal::Control(
            CompileControlError::ResourceExhausted,
        ))
    })
    .err()
    .unwrap();
    assert!(matches!(
        error,
        ProjectionFailure::Codec(BindingCodecError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(calls, 1);
    assert!(original_cause.is_some());
    assert_eq!(authority.results.snapshot().retained_bytes, 0);
}
