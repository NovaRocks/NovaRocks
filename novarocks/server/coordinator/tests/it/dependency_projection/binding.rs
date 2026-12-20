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
use novarocks_scalar_types::CompileControlError;
use novarocks_workload_control::{ResourceClass, WorkClass, WorkError, WorkRequest};
use std::convert::Infallible;

#[test]
fn sql_dependency_binding_host_abort_original_full_emission_and_real_data_grant() {
    let original = workflow(&Control::new(None), true, false, &mut |_| {
        Ok::<_, AdmissionRefusal<Infallible>>(())
    })
    .unwrap();
    let actual = owner(64 * 1024 * 1024);
    let task = actual
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = task.owner.scope();
    let authority = actual
        .resources()
        .expect("test workload resource authority");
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
    assert!(authority.snapshot().data_reserved_bytes > 0);
    assert_eq!(authority.snapshot().data_used_bytes, 0);
    drop(held);
    assert_eq!(authority.snapshot().held_bytes(), 0);
}

#[test]
fn sql_dependency_binding_host_abort_every_real_admission_keeps_nominal_cause_and_rolls_back() {
    let actual = owner(64 * 1024 * 1024);
    let foreign = owner(64 * 1024 * 1024);
    let task = actual
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = task.owner.scope();
    let authority = actual
        .resources()
        .expect("test workload resource authority");
    let cause = foreign
        .resources()
        .expect("test workload resource authority")
        .reserve(&scope, 1, ResourceClass::Data)
        .err()
        .unwrap();
    assert_eq!(cause, WorkError::ForeignAuthority);
    let mut total = 0;
    workflow(&Control::new(None), false, false, &mut |_| {
        total += 1;
        Ok::<_, AdmissionRefusal<&WorkError>>(())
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
        assert_eq!(authority.snapshot().held_bytes(), 0);
        assert_eq!(
            foreign
                .resources()
                .expect("test workload resource authority")
                .snapshot()
                .held_bytes(),
            0
        );
    }
}

#[test]
fn sql_dependency_binding_host_abort_only_actual_capacity_uses_original_control_projection() {
    let actual = owner(64 * 1024 * 1024);
    let task = actual
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = task.owner.scope();
    let authority = actual
        .resources()
        .expect("test workload resource authority");
    let mut original_cause = None;
    let mut calls = 0;
    let error = workflow(&Control::new(None), false, false, &mut |_| {
        calls += 1;
        let cause = authority
            .reserve(&scope, u64::MAX, ResourceClass::Data)
            .err()
            .unwrap();
        assert_eq!(cause, WorkError::Capacity("scope allocation bytes"));
        original_cause = Some(cause);
        Err::<(), AdmissionRefusal<WorkError>>(AdmissionRefusal::Control(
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
    assert_eq!(
        original_cause,
        Some(WorkError::Capacity("scope allocation bytes"))
    );
    assert_eq!(authority.snapshot().held_bytes(), 0);
}
