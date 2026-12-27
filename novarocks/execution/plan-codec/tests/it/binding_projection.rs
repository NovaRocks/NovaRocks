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

use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_binding_v2::BindingCodecError;
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::binding::workflow;
use novarocks_scalar_types::CompileControlError;
use std::convert::Infallible;

#[test]
fn sql_dependency_binding_host_abort_preserves_original_invalid_shape_byte_text() {
    let before = workflow(&Control::new(None), true, true, &mut |_| {
        Ok::<_, AdmissionRefusal<Infallible>>(())
    })
    .err()
    .unwrap();
    let after = workflow(&Control::new(None), false, true, &mut |_| {
        Ok::<_, AdmissionRefusal<Infallible>>(())
    })
    .err()
    .unwrap();
    assert_eq!(after.to_string(), before.to_string());
    assert_eq!(
        after.to_string(),
        "binding input IDs must be unique and ascending"
    );
    assert!(matches!(
        after,
        ProjectionFailure::Codec(BindingCodecError::InvalidShape(_))
    ));
}

#[test]
fn sql_dependency_binding_host_abort_original_three_control_causes_have_no_tail() {
    let count_control = Control::new(None);
    workflow(&count_control, false, false, &mut |_| {
        Ok::<_, AdmissionRefusal<Infallible>>(())
    })
    .unwrap();
    let count = count_control.checkpoint_count();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 1..=count {
            let control = Control::new(Some((at, cause.clone())));
            let error = workflow(&control, false, false, &mut |_| {
                Ok::<_, AdmissionRefusal<Infallible>>(())
            })
            .err()
            .unwrap();
            assert!(
                matches!(error,ProjectionFailure::Codec(BindingCodecError::Control(actual)) if actual==cause)
            );
            assert_eq!(control.checkpoint_count(), at);
        }
    }
}
