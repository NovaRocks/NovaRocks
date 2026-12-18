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

//! Check the private plan constant validator after structure checks and before public package construction.

use super::*;
use crate::testkit::constants::*;
use arrow_array::{Array, Int64Array, StringArray, new_null_array};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::{Arc, Mutex};

mod borrowed_validation;
mod collection_reference;
mod request_reference;

#[test]
fn actual_publication_observes_structure_success_and_ordinary_error_completion() {
    let original = plain(Arc::new(Int64Array::from(vec![9, 42, -7])), false);
    let mut table = ConstantPools::empty();
    table
        .insert(ConstantPoolId::new(17), original.clone())
        .unwrap();
    let fragment = constant_fragment(117, &[(reference(17, 1), original.value_type().clone())]);
    let author = |invalid_result: bool| {
        let mut builder = plan_builder(std::slice::from_ref(&fragment), table.clone());
        if invalid_result {
            // The source constants are valid. Only the actual plan's ResultPort
            // contradicts its Noop sink, so refusal comes from structure validation.
            builder
                .set_result_port(crate::ResultPort {
                    fragment: fragment.id(),
                    output: fragment.nodes()[&fragment.root()].output.clone(),
                    fields: Box::default(),
                })
                .unwrap();
        }
        builder
    };
    let valid = author(false).finish_observed(&Control::good()).unwrap();
    let constant_control = Control::good();
    validate_plan_constants_observed(&valid, &constant_control).unwrap();
    let constant_callbacks = constant_control.trace().len();
    for invalid_result in [false, true] {
        let baseline = Control::good();
        let result = author(invalid_result).finish_observed(&baseline);
        if invalid_result {
            let Err(crate::PlanConstructionError::Structure(error)) = result else {
                panic!("the actual result/sink contradiction must fail structure validation")
            };
            assert!(error.to_string().contains("result port has no result sink"));
        } else {
            let plan = result.unwrap();
            assert_eq!(
                plan.constants().entries()[&ConstantPoolId::new(17)].backing_identity(),
                original.backing_identity()
            );
        }
        let trace = baseline.trace();
        assert!(
            trace.len() > constant_callbacks,
            "publication must observe completed structure work after the constant gate"
        );
        assert_eq!(trace.last().unwrap().0, CompilePhase::Validate);
        // The final completion may report zero after an inner scope flush.
        // Its callback is still mandatory for both success and ordinary refusal.
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for at in 0..trace.len() {
                let control = Control::at(Some((at, cause.clone())));
                assert!(matches!(author(invalid_result).finish_observed(&control),
                    Err(crate::PlanConstructionError::Constants(
                        ConstantReferenceError::Control(actual))) if actual == cause));
                assert_eq!(control.trace(), trace[..=at]);
            }
        }
    }
}
