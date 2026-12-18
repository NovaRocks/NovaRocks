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

//! Check the error categories retained by a private collector after its diagnostics are clipped.

use super::*;

#[test]
fn clipping_diagnostics_neither_invents_a_cause_nor_loses_observed_categories() {
    use crate::validation::{MAX_VALIDATION_ERRORS, ValidationContext};
    let mut collector = ValidationContext::new();
    for _ in 0..MAX_VALIDATION_ERRORS * 4 {
        collector.push(ValidationError::resource_limit(
            "wide",
            "actual declared bound",
        ));
    }
    let errors = ValidationErrors::from_collector(collector);
    assert_eq!(errors.errors().len(), MAX_VALIDATION_ERRORS);
    assert!(errors.diagnostics_truncated());
    assert!(errors.has(ValidationErrorCategory::ResourceLimit));
    assert!(!errors.has(ValidationErrorCategory::StructuralInvariant));
    assert!(!errors.is_producer_defect());
    assert_eq!(errors.failure_fact().class(), FailureClass::Resource);
    assert!(
        errors
            .errors()
            .iter()
            .all(|e| e.category() == ValidationErrorCategory::ResourceLimit)
    );

    let mut collector = ValidationContext::new();
    for _ in 0..MAX_VALIDATION_ERRORS {
        collector.push(ValidationError::resource_limit("wide", "bound"));
    }
    collector.push(ValidationError::new(
        "late",
        "actual invariant after the payload cap",
    ));
    let mixed = ValidationErrors::from_collector(collector);
    assert!(
        mixed
            .errors()
            .iter()
            .all(|e| e.category() == ValidationErrorCategory::ResourceLimit)
    );
    assert!(mixed.has(ValidationErrorCategory::StructuralInvariant));
    assert!(mixed.has(ValidationErrorCategory::ResourceLimit));
    assert_eq!(mixed.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(mixed.failure_fact().reason().code(), 3205);
}

#[test]
fn aggregate_projection_preserves_every_typed_category_without_retry_authority() {
    use crate::validation::ValidationContext;
    for mask in 1u16..8 {
        let mut collector = ValidationContext::new();
        if mask & 1 != 0 {
            collector.push(ValidationError::new("root", "resource exhausted"));
        }
        if mask & 2 != 0 {
            collector.push(ValidationError::unsupported_capability(
                "root",
                "internal invariant",
            ));
        }
        if mask & 4 != 0 {
            collector.push(ValidationError::resource_limit(
                "root",
                "unsupported capability",
            ));
        }
        let error = ValidationErrors::from_collector(collector);
        let projected = error.failure_fact();
        assert_eq!(projected.reason().domain(), domain::PHYSICAL_PLAN.get());
        assert_eq!(projected.reason().code(), 3200 + mask);
        assert_eq!(
            projected.class(),
            if mask & 1 != 0 {
                FailureClass::Invariant
            } else if mask & 4 != 0 {
                FailureClass::Resource
            } else {
                FailureClass::Dependency
            }
        );
    }
}
