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

use novarocks_physical_plan::testkit::frozen_calls::{scalar_fixture, special_fixture};
use novarocks_physical_plan::testkit::package::package_admission;
use novarocks_physical_plan::testkit::replica::{ReplicaControl, prefixes, scalar_package_input};
use novarocks_physical_plan::*;
use novarocks_scalar_types::CompilePhase;

#[test]
fn frozen_construction_success_duplicate_and_missing_site_observe_all_original_tails() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = special_fixture(&mut constants);
    let original: Vec<_> = fixture.relations().values().cloned().collect();
    for variant in 0..3 {
        let mut calls = original.clone();
        let expected = match variant {
            0 => None,
            1 => {
                calls.push(calls[0].clone());
                Some(FrozenCallError::DuplicateSite)
            }
            2 => Some(FrozenCallError::MissingSite(calls.pop().unwrap().site)),
            _ => unreachable!(),
        };
        let good = ReplicaControl::default();
        assert_eq!(
            FrozenFragmentCalls::try_new(&fixture.fragment, calls.clone(), &good).err(),
            expected
        );
        let trace = good.trace.lock().unwrap().clone();
        assert!(trace.last().is_some());
        if variant == 1 {
            assert_eq!(
                trace,
                vec![(CompilePhase::Validate, 0), (CompilePhase::Validate, 4)]
            );
        }
        prefixes(
            |control| {
                FrozenFragmentCalls::try_new(&fixture.fragment, calls.clone(), control).map(|_| ())
            },
            variant == 0,
            true,
        );
    }
}

#[test]
fn package_property_projection_requires_each_explicit_ceiling_and_original_source_invoice() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = scalar_fixture(2, 810, &mut fixture_constants);
    let input = scalar_package_input(&fixture);
    let base = package_admission();
    let facts = validate_fragment_output_properties_observed(
        &input.fragment,
        base.plan_limits,
        base.source_retained_bytes,
        base.property_projection_limits,
        &ReplicaControl::default(),
    )
    .unwrap();
    for variant in 0..5 {
        let mut admission = base;
        match variant {
            0 => admission.source_retained_bytes = 0,
            1 => admission.property_projection_limits.max_request_bytes = facts.request_bytes - 1,
            2 => {
                admission.property_projection_limits.max_coexisting_bytes =
                    facts.coexisting_bytes - 1
            }
            3 => {
                admission.property_projection_limits.max_projection_work = facts.projection_work - 1
            }
            4 => admission.plan_limits.fragment_nodes = 0,
            _ => unreachable!(),
        }
        let rejected =
            FragmentPackage::try_new(input.clone(), admission, &ReplicaControl::default());
        if variant == 3 {
            // The complete projection includes the guarantee source walk.
            // This one-under still admits the earlier occurrence-only index.
            let Err(FragmentPackageError::Structure(errors)) = rejected else {
                panic!("expected the combined guarantee-work envelope rejection");
            };
            assert!(errors.errors().iter().any(|error| {
                error.category() == ValidationErrorCategory::ResourceLimit
                    && error.path() == "fragment.guarantees.resources"
            }));
        } else {
            assert!(matches!(
                rejected,
                Err(FragmentPackageError::Calls(FrozenCallError::TooManyItems))
            ));
        }
    }
    let exact = FragmentPackageAdmission {
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: facts.request_bytes,
            max_coexisting_bytes: facts.coexisting_bytes,
            max_projection_work: facts.projection_work,
        },
        ..base
    };
    FragmentPackage::try_new(input, exact, &ReplicaControl::default()).unwrap();
}
