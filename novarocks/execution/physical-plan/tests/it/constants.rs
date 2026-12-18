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

use arrow_array::{Array, ArrayRef, Int64Array};
use arrow_schema::{DataType, Field};
use novarocks_physical_plan::testkit::constants::{
    Control, constant_fragment, package_input, plain, plan_builder, policy, reference,
};
use novarocks_physical_plan::testkit::package::{package_admission, package_admissions};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn actual_plan_and_package_publication_require_sparse_checked_closed_sources() {
    let original = plain(Arc::new(Int64Array::from(vec![9, 42, -7])), false);
    let ty = original.value_type().clone();
    let mut table = ConstantPools::empty();
    for id in [0, u32::MAX] {
        table
            .insert(ConstantPoolId::new(id), original.clone())
            .unwrap();
    }
    let fragment = constant_fragment(
        91,
        &[(reference(0, 1), ty.clone()), (reference(u32::MAX, 2), ty)],
    );
    let plan = plan_builder(std::slice::from_ref(&fragment), table.clone())
        .finish_observed(&Control::good())
        .unwrap();
    assert_eq!(plan.constants().entries().len(), 2);
    let package = novarocks_physical_plan::FragmentPackage::try_new(
        package_input(fragment.clone(), table.clone()),
        package_admission(),
        &Control::good(),
    )
    .unwrap();
    for id in [0, u32::MAX] {
        assert_eq!(
            plan.constants().entries()[&ConstantPoolId::new(id)].backing_identity(),
            original.backing_identity()
        );
        assert_eq!(
            package.constants().entries()[&ConstantPoolId::new(id)].backing_identity(),
            original.backing_identity()
        );
    }
    assert!(
        plan_builder(std::slice::from_ref(&fragment), table.clone())
            .finish()
            .is_err()
    );
    assert!(
        plan_builder(std::slice::from_ref(&fragment), ConstantPools::empty())
            .finish()
            .is_err()
    );
    table.insert(ConstantPoolId::new(17), original).unwrap();
    assert!(matches!(
        plan_builder(std::slice::from_ref(&fragment), table.clone())
            .finish_observed(&Control::good()),
        Err(novarocks_physical_plan::PlanConstructionError::Constants(
            ConstantReferenceError::UnusedPools
        ))
    ));
    assert!(matches!(
        novarocks_physical_plan::FragmentPackage::try_new(
            package_input(fragment, table),
            package_admission(),
            &Control::good()
        ),
        Err(novarocks_physical_plan::FragmentPackageError::Constant(
            ConstantReferenceError::UnusedPools
        ))
    ));
}

#[test]
fn actual_plan_and_package_publication_refuse_missing_ordinal_and_full_type_mismatch() {
    let original = plain(Arc::new(Int64Array::from(vec![9, 42, -7])), false);
    let ty = original.value_type().clone();
    let mut table = ConstantPools::empty();
    table.insert(ConstantPoolId::new(0), original).unwrap();
    for (reference, expected, failure) in [
        (reference(u32::MAX, 1), ty.clone(), 0),
        (reference(0, 3), ty, 1),
        (
            reference(0, 1),
            FunctionValueType::new(DataType::Int64, true),
            2,
        ),
    ] {
        let fragment = constant_fragment(92, &[(reference, expected)]);
        let plan_error = plan_builder(std::slice::from_ref(&fragment), table.clone())
            .finish_observed(&Control::good())
            .unwrap_err();
        let novarocks_physical_plan::PlanConstructionError::Constants(plan_error) = plan_error
        else {
            panic!("constant publication must refuse the source")
        };
        let package_error = novarocks_physical_plan::FragmentPackage::try_new(
            package_input(fragment, table.clone()),
            package_admission(),
            &Control::good(),
        )
        .unwrap_err();
        let novarocks_physical_plan::FragmentPackageError::Constant(package_error) = package_error
        else {
            panic!("constant package must refuse the source")
        };
        for error in [plan_error, package_error] {
            match failure {
                0 => assert_eq!(
                    error,
                    ConstantReferenceError::Table(
                        novarocks_constant_types::ConstantTableError::MissingPool(
                            ConstantPoolId::new(u32::MAX)
                        )
                    )
                ),
                1 => assert!(matches!(
                    error,
                    ConstantReferenceError::Constant(ConstantError::Invalid(
                        "constant ordinal is outside its pool"
                    ))
                )),
                2 => assert_eq!(
                    error,
                    ConstantReferenceError::Table(
                        novarocks_constant_types::ConstantTableError::SourceTypeMismatch(reference)
                    )
                ),
                _ => unreachable!(),
            }
        }
    }
}

#[test]
fn actual_peer_fragments_project_their_own_constants_without_global_local_charge() {
    // Compact Null stores no per-row buffers. Each real backing is locally
    // admissible, while the two backing row facts exceed the fragment profile.
    let rows = novarocks_physical_plan::MAX_FRAGMENT_DYNAMIC_ITEMS / 2 + 100;
    let ty = FunctionValueType::new(DataType::Null, true);
    let mut explicit_policy = policy();
    explicit_policy.max_rows = rows as u64;
    explicit_policy.max_logical_elements = rows as u64;
    let make = || {
        ConstantPool::try_new(
            Arc::new(ty.try_to_field("compact-null").unwrap()),
            ty.clone(),
            arrow_array::NullArray::new(rows).to_data(),
            explicit_policy,
            CompilePhase::Validate,
            &Control::good(),
        )
        .unwrap()
    };
    let mut table = ConstantPools::empty();
    table.insert(ConstantPoolId::new(0), make()).unwrap();
    table.insert(ConstantPoolId::new(u32::MAX), make()).unwrap();
    assert_eq!(
        table
            .entries()
            .values()
            .map(|pool| pool.resource_facts().rows)
            .sum::<u64>(),
        (2 * rows) as u64
    );
    let fragments = [
        constant_fragment(93, &[(reference(0, 1), ty.clone())]),
        constant_fragment(94, &[(reference(u32::MAX, 2), ty)]),
    ];
    let plan = plan_builder(&fragments, table.clone())
        .finish_observed(&Control::good())
        .unwrap();
    // Giving a local package the global table is a real resource/closure error;
    // extraction must project before the package's local envelope is applied.
    assert!(matches!(
        novarocks_physical_plan::FragmentPackage::try_new(
            package_input(fragments[0].clone(), table),
            package_admission(),
            &Control::good()
        ),
        Err(novarocks_physical_plan::FragmentPackageError::Constant(
            ConstantReferenceError::Structure(_)
        ))
    ));
    let mut pruning = BTreeMap::new();
    for fragment in &fragments {
        let mut projected = ConstantPools::empty();
        let id = if fragment.id().get() == 93 {
            0
        } else {
            u32::MAX
        };
        projected
            .insert(
                ConstantPoolId::new(id),
                plan.constants().entries()[&ConstantPoolId::new(id)].clone(),
            )
            .unwrap();
        let input = package_input(fragment.clone(), projected);
        pruning.insert(fragment.id(), input.pruning);
    }
    let packages = novarocks_physical_plan::extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &package_admissions(&plan),
        &Control::good(),
    )
    .unwrap();
    assert_eq!(packages.len(), 2);
    for (fragment, package) in packages {
        let id = if fragment.get() == 93 { 0 } else { u32::MAX };
        assert_eq!(package.constants().entries().len(), 1);
        assert_eq!(
            package.constants().entries()[&ConstantPoolId::new(id)].backing_identity(),
            plan.constants().entries()[&ConstantPoolId::new(id)].backing_identity()
        );
    }
}

#[test]
fn actual_publication_keeps_primary_control_every_callback_and_ordinary_tail() {
    let fields = (0..320)
        .map(|i| {
            let field = Arc::new(
                Field::new(format!("child-{i:04}"), DataType::Int64, false).with_metadata(
                    std::collections::HashMap::from([(
                        format!("connector.key.{i:04}"),
                        "keep".to_owned(),
                    )]),
                ),
            );
            (
                field,
                Arc::new(Int64Array::from(vec![9, 42, -7])) as ArrayRef,
            )
        })
        .collect::<Vec<_>>();
    let array = Arc::new(arrow_array::StructArray::from(fields)) as ArrayRef;
    let original = plain(array, false);
    let mut table = ConstantPools::empty();
    table
        .insert(ConstantPoolId::new(u32::MAX), original.clone())
        .unwrap();
    let fragment = constant_fragment(
        95,
        &[(reference(u32::MAX, 1), original.value_type().clone())],
    );
    let baseline = Control::good();
    plan_builder(std::slice::from_ref(&fragment), table.clone())
        .finish_observed(&baseline)
        .unwrap();
    let plan_trace = baseline.trace();
    assert!(plan_trace.iter().any(|(_, units)| *units == 256));
    let input = package_input(fragment.clone(), table.clone());
    let baseline = Control::good();
    novarocks_physical_plan::FragmentPackage::try_new(
        input.clone(),
        package_admission(),
        &baseline,
    )
    .unwrap();
    let package_trace = baseline.trace();
    assert!(package_trace.iter().any(|(_, units)| *units == 256));
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 0..plan_trace.len() {
            let control = Control::at(Some((at, cause.clone())));
            assert!(
                matches!(plan_builder(std::slice::from_ref(&fragment), table.clone()).finish_observed(&control),
                Err(novarocks_physical_plan::PlanConstructionError::Constants(ConstantReferenceError::Control(actual))) if actual == cause)
            );
            assert_eq!(control.trace(), plan_trace[..=at]);
        }
        for at in 0..package_trace.len() {
            let control = Control::at(Some((at, cause.clone())));
            assert!(
                matches!(novarocks_physical_plan::FragmentPackage::try_new(input.clone(), package_admission(),  &control),
                Err(novarocks_physical_plan::FragmentPackageError::Control(actual)) if actual == cause)
            );
            assert_eq!(control.trace(), package_trace[..=at]);
        }
    }
    // A genuine missing reference still finishes ordinary work; a refusal at
    // that tail takes precedence before any failed package can be published.
    let missing = constant_fragment(
        96,
        &[(
            reference(17, 1),
            FunctionValueType::new(DataType::Int64, false),
        )],
    );
    let input = package_input(missing, ConstantPools::empty());
    let baseline = Control::good();
    assert!(matches!(
        novarocks_physical_plan::FragmentPackage::try_new(
            input.clone(),
            package_admission(),
            &baseline
        ),
        Err(novarocks_physical_plan::FragmentPackageError::Constant(
            ConstantReferenceError::Table(
                novarocks_constant_types::ConstantTableError::MissingPool(_)
            )
        ))
    ));
    let trace = baseline.trace();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 0..trace.len() {
            let control = Control::at(Some((at, cause.clone())));
            assert!(
                matches!(novarocks_physical_plan::FragmentPackage::try_new(input.clone(), package_admission(),  &control),
                Err(novarocks_physical_plan::FragmentPackageError::Control(actual)) if actual == cause)
            );
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
}

#[test]
fn reference_admission_keeps_constant_policy_source_instead_of_relabeling_control() {
    use std::error::Error;
    let original = ConstantError::Limit("original constant owner policy");
    let error = ConstantReferenceError::from(original.clone());
    assert!(matches!(&error, ConstantReferenceError::Constant(_)));
    assert_eq!(
        error.source().unwrap().downcast_ref::<ConstantError>(),
        Some(&original)
    );
}
