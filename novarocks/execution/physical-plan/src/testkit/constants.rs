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

//! Build sparse constant tables and original plan and package inputs under shared controls.

use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_array::ArrayRef;
use arrow_schema::Field;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub struct Control {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl Control {
    pub fn good() -> Self {
        Self::at(None)
    }
    pub fn at(refusal: Option<(usize, CompileControlError)>) -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            refusal,
        }
    }
    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.events.lock().unwrap().clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut events = self.events.lock().unwrap();
        let index = events.len();
        events.push((phase, units));
        if let Some((at, cause)) = self.refusal.clone()
            && index == at
        {
            Err(cause)
        } else {
            Ok(())
        }
    }
}
pub fn policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 16_777_216,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 67_108_864,
        max_library_validation_bytes: 67_108_864,
    }
}
pub fn pool(array: ArrayRef, ty: FunctionValueType, field: Arc<Field>) -> ConstantPool {
    ConstantPool::try_new(
        field,
        ty,
        array.to_data(),
        policy(),
        CompilePhase::Validate,
        &Control::good(),
    )
    .unwrap()
}
pub fn plain(array: ArrayRef, nullable: bool) -> ConstantPool {
    let ty = FunctionValueType::new(array.data_type().clone(), nullable);
    let field = Arc::new(Field::new("literal", array.data_type().clone(), nullable));
    pool(array, ty, field)
}
pub fn reference(id: u32, ordinal: u32) -> ConstantReference {
    ConstantReference {
        pool: ConstantPoolId::new(id),
        ordinal,
    }
}
// The table never finishes a caller's encompassing scope. This concrete caller
// exposes a result only after its ordinary/successful completed tail.
pub fn completed<T>(
    control: &Control,
    action: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, ConstantReferenceError>,
) -> Result<T, ConstantReferenceError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = action(&mut work);
    if matches!(&result, Err(ConstantReferenceError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

// These construction helpers publish through real fragment, root-use and
// package validators. They never construct an unchecked executable package.
pub fn constant_fragment(
    id: u32,
    definitions: &[(ConstantReference, FunctionValueType)],
) -> crate::Fragment {
    let mut builder = crate::FragmentBuilder::new(crate::FragmentId::new(id));
    builder
        .add_values(
            crate::NodeId::new(99),
            Box::from([Box::default()]),
            Box::default(),
        )
        .unwrap();
    let mut assignments = Vec::new();
    let mut outputs = Vec::new();
    for (reference, ty) in definitions {
        let expression = builder
            .define(
                crate::NodeId::new(8),
                ty.clone(),
                novarocks_expression_types::ExprKind::Constant(*reference),
            )
            .unwrap();
        let expression = builder.root_definition(
            crate::NodeId::new(8),
            expression,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let value = builder
            .add_value(
                ty.clone(),
                crate::ValueOrigin::Expr {
                    node: crate::NodeId::new(8),
                    root: expression,
                },
            )
            .unwrap();
        assignments.push((expression, value));
        outputs.push(value);
    }
    builder
        .add_project(
            crate::NodeId::new(8),
            crate::NodeId::new(99),
            assignments.into_boxed_slice(),
            outputs.into_boxed_slice(),
        )
        .unwrap();
    builder
        .finish_fixture_definition(
            crate::NodeId::new(8),
            crate::FragmentSink::Noop,
            crate::PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap()
}
pub fn package_input(
    fragment: crate::Fragment,
    constants: ConstantPools,
) -> crate::FragmentPackageInput {
    let pruning =
        crate::FrozenFragmentPruning::try_new(fragment.id(), vec![], &Control::good()).unwrap();
    crate::FragmentPackageInput {
        constants,
        version: crate::PlanVersionId::try_new([91; 16]).unwrap(),
        fragment,

        pruning,
        cuts: crate::FragmentCuts::default(),
        result: None,
        parameters: novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        annotations: Box::default(),
        layouts: Default::default(),
    }
}
pub fn plan_builder(fragments: &[crate::Fragment], constants: ConstantPools) -> crate::PlanBuilder {
    let mut builder = crate::PlanBuilder::new(crate::PlanVersionId::try_new([91; 16]).unwrap())
        .with_constant_pools(constants);
    for fragment in fragments {
        builder.add_fragment(fragment.clone()).unwrap();
    }
    builder
}

// Explicit small-fixture source invoice and independent property projection
// ceilings. These are test inputs, not a production default or MEM grant.
pub fn package_admission() -> crate::FragmentPackageAdmission {
    crate::FragmentPackageAdmission {
        plan_limits: crate::PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: crate::PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

pub fn package_admissions(
    plan: &crate::PhysicalPlan,
) -> std::collections::BTreeMap<crate::FragmentId, crate::FragmentPackageAdmission> {
    plan.fragments()
        .keys()
        .map(|id| (*id, package_admission()))
        .collect()
}
