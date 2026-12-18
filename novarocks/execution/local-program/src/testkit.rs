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

//! Shared checked inputs for the graph and storage tests. Tests supply the
//! catalogue and constant pools from their own development dependencies.

pub mod layout;
pub mod program;
pub mod relational;
pub mod typed_channels;
pub mod values;

use novarocks_functions::{ConstantPolicy, ConstantValue};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
};
use std::sync::Arc;
pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn boolean(value: bool) -> ConstantValue {
    let ty = FunctionValueType::new(arrow_schema::DataType::Boolean, false);
    ConstantValue::from_boolean(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}

pub fn integer(value: i64) -> ConstantValue {
    let ty = FunctionValueType::new(arrow_schema::DataType::Int64, false);
    ConstantValue::from_i64(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}

pub fn policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 1_000_000,
        max_array_nodes: 4096,
        max_logical_elements: 16_000_000,
        max_retained_buffer_bytes: 64 * 1024 * 1024,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 64,
        max_metadata_bytes: 1024 * 1024,
        max_library_validation_work: 1024 * 1024 * 1024,
        max_library_validation_bytes: 64 * 1024 * 1024,
    }
}

pub fn integer_typed(value: i64, ty: FunctionValueType) -> ConstantValue {
    ConstantValue::from_i64(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}

/// A real checked scalar unit used by fragment fixtures. Inputs carry explicit
/// complete value facts; no function claim or runtime binding is synthesized.
pub fn read_unit(
    layout: &crate::StaticLayout,
    ordinal_types: &[FunctionValueType],
    values: &[(novarocks_expression_types::ValueId, FunctionValueType)],
    roots: &[(usize, novarocks_scalar_types::EvaluationDemand)],
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    environment: novarocks_expression::EvaluationEnvironment<'_>,
) -> Arc<novarocks_expression::CompiledExprSet> {
    use novarocks_expression::*;
    use novarocks_expression_types::*;
    use novarocks_scalar_types::*;
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::LowerProgram).unwrap();
    let mut builder = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: MAX_CONTROL_DEPTH,
    });
    let mut definitions = std::collections::BTreeMap::new();
    for (definition, demand) in roots {
        let id = *definitions.entry(*definition).or_insert_with(|| {
            let (value, ty) = &values[*definition];
            builder
                .add(None, ty.clone(), ExprKind::input(*value))
                .unwrap()
        });
        builder.root(id, *demand, RootScope::Port(0)).unwrap();
    }
    let unit = builder
        .seal(
            vec![ExprPort {
                values: values.to_vec().into_boxed_slice(),
            }],
            &mut work,
        )
        .unwrap()
        .finish(std::collections::BTreeMap::new(), &mut work)
        .unwrap();
    let scope = ScopeLayout::try_new(
        layout.schema().clone(),
        Arc::from(ordinal_types),
        values
            .iter()
            .enumerate()
            .map(|(ordinal, (id, ty))| ScopeColumn {
                value: *id,
                ordinal: ordinal as u32,
                ty: ty.clone(),
            })
            .collect(),
        ValueTypeStorageLifetime::pure(),
        &mut work,
    )
    .unwrap();
    compile_expr_set_pure(
        &unit,
        environment,
        ScopeLayouts {
            ports: &[scope],
            all_ports: None,
        },
        novarocks_functions::ConstantValidation::bounded(policy()),
        catalog,
        &mut work,
    )
    .unwrap()
}

pub fn constant_unit(
    values: &[ConstantValue],
    roots: &[(usize, novarocks_scalar_types::EvaluationDemand)],
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    environment: novarocks_expression::EvaluationEnvironment<'_>,
) -> Arc<novarocks_expression::CompiledExprSet> {
    use novarocks_expression::*;
    use novarocks_expression_types::*;
    use novarocks_scalar_types::*;
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::LowerProgram).unwrap();
    let mut builder = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: MAX_CONTROL_DEPTH,
    });
    let mut pools = environment.constants.clone();
    let mut definitions = Vec::new();
    for value in values {
        let reference = novarocks_expression::testkit::register_constant(&mut pools, value);
        definitions.push(
            builder
                .add(
                    None,
                    value.value_type().clone(),
                    ExprKind::Constant(reference),
                )
                .unwrap(),
        );
    }
    for (definition, demand) in roots {
        builder
            .root(definitions[*definition], *demand, RootScope::AllPorts)
            .unwrap();
    }
    let unit = builder
        .seal(vec![], &mut work)
        .unwrap()
        .finish(std::collections::BTreeMap::new(), &mut work)
        .unwrap();
    compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &pools,
            parameters: environment.parameters,
        },
        ScopeLayouts {
            ports: &[],
            all_ports: None,
        },
        novarocks_functions::ConstantValidation::bounded(policy()),
        catalog,
        &mut work,
    )
    .unwrap()
}

pub fn root(unit: usize, root: u32) -> crate::ProgramRootRef {
    crate::ProgramRootRef::new(
        crate::ProgramUnitId::new(unit),
        novarocks_expression_types::RootOrdinal::new(root),
    )
}

pub fn rng_catalogue(
    bundle: &dyn novarocks_functions::FunctionBundleContributor,
) -> novarocks_functions::PureEngineFunctionCatalog {
    let metadata = novarocks_functions::testkit::bundle_metadata(&[bundle]);
    novarocks_functions::testkit::scalar_subset(&metadata, &["rand"])
}

#[derive(Default)]
pub struct OriginalControl {
    pub trace: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
    pub stop: Option<(usize, CompileControlError)>,
}

impl PureCompileControl for OriginalControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        let index = trace.len();
        trace.push((phase, units));
        if let Some((at, cause)) = self.stop.clone()
            && at == index
        {
            return Err(cause);
        }
        Ok(())
    }
}

pub fn causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}

#[derive(Default)]
pub struct CompilationControl {
    pub stop: Option<(usize, CompileControlError)>,
    pub trace: std::sync::Mutex<Vec<u32>>,
}

impl PureCompileControl for CompilationControl {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let index = trace.len();
        trace.push(units);
        match self.stop.clone() {
            Some((at, cause)) if at == index => Err(cause),
            _ => Ok(()),
        }
    }
}

fn int32_typed(value: i32, ty: FunctionValueType) -> ConstantValue {
    ConstantValue::from_i32(
        Arc::new(ty.try_to_field("fixture").unwrap()),
        ty,
        value,
        policy(),
        CompilePhase::LowerProgram,
        &Control,
    )
    .unwrap()
}
