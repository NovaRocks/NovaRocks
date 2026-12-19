// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Inspect published root definitions and individual use sites.

use novarocks_expression::{CompiledExprSet, CompiledRoot, StaticExprKind};
pub(super) use novarocks_local_compiler::testkit::units::PureUnitFixture;
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use novarocks_scalar_types::FunctionArgumentType;

pub(super) fn compiled_root(
    program: &LocalProgram,
    reference: ProgramRootRef,
) -> (&CompiledExprSet, CompiledRoot) {
    let unit = program.unit(reference.unit).expect("actual program unit");
    (
        unit,
        *unit.root(reference.root).expect("actual root ordinal"),
    )
}
pub(super) fn kind(program: &LocalProgram, reference: ProgramRootRef) -> &StaticExprKind {
    let (unit, root) = compiled_root(program, reference);
    unit.definitions().node(root.definition).unwrap().kind()
}
pub(super) fn root_type(
    program: &LocalProgram,
    reference: ProgramRootRef,
) -> &FunctionArgumentType {
    let (unit, root) = compiled_root(program, reference);
    &unit.types()[root.definition.index()]
}
pub(super) fn input_ordinal(program: &LocalProgram, reference: ProgramRootRef) -> u32 {
    let (unit, root) = compiled_root(program, reference);
    assert!(matches!(kind(program, reference), StaticExprKind::Input));
    unit.input(root.use_id)
        .expect("actual per-use input binding")
        .ordinal
}
pub(super) fn root_definition(
    program: &novarocks_local_program::LocalProgram,
    reference: ProgramRootRef,
) -> novarocks_expression::CompiledExprId {
    program
        .unit(reference.unit)
        .unwrap()
        .root(reference.root)
        .unwrap()
        .definition
}
pub(super) fn root_use(
    program: &novarocks_local_program::LocalProgram,
    reference: ProgramRootRef,
) -> novarocks_scalar_types::ExpressionUseId {
    program
        .unit(reference.unit)
        .unwrap()
        .root(reference.root)
        .unwrap()
        .use_id
}
