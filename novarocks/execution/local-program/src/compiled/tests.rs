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

//! Validate the private ordinal wire-to-local layout comparison before address matching.
use super::*;
use crate::testkit::CompilationControl as Control;
use crate::testkit::layout::exchange_test_layout;
use arrow_schema::{DataType, Field};
use novarocks_functions::FunctionValueType;
use std::sync::Arc;

#[test]
fn exchange_wire_preserves_ordinal_binding_and_allows_only_root_nullability_widening() {
    let wire_types = [
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Int32, false),
    ];
    let local_types = [
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Int32, true),
    ];
    let wire = exchange_test_layout(&wire_types, &[2, 1], "source");
    let local = exchange_test_layout(&local_types, &[2, 1], "destination");
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    validate_exchange_wire_layout(ProgramNodeId::new(7), &wire, &local, &mut work).unwrap();
    work.finish().unwrap();

    let reversed_types = [
        FunctionValueType::new(DataType::Int32, true),
        FunctionValueType::new(DataType::Int64, true),
    ];
    for (source, destination) in [
        (local.clone(), wire.clone()),
        (
            wire.clone(),
            exchange_test_layout(&local_types[..1], &[2], "missing"),
        ),
        (
            wire.clone(),
            exchange_test_layout(&local_types, &[1, 2], "wrong_slots"),
        ),
        (
            wire,
            exchange_test_layout(&reversed_types, &[2, 1], "wrong_order"),
        ),
    ] {
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        assert_eq!(
            validate_exchange_wire_layout(ProgramNodeId::new(7), &source, &destination, &mut work),
            Err(LocalProgramCompileError::ExchangeInputMismatch(
                ProgramNodeId::new(7)
            ))
        );
    }
}

#[test]
fn exchange_wire_rejects_nested_nullability_nominal_and_width_changes() {
    let nested = |child_nullable| {
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, child_nullable))),
            false,
        )
    };
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        novarocks_scalar_types::ValueLogicalType::Json,
    )
    .unwrap();
    for (source, destination) in [
        (nested(false), nested(true)),
        (json, FunctionValueType::new(DataType::LargeBinary, true)),
        (
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Int64, true),
        ),
    ] {
        let wire = exchange_test_layout(&[source], &[5], "wire");
        let local = exchange_test_layout(&[destination], &[5], "local");
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        assert_eq!(
            validate_exchange_wire_layout(ProgramNodeId::new(7), &wire, &local, &mut work),
            Err(LocalProgramCompileError::ExchangeInputMismatch(
                ProgramNodeId::new(7)
            ))
        );
    }
}
