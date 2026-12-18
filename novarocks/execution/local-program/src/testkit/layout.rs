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

use crate::{LayoutCompileError, SlotId, StaticLayout, ValueTypeRef};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use novarocks_functions::FunctionValueType;
use novarocks_scalar_types::{CompileControlError, PureCompileControl};
use novarocks_scalar_types::{TypedValueBinding, ValueKind, ValueTypeStorageLifetime};
use std::sync::Arc;
pub fn value(kind: ValueKind, nullable: bool) -> ValueTypeRef {
    ValueTypeRef::try_new(kind, nullable, ValueTypeStorageLifetime::pure()).unwrap()
}

pub fn complete(value: ValueTypeRef, carrier: &DataType) -> TypedValueBinding {
    TypedValueBinding::try_new(
        value,
        novarocks_scalar_types::ValueLayout::try_new(carrier, ValueTypeStorageLifetime::pure())
            .unwrap(),
    )
    .unwrap()
}
// FE fixture declarations are pure. This callback records numerical
// constructor contributions; it is not a BE creator or capacity grant.
pub fn pure_request(
    bytes: &mut usize,
    layout: std::alloc::Layout,
) -> Result<(), LayoutCompileError> {
    *bytes = bytes
        .checked_add(layout.size())
        .ok_or(CompileControlError::ResourceExhausted)?;
    Ok(())
}
pub fn typed_fixture(
    schema: SchemaRef,
    slots: Arc<[SlotId]>,
    facts: Vec<(TypedValueBinding, Option<i32>)>,
    control: &dyn PureCompileControl,
) -> Result<StaticLayout, LayoutCompileError> {
    let mut requested = 0;
    StaticLayout::try_new_typed_for_compile(
        schema,
        slots,
        facts,
        ValueTypeStorageLifetime::pure(),
        |layout| pure_request(&mut requested, layout),
        control,
    )
}

pub fn exchange_test_layout(
    types: &[FunctionValueType],
    slots: &[u32],
    name: &str,
) -> StaticLayout {
    let fields = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            Field::new(
                format!("{name}_{ordinal}"),
                ty.data_type().clone(),
                ty.nullable(),
            )
        })
        .collect::<Vec<_>>();
    StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(fields)),
        slots
            .iter()
            .copied()
            .map(SlotId::new)
            .collect::<Vec<_>>()
            .into(),
        types
            .iter()
            .map(|ty| (ty.typed_binding().clone(), None))
            .collect(),
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &super::CompilationControl::default(),
    )
    .unwrap()
}
