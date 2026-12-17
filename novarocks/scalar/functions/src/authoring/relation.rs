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

//! Exact structural relations have no coercion or competing candidate.
//! Only binding can observe the original ordinal or constant witnesses.

use super::{CompileCheckpoints, DataType};
use crate::FunctionBindingError::NoMatchingOverload as Mismatch;
use crate::{
    FunctionArgument, FunctionBindingCreationFailure, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingSelection, FunctionValueType, ValueLogicalType, binding_control,
    scalar_construction::{borrow_creator, with_binding_creation},
};
use novarocks_scalar_types::ValueSchemaCreationScope;

/// A single exact value relation. The framework fixes all original argument
/// types and the overload key. Maintenance cannot select another overload.
pub enum ValueRelation {
    Row,
    RowField,
    MapEntries,
    Maintenance {
        canonical: &'static str,
        result: MaintenanceResult,
        check_witness: Option<WitnessCheck>,
    },
}

pub type MaintenanceResult = fn(
    &[FunctionValueType],
    &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError>;
pub type WitnessCheck =
    fn(FunctionBindingRequest<'_>, &mut CompileCheckpoints<'_>) -> Result<(), FunctionBindingError>;

impl ValueRelation {
    pub(super) fn canonical(&self) -> &'static str {
        match self {
            Self::Row => "(fields...)->row(fields)",
            Self::RowField => "(row(fields),constant(i32))->field(fields,i32)",
            Self::MapEntries => "(map<K,V>)->list<row<K,V>>",
            Self::Maintenance { canonical, .. } => canonical,
        }
    }

    pub(super) fn result<H>(
        &self,
        values: &[FunctionValueType],
        expected: Option<&FunctionValueType>,
        request: Option<FunctionBindingRequest<'_>>,
        work: &mut CompileCheckpoints<'_>,
        mut creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
    ) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
        let result = match self {
            Self::Row => {
                let row = expected.ok_or_else(|| {
                    FunctionBindingError::InvalidBinding(
                        "ROW constructor requires its declared result".into(),
                    )
                })?;
                let DataType::Struct(fields) = row.data_type() else {
                    return Err(Mismatch.into());
                };
                if row.nullable() || fields.len() != values.len() {
                    return Err(Mismatch.into());
                }
                binding_control::value_type(row, work)?;
                for (i, value) in values.iter().enumerate() {
                    work.step()?;
                    let field = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                        cx.child(row, i)
                    })?
                    .ok_or(Mismatch)?;
                    if !binding_control::exact_type(&field, value, work)? {
                        return Err(FunctionBindingError::InvalidBinding(
                            "ROW field declaration differs from its value input".into(),
                        )
                        .into());
                    }
                }
                row.clone()
            }
            Self::RowField => {
                let [row, index] = values else {
                    return Err(Mismatch.into());
                };
                let DataType::Struct(fields) = row.data_type() else {
                    return Err(Mismatch.into());
                };
                if index.data_type() != &DataType::Int32
                    || index.nullable()
                    || index.logical_type() != ValueLogicalType::Physical
                {
                    return Err(Mismatch.into());
                }
                let range = if let Some(req) = request {
                    let ordinal = row_field_ordinal(req, work)?;
                    ordinal..ordinal + 1
                } else {
                    0..fields.len()
                };
                for i in range {
                    work.step()?;
                    let child = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                        cx.child(row, i)
                    })?
                    .ok_or(Mismatch)?;
                    let field = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                        cx.nullable(&child, row.nullable() || child.nullable())
                    })?;
                    if let Some(ty) = expected
                        && !binding_control::exact_type(ty, &field, work)?
                    {
                        continue;
                    }
                    return Ok(field);
                }
                return Err(Mismatch.into());
            }
            Self::MapEntries => {
                let [map] = values else {
                    return Err(Mismatch.into());
                };
                let (key, value) =
                    full_map_items_with_creation(map, work, borrow_creator(&mut creation))?;
                with_binding_creation(creation, work, |cx| {
                    cx.array::<(String, FunctionValueType)>(2)?;
                    let entries = crate::signature::declared_struct_fields_with_construction(
                        vec![(String::new(), key), (String::new(), value)],
                        false,
                        true,
                        cx,
                    )?;
                    crate::signature::declared_list_exact_with_construction(&entries, true, cx)
                })?
            }
            Self::Maintenance {
                result,
                check_witness,
                ..
            } => {
                let result = result(values, work)?;
                if let (Some(check), Some(req)) = (check_witness, request) {
                    check(req, work)?;
                }
                result
            }
        };
        if let Some(ty) = expected
            && !binding_control::exact_type(ty, &result, work)?
        {
            return Err(Mismatch.into());
        }
        Ok(result)
    }

    pub(super) fn select(
        &self,
        key: &crate::FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let arguments = super::registration::request_arguments(request, work)?;
        let values = arguments.iter().cloned().collect::<Vec<_>>();
        let result = self
            .result::<std::convert::Infallible>(
                &values,
                arguments.expected(),
                Some(request),
                work,
                None,
            )
            .map_err(FunctionBindingCreationFailure::into_pure)?;
        Ok(FunctionBindingSelection {
            overload: key.clone(),
            argument_types: binding_control::argument_types(request, work)?,
            result_type: crate::FunctionResultType::Scalar(result),
            aggregate: None,
        })
    }
}
pub(crate) fn constant_source<'a>(
    argument: Option<&'a FunctionArgument>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<&'a crate::ConstantValue>, FunctionBindingError> {
    match argument {
        Some(FunctionArgument::Value {
            value_type,
            constant: Some(value),
        }) => {
            if !binding_control::exact_type(value_type, value.value_type(), work)? {
                return Err(FunctionBindingError::InvalidBinding(
                    "constant source type differs from its argument type".into(),
                ));
            }
            Ok(Some(value))
        }
        _ => Ok(None),
    }
}

pub(crate) fn full_map_items_with_creation<H>(
    ty: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<(FunctionValueType, FunctionValueType), FunctionBindingCreationFailure<H>> {
    if ty.logical_type() != ValueLogicalType::Physical {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    let DataType::Map(entries, _) = ty.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    };
    if fields.len() != 2 {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    let key = with_binding_creation(borrow_creator(&mut creation), work, |cx| cx.child(ty, 0))?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    let value = with_binding_creation(borrow_creator(&mut creation), work, |cx| cx.child(ty, 1))?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    Ok((key, value))
}

pub fn row_field_ordinal(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, FunctionBindingError> {
    let [
        FunctionArgument::Value {
            value_type: row, ..
        },
        FunctionArgument::Value {
            value_type: index, ..
        },
    ] = request.arguments
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::Struct(fields) = row.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    if index.data_type() != &DataType::Int32
        || index.nullable()
        || index.logical_type() != ValueLogicalType::Physical
    {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    let index = constant_source(request.arguments.get(1), work)?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    work.flush()?;
    index
        .signed_integer_observed(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            work.control(),
        )?
        .and_then(|index| usize::try_from(index).ok())
        .filter(|&index| index < fields.len())
        .ok_or_else(|| {
            FunctionBindingError::InvalidBinding("invalid frozen ROW field ordinal".into())
        })
}
