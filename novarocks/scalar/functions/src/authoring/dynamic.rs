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

//! Argument-dependent results with the original checked schema creator.
use super::{
    Implementation, ProtocolOverload,
    fixed::{constant_source, request_types_with_constants},
    register_overloads,
};
use crate::scalar_construction::{borrow_creator, with_binding_creation};
use crate::{
    FunctionArgument, FunctionArgumentType, FunctionBindingCreationFailure,
    FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionCatalogError, FunctionKind,
    FunctionOverloadId, FunctionPublicSignature, FunctionResultType, FunctionValueType,
    FunctionVisibility, binding_control,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl, ValueLogicalType};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub enum DynamicShape {
    Field { array: bool },
    NamedFields,
    Expected { boolean: bool },
    FirstWithCommonComparison,
}

pub struct DynamicResolver {
    shape: DynamicShape,
    overload: FunctionOverloadId,
}

pub struct DynamicRegistration {
    pub resolver: DynamicResolver,
    pub declaration: FunctionBindingDeclaration,
    pub implementations: Vec<crate::PureImplementationDeclaration>,
}

pub fn registration(
    name: &str,
    visibility: FunctionVisibility,
    signature: &str,
    shape: DynamicShape,
    display: Vec<FunctionPublicSignature>,
    implementation: Implementation,
) -> Result<DynamicRegistration, FunctionCatalogError> {
    let registered = register_overloads(
        name,
        FunctionKind::Scalar,
        visibility,
        [ProtocolOverload {
            variant: shape,
            signature: signature.into(),
            result_pattern: signature.into(),
            display,
            implementation,
            aggregate: None,
        }],
        None,
    )?;
    let (overload, shape) = registered
        .variants
        .into_iter()
        .next()
        .expect("one dynamic signature");
    Ok(DynamicRegistration {
        declaration: registered.declaration,
        resolver: DynamicResolver { overload, shape },
        implementations: registered.implementations,
    })
}
fn dynamic_argument_data_types_with_creation<H>(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<Vec<DataType>, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        cx.array::<DataType>(request.arguments.len())
    })?;
    let mut types = Vec::with_capacity(request.arguments.len());
    for argument in request.arguments {
        work.step()?;
        types.push(match argument {
            FunctionArgument::Value { value_type, .. } => value_type.data_type().clone(),
            FunctionArgument::Lambda { result_type, .. } => result_type.data_type().clone(),
            FunctionArgument::CandidateGroup { .. } => {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
        });
    }
    Ok(types)
}

fn utf8_constant<'a>(
    argument: Option<&'a FunctionArgument>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<&'a str>, FunctionBindingError> {
    let Some(value) = constant_source(argument, work)? else {
        return Ok(None);
    };
    work.flush()?;
    let text = value.utf8_observed(
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        work.control(),
    )?;
    Ok(text)
}

fn struct_field_type(
    data_type: &DataType,
    field_name: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<DataType>, FunctionBindingError> {
    let DataType::Struct(fields) = data_type else {
        return Ok(None);
    };
    let ordinal = super::struct_field_resolution::resolve_struct_field_ordinal_observed(
        fields,
        field_name,
        || work.step().map_err(FunctionBindingError::Control),
    )?
    .ok_or_else(|| {
        FunctionBindingError::InvalidBinding(
            format!("struct field '{field_name}' does not exist").into(),
        )
    })?;
    Ok(Some(fields[ordinal].data_type().clone()))
}

pub fn array_struct_subfield_ordinal(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, FunctionBindingError> {
    let name = utf8_constant(request.arguments.get(1), work)?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.first() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::List(item) = value_type.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::Struct(fields) = item.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    super::struct_field_resolution::resolve_struct_field_ordinal_observed(fields, name, || {
        work.step().map_err(FunctionBindingError::Control)
    })?
    .ok_or_else(|| {
        FunctionBindingError::InvalidBinding(format!("struct field '{name}' does not exist").into())
    })
}

fn list_type_with_construction<E>(
    item: DataType,
    creation: &mut crate::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<DataType, crate::scalar_construction::Failure<E>> {
    Ok(DataType::List(creation.field("item", item, true)?))
}
fn full_list_item_with_creation<H>(
    ty: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    if ty.logical_type() != ValueLogicalType::Physical {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    match ty.data_type() {
        DataType::List(_) => with_binding_creation(creation, work, |cx| cx.child(ty, 0))?
            .ok_or_else(|| FunctionBindingError::NoMatchingOverload.into()),
        DataType::Null => with_binding_creation(creation, work, |cx| {
            cx.value(DataType::Null, true, ValueLogicalType::Physical)
        }),
        _ => Err(FunctionBindingError::NoMatchingOverload.into()),
    }
}

fn dynamic_value<H>(
    ty: DataType,
    nullable: bool,
    domain: ValueLogicalType,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| cx.value(ty, nullable, domain))
}
fn dynamic_nullable<H>(
    ty: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| cx.nullable(ty, nullable))
}
fn dynamic_list<H>(
    item: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        crate::signature::declared_list_with_construction(item, nullable, cx)
    })
}
fn dynamic_struct<H>(
    fields: Vec<(String, FunctionValueType)>,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        crate::signature::declared_struct_with_construction(fields, nullable, cx)
    })
}

fn bind_dynamic_scalar_result_with_creation<H>(
    shape: DynamicShape,
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    if let DynamicShape::Expected { boolean } = shape {
        let result = request.expected_result_type.ok_or_else(|| {
            FunctionBindingError::InvalidBinding(
                "SQL/JSON path requires its original RETURNING constraint".into(),
            )
        })?;
        if request.arguments.is_empty() || boolean && result.data_type() != &DataType::Boolean {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        binding_control::value_type(result, work)?;
        return Ok(result.clone());
    }
    let argument_types =
        dynamic_argument_data_types_with_creation(request, work, borrow_creator(&mut creation))?;
    let result = match shape {
        DynamicShape::Field { array: false } => {
            let Some(field_name) = utf8_constant(request.arguments.get(1), work)? else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            struct_field_type(
                argument_types.first().unwrap_or(&DataType::Null),
                field_name,
                work,
            )?
            .ok_or(FunctionBindingError::NoMatchingOverload)?
        }
        DynamicShape::Field { array: true } => {
            let Some(field_name) = utf8_constant(request.arguments.get(1), work)? else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let Some(DataType::List(item)) = argument_types.first() else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let field_type = struct_field_type(item.data_type(), field_name, work)?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                list_type_with_construction(field_type, cx)
            })?
        }
        DynamicShape::NamedFields => {
            if request.arguments.is_empty() || !request.arguments.len().is_multiple_of(2) {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<Arc<arrow_schema::Field>>(request.arguments.len() / 2)
            })?;
            let mut fields = Vec::with_capacity(request.arguments.len() / 2);
            for pair in request.arguments.as_chunks::<2>().0 {
                work.step()?;
                let Some(field_name) = utf8_constant(pair.first(), work)? else {
                    return Err(FunctionBindingError::NoMatchingOverload.into());
                };
                let FunctionArgument::Value { value_type, .. } = &pair[1] else {
                    return Err(FunctionBindingError::NoMatchingOverload.into());
                };
                fields.push(with_binding_creation(
                    borrow_creator(&mut creation),
                    work,
                    |cx| cx.field(field_name, value_type.data_type().clone(), true),
                )?);
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.arc_slice::<Arc<arrow_schema::Field>>(fields.len())
            })?;
            DataType::Struct(fields.into())
        }
        DynamicShape::Expected { .. } | DynamicShape::FirstWithCommonComparison => {
            unreachable!("result supplied before field binding")
        }
    };
    let nullable = !matches!(shape, DynamicShape::NamedFields);
    let value = |index: usize| -> Result<&FunctionValueType, FunctionBindingError> {
        match request.arguments.get(index) {
            Some(FunctionArgument::Value { value_type, .. }) => Ok(value_type),
            _ => Err(FunctionBindingError::NoMatchingOverload),
        }
    };
    let mut full_result = dynamic_value(
        result,
        nullable,
        ValueLogicalType::Physical,
        work,
        borrow_creator(&mut creation),
    )?;
    match shape {
        DynamicShape::NamedFields => {
            let fields = {
                with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    cx.collected_vec::<(String, FunctionValueType)>(request.arguments.len() / 2)
                })?;
                request
                    .arguments
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| {
                        work.step()?;
                        let name = utf8_constant(pair.first(), work)?
                            .ok_or(FunctionBindingError::NoMatchingOverload)?;
                        let FunctionArgument::Value { value_type, .. } = &pair[1] else {
                            return Err(FunctionBindingError::NoMatchingOverload.into());
                        };
                        with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                            cx.array::<u8>(name.len())
                        })?;
                        Ok((name.to_string(), value_type.clone()))
                    })
                    .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?
            };
            full_result = dynamic_struct(
                fields,
                full_result.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
        }
        DynamicShape::Field { array } => {
            let name = utf8_constant(request.arguments.get(1), work)?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if value(1)?.logical_type() != ValueLogicalType::Physical {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            let source = if name.is_empty() {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            } else if array {
                full_list_item_with_creation(value(0)?, work, borrow_creator(&mut creation))?
            } else {
                value(0)?.clone()
            };
            if source.logical_type() != ValueLogicalType::Physical {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            let DataType::Struct(fields) = source.data_type() else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let ordinal = super::struct_field_resolution::resolve_struct_field_ordinal_observed(
                fields,
                name,
                || work.step().map_err(FunctionBindingError::Control),
            )?
            .ok_or_else(|| {
                FunctionBindingError::InvalidBinding(
                    format!("struct field '{name}' does not exist").into(),
                )
            })?;
            let projected = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.child(&source, ordinal)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if array {
                full_result = dynamic_list(
                    &projected,
                    full_result.nullable(),
                    work,
                    borrow_creator(&mut creation),
                )?;
            } else {
                full_result = projected;
            }
        }
        _ => {}
    }
    full_result = dynamic_nullable(&full_result, nullable, work, borrow_creator(&mut creation))?;
    binding_control::value_type(&full_result, work)?;
    Ok(full_result)
}

impl DynamicResolver {
    fn bind_selection_with_creation<H>(
        &self,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
        mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    ) -> Result<FunctionBindingSelection, FunctionBindingCreationFailure<H>> {
        request_types_with_constants(request, work)?;
        if request.logical_argument_count != request.arguments.len() {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        let overload = &self.overload;
        if matches!(self.shape, DynamicShape::FirstWithCommonComparison) {
            let [
                FunctionArgument::Value {
                    value_type: left, ..
                },
                FunctionArgument::Value {
                    value_type: right, ..
                },
            ] = request.arguments
            else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let common = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.trino_common(left, right)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            let left_comparison = dynamic_nullable(
                &common,
                left.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
            let right = dynamic_nullable(
                &common,
                right.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
            work.flush()?;
            crate::nullif::prepare_equality(&left_comparison, &right, work.control())?;
            let result = dynamic_nullable(left, true, work, borrow_creator(&mut creation))?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<FunctionArgumentType>(2)
            })?;
            let argument_types = with_binding_creation(creation, work, |cx| {
                cx.publish_arguments(vec![
                    FunctionArgumentType::Value(left.clone()),
                    FunctionArgumentType::Value(right),
                ])
            })?;
            return Ok(FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            });
        }
        let result = bind_dynamic_scalar_result_with_creation(
            self.shape,
            request,
            work,
            borrow_creator(&mut creation),
        )?;
        let argument_types = {
            let original = binding_control::argument_types_with_creation(
                request,
                work,
                borrow_creator(&mut creation),
            )?;
            // The original owning iterator cheaply clones each immutable type;
            // only its new Vec and subsequent actual guarded publisher are new.
            // TypedFactIntoIter is ExactSizeIterator, not TrustedLen. The
            // original default Vec collector also requests MIN_NON_ZERO_CAP
            // for small nonempty input. Reuse the sole bounded push upper.
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<FunctionArgumentType>(original.len())
            })?;
            original.into_iter().collect::<Vec<_>>()
        };
        let argument_types = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.publish_arguments(argument_types)
        })?;
        Ok(FunctionBindingSelection {
            overload: overload.clone(),
            argument_types,
            result_type: FunctionResultType::Scalar(result),
            aggregate: None,
        })
    }
    fn resolve_with_creation<H>(
        &self,
        request: FunctionBindingRequest<'_>,
        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            self.bind_selection_with_creation(request, work, creation)
        })
    }
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(selected, request, Some(creation), control)
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            request_types_with_constants(request, work)?;
            if request.logical_argument_count != request.arguments.len() {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            if selected.overload != self.overload {
                return Err(
                    FunctionBindingError::UnknownOverload(selected.overload.clone()).into(),
                );
            }
            work.flush()?;
            let expected =
                self.resolve_with_creation(request, borrow_creator(&mut creation), work.control())?;
            if binding_control::same_selection(selected, &expected, work)? {
                Ok(())
            } else {
                Err(FunctionBindingError::InvalidBinding(
                    "selected dynamic scalar binding differs from its declared overload".into(),
                )
                .into())
            }
        })
    }
}
impl FunctionBindingResolver for DynamicResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolve_with_creation::<std::convert::Infallible>(request, None, control)
            .map_err(FunctionBindingCreationFailure::into_pure)
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::created_scope(control, |work| {
            if overload != &self.overload {
                return Err(FunctionBindingError::UnknownOverload(overload.clone()).into());
            }
            self.bind_selection_with_creation::<std::convert::Infallible>(request, work, None)
        })
        .map_err(FunctionBindingCreationFailure::into_pure)
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.validate_selected_with_creation::<std::convert::Infallible>(
            selected, request, None, control,
        )
        .map_err(FunctionBindingCreationFailure::into_pure)
    }
}

#[cfg(test)]
fn fields_fixture() -> DynamicResolver {
    DynamicResolver {
        shape: DynamicShape::NamedFields,
        overload: FunctionOverloadId::try_new("test.fields/(name,T,...)->row").unwrap(),
    }
}
#[cfg(test)]
mod constant_binding_tests;
#[cfg(test)]
mod scalar_type_recipe_tests;
