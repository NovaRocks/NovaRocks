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

#[derive(Clone, Copy)]
pub enum DynamicShape {
    Field { array: bool },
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

fn field_ordinal(
    data_type: &DataType,
    name: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, FunctionBindingError> {
    let DataType::Struct(fields) = data_type else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    super::struct_field_resolution::resolve_struct_field_ordinal_observed(fields, name, || {
        work.step().map_err(FunctionBindingError::Control)
    })?
    .ok_or_else(|| {
        FunctionBindingError::InvalidBinding(format!("struct field '{name}' does not exist").into())
    })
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
    field_ordinal(item.data_type(), name, work)
}

fn dynamic_nullable<H>(
    ty: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| cx.nullable(ty, nullable))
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
        // An absent item and the NULL behaviors both deliver NULL.
        if !result.nullable() {
            return Err(FunctionBindingError::InvalidBinding(
                "SQL/JSON path result cannot be declared non-NULL".into(),
            )
            .into());
        }
        binding_control::value_type(result, work)?;
        return Ok(result.clone());
    }
    let DynamicShape::Field { array } = shape else {
        unreachable!("comparison result supplied before field binding")
    };
    let [
        FunctionArgument::Value {
            value_type: input, ..
        },
        field @ FunctionArgument::Value {
            value_type: field_type,
            ..
        },
        rest @ ..,
    ] = request.arguments
    else {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    };
    for argument in rest {
        work.step()?;
        if matches!(argument, FunctionArgument::CandidateGroup { .. }) {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
    }
    let name = utf8_constant(Some(field), work)?.ok_or(FunctionBindingError::NoMatchingOverload)?;
    let row_type = if array {
        let DataType::List(item) = input.data_type() else {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        };
        item.data_type()
    } else {
        input.data_type()
    };
    let ordinal = field_ordinal(row_type, name, work)?;
    if name.is_empty()
        || input.logical_type() != ValueLogicalType::Physical
        || field_type.logical_type() != ValueLogicalType::Physical
    {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    // Select the declared child so nominal types survive the projection.
    let full_result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
        let row = if array {
            let Some(item) = cx.child(input, 0)? else {
                return Ok(None);
            };
            item
        } else {
            input.clone()
        };
        if row.logical_type() != ValueLogicalType::Physical {
            return Ok(None);
        }
        cx.child(&row, ordinal)
    })?
    .ok_or(FunctionBindingError::NoMatchingOverload)?;
    let full_result = if array {
        with_binding_creation(creation, work, |cx| {
            crate::signature::declared_list_with_construction(&full_result, true, cx)
        })?
    } else {
        dynamic_nullable(&full_result, true, work, creation)?
    };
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
fn field_fixture(array: bool) -> DynamicResolver {
    DynamicResolver {
        shape: DynamicShape::Field { array },
        overload: FunctionOverloadId::try_new("test.field/(T,varchar)->U").unwrap(),
    }
}
#[cfg(test)]
mod constant_binding_tests;
#[cfg(test)]
mod scalar_type_recipe_tests;
