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

//! Each input contributes an ordered, contiguous slice of the relation schema.
//! The contributor selects the parent and width of the projection. All type
//! construction and publication stay in the original caller's scope.
use super::fixed::request_types_with_constants;
use crate::{
    FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionOverloadId, FunctionResultType,
    FunctionValueType, binding_control,
    scalar_construction::{borrow_creator, with_binding_creation},
};
use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl};

/// Project the immediate children of an argument or of one of its children.
/// The second form expands a list of rows without flattening deeper fields.
pub struct ProjectedColumns {
    pub parent: Option<usize>,
    pub width: usize,
    pub nullable: bool,
}
pub struct TableProjection {
    pub overload: FunctionOverloadId,
    pub project: fn(&FunctionValueType) -> Result<ProjectedColumns, FunctionBindingError>,
}
impl TableProjection {
    fn bind_with_creation<H>(
        &self,
        request: FunctionBindingRequest<'_>,

        mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, crate::FunctionBindingCreationFailure<H>> {
        if request.logical_argument_count != request.arguments.len() || request.arguments.is_empty()
        {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        // Count before allocating. The projection describes only data fields,
        // so the caller can append an ordinality slot without changing the call.
        let project = |argument: &FunctionArgument| {
            let FunctionArgument::Value { value_type, .. } = argument else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            (self.project)(value_type)
        };
        let mut width = 0usize;
        for argument in request.arguments {
            work.step()?;
            width = width
                .checked_add(project(argument)?.width)
                .ok_or(novarocks_scalar_types::CompileControlError::ResourceExhausted)?;
        }
        with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.array::<FunctionArgumentType>(request.arguments.len())
        })?;
        let mut argument_types = Vec::with_capacity(request.arguments.len());
        with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.array::<FunctionValueType>(width)
        })?;
        let mut result_columns = Vec::with_capacity(width);
        for argument in request.arguments {
            work.step()?;
            let FunctionArgument::Value { value_type, .. } = argument else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            argument_types.push(FunctionArgumentType::Value(value_type.clone()));
            let projection = (self.project)(value_type)?;
            let parent = if let Some(index) = projection.parent {
                with_binding_creation(borrow_creator(&mut creation), work, |c| {
                    c.child(value_type, index)
                })?
                .ok_or(FunctionBindingError::NoMatchingOverload)?
            } else {
                value_type.clone()
            };
            for child in 0..projection.width {
                work.step()?;
                let mut result = with_binding_creation(borrow_creator(&mut creation), work, |c| {
                    c.child(&parent, child)
                })?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
                result = with_binding_creation(borrow_creator(&mut creation), work, |c| {
                    c.nullable(&result, projection.nullable)
                })?;
                result_columns.push(result);
            }
        }
        let overload = self.overload.clone_observed(|| work.step())?;
        let argument_types = with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.publish_arguments(argument_types)
        })?;
        let result_columns = with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.publish_facts(result_columns)
        })?;
        Ok(FunctionBindingSelection {
            overload,
            argument_types,
            result_type: FunctionResultType::Relation(result_columns),
            aggregate: None,
        })
    }

    fn selection_at_overload_with_creation<H>(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,

        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, crate::FunctionBindingCreationFailure<H>> {
        request_types_with_constants(request, work)?;
        if overload != &self.overload {
            return Err(FunctionBindingError::UnknownOverload(overload.clone()).into());
        }
        self.bind_with_creation(request, creation, work)
    }
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,

        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(selected, request, Some(creation), control)
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,

        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            let expected = self.selection_at_overload_with_creation(
                &selected.overload,
                request,
                creation,
                work,
            )?;
            if binding_control::same_selection(selected, &expected, work)? {
                Ok(())
            } else {
                Err(FunctionBindingError::InvalidBinding(
                    "selected table binding differs from its declared overload".into(),
                )
                .into())
            }
        })
    }
}

impl FunctionBindingResolver for TableProjection {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            request_types_with_constants(request, work)?;
            self.bind_with_creation::<std::convert::Infallible>(request, None, work)
                .map_err(crate::FunctionBindingCreationFailure::into_pure)
        })
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            self.selection_at_overload_with_creation::<std::convert::Infallible>(
                overload, request, None, work,
            )
            .map_err(crate::FunctionBindingCreationFailure::into_pure)
        })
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
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
    }
}
