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

use super::{
    PathAuthorError, PathEvaluationError, PathItem, PathOperation, PathRow,
    datetime::PreparedDatetimeTemplate,
    operations::{PreparedPathOperations, resolve_path_operation},
    regex::{JsonRegexCompileError, PreparedJsonRegex},
    sequence::evaluate_path_retaining,
};
use crate::AggregateStateAllocator;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::json_value::JsonWork;
use crate::temporal_cast::Facts;
use allocator_api2::vec::Vec as HostVec;
use arrow_schema::DataType;
use novarocks_constant_types::ConstantValue;
use novarocks_function_types::json_path::*;
use novarocks_scalar_types::{
    CharacterKind, CharacterType, CompileCheckpoints, FunctionValueType, StatementStartUtc,
    TimeZoneKey, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

pub struct PreparedJsonPath<C = ConstantValue> {
    path: JsonPathCall<C>,
    literals: HostVec<(JsonPathNodeId, ConstantValue), HostAggregateAllocator>,
    regex: HostVec<(JsonPathNodeId, PreparedJsonRegex), HostAggregateAllocator>,
    datetimes: HostVec<(JsonPathNodeId, PreparedDatetimeTemplate), HostAggregateAllocator>,
    time: Facts,
    children: HostVec<PreparedJsonPath<C>, HostAggregateAllocator>,
}

impl<C> std::fmt::Debug for PreparedJsonPath<C> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PreparedJsonPath")
            .field("nodes", &self.path.parts().nodes.len())
            .field("regexes", &self.regex.len())
            .field("datetime_templates", &self.datetimes.len())
            .finish()
    }
}

type ResolveLiteral<'a, C, E> =
    dyn FnMut(&C, &FunctionValueType, &mut CompileCheckpoints<'_>) -> Result<ConstantValue, E> + 'a;

impl PreparedJsonPath<ConstantValue> {
    pub fn prepare(
        path: JsonPathCall,
        start: Option<StatementStartUtc>,
        zone: Option<TimeZoneKey>,
        allocator: Arc<dyn AggregateStateAllocator>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, PathAuthorError> {
        Self::prepare_with_literals(path, start, zone, allocator, work, |value, _, _| {
            Ok(value.clone())
        })
    }
}

impl<C> PreparedJsonPath<C> {
    pub fn prepare_with_literals<E: From<PathAuthorError>>(
        path: JsonPathCall<C>,
        start: Option<StatementStartUtc>,
        zone: Option<TimeZoneKey>,
        allocator: Arc<dyn AggregateStateAllocator>,
        work: &mut CompileCheckpoints<'_>,
        mut resolve_literal: impl FnMut(
            &C,
            &FunctionValueType,
            &mut CompileCheckpoints<'_>,
        ) -> Result<ConstantValue, E>,
    ) -> Result<Self, E> {
        let time = Facts {
            start,
            zone,
            locale: None,
        };
        Self::prepare_path(path, time, allocator, work, &mut resolve_literal)
    }

    fn prepare_path<E: From<PathAuthorError>>(
        path: JsonPathCall<C>,
        time: Facts,
        allocator: Arc<dyn AggregateStateAllocator>,
        work: &mut CompileCheckpoints<'_>,
        resolve_literal: &mut ResolveLiteral<'_, C, E>,
    ) -> Result<Self, E> {
        validate_dispatch(&path, &allocator, work)?;
        let host = create_allocator(Arc::clone(&allocator))?;
        let mut literals = HostVec::new_in(host.clone());
        let mut regex = HostVec::new_in(host.clone());
        let mut datetimes = HostVec::new_in(host.clone());
        for (index, node) in path.parts().nodes.iter().enumerate() {
            work.step().map_err(PathAuthorError::Control)?;
            match &node.step {
                JsonPathStep::Literal { value, value_type } => {
                    let original = resolve_literal(value, value_type, work)?;
                    if !original
                        .value_type()
                        .exactly_equals_observed(value_type, || {
                            work.step().map_err(PathAuthorError::Control)
                        })?
                    {
                        return Err(invalid_recipe().into());
                    }
                    reserve_one(&mut literals, &host, work)?;
                    literals.push((JsonPathNodeId::new(index as u32), original));
                }
                JsonPathStep::LikeRegex { pattern, flags, .. } => {
                    let id = JsonPathNodeId::new(index as u32);
                    reserve_one(&mut regex, &host, work)?;
                    let program =
                        PreparedJsonRegex::compile(pattern, *flags, work, Arc::clone(&allocator))
                            .map_err(map_regex_error)?;
                    regex.push((id, program));
                }
                JsonPathStep::Method {
                    method:
                        JsonPathMethod::Datetime {
                            template: Some(source),
                            ..
                        },
                    ..
                } => {
                    let id = JsonPathNodeId::new(index as u32);
                    reserve_one(&mut datetimes, &host, work)?;
                    let template =
                        PreparedDatetimeTemplate::compile(source, work, Arc::clone(&allocator))?;
                    datetimes.push((id, template));
                }
                _ => {}
            }
        }
        let mut children = HostVec::new_in(host.clone());
        for child in &path.parts().children {
            let child = Self::prepare_path(
                child.clone(),
                time,
                Arc::clone(&allocator),
                work,
                resolve_literal,
            )?;
            reserve_one(&mut children, &host, work)?;
            children.push(child);
        }
        work.flush().map_err(PathAuthorError::Control)?;
        Ok(Self {
            path,
            literals,
            regex,
            datetimes,
            time,
            children,
        })
    }

    pub fn path(&self) -> &JsonPathCall<C> {
        &self.path
    }

    pub(super) fn children(&self) -> &[Self] {
        &self.children
    }

    pub fn convert_value<W: crate::json_value::JsonScalarWork>(
        &self,
        item: &PathItem<'_>,
        control: &dyn crate::KernelEvaluationControl,
        work: &mut W,
    ) -> Result<super::PathScalarResult<W::Reservation>, super::PathOutputError> {
        super::scalar_result::convert_path_value(
            item,
            &self.path.parts().result_type,
            self.time,
            control,
            work,
        )
    }

    pub fn evaluate<'a, W: JsonWork>(
        &'a self,
        inputs: &[Option<PathItem<'a>>],
        work: &mut W,
    ) -> Result<PathRow<'a, W::Reservation>, PathEvaluationError<'a>> {
        let operations = PreparedPathOperations::new(
            &self.path,
            &self.literals,
            &self.regex,
            &self.datetimes,
            self.time,
        );
        let retain = match self.path.parts().policy {
            JsonPathPolicy::Exists { .. } => 1,
            JsonPathPolicy::Value { .. }
            | JsonPathPolicy::Query {
                wrapper: JsonPathWrapper::None,
                ..
            } => 2,
            JsonPathPolicy::Query { .. } | JsonPathPolicy::Items { .. } => usize::MAX,
        };
        evaluate_path_retaining(&self.path, &operations, inputs, retain, work)
    }
}

pub fn validate_path_regex(
    pattern: &str,
    flags: JsonPathRegexFlags,
    allocator: Arc<dyn AggregateStateAllocator>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), PathAuthorError> {
    PreparedJsonRegex::compile(pattern, flags, work, allocator)
        .map(drop)
        .map_err(map_regex_error)
}

fn map_regex_error(error: JsonRegexCompileError) -> PathAuthorError {
    match error {
        JsonRegexCompileError::Invalid(message) => PathAuthorError::Invalid(message.into()),
        JsonRegexCompileError::Control(error) => PathAuthorError::Control(error),
        JsonRegexCompileError::Host(error) => PathAuthorError::Host(error),
    }
}

fn reserve_one<T>(
    vector: &mut HostVec<T, HostAggregateAllocator>,
    allocator: &HostAggregateAllocator,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), PathAuthorError> {
    work.flush().map_err(PathAuthorError::Control)?;
    vector
        .try_reserve(1)
        .map_err(|_| PathAuthorError::Host(allocator.take_failure()))
}

pub fn validate_dispatch<C>(
    path: &JsonPathCall<C>,
    allocator: &Arc<dyn AggregateStateAllocator>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), PathAuthorError> {
    let parts = path.parts();
    for input in parts.inputs.iter() {
        work.step().map_err(PathAuthorError::Control)?;
        let ty = &input.value_type;
        let valid = ty.data_type() == &DataType::Null
            || match input.format {
                JsonPathInputFormat::JsonValue => ty.logical_type() == ValueLogicalType::Json,
                JsonPathInputFormat::Text => matches!(
                    ty.value_type().kind(),
                    ValueKind::String | ValueKind::BoundedCharacter(_)
                ),
                JsonPathInputFormat::Binary(_) => ty.value_type().kind() == &ValueKind::Binary,
                JsonPathInputFormat::SqlValue => super::supports_path_scalar_type(ty),
            };
        if !valid {
            return Err(PathAuthorError::Invalid(
                "SQL/JSON path input format differs from its declared type".into(),
            ));
        }
    }
    let result = &parts.result_type;
    let valid = match parts.policy {
        JsonPathPolicy::Exists { .. } => result.data_type() == &DataType::Boolean,
        JsonPathPolicy::Value { .. } => super::supports_path_scalar_type(result),
        JsonPathPolicy::Query { output, .. } => match output {
            JsonPathOutput::JsonValue => result.logical_type() == ValueLogicalType::Json,
            JsonPathOutput::Text { .. } => result.value_type().kind() == &ValueKind::String,
            JsonPathOutput::Binary { .. } => result.value_type().kind() == &ValueKind::Binary,
        },
        JsonPathPolicy::Items { .. } => {
            let expected = super::path_items_type(&parts.policy, &parts.children)?;
            expected
                .exactly_equals_observed(result, || work.step().map_err(PathAuthorError::Control))?
        }
    };
    if !valid {
        return Err(PathAuthorError::Invalid(
            "SQL/JSON path result policy differs from its declared type".into(),
        ));
    }
    let host = create_allocator(Arc::clone(allocator))?;
    let mut types = HostVec::new_in(host.clone());
    for node in parts.nodes.iter() {
        work.step().map_err(PathAuthorError::Control)?;
        let child = |id: JsonPathNodeId| types.get(id.get() as usize).and_then(Option::as_ref);
        let actual = match &node.step {
            JsonPathStep::Literal { value_type, .. } => Some(value_type.clone()),
            JsonPathStep::Last => Some(FunctionValueType::new(DataType::Int32, false)),
            JsonPathStep::Parameter(slot) => {
                let input = &parts.inputs[*slot as usize];
                (input.format == JsonPathInputFormat::SqlValue
                    && input.value_type.data_type() != &DataType::Null)
                    .then(|| input.value_type.clone())
            }
            JsonPathStep::Unary {
                operand,
                op,
                dispatch,
            } => verify_operation(
                PathOperation::Unary(*op),
                &[child(*operand)],
                None,
                dispatch,
                work,
            )?,
            JsonPathStep::Binary {
                left,
                right,
                op,
                dispatch,
            } => verify_operation(
                PathOperation::Binary(*op),
                &[child(*left), child(*right)],
                None,
                dispatch,
                work,
            )?,
            JsonPathStep::Comparison {
                left,
                right,
                op,
                dispatch,
            } => verify_operation(
                PathOperation::Compare(*op),
                &[child(*left), child(*right)],
                None,
                dispatch,
                work,
            )?,
            JsonPathStep::Method { base, method } => match method {
                JsonPathMethod::Type => Some(type_method_result()),
                JsonPathMethod::Size => Some(FunctionValueType::new(DataType::Int32, false)),
                JsonPathMethod::Double(recipe) => {
                    verify_operation(PathOperation::Double, &[child(*base)], None, recipe, work)?
                }
                JsonPathMethod::Ceiling(recipe) => {
                    verify_operation(PathOperation::Ceiling, &[child(*base)], None, recipe, work)?
                }
                JsonPathMethod::Floor(recipe) => {
                    verify_operation(PathOperation::Floor, &[child(*base)], None, recipe, work)?
                }
                JsonPathMethod::Abs(recipe) => {
                    verify_operation(PathOperation::Abs, &[child(*base)], None, recipe, work)?
                }
                JsonPathMethod::Datetime { template, dispatch } => verify_operation(
                    PathOperation::Datetime(template.as_deref()),
                    &[child(*base)],
                    None,
                    dispatch,
                    work,
                )?,
                JsonPathMethod::KeyValue => None,
            },
            JsonPathStep::Filter { base, .. } => child(*base).cloned(),
            _ => None,
        };
        reserve_one(&mut types, &host, work)?;
        types.push(actual);
    }
    if let JsonPathPolicy::Value { conversion, .. } = &parts.policy {
        verify_operation(
            PathOperation::ValueConversion,
            &[types.last().and_then(Option::as_ref)],
            Some(result),
            conversion,
            work,
        )?;
    }
    work.flush().map_err(PathAuthorError::Control)?;
    Ok(())
}

fn create_allocator(
    host: Arc<dyn AggregateStateAllocator>,
) -> Result<HostAggregateAllocator, PathAuthorError> {
    let allocator = if host.opaque_allocation_host().is_some() {
        HostAggregateAllocator::try_new_with_journal(host)
    } else {
        HostAggregateAllocator::try_new(host)
    };
    allocator.map_err(PathAuthorError::Host)
}

fn verify_operation(
    operation: PathOperation<'_>,
    arguments: &[Option<&FunctionValueType>],
    target: Option<&FunctionValueType>,
    supplied: &JsonPathDispatch,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<FunctionValueType>, PathAuthorError> {
    let expected = resolve_path_operation(operation, arguments, target, work)?;
    if &expected.dispatch != supplied {
        return Err(invalid_recipe());
    }
    Ok(expected.value_type)
}

fn type_method_result() -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let kind = ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 27).unwrap());
    let value = ValueTypeRef::try_new(kind, false, storage.clone()).unwrap();
    let layout = ValueLayout::try_from_normalized_arrow(DataType::Utf8View, storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}

fn invalid_recipe() -> PathAuthorError {
    PathAuthorError::Invalid("frozen SQL/JSON path has a foreign operation, type, or recipe".into())
}
