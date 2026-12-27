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

//! Collection signatures declare type relationships separately from the
//! operations needed by a selected implementation.

use super::{BindMode, Bindings, IntervalPattern, Signature, TypeSpec};
use crate::{
    FunctionBindingError, FunctionOverloadId, FunctionValueType,
    scalar_construction::{Failure, ScalarConstruction},
};

use novarocks_scalar_types::{
    CompileCheckpoints, KeyRelation, TemporalType, ValueKind, ValueLogicalType,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TypeStep {
    Element,
    Key,
    Value,
    Field(usize),
}

/// An immutable declaration relative to an argument of the selected overload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TypePath {
    pub argument: usize,
    pub steps: &'static [TypeStep],
}

impl TypeStep {
    fn index(self, kind: &ValueKind) -> Option<usize> {
        match (kind, self) {
            (ValueKind::List(_) | ValueKind::FixedSizeList { .. }, Self::Element)
            | (ValueKind::Map { .. }, Self::Key) => Some(0),
            (ValueKind::Map { .. }, Self::Value) => Some(1),
            (ValueKind::Struct(_), Self::Field(i)) => Some(i),
            _ => None,
        }
    }
}

impl TypePath {
    pub const fn new(argument: usize, steps: &'static [TypeStep]) -> Self {
        Self { argument, steps }
    }

    fn borrow<'a>(
        self,
        arguments: &'a [FunctionValueType],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<novarocks_scalar_types::BorrowedTypedValueBinding<'a>, FunctionBindingError> {
        let missing = || {
            FunctionBindingError::InvalidBinding(
                "type path does not match the selected argument".into(),
            )
        };
        let mut ty = arguments
            .get(self.argument)
            .ok_or_else(missing)?
            .typed_binding()
            .borrowed();
        for step in self.steps {
            work.step()?;
            let index = step.index(ty.value_type().kind()).ok_or_else(missing)?;
            ty = ty.child_at(index).ok_or_else(missing)?;
        }
        Ok(ty)
    }

    pub(crate) fn materialize<E>(
        self,
        arguments: &[FunctionValueType],
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<FunctionValueType, Failure<E>> {
        let missing = || Failure::Rule("type path does not match the selected argument".into());
        let mut ty = arguments.get(self.argument).ok_or_else(missing)?.clone();
        for step in self.steps {
            let index = step.index(ty.value_type().kind()).ok_or_else(missing)?;
            ty = creation.child(&ty, index)?.ok_or_else(missing)?;
        }
        Ok(ty)
    }
}

/// Each overload declares the key operations its kernel can actually supply.
/// A collection index uses typed identity plus hashing, including nominal leaves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NestedOperation {
    Equal,
    Identical,
    Hash,
    CollectionIndex,
    MapEqual,
    MapIdentical,
    MapHash,
    NaturalOrder,
    /// Key comparison is fallible only when a row really compares two keys.
    ProjectionOrder,
    CastToVarchar,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NestedRule {
    ArrayConstructor,
    CommonMaps,
    Range,
    ArrayOfRows,
    MapProjection(TypeStep),
    DirectArray(usize),
    CollectionLength,
}

impl Signature {
    pub fn with_operation(mut self, path: TypePath, operation: NestedOperation) -> Self {
        self.operations.push((path, operation));
        self
    }

    /// Infer the element from original values, including the zero-argument case.
    pub fn array_constructor() -> Self {
        let element = TypeSpec::Any("T");
        Self {
            nested_rule: Some(NestedRule::ArrayConstructor),
            ..Self::variadic(vec![element.clone()], TypeSpec::List(Box::new(element)))
        }
    }

    /// Merge complete MAP declarations, discarding source sort flags and labels.
    pub fn common_maps() -> Self {
        let map = TypeSpec::Map(Box::new(TypeSpec::Any("K")), Box::new(TypeSpec::Any("V")));
        Self {
            nested_rule: Some(NestedRule::CommonMaps),
            ..Self::variadic(vec![map.clone(); 3], map)
        }
    }

    /// A pair of endpoints with a common domain and optional step.
    pub fn array_range(endpoint: TypeSpec, step: Option<TypeSpec>) -> Self {
        let element = match (&endpoint, &step) {
            (
                TypeSpec::Timestamp(precision),
                Some(TypeSpec::Interval(IntervalPattern::DayTimeStep, interval)),
            ) => TypeSpec::TimestampWithStep {
                precision,
                interval,
            },
            _ => endpoint.clone(),
        };
        let mut args = vec![endpoint.clone(), endpoint];
        args.extend(step);
        Self {
            nested_rule: Some(NestedRule::Range),
            ..Self::new(args, TypeSpec::List(Box::new(element)))
        }
    }

    /// Build non-null anonymous rows, padding short arrays with NULL fields.
    pub fn array_of_rows(variables: &[&'static str]) -> Self {
        let fields: Vec<_> = variables.iter().map(|name| TypeSpec::Any(name)).collect();
        let args = fields
            .iter()
            .map(|item| TypeSpec::List(Box::new(item.clone())))
            .collect();
        Self {
            nested_rule: Some(NestedRule::ArrayOfRows),
            ..Self::new(args, TypeSpec::List(Box::new(TypeSpec::Row(fields))))
        }
    }

    /// A reader of an independent ARRAY variable may consume the original
    /// element declaration. This never changes a shared conversion target.
    pub fn with_direct_array_input(mut self, index: usize) -> Self {
        self.nested_rule = Some(NestedRule::DirectArray(index));
        self
    }

    /// Read parent offsets only, without comparing or copying children.
    pub fn with_collection_length_input(mut self) -> Self {
        self.nested_rule = Some(NestedRule::CollectionLength);
        self
    }

    /// Preserve the original MAP when the projected child is directly readable.
    pub fn with_map_projection(mut self, step: TypeStep) -> Self {
        self.nested_rule = Some(NestedRule::MapProjection(step));
        self.with_operation(
            TypePath::new(0, &[TypeStep::Key]),
            NestedOperation::ProjectionOrder,
        )
    }

    pub(super) fn validate_nested(&self, has_hook: bool) -> Result<(), &'static str> {
        if let Some(rule) = self.nested_rule {
            let valid = match rule {
                NestedRule::ArrayConstructor | NestedRule::CommonMaps => {
                    let pattern = if rule == NestedRule::ArrayConstructor {
                        Self::array_constructor()
                    } else {
                        Self::common_maps()
                    };
                    self.variadic
                        && self.args == pattern.args
                        && self.ret == pattern.ret
                        && !has_hook
                        && !self.exact_inputs
                        && self.json_groups.is_none()
                }
                NestedRule::CollectionLength => {
                    !self.variadic
                        && self.ret == TypeSpec::Int64
                        && self.operations.is_empty()
                        && match self.args.as_slice() {
                            [TypeSpec::List(item)] => matches!(item.as_ref(), TypeSpec::Any(_)),
                            [TypeSpec::Map(k, v)] => matches!((k.as_ref(), v.as_ref()),
                                (TypeSpec::Any(a), TypeSpec::Any(b)) if a != b),
                            _ => false,
                        }
                }
                NestedRule::DirectArray(index) => {
                    let Some(TypeSpec::List(element)) = self.args.get(index) else {
                        return Err("direct array input requires an array");
                    };
                    let mut leaf = element.as_ref();
                    while let TypeSpec::List(child) = leaf {
                        leaf = child;
                    }
                    let direct = match leaf {
                        TypeSpec::Any(_) => true,
                        TypeSpec::Row(fields) => fields.iter().enumerate().all(|(i, field)| {
                            matches!(field, TypeSpec::Any(_))
                                && !fields[..i].contains(field)
                                && self
                                    .args
                                    .iter()
                                    .enumerate()
                                    .all(|(j, arg)| j == index || !arg.uses_variable(field))
                        }),
                        _ => false,
                    };
                    direct
                        && !self.variadic
                        && self
                            .args
                            .iter()
                            .enumerate()
                            .all(|(i, arg)| i == index || !arg.uses_variable(leaf))
                }
                NestedRule::MapProjection(step) => matches!((self.args.as_slice(), &self.ret),
                    ([TypeSpec::Map(k,v)], TypeSpec::List(element)) if !self.variadic &&
                    ((step == TypeStep::Key && element == k) || (step == TypeStep::Value && element == v))),
                NestedRule::Range => {
                    !self.variadic
                        && !has_hook
                        && matches!(self.args.as_slice(), [a,b] | [a,b,_] if a == b)
                        && matches!(self.ret, TypeSpec::List(_))
                }
                NestedRule::ArrayOfRows => {
                    !self.variadic
                        && matches!(&self.ret, TypeSpec::List(element) if matches!(element.as_ref(), TypeSpec::Row(fields) if fields.len() == self.args.len()))
                }
            };
            if !valid {
                return Err("invalid collection signature");
            }
        }
        for (path, _) in &self.operations {
            if path.argument >= self.args.len().saturating_sub(usize::from(self.variadic)) {
                return Err("operation requires a guaranteed argument position");
            }
        }
        Ok(())
    }

    pub(crate) fn admits_nested(
        &self,
        bound: &[FunctionValueType],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        for &(path, op) in &self.operations {
            if !matches!(
                op,
                NestedOperation::NaturalOrder | NestedOperation::MapIdentical
            ) {
                continue;
            }
            let ty = path.borrow(bound, work)?;
            match op {
                NestedOperation::NaturalOrder
                    if !super::constraints::orderable(ty.value_type(), work)? =>
                {
                    return Ok(false);
                }
                NestedOperation::MapIdentical
                    if path.steps.last() == Some(&TypeStep::Element)
                        && matches!(
                            ty.value_type().kind(),
                            ValueKind::Nominal(ValueLogicalType::Json | ValueLogicalType::Variant)
                        ) =>
                {
                    return Ok(false);
                }
                _ => {}
            }
        }
        Ok(true)
    }
}

impl TypeSpec {
    fn uses_variable(&self, variable: &Self) -> bool {
        match self {
            Self::Row(fields) => fields.iter().any(|field| field.uses_variable(variable)),
            Self::List(element) => element.uses_variable(variable),
            Self::Map(key, value) => key.uses_variable(variable) || value.uses_variable(variable),
            _ => self == variable,
        }
    }
}

impl Bindings<'_> {
    pub(crate) fn bind_common_endpoints<E>(
        &mut self,
        name: &'static str,
        left: &FunctionValueType,
        right: &FunctionValueType,
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<bool, Failure<E>> {
        let Some(ValueKind::Temporal(TemporalType::Timestamp(precision))) =
            novarocks_scalar_types::trino_common_scalar_kind(
                left.value_type().kind(),
                right.value_type().kind(),
            )
        else {
            return Ok(false);
        };
        self.bind_temporal_precision(name, precision, BindMode::Strict, creation)
    }
}

impl TypePath {
    pub(crate) fn resolve(
        self,
        arguments: &[FunctionValueType],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        for _ in self.steps {
            work.step()?;
        }
        crate::scalar_construction::with_binding_creation::<_, std::convert::Infallible>(
            None,
            work,
            |creation| self.materialize(arguments, creation),
        )
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
    }
}

impl NestedOperation {
    pub(super) fn check<H>(
        self,
        path: TypePath,
        arguments: &[FunctionValueType],
        overload: &FunctionOverloadId,
        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        let ty = path.borrow(arguments, work)?;
        let unavailable = || FunctionBindingError::UnavailableImplementation(overload.clone());
        let mut observe = |units| {
            for _ in 0..units {
                work.step()?;
            }
            Ok::<_, novarocks_scalar_types::CompileControlError>(())
        };
        let available = match self {
            Self::NaturalOrder => {
                crate::comparison::ExtremaOrder::supports(ty.value_type(), ty.data_type(), || {
                    work.step()
                })?
            }
            Self::ProjectionOrder => true,
            Self::CastToVarchar => {
                work.flush()?;
                let source = match creation {
                    Some(creator) => crate::scalar_construction::with_binding_creation(
                        Some(creator),
                        work,
                        |cx| path.materialize(arguments, cx),
                    )?,
                    None => path.resolve(arguments, work)?,
                };
                crate::element_text::ElementCast::for_row(&source, work.control()).map_err(
                    |error| match error {
                        crate::cast::CastPrepareError::Illegal => {
                            FunctionBindingError::OperatorNotFound
                        }
                        crate::cast::CastPrepareError::Unsupported => unavailable(),
                        error => match error.control_error() {
                            Some(error) => FunctionBindingError::Control(error),
                            None => FunctionBindingError::InvalidBinding(error.to_string().into()),
                        },
                    },
                )?;
                true
            }
            Self::Equal | Self::Identical | Self::Hash => {
                let relation = if self == Self::Equal {
                    KeyRelation::Equal
                } else {
                    KeyRelation::Identical
                };
                relation
                    .validate_type_with_json_observed(ty.value_type(), &mut observe)?
                    .is_ok()
            }
            Self::CollectionIndex | Self::MapEqual => {
                let relation = if self == Self::MapEqual {
                    KeyRelation::Equal
                } else {
                    KeyRelation::Identical
                };
                relation
                    .validate_collection_key_observed(ty.value_type(), &mut observe)?
                    .is_ok()
            }
            Self::MapIdentical | Self::MapHash => KeyRelation::Identical
                .validate_type_observed(ty.value_type(), &mut observe)?
                .is_ok(),
        };
        if available {
            Ok(())
        } else {
            Err(unavailable().into())
        }
    }
}
