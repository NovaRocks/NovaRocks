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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//! Optional construction events inside the ONE original fixed scalar solver.
//! None is a pure author, not a scope or successful admission implementation.
use crate::FunctionValueType;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::owned_resources::{layout, vec};
use novarocks_scalar_types::{
    CharacterType, ValueConstructionFailure, ValueConstructionRequest, ValueKind, ValueLayout,
    ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::{alloc::Layout, sync::Arc};
pub(crate) type Failure<E> = ValueConstructionFailure<E>;
pub(crate) struct ScalarConstruction<'a, E> {
    observer: Option<&'a mut dyn FnMut(ValueConstructionRequest) -> Result<(), E>>,
    storage: ValueTypeStorageLifetime,
}
impl<'a, E> ScalarConstruction<'a, E> {
    pub(crate) fn new(
        storage: ValueTypeStorageLifetime,
        observer: Option<&'a mut dyn FnMut(ValueConstructionRequest) -> Result<(), E>>,
    ) -> Self {
        Self { storage, observer }
    }
    pub(crate) fn storage(&self) -> ValueTypeStorageLifetime {
        self.storage.clone()
    }
    pub(crate) fn observer(
        &mut self,
    ) -> Option<&mut dyn FnMut(ValueConstructionRequest) -> Result<(), E>> {
        match &mut self.observer {
            Some(observer) => Some(&mut **observer),
            None => None,
        }
    }
    pub(crate) fn exact(
        &mut self,
        make: impl FnOnce() -> Result<Layout, layout::LayoutResourceError>,
    ) -> Result<(), Failure<E>> {
        if let Some(observer) = self.observer() {
            observer(ValueConstructionRequest::Exact(make()?)).map_err(Failure::Observer)?;
        }
        Ok(())
    }
    pub(crate) fn array<T>(&mut self, len: usize) -> Result<(), Failure<E>> {
        if len != 0 {
            self.exact(|| {
                Layout::array::<T>(len).map_err(|_| layout::LayoutResourceError::Arithmetic)
            })?;
        }
        Ok(())
    }
    pub(crate) fn arc_slice<T>(&mut self, len: usize) -> Result<(), Failure<E>> {
        self.exact(|| {
            layout::arc_layout(
                Layout::array::<T>(len).map_err(|_| layout::LayoutResourceError::Arithmetic)?,
            )
        })
    }
    pub(crate) fn collected_vec<T>(&mut self, len: usize) -> Result<(), Failure<E>> {
        if let Some(observer) = self.observer() {
            let upper = vec::original_fresh_push_requests::<T, Failure<E>>(len, &mut || {
                observer(ValueConstructionRequest::Work(1)).map_err(Failure::Observer)
            })?;
            if upper != 0 {
                observer(ValueConstructionRequest::OpaqueUpper(upper))
                    .map_err(Failure::Observer)?;
            }
        }
        Ok(())
    }
    pub(crate) fn collected_box<T>(&mut self, len: usize) -> Result<(), Failure<E>> {
        self.collected_vec::<T>(len)?;
        self.array::<T>(len)
    }
    pub(crate) fn fields_from_values(&mut self, len: usize) -> Result<(), Failure<E>> {
        if let Some(observer) = self.observer() {
            for _ in 0..len {
                observer(ValueConstructionRequest::Work(1)).map_err(Failure::Observer)?;
                observer(ValueConstructionRequest::Exact(layout::arc_layout(
                    Layout::new::<Field>(),
                )?))
                .map_err(Failure::Observer)?;
            }
        }
        self.collected_vec::<Arc<Field>>(len)?;
        self.arc_slice::<Arc<Field>>(len)
    }
    pub(crate) fn push<T>(&mut self, values: &Vec<T>) -> Result<(), Failure<E>> {
        if let Some(observer) = self.observer() {
            let facts = vec::push_growth(values)?;
            if let Some(layout) = facts.requested_backing {
                observer(ValueConstructionRequest::Exact(layout)).map_err(Failure::Observer)?;
            }
        }
        Ok(())
    }
    pub(crate) fn field(
        &mut self,
        name: &str,
        ty: DataType,
        nullable: bool,
    ) -> Result<Arc<Field>, Failure<E>> {
        self.array::<u8>(name.len())?;
        let field = Field::new(name, ty, nullable);
        self.exact(|| layout::arc_layout(Layout::new::<Field>()))?;
        Ok(Arc::new(field))
    }
    pub(crate) fn field_owned(
        &mut self,
        name: String,
        ty: DataType,
        nullable: bool,
    ) -> Result<Arc<Field>, Failure<E>> {
        // The original Field::new consumes this already-created String.
        self.exact(|| layout::arc_layout(Layout::new::<Field>()))?;
        Ok(Arc::new(Field::new(name, ty, nullable)))
    }
    pub(crate) fn publish_facts<T: novarocks_scalar_types::TypedFact>(
        &mut self,
        facts: Vec<T>,
    ) -> Result<novarocks_scalar_types::TypedFactSlice<T>, Failure<E>> {
        if facts.capacity() != facts.len() {
            self.array::<T>(facts.len())?;
        }
        if !facts.is_empty() {
            self.exact(novarocks_scalar_types::TypedFactSlice::<T>::storage_allocation_layout)?;
        }
        Ok(novarocks_scalar_types::TypedFactSlice::from_boxed_in(
            facts.into_boxed_slice(),
            self.storage(),
        ))
    }
    pub(crate) fn publish_arguments(
        &mut self,
        arguments: Vec<crate::FunctionArgumentType>,
    ) -> Result<novarocks_scalar_types::FunctionArgumentTypes, Failure<E>> {
        self.publish_facts(arguments)
    }
    /// Exact existing `format!("col{}", ordinal+1)` role-label operation only.
    /// Rust 1.98.1 fmt::Arguments estimates twice the literal bytes (the first
    /// piece is nonempty), alloc::fmt constructs that String, and String's two
    /// writes use the original RawVec reserve geometry. This is a cumulative
    /// temporary operation upper, not a general diagnostic-format model.
    pub(crate) fn col_name(&mut self, index: usize) -> Result<String, Failure<E>> {
        if let Some(observer) = self.observer() {
            let ordinal = index
                .checked_add(1)
                .ok_or(layout::LayoutResourceError::Arithmetic)?;
            let digits = ordinal.ilog10() as usize + 1;
            let initial = "col"
                .len()
                .checked_mul(2)
                .ok_or(layout::LayoutResourceError::Arithmetic)?;
            let target = "col"
                .len()
                .checked_add(digits)
                .ok_or(layout::LayoutResourceError::Arithmetic)?;
            observer(ValueConstructionRequest::Work(digits)).map_err(Failure::Observer)?;
            let growth = vec::original_resize_growth::<u8>("col".len(), initial, target)?;
            let upper = initial
                .checked_add(growth.requested_backing.map_or(0, |layout| layout.size()))
                .ok_or(layout::LayoutResourceError::Arithmetic)?;
            observer(ValueConstructionRequest::OpaqueUpper(upper)).map_err(Failure::Observer)?;
        }
        Ok(format!("col{}", index + 1))
    }
    pub(crate) fn cloned_data_type(&mut self, ty: &DataType) -> Result<DataType, Failure<E>> {
        novarocks_scalar_types::clone_data_type_with_construction(ty, self.observer())
    }
    pub(crate) fn value(
        &mut self,
        ty: DataType,
        nullable: bool,
        domain: ValueLogicalType,
    ) -> Result<FunctionValueType, Failure<E>> {
        let storage = self.storage();
        FunctionValueType::try_with_logical_type_with_construction(
            ty,
            nullable,
            domain,
            storage,
            self.observer(),
        )
    }
    pub(crate) fn temporal(
        &mut self,
        temporal: novarocks_scalar_types::TemporalType,
        nullable: bool,
    ) -> Result<FunctionValueType, Failure<E>> {
        let storage = self.storage();
        let value = ValueTypeRef::try_new_with_construction(
            ValueKind::Temporal(temporal),
            nullable,
            storage.clone(),
            self.observer(),
        )?;
        let layout =
            ValueLayout::try_new_with_construction(&temporal.carrier(), storage, self.observer())?;
        Ok(FunctionValueType::try_from_value(value, layout)?)
    }

    pub(crate) fn character(
        &mut self,
        character: CharacterType,
        carrier: DataType,
        nullable: bool,
    ) -> Result<FunctionValueType, Failure<E>> {
        let storage = self.storage();
        let value = ValueTypeRef::try_new_with_construction(
            ValueKind::BoundedCharacter(character),
            nullable,
            storage.clone(),
            self.observer(),
        )?;
        let layout = ValueLayout::try_new_with_construction(&carrier, storage, self.observer())?;
        Ok(FunctionValueType::try_from_value(value, layout)?)
    }
    pub(crate) fn nullable(
        &mut self,
        source: &FunctionValueType,
        nullable: bool,
    ) -> Result<FunctionValueType, Failure<E>> {
        let storage = self.storage();
        source.with_nullable_with_construction(nullable, storage, self.observer())
    }
    pub(crate) fn ordinary_layout(
        &mut self,
        source: &FunctionValueType,
    ) -> Result<FunctionValueType, Failure<E>> {
        let binding = source
            .typed_binding()
            .with_ordinary_execution_layout_with_construction(self.storage(), self.observer())?;
        Ok(FunctionValueType::try_from_typed_binding(binding)?)
    }
    pub(crate) fn child(
        &mut self,
        source: &FunctionValueType,
        index: usize,
    ) -> Result<Option<FunctionValueType>, Failure<E>> {
        let storage = self.storage();
        source.child_at_with_construction(index, storage, self.observer())
    }
    pub(crate) fn wider(
        &mut self,
        left: &DataType,
        right: &DataType,
    ) -> Result<DataType, Failure<E>> {
        novarocks_scalar_types::wider_type_with_construction(left, right, self.observer())
    }
    pub(crate) fn trino_common(
        &mut self,
        left: &FunctionValueType,
        right: &FunctionValueType,
    ) -> Result<Option<FunctionValueType>, Failure<E>> {
        let storage = self.storage();
        novarocks_scalar_types::trino_common_type_with_construction(
            left,
            right,
            storage,
            self.observer(),
        )
    }
    pub(crate) fn common(
        &mut self,
        carrier: DataType,
        left: &FunctionValueType,
        right: &FunctionValueType,
    ) -> Result<FunctionValueType, Failure<E>> {
        let storage = self.storage();
        novarocks_scalar_types::value_type_for_common_layout_with_construction(
            carrier,
            left,
            right,
            storage,
            self.observer(),
        )
    }
}
pub(crate) fn semantic_option<T, E>(
    result: Result<T, Failure<E>>,
) -> Result<Option<T>, Failure<E>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(Failure::ValueType(_) | Failure::Rule(_)) => Ok(None),
        Err(error) => Err(error),
    }
}
pub(crate) fn pure_string(error: Failure<std::convert::Infallible>) -> String {
    match error {
        Failure::Rule(error) => error,
        Failure::ValueType(error) => {
            novarocks_scalar_types::ValueTypeError::from(error).to_string()
        }
        Failure::Observer(never) => match never {},
        Failure::Layout(_) | Failure::Vec(_) | Failure::HashMap(_) | Failure::BTree(_) => {
            unreachable!("pure scalar solver has no allocation observer")
        }
    }
}

pub(crate) fn pure_value(
    error: Failure<std::convert::Infallible>,
) -> novarocks_scalar_types::ValueTypeError {
    match error {
        Failure::ValueType(error) => error.into(),
        Failure::Observer(never) => match never {},
        Failure::Rule(_)
        | Failure::Layout(_)
        | Failure::Vec(_)
        | Failure::HashMap(_)
        | Failure::BTree(_) => {
            unreachable!("pure declaration has no allocation observer or string rule")
        }
    }
}

#[derive(Debug)]
pub(crate) enum OwnerFailure<E> {
    Binding(crate::FunctionBindingError),
    Construction(Failure<E>),
}
impl<E> From<crate::FunctionBindingError> for OwnerFailure<E> {
    fn from(error: crate::FunctionBindingError) -> Self {
        Self::Binding(error)
    }
}
impl<E> From<Failure<E>> for OwnerFailure<E> {
    fn from(error: Failure<E>) -> Self {
        Self::Construction(error)
    }
}
impl OwnerFailure<std::convert::Infallible> {
    pub(crate) fn into_pure(self) -> crate::FunctionBindingError {
        match self {
            Self::Binding(error) => error,
            Self::Construction(error) => crate::FunctionBindingError::from(pure_value(error)),
        }
    }
}

impl<E> From<novarocks_scalar_types::ValueTypeError> for OwnerFailure<E> {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Binding(error.into())
    }
}

pub(crate) use crate::FunctionBindingConstructionResource as ConstructionResource;
#[derive(Debug)]
pub(crate) enum ResolutionFailure<H> {
    Resolution(crate::FunctionResolutionError),
    Creator(H),
    Resource(ConstructionResource),
}
impl<H> From<crate::FunctionResolutionError> for ResolutionFailure<H> {
    fn from(error: crate::FunctionResolutionError) -> Self {
        Self::Resolution(error)
    }
}
impl<H> From<novarocks_scalar_types::CompileControlError> for ResolutionFailure<H> {
    fn from(error: novarocks_scalar_types::CompileControlError) -> Self {
        Self::Resolution(crate::FunctionResolutionError::Control(error))
    }
}
impl ResolutionFailure<std::convert::Infallible> {
    pub(crate) fn into_pure(self) -> crate::FunctionResolutionError {
        match self {
            Self::Resolution(error) => error,
            Self::Creator(never) => match never {},
            Self::Resource(_) => unreachable!("pure resolution has no construction observer"),
        }
    }
}
pub(crate) fn borrow_creator<'borrow, H>(
    port: &'borrow mut Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Option<&'borrow mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>> {
    match port {
        Some(scope) => Some(&mut **scope),
        None => None,
    }
}
trait ScopedFailure<H>: From<novarocks_scalar_types::CompileControlError> {
    fn creator(error: H) -> Self;
    fn source(error: novarocks_scalar_types::ExecutionValueTypeError) -> Self;
    fn rule(error: String) -> Self;
    fn resource(error: ConstructionResource) -> Self;
}
impl<H> ScopedFailure<H> for ResolutionFailure<H> {
    fn creator(error: H) -> Self {
        Self::Creator(error)
    }
    fn source(error: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
        use novarocks_scalar_types::ValueTypeError;

        let error = ValueTypeError::from(error);
        Self::Resolution(match error {
            ValueTypeError::InvalidCharacterWidth { .. } => {
                crate::FunctionResolutionError::ResultType(error)
            }
            error => crate::FunctionResolutionError::BadSignature(error.to_string()),
        })
    }
    fn rule(error: String) -> Self {
        Self::Resolution(crate::FunctionResolutionError::BadSignature(error))
    }
    fn resource(error: ConstructionResource) -> Self {
        Self::Resource(error)
    }
}
impl<H> ScopedFailure<H> for crate::FunctionBindingCreationFailure<H> {
    fn creator(error: H) -> Self {
        Self::Creator(error)
    }
    fn source(error: novarocks_scalar_types::ExecutionValueTypeError) -> Self {
        Self::Binding(novarocks_scalar_types::ValueTypeError::from(error).into())
    }
    fn rule(error: String) -> Self {
        Self::Binding(crate::FunctionBindingError::InvalidBinding(error.into()))
    }
    fn resource(error: ConstructionResource) -> Self {
        Self::Resource(error)
    }
}
fn with_scope_creation<T, H, F: ScopedFailure<H>>(
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    body: impl FnOnce(&mut ScalarConstruction<'_, F>) -> Result<T, Failure<F>>,
) -> Result<T, F> {
    let result = match creation {
        None => body(&mut ScalarConstruction::new(
            ValueTypeStorageLifetime::pure(),
            None,
        )),
        Some(creation) => {
            let storage = creation.storage_lifetime();
            let mut observe = |request| -> Result<(), F> {
                match request {
                    ValueConstructionRequest::Work(units) => {
                        for _ in 0..units {
                            work.step()?;
                        }
                        Ok(())
                    }
                    ValueConstructionRequest::Exact(layout) => {
                        work.flush()?;
                        creation.request_layout(layout).map_err(F::creator)
                    }
                    ValueConstructionRequest::OpaqueUpper(bytes) => {
                        work.flush()?;
                        creation
                            .observe_opaque_upper_bound(bytes)
                            .map_err(F::creator)
                    }
                }
            };
            body(&mut ScalarConstruction::new(storage, Some(&mut observe)))
        }
    };
    result.map_err(|error| match error {
        Failure::ValueType(error) => F::source(error),
        Failure::Rule(error) => F::rule(error),
        Failure::Observer(error) => error,
        Failure::Layout(error) => F::resource(ConstructionResource::Layout(error)),
        Failure::Vec(error) => F::resource(ConstructionResource::Vec(error)),
        Failure::HashMap(error) => F::resource(ConstructionResource::HashMap(error)),
        Failure::BTree(error) => F::resource(ConstructionResource::BTree(error)),
    })
}
pub(crate) fn with_resolution_creation<T, H>(
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    body: impl FnOnce(
        &mut ScalarConstruction<'_, ResolutionFailure<H>>,
    ) -> Result<T, Failure<ResolutionFailure<H>>>,
) -> Result<T, ResolutionFailure<H>> {
    with_scope_creation(creation, work, body)
}
pub(crate) fn with_binding_creation<T, H>(
    creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    body: impl FnOnce(
        &mut ScalarConstruction<'_, crate::FunctionBindingCreationFailure<H>>,
    ) -> Result<T, Failure<crate::FunctionBindingCreationFailure<H>>>,
) -> Result<T, crate::FunctionBindingCreationFailure<H>> {
    with_scope_creation(creation, work, body)
}

pub(crate) fn into_binding_creation<H>(
    error: ResolutionFailure<H>,
) -> crate::FunctionBindingCreationFailure<H> {
    match error {
        ResolutionFailure::Resolution(error) => crate::FunctionBindingCreationFailure::Binding(
            crate::overload_selection::binding_resolution_error(error),
        ),
        ResolutionFailure::Creator(error) => crate::FunctionBindingCreationFailure::Creator(error),
        ResolutionFailure::Resource(error) => {
            crate::FunctionBindingCreationFailure::Resource(error)
        }
    }
}

pub(crate) fn binding_owner_failure<H>(
    error: OwnerFailure<crate::FunctionBindingCreationFailure<H>>,
) -> Failure<crate::FunctionBindingCreationFailure<H>> {
    match error {
        OwnerFailure::Binding(error) => Failure::Observer(error.into()),
        OwnerFailure::Construction(error) => error,
    }
}
