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

//! Nested argument markers and row-scoped views. Only roots participate in
//! the call's selection. Every other position belongs to its actual column.

use std::{marker::PhantomData, ops::Range};

use novarocks_scalar_types::BorrowedTypedValueBinding as Binding;

use super::{RowInputs, RowWork, private};
use crate::{KernelFailure, kernel_control::invalid};

mod conversion;
mod copy;
mod element_text;
mod fixed;
mod input;
mod operations;
mod output;
pub use conversion::{ConversionNode, ConversionStep, RecursiveConversion};
pub use input::{ArgumentValues, NestedArguments};
use input::{Column, Element, Fields, Node};
pub(crate) use operations::PreparedOperations;
pub use operations::{CollectionKeyWork, KeyColumn, RowKeys};
pub use output::{NestedWriter, SeriesValue, TemporaryColumn};

/// A single ARRAY argument. Its elements may themselves be containers.
pub struct Array<T>(PhantomData<T>);
/// A single MAP argument, preserving entry order.
pub struct Map<K, V>(PhantomData<(K, V)>);
/// A single ROW. Use a tuple of markers for a known field sequence, or
/// omit the parameter to inspect fields by their bound positions.
pub struct Row<F = ()>(PhantomData<F>);
/// Retain a slot's complete declaration and address, including for NULL.
pub struct Nested;

impl<T: Element> private::Inputs for Array<T> {}
impl<T: Element> RowInputs for Array<T> {
    type Values<'batch, 'row, 'control: 'row> = Option<ArrayView<'row, 'control, T>>;
}
impl<K: Element, V: Element> private::Inputs for Map<K, V> {}
impl<K: Element, V: Element> RowInputs for Map<K, V> {
    type Values<'batch, 'row, 'control: 'row> = Option<MapView<'row, 'control, K, V>>;
}
impl<F: Fields> private::Inputs for Row<F> {}
impl<F: Fields> RowInputs for Row<F> {
    type Values<'batch, 'row, 'control: 'row> = Option<RowView<'row, 'control, F>>;
}
impl private::Inputs for Nested {}
impl RowInputs for Nested {
    type Values<'batch, 'row, 'control: 'row> = NestedValue<'row, 'control>;
}

/// A borrowed child or generic argument. The binding belongs to this call,
/// even for two children with identical physical layouts.
#[derive(Clone, Copy)]
pub struct NestedValue<'row, 'control> {
    column: &'row Column<'row>,
    children: &'row [Node<'row>],
    position: usize,
    null: bool,
    temporary: bool,
    work: &'row RowWork<'control>,
}

type Read<'row, 'control, T> = <T as RowInputs>::Values<'row, 'row, 'control>;

impl<'row, 'control> NestedValue<'row, 'control> {
    pub fn is_null(&self) -> bool {
        self.null
    }

    pub fn binding(&self) -> Binding<'row> {
        self.column.binding
    }

    /// Check a dynamically chosen slot before exposing it through a typed reader.
    pub fn read<T: Element>(&self) -> Result<Read<'row, 'control, T>, KernelFailure> {
        T::validate(self.binding(), &mut || self.work.charge(1))?;
        T::read(*self)
    }

    fn child(&self, index: usize, position: usize) -> Result<Self, KernelFailure> {
        if self.null {
            return Err(invalid("cannot descend through a NULL parent"));
        }
        let child = self
            .children
            .get(index)
            .ok_or_else(|| invalid("nested field index out of bounds"))?;
        let mut value = child.column.at(&child.children, position, self.work)?;
        value.temporary = self.temporary;
        Ok(value)
    }
}

pub struct ArrayView<'row, 'control, T> {
    value: NestedValue<'row, 'control>,
    range: Range<usize>,
    marker: PhantomData<T>,
}

impl<'row, 'control, T: Element> ArrayView<'row, 'control, T> {
    pub fn len(&self) -> usize {
        self.range.len()
    }

    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }

    /// Zero-based position in this array, independent of the parent row.
    pub fn get(&self, index: usize) -> Result<Read<'row, 'control, T>, KernelFailure> {
        if index >= self.len() {
            return Err(invalid("array element index out of bounds"));
        }
        T::read(self.value.child(0, self.range.start + index)?)
    }

    pub fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = Result<Read<'row, 'control, T>, KernelFailure>> + '_ {
        (0..self.len()).map(|index| self.get(index))
    }
}

pub struct MapView<'row, 'control, K, V> {
    value: NestedValue<'row, 'control>,
    range: Range<usize>,
    marker: PhantomData<(K, V)>,
}

type Entry<'row, 'control, K, V> = (Read<'row, 'control, K>, Read<'row, 'control, V>);

impl<'row, 'control, K: Element, V: Element> MapView<'row, 'control, K, V> {
    pub fn len(&self) -> usize {
        self.range.len()
    }

    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }

    pub fn get(&self, index: usize) -> Result<Entry<'row, 'control, K, V>, KernelFailure> {
        if index >= self.len() {
            return Err(invalid("map entry index out of bounds"));
        }
        let position = self.range.start + index;
        let key = self.value.child(0, position)?;
        if key.is_null() {
            return Err(invalid("map entry contains a NULL key"));
        }
        Ok((K::read(key)?, V::read(self.value.child(1, position)?)?))
    }

    pub fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = Result<Entry<'row, 'control, K, V>, KernelFailure>> + '_
    {
        (0..self.len()).map(|index| self.get(index))
    }
}

pub struct RowView<'row, 'control, F = ()> {
    value: NestedValue<'row, 'control>,
    marker: PhantomData<F>,
}

impl<'row, 'control, F: Fields> RowView<'row, 'control, F> {
    pub fn len(&self) -> usize {
        self.value.children.len()
    }

    pub fn is_empty(&self) -> bool {
        self.value.children.is_empty()
    }

    pub fn field(&self, index: usize) -> Result<NestedValue<'row, 'control>, KernelFailure> {
        self.value.child(index, self.value.position)
    }

    pub fn fields(&self) -> Result<Read<'row, 'control, F>, KernelFailure> {
        F::read_fields(self.value, &mut 0)
    }
}
