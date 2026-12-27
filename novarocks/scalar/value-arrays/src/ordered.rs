// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Order typed values in place or stream their self-delimiting keys to a
//! caller-owned buffer. Only keys of the same ordered domain are comparable.
pub use crate::hash_eq::order::compare_retained;
use arrow_array::ArrayRef;
use novarocks_scalar_types::FunctionValueType;
use std::cmp::Ordering;

use crate::{
    ValueFailure,
    control::Work,
    hash_eq::{BoundKeyArray, KeyRows, KeyWriter, PreparedKeyOperations, order},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub descending: bool,
    pub nulls_first: bool,
}

/// A declaration with an installed total order, independent of direction.
#[derive(Clone, Debug)]
pub struct PreparedOrder(PreparedKeyOperations);

#[derive(Clone)]
pub struct OrderedArray<'a>(BoundKeyArray<'a>);

impl PreparedOrder {
    pub fn new<E>(
        declaration: &FunctionValueType,
        work: &mut Work<'_, E>,
    ) -> Result<Self, ValueFailure<E>> {
        order::prepare(declaration, work).map(Self)
    }

    pub fn bind<'a, E>(
        &'a self,
        array: &'a ArrayRef,
        rows: KeyRows<'a>,
        work: &mut Work<'_, E>,
    ) -> Result<OrderedArray<'a>, ValueFailure<E>> {
        self.0.bind_observed(array, rows, work).map(OrderedArray)
    }
}

impl OrderedArray<'_> {
    /// Compare only as far as the first difference, without a scratch key.
    pub fn compare<E>(
        &self,
        row: usize,
        other: &OrderedArray<'_>,
        other_row: usize,
        order: Order,
        work: &mut Work<'_, E>,
    ) -> Result<Ordering, ValueFailure<E>> {
        order::compare((&self.0, row), (&other.0, other_row), order, work)
    }

    /// Append one field. On error the caller discards the partial key.
    pub fn write_key<E>(
        &self,
        row: usize,
        order: Order,
        work: &mut Work<'_, E>,
        emit: &mut KeyWriter<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        order::write(&self.0, row, order, work, emit)
    }
}
