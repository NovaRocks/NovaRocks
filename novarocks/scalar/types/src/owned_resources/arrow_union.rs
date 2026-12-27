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

//! Arrow 60.1 UnionFields::from_iter numerical constructor requests.
//! Pure facts only: the caller owns work admission and actual storage creation.
use super::layout::{self, LayoutResourceError};
use crate::ControlResourceError;
use arrow_schema::Field;
use std::{alloc::Layout, sync::Arc};

#[derive(Debug)]
pub enum UnionFieldsRequestError {
    Vec(ControlResourceError),
    Layout(LayoutResourceError),
}
impl From<ControlResourceError> for UnionFieldsRequestError {
    fn from(source: ControlResourceError) -> Self {
        Self::Vec(source)
    }
}
impl From<LayoutResourceError> for UnionFieldsRequestError {
    fn from(source: LayoutResourceError) -> Self {
        Self::Layout(source)
    }
}
impl std::fmt::Display for UnionFieldsRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Vec(source) => source.fmt(f),
            Self::Layout(source) => source.fmt(f),
        }
    }
}
impl std::error::Error for UnionFieldsRequestError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Vec(source) => source,
            Self::Layout(source) => source,
        })
    }
}
impl novarocks_failure_types::FailureProjection for UnionFieldsRequestError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        match self {
            Self::Vec(source) => source.failure_fact(),
            Self::Layout(source) => source.failure_fact(),
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct UnionFieldsFromIteratorRequests {
    pub scratch_requests_upper: usize,
    pub scratch_bytes_upper: usize,
    pub final_arc: Layout,
}
fn add(a: usize, b: usize) -> Result<usize, UnionFieldsRequestError> {
    a.checked_add(b)
        .ok_or(LayoutResourceError::Arithmetic.into())
}
/// The public input extents of Arrow's ID, FieldRef and pair sequences
/// are separate from the final shared slice. Internal capacity choices are
/// ordinary allocation costs and never authorize a larger input.
pub fn from_iterator_requests(
    count: usize,
) -> Result<UnionFieldsFromIteratorRequests, UnionFieldsRequestError> {
    let payload =
        Layout::array::<(i8, Arc<Field>)>(count).map_err(|_| LayoutResourceError::Arithmetic)?;
    let final_arc = layout::arc_layout(payload)?;
    let ids = Layout::array::<i8>(count).map_err(|_| LayoutResourceError::Arithmetic)?;
    let fields = Layout::array::<Arc<Field>>(count).map_err(|_| LayoutResourceError::Arithmetic)?;
    Ok(UnionFieldsFromIteratorRequests {
        scratch_requests_upper: if count == 0 { 0 } else { 3 },
        scratch_bytes_upper: add(add(ids.size(), fields.size())?, payload.size())?,
        final_arc,
    })
}
