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
//! Text carriers shared by the remaining selected batch kernels.
use crate::{KernelFailure, kernel_control::internal};
use arrow_array::{Array, ArrayRef, StringArray, StringViewArray};
use arrow_schema::DataType;

#[derive(Clone, Copy)]
pub enum SelectedStrings<'a> {
    Offsets(&'a StringArray),
    View(&'a StringViewArray),
}

impl<'a> SelectedStrings<'a> {
    pub fn bind(array: &'a ArrayRef) -> Result<Self, KernelFailure> {
        match array.data_type() {
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .map(Self::Offsets),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .map(Self::View),
            _ => None,
        }
        .ok_or_else(|| internal("selected string carrier differs from its installed layout"))
    }
    pub fn len(self) -> usize {
        match self {
            Self::Offsets(values) => values.len(),
            Self::View(values) => values.len(),
        }
    }
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }
    pub fn is_null(self, row: usize) -> bool {
        match self {
            Self::Offsets(values) => values.is_null(row),
            Self::View(values) => values.is_null(row),
        }
    }
    pub fn value(self, row: usize) -> &'a str {
        match self {
            Self::Offsets(values) => values.value(row),
            Self::View(values) => values.value(row),
        }
    }
}
