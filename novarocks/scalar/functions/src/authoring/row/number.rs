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

use arrow_array::{Array, LargeBinaryArray};
use novarocks_scalar_types::{CompileCheckpoints, NumberRef, ValueLogicalType};

use super::{
    RowInputs, RowWork, private,
    runtime::{Arguments, InputStorage, Inputs, Located, next_argument, validate_input},
};
use crate::{
    FunctionValueType, KernelFailure,
    kernel_control::{internal, invalid},
};

/// A borrowed SQL NUMBER. Other logical types can share its physical layout.
pub struct Number;

pub struct NumberReader<'a>(&'a LargeBinaryArray);

impl<'a> NumberReader<'a> {
    pub(super) fn bind(
        ty: &FunctionValueType,
        array: &'a dyn Array,
    ) -> Result<Self, KernelFailure> {
        if ty.logical_type() != ValueLogicalType::Number {
            return Err(invalid("expected a NUMBER input"));
        }
        array
            .as_any()
            .downcast_ref()
            .map(Self)
            .ok_or_else(|| internal("invalid NUMBER input carrier"))
    }

    pub(super) fn read(&self, row: usize) -> Result<Option<NumberRef<'a>>, KernelFailure> {
        self.0
            .is_valid(row)
            .then(|| {
                NumberRef::decode(self.0.value(row))
                    .map_err(|_| internal("invalid canonical NUMBER input"))
            })
            .transpose()
    }
}

impl private::Inputs for Number {}
impl RowInputs for Number {
    type Values<'batch, 'row, 'control: 'row> = Option<NumberRef<'batch>>;
}
impl Inputs for Number {
    type Bound<'batch> = Located<'batch, NumberReader<'batch>>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| {
            ty.logical_type() == ValueLogicalType::Number
        })
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        let (arg, ty) = next_argument(args)?;
        let reader = NumberReader::bind(ty, arg.array().as_ref())?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<Option<NumberRef<'batch>>, KernelFailure> {
        work.charge(1)?;
        bound.reader.read(bound.at(ordinal, row))
    }
}
