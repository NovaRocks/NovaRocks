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

//! Conversions between IPADDRESS and unbounded VARCHAR or VARBINARY.

use super::trino::{ConversionFailure, read_binary, read_bytes16, read_text};
use super::*;
use arrow_schema::DataType;
use novarocks_scalar_types::{CharacterKind, ValueKind};
use novarocks_value_arrays::ip_address::{
    DisplayIpAddress, ip_address_from_binary, parse_ip_address,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Conversion {
    ParseText,
    FromBinary,
    ToBinary,
    ToText,
}

impl Conversion {
    pub(super) fn may_raise(self) -> bool {
        matches!(self, Self::ParseText | Self::FromBinary)
    }

    pub(super) fn prepare(source: &FunctionValueType, result: &FunctionValueType) -> Option<Self> {
        use ValueKind::{Binary, BoundedCharacter, String};
        let is_address = |ty: &FunctionValueType| ty.logical_type() == ValueLogicalType::IpAddress;
        let (operation, other) = if is_address(result) {
            match source.value_type().kind() {
                String => (Self::ParseText, source),
                BoundedCharacter(text) if text.kind() == CharacterKind::Varchar => {
                    (Self::ParseText, source)
                }
                Binary => (Self::FromBinary, source),
                _ => return None,
            }
        } else if is_address(source) {
            match result.value_type().kind() {
                Binary => (Self::ToBinary, result),
                // Trino has no conversion to a bounded VARCHAR.
                String => (Self::ToText, result),
                _ => return None,
            }
        } else {
            return None;
        };
        let carrier = match operation {
            Self::ParseText | Self::ToText => {
                matches!(other.data_type(), DataType::Utf8 | DataType::Utf8View)
            }
            Self::FromBinary | Self::ToBinary => {
                matches!(other.data_type(), DataType::Binary | DataType::BinaryView)
            }
        };
        carrier.then_some(operation)
    }

    pub(super) fn evaluate(
        self,
        array: &dyn Array,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<CastRowResult, ConversionFailure> {
        match self {
            Self::ParseText => {
                let text = read_text(array, row)?;
                for _ in text.bytes() {
                    work.step()?;
                }
                parse_ip_address(text)
                    .map(CastRowResult::Bytes16)
                    .ok_or(ConversionFailure::Invalid)
            }
            Self::FromBinary => ip_address_from_binary(read_binary(array, row)?)
                .map(CastRowResult::Bytes16)
                .ok_or(ConversionFailure::Invalid),
            Self::ToBinary => Ok(CastRowResult::Bytes16(read_bytes16(array, row)?)),
            Self::ToText => Ok(CastRowResult::Text(
                DisplayIpAddress(read_bytes16(array, row)?).to_string(),
            )),
        }
    }
}
