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

use crate::{
    FunctionValueType,
    cast::{CastPrepareError, PreparedCastRecipe},
    value_conversion_temporal::TemporalTextCast,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{PureCompileControl, TrinoCastMode, ValueLogicalType};
#[derive(Debug)]
pub(crate) enum ElementCast {
    Varchar,
    Standard(PreparedCastRecipe),
    SelectedVarchar(PreparedCastRecipe),
    Temporal {
        cast: TemporalTextCast,
        nullable: bool,
    },
}

impl ElementCast {
    /// Direct VARCHAR reads borrow any of the accepted byte layouts.
    /// Nominal sources retain the selected CAST and its original domain.
    pub(crate) fn for_row(
        source: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, CastPrepareError> {
        use novarocks_scalar_types::{CharacterKind, ValueKind};
        if matches!(source.value_type().kind(), ValueKind::String)
            || matches!(source.value_type().kind(),ValueKind::BoundedCharacter(c) if c.kind()==CharacterKind::Varchar)
        {
            return Ok(Self::Varchar);
        }
        match Self::bind(source, control)? {
            Self::Standard(recipe) if source.logical_type() == ValueLogicalType::Variant => {
                Ok(Self::SelectedVarchar(recipe))
            }
            cast => Ok(cast),
        }
    }

    pub(crate) fn bind(
        element: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, CastPrepareError> {
        if element.logical_type() == ValueLogicalType::Physical
            && element.data_type() == &DataType::Utf8View
        {
            return Ok(Self::Varchar);
        }
        let target = FunctionValueType::new(DataType::Utf8, false);
        if let Some(cast) = TemporalTextCast::bind(element, &target) {
            return Ok(Self::Temporal {
                cast,
                nullable: element.nullable(),
            });
        }
        let nullable = PreparedCastRecipe::trino_result_nullable(
            element,
            &target,
            TrinoCastMode::Explicit,
            control,
        )?;
        let target = target
            .with_nullable(nullable)
            .map_err(|_| CastPrepareError::TypeMismatch)?;
        let prepared =
            PreparedCastRecipe::try_new_trino(element, &target, TrinoCastMode::Explicit, control)?;
        Ok(
            if prepared.is_identity() && element.data_type() == &DataType::Utf8 {
                Self::Varchar
            } else if element.logical_type() == ValueLogicalType::Json {
                Self::SelectedVarchar(prepared)
            } else {
                Self::Standard(prepared)
            },
        )
    }
}
