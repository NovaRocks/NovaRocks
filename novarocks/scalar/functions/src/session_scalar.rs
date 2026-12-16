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

//! Public scalars evaluated at statement binding. The caller is never an
//! argument to the execution kernel, and no process-wide value is cached.

use std::sync::Arc;

use arrow_array::{Array, ListArray, StringViewArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

use crate::{
    ConstantError, ConstantValidation, ConstantValue, FunctionId, FunctionKind, FunctionOverloadId,
    FunctionValueType, PublicFunctionOverload,
};

/// A registered nullary scalar. Binding and public metadata are projections
/// of this same executable definition.
#[derive(Clone, Debug)]
pub struct SessionScalar {
    function: FunctionId,
    overload: FunctionOverloadId,
    result: FunctionValueType,
    return_type: String,
}

impl SessionScalar {
    pub const NAME: &'static str = "current_groups";

    pub fn current_groups() -> Self {
        let item = Arc::new(Field::new("item", DataType::Utf8View, true));
        let result = FunctionValueType::new(DataType::List(item), false);
        Self {
            function: FunctionId::try_new(format!("builtin.scalar/{}/v1", Self::NAME))
                .expect("static function identity"),
            overload: FunctionOverloadId::try_new(format!(
                "builtin.scalar/{}/groups-v1",
                Self::NAME
            ))
            .expect("static overload identity"),
            return_type: crate::signature::render_value_type(&result),
            result,
        }
    }

    /// Only the argument list is supplied by SQL. The session is never
    /// part of the public signature.
    pub fn bind(&self, arity: usize) -> Result<&FunctionValueType, crate::FunctionResolutionError> {
        if arity == 0 {
            Ok(&self.result)
        } else {
            Err(crate::FunctionResolutionError::NoMatchingSignature { candidates: 1 })
        }
    }

    pub fn result(&self) -> &FunctionValueType {
        &self.result
    }

    pub fn public_overload(&self) -> PublicFunctionOverload<'_> {
        PublicFunctionOverload {
            name: Self::NAME,
            function_id: &self.function,
            overload_id: &self.overload,
            return_type: &self.return_type,
            argument_types: "",
            kind: FunctionKind::Scalar,
            deterministic: true,
            description: "Returns the groups of the current user",
        }
    }

    pub fn evaluate(
        &self,
        groups: &[String],
        validation: ConstantValidation,
        control: &dyn PureCompileControl,
    ) -> Result<ConstantValue, ConstantError> {
        let DataType::List(item) = self.result.data_type() else {
            unreachable!("current_groups always returns an array")
        };
        let end = i32::try_from(groups.len())
            .map_err(|_| ConstantError::Limit("Group count exceeds Arrow list offsets"))?;
        let values = StringViewArray::from_iter_values(groups.iter().map(String::as_str));
        let array = ListArray::try_new(
            item.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, end])),
            Arc::new(values),
            None,
        )
        .map_err(|_| ConstantError::Invalid("Invalid caller group array"))?;
        ConstantValue::from_scalar_array(
            Arc::new(Field::new(
                Self::NAME,
                self.result.data_type().clone(),
                false,
            )),
            self.result.clone(),
            array.to_data(),
            validation,
            CompilePhase::Validate,
            control,
        )
    }
}
