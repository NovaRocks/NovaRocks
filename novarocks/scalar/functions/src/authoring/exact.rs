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

//! Typed purposes for hidden scalar calls. A purpose fixes the entire relation
//! between the original ports. It never requests ordinary argument coercion.

use super::{CompileCheckpoints, PureCompileControl};
use crate::{
    EngineFunctionCatalog, FunctionBindingError, FunctionBindingRequest, FunctionBindingSelection,
    FunctionKind, FunctionOverloadId, FunctionResultType, FunctionValueType,
    ResolvedFunctionBinding,
    binding_control::{self, ScalarTypes},
    value_conversion::{Conversion, VALUE_CONVERSION_NAME},
};
use arrow_schema::DataType;
use novarocks_scalar_types::{SemanticParameterKey as Key, TemporalType, ValueKind};

pub const TEMPORAL_SYNTAX_NAME: &str = "__temporal_statement_syntax";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalSyntax {
    CurrentDate,
    CurrentTime,
    CurrentTimestamp,
    LocalTime,
    LocalTimestamp,
    AtTimestampName,
    AtTimestampInterval,
    AtTimestampLocal,
    AtTimeName,
    AtTimeInterval,
    AtTimeLocal,
}

impl TemporalSyntax {
    fn canonical(self) -> &'static str {
        use TemporalSyntax::*;
        match self {
            CurrentDate => "current_date()->date",
            CurrentTime => "current_time()->time_tz(p)",
            CurrentTimestamp => "current_timestamp()->timestamp_tz(p)",
            LocalTime => "localtime()->time(p)",
            LocalTimestamp => "localtimestamp()->timestamp(p)",
            AtTimestampName => "at_zone(timestamp_tz(p),varchar(x))->timestamp_tz(p)",
            AtTimestampInterval => "at_zone(timestamp_tz(p),interval_day_time(q))->timestamp_tz(p)",
            AtTimestampLocal => "at_local(timestamp_tz(p))->timestamp_tz(p)",
            AtTimeName => "at_zone(time_tz(p),varchar(x))->time_tz(p)",
            AtTimeInterval => "at_zone(time_tz(p),interval_day_time(q))->time_tz(p)",
            AtTimeLocal => "at_local(time_tz(p))->time_tz(p)",
        }
    }

    pub fn dependencies(self) -> &'static [Key] {
        use TemporalSyntax::*;
        match self {
            AtTimestampName | AtTimestampInterval | AtTimeInterval => &[],
            AtTimestampLocal => &[Key::TimeZone],
            AtTimeName => &[Key::StatementStartUtc],
            CurrentDate | CurrentTime | CurrentTimestamp | LocalTime | LocalTimestamp
            | AtTimeLocal => &[Key::StatementStartUtc, Key::TimeZone],
        }
    }

    fn accepts(self, arguments: ScalarTypes<'_>, result: &FunctionValueType) -> bool {
        use TemporalSyntax::*;
        let ty = result.value_type().temporal();
        let Some(first) = arguments.get(0) else {
            return !result.nullable()
                && match self {
                    CurrentDate => matches!(
                        result.value_type().kind(),
                        ValueKind::Scalar(DataType::Date32)
                    ),
                    CurrentTime => matches!(ty, Some(TemporalType::TimeWithTimeZone(_))),
                    CurrentTimestamp => matches!(ty, Some(TemporalType::TimestampWithTimeZone(_))),
                    LocalTime => matches!(ty, Some(TemporalType::Time(_))),
                    LocalTimestamp => matches!(ty, Some(TemporalType::Timestamp(_))),
                    _ => false,
                };
        };
        if arguments.len() > 2
            || ty != first.value_type().temporal()
            || arguments.iter().any(FunctionValueType::nullable) != result.nullable()
        {
            return false;
        }
        match self {
            AtTimeName | AtTimeInterval | AtTimeLocal
                if matches!(ty, Some(TemporalType::TimeWithTimeZone(_))) => {}
            AtTimestampName | AtTimestampInterval | AtTimestampLocal
                if matches!(ty, Some(TemporalType::TimestampWithTimeZone(_))) => {}
            _ => return false,
        }
        match (self, arguments.get(1)) {
            (AtTimeLocal | AtTimestampLocal, None) => true,
            (AtTimeName | AtTimestampName, Some(zone)) => {
                matches!(
                    zone.value_type().kind(),
                    ValueKind::String | ValueKind::BoundedCharacter(_)
                ) && matches!(zone.data_type(), DataType::Utf8 | DataType::Utf8View)
            }
            (AtTimestampInterval | AtTimeInterval, Some(offset)) => {
                matches!(offset.value_type().temporal(), Some(TemporalType::Interval(q)) if !q.is_year_month())
            }
            _ => false,
        }
    }
}

// Design: ADR-0332 (docs/adr/ADR-0332-bind-hidden-scalars-by-purpose-and-freeze-their-environment.md)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExactPattern {
    Conversion(Conversion),
    Syntax(TemporalSyntax),
}

impl ExactPattern {
    pub fn name(self) -> &'static str {
        match self {
            Self::Conversion(_) => VALUE_CONVERSION_NAME,
            Self::Syntax(_) => TEMPORAL_SYNTAX_NAME,
        }
    }

    pub(super) fn canonical(self) -> &'static str {
        match self {
            Self::Conversion(op) => op.canonical(),
            Self::Syntax(op) => op.canonical(),
        }
    }

    pub fn dependencies(self) -> &'static [Key] {
        match self {
            Self::Conversion(op) => op.dependencies(),
            Self::Syntax(op) => op.dependencies(),
        }
    }

    pub(super) fn automatic(self) -> bool {
        matches!(self, Self::Conversion(op) if op.automatic())
    }

    pub fn function_id(self) -> Result<crate::FunctionId, FunctionBindingError> {
        super::registration::function_identity(self.name())
            .map_err(|err| FunctionBindingError::InvalidBinding(err.to_string().into()))
    }

    pub fn identity(self) -> Result<FunctionOverloadId, FunctionBindingError> {
        super::registration::overload_identity(self.name(), self.canonical())
            .map_err(|err| FunctionBindingError::InvalidBinding(err.to_string().into()))
    }

    pub fn resolve(
        self,
        catalog: &EngineFunctionCatalog,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        binding_control::scope(control, |work| {
            work.step()?;
            let declaration = catalog
                .definition(self.name(), FunctionKind::Scalar)
                .ok_or(FunctionBindingError::UnknownFunction)?
                .binding_declaration()
                .ok_or(FunctionBindingError::MissingBindingDeclaration)?;
            work.flush()?;
            catalog.resolve_bound_trusted_at_overload(
                declaration.function_id(),
                FunctionKind::Scalar,
                &self.identity()?,
                request,
                work.control(),
            )
        })
    }

    pub(super) fn accepts(
        self,
        arguments: ScalarTypes<'_>,
        result: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        work.step()?;
        match self {
            Self::Syntax(op) => Ok(op.accepts(arguments, result)),
            Self::Conversion(op) => match arguments.get(0) {
                Some(source)
                    if arguments.len() == 1 && (!source.nullable() || result.nullable()) =>
                {
                    op.matches(source, result, work)
                }
                _ => Ok(false),
            },
        }
    }

    pub(super) fn try_select(
        self,
        identity: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        arguments: ScalarTypes<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<FunctionBindingSelection>, FunctionBindingError> {
        let target = arguments
            .expected()
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
        if !self.accepts(arguments, target, work)? {
            return Ok(None);
        }
        Ok(Some(FunctionBindingSelection {
            overload: identity.clone(),
            argument_types: binding_control::argument_types(request, work)?,
            result_type: FunctionResultType::Scalar(target.clone()),
            aggregate: None,
        }))
    }
}
