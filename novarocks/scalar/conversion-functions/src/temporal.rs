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

//! Select the physical endpoints once. Convert using only the bound pair and
//! the values captured from this call's environment.

use super::*;
use novarocks_functions::{
    authoring::{
        TemporalType,
        row::{BigInt, BorrowedText, Date, Integer, LegacyTimestamp, Temporal, Text},
    },
    temporal_cast::{CastFailure, Facts, Input, Output, Pair, Type},
    temporal_value::{TemporalTextFormat, format},
};

struct Cast {
    pair: Pair,
    safe: bool,
}

impl Cast {
    fn convert(
        &self,
        input: Input<'_>,
        facts: Facts,
        work: &RowWork<'_>,
    ) -> Result<Option<Output>, RowFailure> {
        let value = match input {
            Input::Text(text) => work.opaque(|| self.pair.convert(Input::Text(text), facts))?,
            input => self.pair.convert(input, facts),
        };
        match value {
            Ok(value) => Ok(Some(value)),
            Err(_) if self.safe => Ok(None),
            Err(error) => Err(RowFailure::data(CastFailure(error))),
        }
    }
}

macro_rules! endpoint {
    ($name:ident, $source:ty => $target:ty, |$value:ident| $input:expr, $variant:ident) => {
        struct $name(Cast);
        impl RowFunction for $name {
            type Inputs = $source;
            type Output = $target;
            type State = Facts;
            fn prepare(
                &self,
                contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<Facts, KernelFailure> {
                Facts::from_contract(contract)
            }
            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                facts: &Facts,
                input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let Some($value) = input else {
                    return Ok(RowResult::Null);
                };
                match self.0.convert($input, *facts, work)? {
                    Some(Output::$variant(value)) => Ok(RowResult::Value(value)),
                    None => Ok(RowResult::Null),
                    _ => Err(invalid().into()),
                }
            }
        }
    };
}

endpoint!(FromText, BorrowedText => Temporal, |value| Input::Text(value), Temporal);
endpoint!(FromInteger, Integer => Temporal, |value| Input::Integral(i64::from(value)), Temporal);
endpoint!(FromBigInt, BigInt => Temporal, |value| Input::Integral(value), Temporal);
endpoint!(FromDate, Date => Temporal, |value| Input::Date(value), Temporal);
endpoint!(FromLegacy, LegacyTimestamp => Temporal, |value| Input::Temporal(value), Temporal);
endpoint!(ToLegacy, Temporal => LegacyTimestamp, |value| Input::Temporal(value), Temporal);
endpoint!(ToDate, Temporal => Date, |value| Input::Temporal(value), Date);
endpoint!(ToBigInt, Temporal => BigInt, |value| Input::Temporal(value), Bigint);
endpoint!(Between, Temporal => Temporal, |value| Input::Temporal(value), Temporal);

unary!(Widen, Temporal => Temporal, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(RowResult::Value(value)));

pub(super) fn widen() -> RowKernelFactory {
    RowKernelFactory::new(Widen)
}

unary!(Render, Temporal => Text, TemporalType, |contract| {
    contract.value_argument_types().next().and_then(|ty| ty.value_type().temporal()).ok_or_else(invalid)
}, |value, ty, writer, work| {
    let mut text = String::new();
    work.opaque(|| format(&mut text, *ty, value, TemporalTextFormat::Cast))?
        .map_err(|_| KernelFailure::Internal(KernelDiagnostic::new("validated temporal value failed text projection")))?;
    writer.append(&text)?;
    Ok(RowResult::Value(()))
});

pub(super) fn factory(safe: bool) -> RowKernelFactory {
    RowKernelFactory::by_type(move |inputs, target| {
        let [FunctionArgumentType::Value(source)] = inputs else {
            return Err(invalid());
        };
        let pair = Pair::bind(source, target).ok_or_else(invalid)?;
        let cast = Cast { pair, safe };
        Ok(match (pair.source(), pair.target()) {
            (Type::Text, Type::Temporal(_)) => RowKernelFactory::new(FromText(cast)),
            (Type::Integer, Type::Temporal(_)) => RowKernelFactory::new(FromInteger(cast)),
            (Type::Bigint, Type::Temporal(_)) => RowKernelFactory::new(FromBigInt(cast)),
            (Type::Date, Type::Temporal(_)) => RowKernelFactory::new(FromDate(cast)),
            (Type::LegacyTimestamp, Type::Temporal(_)) => RowKernelFactory::new(FromLegacy(cast)),
            (Type::Temporal(_), Type::LegacyTimestamp) => RowKernelFactory::new(ToLegacy(cast)),
            (Type::Temporal(_), Type::Date) => RowKernelFactory::new(ToDate(cast)),
            (Type::Temporal(_), Type::Bigint) => RowKernelFactory::new(ToBigInt(cast)),
            (Type::Temporal(_), Type::Temporal(_)) => RowKernelFactory::new(Between(cast)),
            (Type::Temporal(_), Type::Text) => RowKernelFactory::new(Render),
            _ => return Err(invalid()),
        })
    })
}
