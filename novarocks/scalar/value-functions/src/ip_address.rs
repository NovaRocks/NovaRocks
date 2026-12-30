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

use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        FunctionNullBehavior, PureCompileControl, ScalarImplementation, ScalarOverload,
        ScalarResultType, Signature, TypeSpec,
        row::{
            Boolean, IpAddress, RowFailure, RowFunction, RowInputs, RowKernelFactory, RowResult,
            RowWork, Text, kernel_reason,
        },
    },
};
use novarocks_value_arrays::ip_address::{is_dotted_ipv4, parse_ip_address};

/// The bits before an IPv4 address in its IPv4-mapped form.
const MAPPED_BITS: u32 = 96;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    super::register(
        builder,
        "contains",
        FunctionVisibility::Public,
        vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::new(vec![TypeSpec::Utf8, TypeSpec::IpAddress], TypeSpec::Boolean),
            effects: super::effects(
                FunctionNullBehavior::Strict,
                FunctionIntrinsicRowError::MayRaise,
            ),
            implementation_id: PureImplementationId::try_new(
                "builtin.scalar/contains/ip-address-v1",
            )?,
            result_type: Some(|arguments, _, _| {
                Ok(ScalarResultType::Declared {
                    nullable: arguments[0].nullable() || arguments[1].nullable(),
                })
            }),
            static_row_error: None,
            preimage: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(Contains)),
        }],
    )
}

struct Contains;

impl RowFunction for Contains {
    type Inputs = (Text, IpAddress);
    type Output = Boolean;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        (network, address): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        let (Some(network), Some(address)) = (network, address) else {
            return Ok(RowResult::Null);
        };
        let Network { base, bits } = Network::parse(network.as_str()?).map_err(|message| {
            work.diagnostic(
                DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
                format_args!("{message}"),
            )
        })?;
        let address = u128::from_be_bytes(address);
        let difference = (base ^ address).checked_shr(u128::BITS - bits);
        Ok(RowResult::Value(difference.unwrap_or(0) == 0))
    }
}

/// The leading bits shared by every address of a CIDR range.
struct Network {
    base: u128,
    bits: u32,
}

impl Network {
    fn parse(text: &str) -> Result<Self, &'static str> {
        const INVALID: &str = "Invalid CIDR";
        let (base_text, prefix) = text.split_once('/').ok_or(INVALID)?;
        let base = parse_ip_address(base_text).ok_or("Invalid network IP address")?;
        let base = u128::from_be_bytes(base);
        let prefix: i32 = prefix.parse().map_err(|_| "Invalid prefix length")?;
        let prefix = u32::try_from(prefix).map_err(|_| "Invalid prefix length")?;
        if !is_dotted_ipv4(base_text) {
            // Every other spelling counts the prefix over all 128 bits and
            // ignores the remaining bits of the base address.
            return if prefix <= u128::BITS {
                Ok(Self { base, bits: prefix })
            } else {
                Err(INVALID)
            };
        }
        let bits = MAPPED_BITS + prefix;
        let host = u128::MAX.checked_shr(bits).unwrap_or(0);
        if bits > u128::BITS || base & host != 0 {
            return Err(INVALID);
        }
        Ok(Self { base, bits })
    }
}
