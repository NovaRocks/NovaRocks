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

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, StringViewArray, builder::FixedSizeBinaryBuilder,
};
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionValueType,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::ValueLogicalType;

/// A network, an address, and the result or the error message.
type Row<'a> = (
    Option<&'a str>,
    Option<[u8; 16]>,
    Result<Option<bool>, &'static str>,
);

fn check(rows: &[Row<'_>]) {
    let networks: ArrayRef = Arc::new(StringViewArray::from_iter(rows.iter().map(|row| row.0)));
    let mut addresses = FixedSizeBinaryBuilder::new(16);
    for (_, address, _) in rows {
        match address {
            Some(address) => addresses.append_value(address).unwrap(),
            None => addresses.append_null(),
        }
    }
    let addresses: ArrayRef = Arc::new(addresses.finish());
    let nullable = networks.null_count() + addresses.null_count() != 0;
    let address_type = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        addresses.null_count() != 0,
        ValueLogicalType::IpAddress,
    )
    .unwrap();
    let arguments = [
        super::value(FunctionValueType::new(
            DataType::Utf8View,
            networks.null_count() != 0,
        )),
        super::value(address_type),
    ];
    let name = "contains";
    let call = CallCase::scalar(
        name,
        super::installed_catalogue(),
        CallBinding::User(name),
        &arguments,
    );
    let expected: ArrayRef = Arc::new(BooleanArray::from_iter(
        rows.iter().map(|row| row.2.unwrap_or(None)),
    ));
    let expected_rows = rows
        .iter()
        .map(|row| match row.2 {
            Ok(Some(_)) => ExpectedRow::Value,
            Ok(None) => ExpectedRow::SqlNull,
            Err(message) => ExpectedRow::RowError {
                reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                message,
                public_diagnostic: None,
            },
        })
        .collect::<Vec<_>>();
    check_scalar(&ScalarCase::new(
        call,
        rows.len(),
        &[
            EvaluatedArgument::Column(&networks),
            EvaluatedArgument::Column(&addresses),
        ],
        &FunctionValueType::new(DataType::Boolean, nullable),
        Some(&expected),
        &expected_rows,
    ))
    .unwrap();
}

fn address(text: &str) -> [u8; 16] {
    novarocks_functions::parse_ip_address(text).unwrap()
}

// The results and messages match Trino 484, which reports a prefix that is
// not a number as an internal error instead.
#[test]
fn a_prefix_counts_from_the_family_of_the_written_network() {
    let rows = [
        ("10.0.0.0/8", "10.1.1.1", true),
        ("10.0.0.0/8", "11.0.0.0", false),
        ("10.0.0.0/+8", "10.1.1.1", true),
        ("0.0.0.0/0", "1.2.3.4", true),
        ("0.0.0.0/0", "::1", false),
        ("::/0", "1.2.3.4", true),
        ("::1/0", "1.2.3.4", true),
        ("::1/128", "::1", true),
        ("::1/127", "::", true),
        ("::1/127", "::2", false),
        ("1.2.3.4/32", "1.2.3.4", true),
        ("1.2.3.4/32", "1.2.3.5", false),
        ("::ffff:c000:200/120", "192.0.2.255", true),
        ("::ffff:c000:200/120", "192.0.3.0", false),
        ("::ffff:1.2.3.0/24", "::", true),
        ("10/8", "::", true),
        ("10/128", "0.0.0.10", true),
        ("8000::/1", "ffff::", true),
        ("010.0.0.0/8", "10.0.0.0", true),
    ]
    .map(|(network, value, contained)| (Some(network), Some(address(value)), Ok(Some(contained))));
    check(&rows);
}

#[test]
fn malformed_networks_fail_only_their_own_rows() {
    let zero = Some(address("::"));
    let mut rows = [
        ("10.0.0.0", "Invalid CIDR"),
        ("10.0.0.1/8", "Invalid CIDR"),
        ("10.0.0.0/33", "Invalid CIDR"),
        ("1.2.3.4/0", "Invalid CIDR"),
        ("::1/129", "Invalid CIDR"),
        ("", "Invalid CIDR"),
        ("x/8", "Invalid network IP address"),
        ("/", "Invalid network IP address"),
        ("10.0.0.0/-1", "Invalid prefix length"),
        ("10.0.0.0/x", "Invalid prefix length"),
        ("10.0.0.0/2147483648", "Invalid prefix length"),
        ("10.0.0.0/2147483647", "Invalid CIDR"),
    ]
    .map(|(network, message)| (Some(network), zero, Err(message)))
    .to_vec();
    rows.push((Some("::/8"), zero, Ok(Some(true))));
    rows.push((None, zero, Ok(None)));
    rows.push((Some("x"), None, Ok(None)));
    check(&rows);
}
