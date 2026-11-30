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

//! Data-size values carried by Connector maintenance requests.

pub use novarocks_config_value::{DataSizeParseFailure, parse_airlift_data_size};

/// The value Airlift DataSize represents as a nonnegative Java long.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorDataSize(i64);

impl ConnectorDataSize {
    pub fn parse<E>(
        text: &str,
        check_active: impl FnMut() -> Result<(), E>,
        invalid: impl Fn(DataSizeParseFailure, &str) -> E,
    ) -> Result<Self, E> {
        parse_airlift_data_size(text, check_active, invalid).map(Self)
    }

    pub const fn bytes(self) -> u64 {
        self.0 as u64
    }
}
