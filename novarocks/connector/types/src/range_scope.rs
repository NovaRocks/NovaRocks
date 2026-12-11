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

use crate::{ConnectorError, ConnectorErrorKind};
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ConnectorRangeScope {
    query_high: i64,
    query_low: i64,
    attempt: u64,
    fragment_high: i64,
    fragment_low: i64,
    node_id: i32,
}

impl ConnectorRangeScope {
    /// The Task owner supplies the exact placement facts.
    pub fn admitted(
        query_high: i64,
        query_low: i64,
        attempt: u64,
        fragment_high: i64,
        fragment_low: i64,
        node_id: i32,
    ) -> Result<Self, ConnectorError> {
        Self::from_parts(
            query_high,
            query_low,
            attempt,
            fragment_high,
            fragment_low,
            node_id,
        )
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(
        query_high: i64,
        query_low: i64,
        attempt: u64,
        fragment_high: i64,
        fragment_low: i64,
        node_id: i32,
    ) -> Result<Self, ConnectorError> {
        Self::from_parts(
            query_high,
            query_low,
            attempt,
            fragment_high,
            fragment_low,
            node_id,
        )
    }
    fn from_parts(
        query_high: i64,
        query_low: i64,
        attempt: u64,
        fragment_high: i64,
        fragment_low: i64,
        node_id: i32,
    ) -> Result<Self, ConnectorError> {
        if (query_high == 0 && query_low == 0)
            || attempt == 0
            || (fragment_high == 0 && fragment_low == 0)
            || node_id < 0
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "scan range scheduling requires an exact query attempt, fragment instance and node",
            ));
        }
        Ok(Self {
            query_high,
            query_low,
            attempt,
            fragment_high,
            fragment_low,
            node_id,
        })
    }

    pub const fn parts(self) -> (i64, i64, u64, i64, i64, i32) {
        (
            self.query_high,
            self.query_low,
            self.attempt,
            self.fragment_high,
            self.fragment_low,
            self.node_id,
        )
    }
}

