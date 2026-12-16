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

use novarocks_config_value::parse_airlift_data_size;
use novarocks_query::sql::session::ClusterMemoryLimits;
use novarocks_query::sql::session::registry::SessionPropertyDefaultVisibility as Visibility;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum LowMemoryKillerPolicy {
    TotalReservation,
    #[default]
    TotalReservationOnBlockedNodes,
}

impl LowMemoryKillerPolicy {
    pub(super) fn parse(text: &str) -> Result<Self, &'static str> {
        if text.eq_ignore_ascii_case("total-reservation-on-blocked-nodes") {
            Ok(Self::TotalReservationOnBlockedNodes)
        } else if text.eq_ignore_ascii_case("total-reservation") {
            Ok(Self::TotalReservation)
        } else if text.eq_ignore_ascii_case("none") {
            Err("Disabling the low-memory killer is unsupported")
        } else {
            Err("Expected total-reservation-on-blocked-nodes or total-reservation")
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LimitError {
    User(&'static str),
    Total(&'static str),
}

/// Attribute errors to the supplied property. When the total is derived, the
/// user limit is the only input responsible for an unrepresentable result.
pub(super) fn limits(
    user: Option<&str>,
    total: Option<&str>,
) -> Result<ClusterMemoryLimits, LimitError> {
    let parse = |text: &str| {
        parse_airlift_data_size(
            text,
            || Ok(()),
            |_, _| "Expected an absolute Airlift data size",
        )
    };
    let user = match user {
        Some(text) => parse(text).map_err(LimitError::User)?,
        None => ClusterMemoryLimits::default().user_bytes as i64,
    };
    let total = match total {
        Some(text) => parse(text).map_err(LimitError::Total)?,
        None => user.checked_mul(2).ok_or(LimitError::User(
            "Twice query.max-memory exceeds the DataSize range. Set query.max-total-memory explicitly",
        ))?,
    };
    if total < user {
        return Err(LimitError::Total(
            "query.max-total-memory must be at least query.max-memory",
        ));
    }
    Ok(ClusterMemoryLimits {
        user_bytes: user as u64,
        total_bytes: total as u64,
    })
}

pub(super) fn visibility(
    user_private: bool,
    total_private: Option<bool>,
) -> (Visibility, Visibility) {
    let visibility = |private| {
        if private {
            Visibility::Private
        } else {
            Visibility::Public
        }
    };
    (
        visibility(user_private),
        visibility(total_private.unwrap_or(user_private)),
    )
}

#[cfg(test)]
mod tests;
