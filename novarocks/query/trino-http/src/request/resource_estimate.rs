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

//! The estimate header accepts repeated lines and repeated property names.

use std::collections::BTreeMap;

use axum::http::HeaderMap;
use novarocks_config_value::{DurationValue, parse_data_size, parse_duration};
use novarocks_resource_group_types::RequestEstimates;

use super::{RequestRejection, decode_form_value};

pub(super) fn decode(headers: &HeaderMap) -> Result<RequestEstimates, RequestRejection> {
    // Decode every entry, but only parse units for the last value of each exact spelling.
    let mut properties = BTreeMap::new();
    for line in headers.get_all("x-trino-resource-estimate") {
        let line = line.to_str().map_err(|_| invalid("header"))?;
        for item in line
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
        {
            let (name, value) = item.split_once('=').ok_or_else(|| invalid("assignment"))?;
            if value.contains('=') {
                return Err(invalid("assignment"));
            }
            let value = decode_form_value(value.trim()).ok_or_else(|| invalid("URL encoding"))?;
            properties.insert(name.trim(), value);
        }
    }

    let mut estimates = RequestEstimates::default();
    for (name, value) in properties {
        let (slot, amount) = match name.to_ascii_uppercase().as_str() {
            "EXECUTION_TIME" => (&mut estimates.execution_millis, millis(&value)?),
            "CPU_TIME" => (&mut estimates.cpu_millis, millis(&value)?),
            "PEAK_MEMORY" => (
                &mut estimates.peak_bytes,
                parse_data_size(&value).map_err(|_| invalid("data size"))?,
            ),
            _ => return Err(invalid("resource name")),
        };
        // Distinct spellings can identify the same resource. Compare only in final units.
        if slot.is_some_and(|previous| previous != amount) {
            return Err(invalid("conflicting values"));
        }
        *slot = Some(amount);
    }
    Ok(estimates)
}

fn millis(value: &str) -> Result<u64, RequestRejection> {
    parse_duration(value)
        .and_then(DurationValue::round_millis)
        .map_err(|_| invalid("duration"))
}

fn invalid(reason: &'static str) -> RequestRejection {
    RequestRejection::malformed(format!("Invalid X-Trino-Resource-Estimate {reason}"))
}

#[cfg(test)]
mod tests;
