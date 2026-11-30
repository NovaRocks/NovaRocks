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

//! Duration escrowed by the statement and its selected connector generation.

use std::{cmp::Ordering, fmt};

pub const EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY: &str = "expire_snapshots_min_retention";
pub const REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY: &str =
    "remove_orphan_files_min_retention";

/// Airlift-style duration retaining the original unit for error details.
#[derive(Clone, Copy, Debug)]
pub struct ConnectorMaintenanceDuration {
    value: f64,
    unit: &'static str,
}

impl ConnectorMaintenanceDuration {
    pub const SEVEN_DAYS: Self = Self {
        value: 7.0,
        unit: "d",
    };

    pub fn parse(text: &str) -> Option<Self> {
        let duration = novarocks_config_value::parse_duration(text).ok()?;
        Some(Self {
            value: duration.value(),
            unit: duration.unit(),
        })
    }

    fn milliseconds(self) -> f64 {
        self.value * unit_millis(self.unit).expect("validated duration unit")
    }

    pub fn rounded_millis(self) -> Option<i64> {
        let rounded = (self.milliseconds() + 0.5).floor();
        // At the representable floating-point boundary Java's long cast saturates.
        (rounded <= i64::MAX as f64).then_some(rounded as i64)
    }

    pub(super) fn digest_into(self, hash: &mut sha2::Sha256) {
        use sha2::Digest;
        hash.update(self.value.to_bits().to_be_bytes());
        hash.update([self.unit.len() as u8]);
        hash.update(self.unit.as_bytes());
    }

    pub fn is_shorter_than(self, other: Self) -> bool {
        self.milliseconds().total_cmp(&other.milliseconds()) == Ordering::Less
    }
}

impl PartialEq for ConnectorMaintenanceDuration {
    fn eq(&self, other: &Self) -> bool {
        self.unit == other.unit && self.value.to_bits() == other.value.to_bits()
    }
}

impl Eq for ConnectorMaintenanceDuration {}

impl fmt::Display for ConnectorMaintenanceDuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scaled = (self.value * 100.0 + 0.5).floor() as i64;
        write!(f, "{}.{:02}{}", scaled / 100, scaled % 100, self.unit)
    }
}

/// Frozen inputs for the catalog's retention check for an explicit EXECUTE.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorMaintenanceRetention {
    pub requested: ConnectorMaintenanceDuration,
    pub session_minimum: Option<ConnectorMaintenanceDuration>,
}

impl ConnectorMaintenanceRetention {
    pub(super) fn digest_into(self, hash: &mut sha2::Sha256) {
        use sha2::Digest;
        self.requested.digest_into(hash);
        hash.update([u8::from(self.session_minimum.is_some())]);
        if let Some(minimum) = self.session_minimum {
            minimum.digest_into(hash);
        }
    }
}

fn unit_millis(unit: &str) -> Option<f64> {
    match unit {
        "ns" => Some(1.0 / 1_000_000.0),
        "us" => Some(1.0 / 1_000.0),
        "ms" => Some(1.0),
        "s" => Some(1_000.0),
        "m" => Some(60_000.0),
        "h" => Some(3_600_000.0),
        "d" => Some(86_400_000.0),
        _ => None,
    }
}
