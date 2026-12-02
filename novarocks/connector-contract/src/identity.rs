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

use std::{error::Error, fmt, sync::Arc};

const MAX_PROVIDER_ID_BYTES: usize = 64;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ConnectorIdentityError {
    InvalidProviderId,
    InvalidInstanceId,
    InvalidCanonicalInstanceId,
    InvalidWriteTargetOrdinal,
}

impl fmt::Display for ConnectorIdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidProviderId => "invalid connector provider ID",
            Self::InvalidInstanceId => "invalid connector instance ID",
            Self::InvalidCanonicalInstanceId => "invalid canonical connector instance ID",
            Self::InvalidWriteTargetOrdinal => {
                "connector write target ordinal exceeds the sealed target bound"
            }
        })
    }
}

impl Error for ConnectorIdentityError {}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorProviderId(Arc<str>);

impl ConnectorProviderId {
    pub fn parse(value: &str) -> Result<Self, ConnectorIdentityError> {
        if !is_provider_id(value) {
            return Err(ConnectorIdentityError::InvalidProviderId);
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorInstanceId(Arc<str>);

impl ConnectorInstanceId {
    /// Normalize the decoded SQL name without trimming or reparsing it.
    pub fn parse(value: &str) -> Result<Self, ConnectorIdentityError> {
        Self::normalize_sql_name(value).map(|name| Self(Arc::from(name)))
    }

    /// Normalize a decoded SQL name for a string-based name resolver.
    pub fn normalize_sql_name(value: &str) -> Result<String, ConnectorIdentityError> {
        if value.is_empty() {
            return Err(ConnectorIdentityError::InvalidInstanceId);
        }
        Ok(value.to_lowercase())
    }

    /// Deployment files and native wire ingress carry the exact canonical name.
    pub fn try_from_canonical(value: &str) -> Result<Self, ConnectorIdentityError> {
        if value.is_empty() || value.chars().any(|ch| !ch.to_lowercase().eq([ch])) {
            return Err(ConnectorIdentityError::InvalidCanonicalInstanceId);
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorInstanceDescriptor {
    pub provider_id: ConnectorProviderId,
    pub instance_id: ConnectorInstanceId,
}

fn is_provider_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_PROVIDER_ID_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
}

impl novarocks_failure_contract::FailureProjection for ConnectorIdentityError {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        use novarocks_failure_contract::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::InvalidProviderId => 30,
            Self::InvalidInstanceId => 31,
            Self::InvalidCanonicalInstanceId => 32,
            Self::InvalidWriteTargetOrdinal => 33,
        };
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_admission_normalizes_but_wire_ingress_requires_canonical_form() {
        assert_eq!(
            ConnectorInstanceId::parse(" Café.Catalog-1 ")
                .unwrap()
                .as_str(),
            " café.catalog-1 "
        );
        assert_eq!(
            ConnectorInstanceId::try_from_canonical("Café.Catalog-1"),
            Err(ConnectorIdentityError::InvalidCanonicalInstanceId)
        );
    }

    #[test]
    fn canonical_catalog_name_preserves_long_and_non_ascii_values() {
        let name = format!("9 café.catalog-{}", "東".repeat(64));
        assert_eq!(
            ConnectorInstanceId::try_from_canonical(&name)
                .unwrap()
                .as_str(),
            name
        );
        assert_eq!(
            ConnectorInstanceId::try_from_canonical(""),
            Err(ConnectorIdentityError::InvalidCanonicalInstanceId)
        );
        assert_eq!(
            ConnectorInstanceId::parse(""),
            Err(ConnectorIdentityError::InvalidInstanceId)
        );
    }
}
