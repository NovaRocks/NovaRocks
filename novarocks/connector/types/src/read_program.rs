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

//! A complete frozen read and its sealed pure provider compilation result.
use crate::{
    ConnectorError, ConnectorErrorKind, ConnectorReadPublicFacts, ConnectorReadRelationKind,
    ConnectorReadRelationRecipeDraft, FrozenConnectorScan, MAX_STATIC_SCAN_RETAINED_BYTES,
    StaticConnectorScanError,
};
use novarocks_scalar_types::ValueLogicalType;

/// Reuses the scan's assignments, predicate/RF algebra and work-source facts.
/// The source facts supply the exact public schema, version and selection;
/// there is no second scan language or runtime handle in this type.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenConnectorRead {
    scan: FrozenConnectorScan,
    public: ConnectorReadPublicFacts,
    retained_bytes: usize,
}
impl FrozenConnectorRead {
    pub fn try_new(
        scan: FrozenConnectorScan,
        public: ConnectorReadPublicFacts,
    ) -> Result<Self, ConnectorError> {
        if scan.assignments().len() != public.schema().fields().len()
            || !scan
                .assignments()
                .iter()
                .zip(public.schema().fields())
                .zip(public.logical_types())
                .all(|((assignment, field), logical)| {
                    crate::connector_type_accepts_arrow(assignment.value_type(), field.data_type())
                        && (assignment.value_type() == crate::ConnectorValueType::Uuid)
                            == (*logical == ValueLogicalType::Uuid)
                })
        {
            return Err(invalid(
                "read assignment differs from its complete public schema ordinal",
            ));
        }
        if scan.recipe().relation().kind() == ConnectorReadRelationKind::SystemTable
            && public.metadata_kind().is_none()
        {
            return Err(invalid("system-table read has no frozen metadata kind"));
        }
        let retained_bytes = scan
            .retained_bytes()
            .checked_add(public.charged_bytes())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .ok_or_else(exhausted)?;
        if retained_bytes > MAX_STATIC_SCAN_RETAINED_BYTES {
            return Err(exhausted());
        }
        Ok(Self {
            scan,
            public,
            retained_bytes,
        })
    }
    /// Reuses the existing immutable public facts after canonicalizing the
    /// private recipe. The result remains a draft.
    pub fn with_canonical_private_recipe(
        &self,
        canonical: ConnectorReadRelationRecipeDraft,
    ) -> Result<Self, ConnectorError> {
        let scan =
            self.scan
                .try_replace_private_recipe(canonical)
                .map_err(|error| match error {
                    StaticConnectorScanError::TooManyRetainedBytes => exhausted(),
                    _ => invalid(error.to_string()),
                })?;
        let retained_bytes = scan
            .retained_bytes()
            .checked_add(self.public.charged_bytes())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .ok_or_else(exhausted)?;
        if retained_bytes > MAX_STATIC_SCAN_RETAINED_BYTES {
            return Err(exhausted());
        }
        Ok(Self {
            scan,
            public: self.public.clone(),
            retained_bytes,
        })
    }

    pub const fn scan(&self) -> &FrozenConnectorScan {
        &self.scan
    }
    pub const fn public_facts(&self) -> &ConnectorReadPublicFacts {
        &self.public
    }
    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
fn exhausted() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "complete frozen read exceeds the retained structural byte limit",
    )
}
