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

//! Pure connector-owned partition facts used before the write exchange.

use crate::{
    ConnectorCodecCategory, ConnectorEncodedPayload, ConnectorError, ConnectorErrorKind,
    ConnectorWriteBinding, ConnectorWriteFieldToken,
};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorWriteLayoutRecipeDraft {
    binding: ConnectorWriteBinding,
    payload: ConnectorEncodedPayload,
    inputs: Arc<[ConnectorWriteFieldToken]>,
}

impl ConnectorWriteLayoutRecipeDraft {
    pub fn try_new(
        binding: ConnectorWriteBinding,
        payload: ConnectorEncodedPayload,
        inputs: impl Into<Arc<[ConnectorWriteFieldToken]>>,
    ) -> Result<Self, ConnectorError> {
        let inputs = inputs.into();
        let header = payload.header();
        if header.connector_name() != &binding.descriptor().connector_name
            || header.catalog() != binding.catalog_handle()
            || binding.catalog_handle().catalog_name() != &binding.descriptor().catalog_name
            || header.category() != ConnectorCodecCategory::WriteLayout
            || payload.payload().is_empty()
            || inputs.is_empty()
            || inputs
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != inputs.len()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "write layout recipe must bind one exact connector, payload and nonempty input sequence",
            ));
        }
        Ok(Self {
            binding,
            payload,
            inputs,
        })
    }

    pub fn with_canonical_payload(
        &self,
        payload: ConnectorEncodedPayload,
    ) -> Result<Self, ConnectorError> {
        if payload.header() != self.payload.header() || payload.payload().is_empty() {
            return Err(public_facts_changed());
        }
        Ok(Self {
            binding: self.binding.clone(),
            payload,
            inputs: Arc::clone(&self.inputs),
        })
    }

    pub const fn binding(&self) -> &ConnectorWriteBinding {
        &self.binding
    }

    pub const fn payload(&self) -> &ConnectorEncodedPayload {
        &self.payload
    }

    pub fn inputs(&self) -> &[ConnectorWriteFieldToken] {
        &self.inputs
    }
}

fn public_facts_changed() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "write layout recipe public facts changed during connector canonicalization",
    )
}
