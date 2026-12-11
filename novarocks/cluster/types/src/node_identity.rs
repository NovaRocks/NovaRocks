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

use std::{fmt, sync::Arc};

// Design: ADR-0295 (docs/adr/ADR-0295-admit-native-backends-by-release-version.md)
/// The immutable release version a node advertises for FE placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeVersion(Arc<str>);

impl NodeVersion {
    pub fn try_new(value: &str) -> Result<Self, EmptyNodeVersion> {
        if value.is_empty() {
            return Err(EmptyNodeVersion);
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EmptyNodeVersion;

impl fmt::Display for EmptyNodeVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("node version must be non-empty")
    }
}

impl std::error::Error for EmptyNodeVersion {}

/// Installation identity from the effective Trino node configuration.
/// Independent installations may choose the same value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallationNodeId(Arc<str>);

impl InstallationNodeId {
    pub fn try_new(value: &str) -> Result<Self, InvalidInstallationNodeId> {
        if value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        {
            Ok(Self(Arc::from(value)))
        } else {
            Err(InvalidInstallationNodeId)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for InstallationNodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidInstallationNodeId;

impl fmt::Display for InvalidInstallationNodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected a Trino installation ID")
    }
}

impl std::error::Error for InvalidInstallationNodeId {}
