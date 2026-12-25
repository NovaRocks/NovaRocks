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

//! Resource expressions, which can contain the name of the checked user.
use super::{AccessError, AccessResult};
use novarocks_java_pattern::{JavaPattern, quote};

pub(super) fn compile(raw: &str) -> Result<JavaPattern, &'static str> {
    JavaPattern::compile(raw).map_err(|error| error.reason)
}

/// Compile an expression that contains text of the current request.
pub(super) fn compile_expanded(raw: &str) -> AccessResult<JavaPattern> {
    compile(raw).map_err(|_| {
        AccessError::SourceUnavailable("Invalid authorization pattern after substitution".into())
    })
}

#[derive(Default)]
pub(super) enum ResourcePattern {
    #[default]
    Any,
    Fixed(JavaPattern),
    User,
    WithUser(String),
}

impl ResourcePattern {
    pub fn parse(raw: &str) -> Result<Self, &'static str> {
        if raw == "{user}" {
            return Ok(Self::User);
        }
        if !raw.contains("{user}") {
            return compile(raw).map(Self::Fixed);
        }
        compile(&raw.replace("{user}", "user"))?;
        Ok(Self::WithUser(raw.to_owned()))
    }

    pub fn matches(&self, user: &str, value: &str) -> AccessResult<bool> {
        Ok(match self {
            Self::Any => true,
            Self::User => value == user,
            Self::Fixed(pattern) => pattern.is_match(value),
            Self::WithUser(pattern) => {
                compile_expanded(&pattern.replace("{user}", &quote(user)))?.is_match(value)
            }
        })
    }
}
