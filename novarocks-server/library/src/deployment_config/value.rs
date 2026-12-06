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

use novarocks_secret::SecretValue;

/// Secret substitution remains opaque until the relevant field parser.
pub(crate) enum ResolvedText<'a> {
    Public(std::borrow::Cow<'a, str>),
    Sensitive(SecretValue),
}

impl<'a> ResolvedText<'a> {
    pub(crate) fn new(text: std::borrow::Cow<'a, str>, sensitive: bool) -> Self {
        if sensitive {
            Self::Sensitive(SecretValue::new(text.into_owned()))
        } else {
            Self::Public(text)
        }
    }

    pub(crate) fn for_owner(&self) -> &str {
        match self {
            Self::Public(text) => text,
            Self::Sensitive(text) => text.expose_secret(),
        }
    }

    pub(crate) fn is_sensitive(&self) -> bool {
        matches!(self, Self::Sensitive(_))
    }
}
