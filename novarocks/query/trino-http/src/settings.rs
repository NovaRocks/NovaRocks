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

use std::time::Duration;

/// Where `infoUri` leads. Both start at the public base of the original POST.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum QueryInfoPage {
    /// The native query details, which need an SQL identity.
    #[default]
    Details,
    /// The query's page in the served web UI.
    WebUi,
}

impl QueryInfoPage {
    pub(crate) fn uri(self, base: &str, id: &str) -> String {
        match self {
            Self::Details => format!("{base}/v1/query/{id}"),
            Self::WebUi => format!("{base}/ui#/queries/{id}"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrinoServiceSettings {
    pub client_timeout: Duration,
    pub query_max_length: crate::QueryTextLimit,
    pub info_page: QueryInfoPage,
}
impl Default for TrinoServiceSettings {
    fn default() -> Self {
        Self {
            client_timeout: Duration::from_millis(300_000),
            query_max_length: crate::QueryTextLimit::default(),
            info_page: QueryInfoPage::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_match_the_client_entry_contract() {
        let settings = TrinoServiceSettings::default();
        assert_eq!(settings.client_timeout, Duration::from_secs(300));
        assert_eq!(settings.query_max_length.units(), 1_000_000);
        assert_eq!(settings.info_page, QueryInfoPage::Details);
    }
}
