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

use super::{Properties, enum_value};
use anyhow::{Context, Result, ensure};
use novarocks_connector_api::connector::{
    ConnectorSessionDefault::Public, ConnectorSessionDefaultValue as D, ConnectorSessionDefaults,
    read_stack::ConnectorSession,
};
use novarocks_connector_types::{
    ConnectorMaintenanceDuration as Wait, ConnectorValue as V, RelationPushdown,
};

pub const STRATEGIES: &[&str] = &["AUTOMATIC", "EAGER"];
pub const MAX_SIZE: &str = "experimental.join-pushdown.automatic.max-table-size";
pub const RATIO: &str = "experimental.join-pushdown.automatic.max-join-to-tables-ratio";

#[derive(Clone, Copy)]
pub struct Pushdown {
    pub complex: bool,
    pub join: bool,
    pub strategy: &'static str,
    pub ratio: f64,
    pub max_bytes: Option<u64>,
    pub aggregate: bool,
    pub topn: bool,
    pub threshold: i32,
    pub statistics: bool,
    pub dynamic: bool,
    pub wait: Wait,
}
impl Pushdown {
    pub(super) fn parse(p: &Properties<'_>) -> Result<Self> {
        let ratio = p.value(RATIO, "1.25").parse::<f64>().context(RATIO)?;
        ensure!(ratio.is_finite(), "Invalid {RATIO}");
        let threshold = p
            .value("domain-compaction-threshold", "256")
            .parse::<i32>()
            .context("Invalid domain-compaction-threshold")?;
        ensure!(
            threshold > 0,
            "domain-compaction-threshold must be positive"
        );
        Ok(Self {
            complex: p.boolean("complex-expression-pushdown.enabled", true)?,
            join: p.boolean("join-pushdown.enabled", true)?,
            strategy: p.choice("join-pushdown.strategy", STRATEGIES)?,
            ratio,
            max_bytes: p
                .0
                .get(MAX_SIZE)
                .map(|s| {
                    novarocks_config_value::parse_data_size(s)
                        .ok()
                        .context(MAX_SIZE)
                })
                .transpose()?,
            aggregate: p.boolean("aggregation-pushdown.enabled", true)?,
            topn: p.boolean("topn-pushdown.enabled", true)?,
            threshold,
            statistics: p.boolean("statistics.enabled", true)?,
            dynamic: p.boolean("dynamic-filtering.enabled", true)?,
            wait: Self::duration(p.value("dynamic-filtering.wait-timeout", "20s"))
                .context("Invalid dynamic-filtering.wait-timeout")?,
        })
    }
    pub fn duration(text: &str) -> Option<Wait> {
        Wait::parse(text).filter(|d| d.rounded_millis().is_some_and(|ms| ms >= 0))
    }
    pub fn defaults(self) -> ConnectorSessionDefaults {
        let mut map = ConnectorSessionDefaults::from([
            (
                "complex_expression_pushdown",
                Public(D::Boolean(self.complex)),
            ),
            ("join_pushdown_enabled", Public(D::Boolean(self.join))),
            ("join_pushdown_strategy", Public(D::Enum(self.strategy))),
            (
                "join_pushdown_automatic_max_join_to_tables_ratio",
                Public(D::DoubleBits(self.ratio.to_bits())),
            ),
            (
                "aggregation_pushdown_enabled",
                Public(D::Boolean(self.aggregate)),
            ),
            ("topn_pushdown_enabled", Public(D::Boolean(self.topn))),
            (
                "domain_compaction_threshold",
                Public(D::Integer(self.threshold)),
            ),
            (
                "dynamic_filtering_enabled",
                Public(D::Boolean(self.dynamic)),
            ),
            (
                "dynamic_filtering_wait_timeout",
                Public(D::Duration(self.wait)),
            ),
        ]);
        if let Some(bytes) = self.max_bytes {
            map.insert(
                "join_pushdown_automatic_max_table_size",
                Public(D::DataSize(bytes)),
            );
        }
        map
    }
    pub fn effective(mut self, session: Option<&ConnectorSession>) -> Result<Self> {
        let Some(s) = session else { return Ok(self) };
        for (k, slot) in [
            ("complex_expression_pushdown", &mut self.complex),
            ("join_pushdown_enabled", &mut self.join),
            ("aggregation_pushdown_enabled", &mut self.aggregate),
            ("topn_pushdown_enabled", &mut self.topn),
            ("dynamic_filtering_enabled", &mut self.dynamic),
        ] {
            if let Some(value) = s.property(k) {
                let V::Boolean(v) = value else {
                    anyhow::bail!("Invalid {k}")
                };
                *slot = *v;
            }
        }
        if let Some(value) = s.property("join_pushdown_strategy") {
            let V::Varchar(v) = value else {
                anyhow::bail!("Invalid join_pushdown_strategy")
            };
            self.strategy = enum_value(STRATEGIES, v).context("Invalid join_pushdown_strategy")?;
        }
        if let Some(value) = s.property("domain_compaction_threshold") {
            let V::Integer(v @ 1..) = value else {
                anyhow::bail!("Invalid domain_compaction_threshold")
            };
            self.threshold = *v;
        }
        if let Some(value) = s.property("dynamic_filtering_wait_timeout") {
            let V::Varchar(v) = value else {
                anyhow::bail!("Invalid dynamic_filtering_wait_timeout")
            };
            self.wait = Self::duration(v).context("Invalid dynamic_filtering_wait_timeout")?;
        }
        if let Some(value) = s.property("join_pushdown_automatic_max_join_to_tables_ratio") {
            let V::Double(v) = value else {
                anyhow::bail!("Invalid join ratio")
            };
            ensure!(v.is_finite(), "Invalid join ratio");
            self.ratio = *v;
        }
        if let Some(value) = s.property("join_pushdown_automatic_max_table_size") {
            let V::Varchar(v) = value else {
                anyhow::bail!("Invalid join table size")
            };
            self.max_bytes = Some(
                novarocks_config_value::parse_data_size(v)
                    .ok()
                    .context("Invalid join table size")?,
            );
        }
        Ok(self)
    }
    pub fn capability(self) -> RelationPushdown {
        if !self.join {
            RelationPushdown::Unary
        } else if self.strategy == "EAGER" {
            RelationPushdown::Eager
        } else if self.statistics {
            RelationPushdown::Automatic
        } else {
            RelationPushdown::Unary
        }
    }
}
