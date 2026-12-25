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

//! Group templates and the rules between the groups of one tree.

use std::collections::HashSet;
use std::fmt;

use novarocks_config_value::{DurationValue, parse_data_size};

use crate::fields::Fields;
use crate::{ContentError, FileConfiguration};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct GroupId(pub(crate) usize);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulingPolicy {
    Fair,
    Weighted,
    WeightedFair,
    QueryPriority,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SoftMemoryLimit {
    Bytes(u64),
    /// A share of the cluster memory, from 0 to 1.
    Fraction(f64),
}

/// One configured group. `None` means that the file omits the field.
#[derive(Debug)]
pub struct GroupTemplate {
    pub parent: Option<GroupId>,
    pub children: Vec<GroupId>,
    pub name: Segment,
    pub hard_concurrency_limit: u32,
    pub soft_concurrency_limit: Option<u32>,
    pub max_queued: Option<u32>,
    pub scheduling_policy: Option<SchedulingPolicy>,
    pub scheduling_weight: Option<u32>,
    pub soft_memory_limit: Option<SoftMemoryLimit>,
    pub soft_cpu_limit: Option<DurationValue>,
    pub hard_cpu_limit: Option<DurationValue>,
    pub hard_physical_data_scan_limit: Option<u64>,
    pub jmx_export: Option<bool>,
}

impl GroupTemplate {
    pub fn effective_soft_concurrency_limit(&self) -> u32 {
        self.soft_concurrency_limit
            .unwrap_or(self.hard_concurrency_limit)
    }

    pub fn effective_max_queued(&self) -> u32 {
        self.max_queued.unwrap_or(0)
    }

    pub fn effective_soft_memory_limit(&self) -> SoftMemoryLimit {
        self.soft_memory_limit
            .unwrap_or(SoftMemoryLimit::Fraction(1.0))
    }
}

/// One level of a group name, such as `bi-${toolname}`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Segment {
    text: String,
    parts: Vec<SegmentPart>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SegmentPart {
    Literal(String),
    Variable(String),
}

impl Segment {
    pub(crate) fn parse(text: &str) -> Result<Self, &'static str> {
        if text.is_empty() {
            return Err("A group name cannot be empty");
        }
        if text.contains('.') {
            return Err("A group name cannot contain a dot");
        }
        let mut parts = Vec::new();
        let mut rest = text;
        while !rest.is_empty() {
            let literal = rest.find(['$', '{', '}']).unwrap_or(rest.len());
            if literal > 0 {
                parts.push(SegmentPart::Literal(rest[..literal].to_owned()));
                rest = &rest[literal..];
                continue;
            }
            let (name, after) = rest
                .strip_prefix("${")
                .and_then(|rest| rest.split_once('}'))
                .filter(|(name, _)| {
                    name.starts_with(|c: char| c.is_ascii_alphabetic())
                        && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
                })
                .ok_or("$, { and } are only allowed in a variable such as ${USER}")?;
            parts.push(SegmentPart::Variable(name.to_owned()));
            rest = after;
        }
        Ok(Self {
            text: text.to_owned(),
            parts,
        })
    }

    /// The text of the file. Two segments are the same when their texts are.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn parts(&self) -> &[SegmentPart] {
        &self.parts
    }

    pub fn variables(&self) -> impl Iterator<Item = &str> {
        self.parts.iter().filter_map(|part| match part {
            SegmentPart::Variable(name) => Some(name.as_str()),
            SegmentPart::Literal(_) => None,
        })
    }
}

impl fmt::Display for Segment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

#[derive(Default)]
pub(crate) struct Tree(Vec<GroupTemplate>);

impl Tree {
    pub fn into_groups(self) -> Vec<GroupTemplate> {
        self.0
    }

    /// Add sibling groups and everything below them. The JSON parser already
    /// limits how deep the groups can be nested.
    pub fn add_level(
        &mut self,
        parent: Option<GroupId>,
        level: &str,
        siblings: Vec<Fields>,
    ) -> Result<Vec<GroupId>, ContentError> {
        let mut names = HashSet::new();
        let mut ids = Vec::with_capacity(siblings.len());
        for mut fields in siblings {
            let (group, children) = read(&mut fields, parent)?;
            if !names.insert(group.name.as_str().to_owned()) {
                return Err(fields.error(
                    "name",
                    format!("Another group in the same {level} has this name"),
                ));
            }
            let id = GroupId(self.0.len());
            self.0.push(group);
            self.0[id.0].children = self.add_level(Some(id), "subGroups", children)?;
            ids.push(id);
        }
        Ok(ids)
    }
}

/// Read one group and check the rules inside it.
fn read(
    fields: &mut Fields,
    parent: Option<GroupId>,
) -> Result<(GroupTemplate, Vec<Fields>), ContentError> {
    let name = fields.required_text("name")?;
    let name = Segment::parse(&name).map_err(|reason| fields.error("name", reason))?;
    let hard = fields.integer("hardConcurrencyLimit")?;
    // The former name only counts without the current one.
    let former = fields.integer("maxRunning")?;
    let (field, hard) = match (hard, former) {
        (Some(hard), _) => ("hardConcurrencyLimit", hard),
        (None, Some(former)) => ("maxRunning", former),
        (None, None) => {
            return Err(fields.error("hardConcurrencyLimit", "This field is required"));
        }
    };
    let hard_concurrency_limit = nonnegative(fields, field, Some(hard))?.expect("a present value");
    let soft = fields.integer("softConcurrencyLimit")?;
    let soft_concurrency_limit = nonnegative(fields, "softConcurrencyLimit", soft)?;
    if soft_concurrency_limit.is_some_and(|soft| soft > hard_concurrency_limit) {
        return Err(fields.error(
            "softConcurrencyLimit",
            "The soft limit cannot be greater than the hard limit",
        ));
    }
    let max_queued = fields.integer("maxQueued")?;
    let max_queued = nonnegative(fields, "maxQueued", max_queued)?;
    let scheduling_policy = fields
        .text("schedulingPolicy")?
        .map(|policy| match policy.to_uppercase().as_str() {
            "FAIR" => Ok(SchedulingPolicy::Fair),
            "WEIGHTED" => Ok(SchedulingPolicy::Weighted),
            "WEIGHTED_FAIR" => Ok(SchedulingPolicy::WeightedFair),
            "QUERY_PRIORITY" => Ok(SchedulingPolicy::QueryPriority),
            _ => Err(fields.error(
                "schedulingPolicy",
                "Expected fair, weighted, weighted_fair or query_priority",
            )),
        })
        .transpose()?;
    let scheduling_weight = fields
        .integer("schedulingWeight")?
        .map(|weight| {
            u32::try_from(weight)
                .ok()
                .filter(|weight| *weight > 0)
                .ok_or_else(|| fields.error("schedulingWeight", "Expected a positive integer"))
        })
        .transpose()?;
    let soft_memory_limit = fields
        .text("softMemoryLimit")?
        .map(|limit| {
            soft_memory_limit(&limit).map_err(|reason| fields.error("softMemoryLimit", reason))
        })
        .transpose()?;
    let group = GroupTemplate {
        parent,
        children: Vec::new(),
        name,
        hard_concurrency_limit,
        soft_concurrency_limit,
        max_queued,
        scheduling_policy,
        scheduling_weight,
        soft_memory_limit,
        soft_cpu_limit: fields.duration("softCpuLimit")?,
        hard_cpu_limit: fields.duration("hardCpuLimit")?,
        hard_physical_data_scan_limit: fields.data_size("hardPhysicalDataScanLimit")?,
        jmx_export: fields.boolean("jmxExport")?,
    };
    let children = fields.objects("subGroups")?.unwrap_or_default();
    fields.finish()?;
    Ok((group, children))
}

fn nonnegative(
    fields: &Fields,
    field: &str,
    value: Option<i32>,
) -> Result<Option<u32>, ContentError> {
    value
        .map(|value| {
            u32::try_from(value).map_err(|_| fields.error(field, "The value cannot be negative"))
        })
        .transpose()
}

fn soft_memory_limit(text: &str) -> Result<SoftMemoryLimit, &'static str> {
    if let Some(percent) = text.strip_suffix('%').filter(|percent| is_percent(percent)) {
        let fraction = percent.parse::<f64>().expect("decimal digits") / 100.0;
        return if fraction <= 1.0 {
            Ok(SoftMemoryLimit::Fraction(fraction))
        } else {
            Err("The percentage cannot be greater than 100%")
        };
    }
    parse_data_size(text)
        .map(SoftMemoryLimit::Bytes)
        .map_err(|_| "Expected a percentage such as 80% or a data size such as 10GB")
}

/// One to three digits with an optional fraction.
fn is_percent(text: &str) -> bool {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (text, None),
    };
    whole.len() <= 3 && digits(whole) && fraction.is_none_or(digits)
}

impl FileConfiguration {
    /// Check the rules that involve other groups or the whole file.
    pub(crate) fn check_groups(&self) -> Result<(), ContentError> {
        for (id, group) in self.groups() {
            let refuse = |id, field: &str, reason: &str| {
                Err(ContentError::at(
                    format!("{}.{field}", self.group_path(id)),
                    reason,
                ))
            };
            let (soft, hard) = (group.soft_cpu_limit, group.hard_cpu_limit);
            if self.cpu_quota_period.is_none() && (soft.is_some() || hard.is_some()) {
                let field = if soft.is_some() {
                    "softCpuLimit"
                } else {
                    "hardCpuLimit"
                };
                return refuse(id, field, "A CPU limit requires cpuQuotaPeriod");
            }
            if let Some(soft) = soft {
                let Some(hard) = hard else {
                    return refuse(id, "softCpuLimit", "A soft CPU limit requires hardCpuLimit");
                };
                if soft.millis().total_cmp(&hard.millis()).is_gt() {
                    return refuse(
                        id,
                        "softCpuLimit",
                        "The soft limit cannot be greater than the hard limit",
                    );
                }
            }
            if group.hard_physical_data_scan_limit.is_some()
                && self.physical_data_scan_quota_period.is_none()
            {
                return refuse(
                    id,
                    "hardPhysicalDataScanLimit",
                    "A data scan limit requires physicalDataScanQuotaPeriod",
                );
            }

            let find_child = |weighted: bool| {
                group
                    .children
                    .iter()
                    .copied()
                    .find(|child| self.group(*child).scheduling_weight.is_some() == weighted)
            };
            match group.scheduling_policy {
                Some(SchedulingPolicy::Weighted | SchedulingPolicy::WeightedFair) => {
                    if let (Some(_), Some(child)) = (find_child(true), find_child(false)) {
                        return refuse(
                            child,
                            "schedulingWeight",
                            "Set a weight on all groups of this level or on none of them",
                        );
                    }
                }
                Some(SchedulingPolicy::Fair | SchedulingPolicy::QueryPriority) => {
                    if let Some(child) = find_child(true) {
                        return refuse(
                            child,
                            "schedulingWeight",
                            "A weight requires the weighted or weighted_fair policy on the parent group",
                        );
                    }
                }
                None => {}
            }
        }
        Ok(())
    }
}
