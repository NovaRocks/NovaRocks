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

//! Choose one rule and expand its target while the request is borrowed.

use std::cmp::Ordering;
use std::sync::Arc;

use novarocks_config_value::DurationValue;
use novarocks_java_pattern::Captures;
use novarocks_resource_group_types::{RequestEstimates, SelectionCriteria};

use crate::{
    FileConfiguration, PatternField, QueryTypeCondition, Range, ResourceEstimates,
    SchedulingPolicy, SegmentPart, Selector, SoftMemoryLimit, VariableSource,
};

/// The first matching rule could not produce a path. Never continue to a later rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpansionError {
    MissingCapture,
    EmptySegment,
}

/// Values declared at this level, including omissions. Quota periods belong to the file.
#[derive(Clone, Copy, Debug)]
pub struct GroupSettings {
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
    pub cpu_quota_period: Option<DurationValue>,
    pub physical_data_scan_quota_period: Option<DurationValue>,
}

#[derive(Clone, Copy)]
struct Context {
    rule_index: usize,
    depth: usize,
}

/// The actual group name is a sequence of segments. Dots in a value are data.
pub struct FileSelection {
    configuration: Arc<FileConfiguration>,
    segments: Arc<[String]>,
    context: Context,
}

impl FileSelection {
    pub fn shared_path(&self) -> novarocks_resource_group_types::ResourceGroupPath {
        novarocks_resource_group_types::ResourceGroupPath::new(
            self.segments.clone(),
            self.context.depth,
        )
    }

    pub fn path(&self) -> &[String] {
        &self.segments[..self.context.depth]
    }

    /// Keep the binding of the original selection while shortening the actual path.
    pub fn parent_context(&self) -> Option<Self> {
        let Context { rule_index, depth } = self.context;
        (depth > 1).then(|| Self {
            configuration: self.configuration.clone(),
            segments: self.segments.clone(),
            context: Context {
                rule_index,
                depth: depth - 1,
            },
        })
    }

    /// Location of the bound template, independent of expanded user segments.
    pub fn template_path(&self) -> String {
        let Context { rule_index, depth } = self.context;
        self.configuration
            .group_path(self.configuration.selectors()[rule_index].target[depth - 1].group)
    }

    /// Read the bound template directly. Different templates can yield the same path.
    pub fn configure(&self) -> GroupSettings {
        let Context { rule_index, depth } = self.context;
        let rule = &self.configuration.selectors()[rule_index];
        let group = self.configuration.group(rule.target[depth - 1].group);
        GroupSettings {
            hard_concurrency_limit: group.hard_concurrency_limit,
            soft_concurrency_limit: group.soft_concurrency_limit,
            max_queued: group.max_queued,
            scheduling_policy: group.scheduling_policy,
            scheduling_weight: group.scheduling_weight,
            soft_memory_limit: group.soft_memory_limit,
            soft_cpu_limit: group.soft_cpu_limit,
            hard_cpu_limit: group.hard_cpu_limit,
            hard_physical_data_scan_limit: group.hard_physical_data_scan_limit,
            jmx_export: group.jmx_export,
            cpu_quota_period: self.configuration.cpu_quota_period(),
            physical_data_scan_quota_period: self.configuration.physical_data_scan_quota_period(),
        }
    }
}

impl FileConfiguration {
    /// Return the first match, or None if all rules missed.
    pub fn select(
        self: &Arc<Self>,
        criteria: SelectionCriteria<'_>,
    ) -> Result<Option<FileSelection>, ExpansionError> {
        for (rule_index, rule) in self.selectors().iter().enumerate() {
            if let Some(captures) = rule.match_conditions(&criteria) {
                let segments = rule.expand(&criteria, &captures)?;
                let context = Context {
                    rule_index,
                    depth: segments.len(),
                };
                return Ok(Some(FileSelection {
                    configuration: self.clone(),
                    segments,
                    context,
                }));
            }
        }
        Ok(None)
    }
}

type FieldCaptures<'a> = [Option<Captures<'a>>; PatternField::ALL.len()];

impl Selector {
    fn match_conditions<'a>(&self, request: &SelectionCriteria<'a>) -> Option<FieldCaptures<'a>> {
        let mut captures = [const { None }; PatternField::ALL.len()];
        let mut check = |field, text: &'a str| {
            if let Some(pattern) = self.pattern(field) {
                if self.needs_capture(field) {
                    captures[field as usize] = Some(pattern.captures(text)?);
                } else if !pattern.is_match(text) {
                    return None;
                }
            }
            Some(())
        };
        check(PatternField::User, request.user)?;
        check(PatternField::OriginalUser, request.original_user)?;
        check(
            PatternField::AuthenticatedUser,
            request.authenticated_user.unwrap_or_default(),
        )?;
        check(PatternField::Source, request.source.unwrap_or_default())?;
        if let Some(pattern) = &self.user_group {
            request
                .groups
                .iter()
                .any(|group| pattern.is_match(group))
                .then_some(())?;
        }
        check(PatternField::QueryText, request.query_text)?;
        match self.query_type {
            Some(QueryTypeCondition::Never) => return None,
            Some(QueryTypeCondition::Is(kind)) if request.query_type != Some(kind) => return None,
            _ => {}
        }
        if let Some(ranges) = self.resource_estimates {
            ranges.matches(request.estimates).then_some(())?;
        }
        self.client_tags
            .iter()
            .all(|tag| request.client_tags.contains(tag))
            .then_some(captures)
    }

    fn expand(
        &self,
        request: &SelectionCriteria<'_>,
        captures: &FieldCaptures<'_>,
    ) -> Result<Arc<[String]>, ExpansionError> {
        let mut path = Vec::with_capacity(self.target.len());
        for level in &self.target {
            let mut segment = String::new();
            for part in level.name.parts() {
                let value = match part {
                    SegmentPart::Literal(text) => text.as_str(),
                    SegmentPart::Variable(name) => match self.variables[name] {
                        VariableSource::User => request.user,
                        VariableSource::Source => request.source.unwrap_or_default(),
                        VariableSource::Capture { field, group } => captures[field as usize]
                            .as_ref()
                            .expect("target references this field")
                            .get(group)
                            .ok_or(ExpansionError::MissingCapture)?,
                    },
                };
                segment.push_str(value);
            }
            if segment.is_empty() {
                return Err(ExpansionError::EmptySegment);
            }
            path.push(segment);
        }
        Ok(path.into())
    }
}

impl ResourceEstimates {
    fn matches(&self, request: RequestEstimates) -> bool {
        let time = |millis: u64, bound: DurationValue| (millis as f64).total_cmp(&bound.millis());
        within(self.execution_time, request.execution_millis, time)
            && within(self.cpu_time, request.cpu_millis, time)
            && within(self.peak_memory, request.peak_bytes, |bytes, bound| {
                bytes.cmp(&bound)
            })
    }
}

/// Even an unbounded range requires the corresponding estimate.
fn within<T: Copy, U: Copy>(
    range: Option<Range<T>>,
    request: Option<U>,
    compare: impl Fn(U, T) -> Ordering,
) -> bool {
    let Some(range) = range else { return true };
    let Some(value) = request else { return false };
    range.min.is_none_or(|min| compare(value, min).is_ge())
        && range.max.is_none_or(|max| compare(value, max).is_le())
}
