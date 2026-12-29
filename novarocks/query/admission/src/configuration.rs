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

use crate::{AdmissionConfig, AdmissionError};
pub use novarocks_resource_group_types::{QueryPriority, ResourceGroupPath, SelectionCriteria};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulingPolicy {
    Fair,
    Weighted,
    WeightedFair,
    QueryPriority,
}

/// A file group with no explicit limit uses Fraction(1.0). Only the
/// default manager disables the memory condition.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum SoftMemoryLimit {
    #[default]
    Disabled,
    Bytes(u64),
    Fraction(f64),
}

#[derive(Clone, Copy, Debug)]
pub struct GroupSettings {
    pub hard_concurrency_limit: u32,
    pub soft_concurrency_limit: Option<u32>,
    pub max_queued: Option<u32>,
    pub scheduling_policy: Option<SchedulingPolicy>,
    pub scheduling_weight: Option<u32>,
    pub quotas: crate::QuotaSettings,
    pub soft_memory_limit: SoftMemoryLimit,
    pub jmx_export: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpansionFailure {
    MissingCapture,
    EmptySegment,
}

pub trait ConfigurationManager: Send + Sync {
    fn select(
        &self,
        criteria: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure>;
}

/// Configuration is local, immutable and called under the scheduler lock.
pub trait SelectedGroup: Send + Sync {
    fn path(&self) -> ResourceGroupPath;
    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>>;
    fn configure(&self) -> Result<GroupSettings, AdmissionError>;
}

pub struct DefaultGroup {
    path: ResourceGroupPath,
    settings: GroupSettings,
}
impl DefaultGroup {
    pub(crate) fn new(config: &AdmissionConfig) -> Self {
        Self {
            path: ResourceGroupPath::new(vec!["global".to_owned()].into(), 1),
            settings: GroupSettings {
                hard_concurrency_limit: config.query_concurrency_limit as u32,
                soft_concurrency_limit: None,
                max_queued: Some(config.waiting_limit as u32),
                scheduling_policy: None,
                scheduling_weight: None,
                quotas: Default::default(),
                soft_memory_limit: SoftMemoryLimit::Disabled,
                jmx_export: false,
            },
        }
    }
}
impl SelectedGroup for DefaultGroup {
    fn path(&self) -> ResourceGroupPath {
        self.path.clone()
    }
    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        None
    }
    fn configure(&self) -> Result<GroupSettings, AdmissionError> {
        Ok(self.settings)
    }
}

/// Default mode binds the only group at scheduler construction.
pub enum ResourceGroup {
    Default,
    File(Box<dyn SelectedGroup>),
}
pub struct StatementScheduling {
    pub group: ResourceGroup,
    pub priority: QueryPriority,
}
impl StatementScheduling {
    pub fn for_default_group() -> Self {
        Self {
            group: ResourceGroup::Default,
            priority: QueryPriority::DEFAULT,
        }
    }
}

pub(crate) enum Manager {
    Default(DefaultGroup),
    File(std::sync::Arc<dyn ConfigurationManager>),
}
impl Manager {
    pub(crate) fn select(
        &self,
        criteria: SelectionCriteria<'_>,
    ) -> Result<ResourceGroup, AdmissionError> {
        match self {
            Self::Default(_) => Ok(ResourceGroup::Default),
            Self::File(manager) => manager
                .select(criteria)
                .map_err(AdmissionError::Expansion)?
                .map(ResourceGroup::File)
                .ok_or(AdmissionError::NoMatchingGroup),
        }
    }
    pub(crate) fn binding<'a>(
        &'a self,
        selected: &'a ResourceGroup,
    ) -> Result<&'a dyn SelectedGroup, AdmissionError> {
        match (self, selected) {
            (Self::Default(group), ResourceGroup::Default) => Ok(group),
            (Self::File(_), ResourceGroup::File(group)) => Ok(group.as_ref()),
            _ => Err(AdmissionError::InvalidGroupContext),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueLimit {
    Default,
    File { blocked_depth: usize },
}
