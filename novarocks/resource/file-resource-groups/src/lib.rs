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

//! The JSON file of Trino's `file` resource group manager.
//!
//! This crate owns the meaning of that file: group templates, ordered selectors
//! and their variables. It reads no files and holds no running groups. A file
//! that Trino 484 accepts has the same meaning here or is refused.

// Design: ADR-0395 (docs/adr/ADR-0395-interpret-resource-group-files-as-trino-does.md)
mod fields;
mod groups;
// Design: ADR-0417 (docs/adr/ADR-0417-keep-resource-group-paths-and-template-bindings-together.md)
mod selection;
mod selectors;

use std::fmt;

use novarocks_config_value::DurationValue;

pub use groups::{GroupId, GroupTemplate, SchedulingPolicy, Segment, SegmentPart, SoftMemoryLimit};
pub use novarocks_resource_group_types::QueryType;
pub use selection::{ExpansionError, FileSelection, GroupSettings};
pub use selectors::{
    PatternField, QueryTypeCondition, Range, ResourceEstimates, Selector, Target, VariableSource,
};

/// A complete and checked file.
#[derive(Debug)]
pub struct FileConfiguration {
    cpu_quota_period: Option<DurationValue>,
    physical_data_scan_quota_period: Option<DurationValue>,
    /// Every group of the tree. [`GroupId`] refers to this list.
    groups: Vec<GroupTemplate>,
    roots: Vec<GroupId>,
    selectors: Vec<Selector>,
}

impl FileConfiguration {
    /// Parse the bytes of the file. Any error refuses the whole file.
    pub fn parse(bytes: &[u8]) -> Result<Self, ContentError> {
        let mut root = fields::Fields::new(fields::document(bytes)?, String::new())?;
        let root_groups = root.required_objects("rootGroups")?;
        let selectors = root.required_objects("selectors")?;
        let cpu_quota_period = root.duration("cpuQuotaPeriod")?;
        let physical_data_scan_quota_period = root.duration("physicalDataScanQuotaPeriod")?;
        root.finish()?;

        let mut tree = groups::Tree::default();
        let roots = tree.add_level(None, "rootGroups", root_groups)?;
        let mut configuration = Self {
            cpu_quota_period,
            physical_data_scan_quota_period,
            groups: tree.into_groups(),
            roots,
            selectors: Vec::new(),
        };
        configuration.check_groups()?;
        configuration.selectors = selectors
            .into_iter()
            .map(|selector| selectors::read(&configuration, selector))
            .collect::<Result<_, _>>()?;
        Ok(configuration)
    }

    pub fn selectors(&self) -> &[Selector] {
        &self.selectors
    }

    pub fn cpu_quota_period(&self) -> Option<DurationValue> {
        self.cpu_quota_period
    }

    pub fn physical_data_scan_quota_period(&self) -> Option<DurationValue> {
        self.physical_data_scan_quota_period
    }

    pub fn group(&self, id: GroupId) -> &GroupTemplate {
        &self.groups[id.0]
    }

    pub fn roots(&self) -> &[GroupId] {
        &self.roots
    }

    /// Every group, with parents before their children.
    pub fn groups(&self) -> impl Iterator<Item = (GroupId, &GroupTemplate)> {
        self.groups
            .iter()
            .enumerate()
            .map(|(index, group)| (GroupId(index), group))
    }

    /// The position of a group in the file, such as `rootGroups[0].subGroups[1]`.
    pub fn group_path(&self, id: GroupId) -> String {
        let (prefix, siblings) = match self.group(id).parent {
            None => ("rootGroups".to_owned(), &self.roots),
            Some(parent) => (
                format!("{}.subGroups", self.group_path(parent)),
                &self.group(parent).children,
            ),
        };
        let index = siblings
            .iter()
            .position(|sibling| *sibling == id)
            .expect("a group is listed by its parent");
        format!("{prefix}[{index}]")
    }
}

/// Where and why the file was refused.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContentError {
    /// The field, such as `selectors[6].source`. Syntax errors have no field.
    pub path: Option<String>,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub reason: String,
}

impl ContentError {
    fn at(path: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            path: Some(path.into()),
            line: None,
            column: None,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for ContentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(path) = &self.path {
            write!(formatter, "{path}: ")?;
        }
        if let (Some(line), Some(column)) = (self.line, self.column) {
            write!(formatter, "line {line} column {column}: ")?;
        }
        formatter.write_str(&self.reason)
    }
}

impl std::error::Error for ContentError {}
