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

//! Ordered selectors, their variables and their target groups.

use std::collections::BTreeMap;

use novarocks_config_value::DurationValue;
use novarocks_java_pattern::JavaPattern;
use novarocks_resource_group_types::QueryType;
use serde_json::Value;

use crate::fields::Fields;
use crate::groups::{GroupId, Segment};
use crate::{ContentError, FileConfiguration};

/// One selector. A statement has to meet every present condition.
#[derive(Debug)]
pub struct Selector {
    pub user: Option<JavaPattern>,
    pub user_group: Option<JavaPattern>,
    pub original_user: Option<JavaPattern>,
    pub authenticated_user: Option<JavaPattern>,
    pub source: Option<JavaPattern>,
    pub query_text: Option<JavaPattern>,
    pub query_type: Option<QueryTypeCondition>,
    /// The request must have all of these tags.
    pub client_tags: Vec<String>,
    pub resource_estimates: Option<ResourceEstimates>,
    /// Every variable that this selector defines.
    pub variables: BTreeMap<String, VariableSource>,
    /// The target group from its root down.
    pub target: Vec<Target>,
    capture_fields: [bool; PatternField::ALL.len()],
}

#[derive(Debug)]
pub struct Target {
    pub name: Segment,
    pub group: GroupId,
}

/// A condition whose named groups become variables.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PatternField {
    User,
    OriginalUser,
    AuthenticatedUser,
    Source,
    QueryText,
}

impl PatternField {
    pub(crate) const ALL: [Self; 5] = [
        Self::User,
        Self::OriginalUser,
        Self::AuthenticatedUser,
        Self::Source,
        Self::QueryText,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::OriginalUser => "originalUser",
            Self::AuthenticatedUser => "authenticatedUser",
            Self::Source => "source",
            Self::QueryText => "queryText",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VariableSource {
    User,
    Source,
    /// A capturing group of one condition, by its number.
    Capture {
        field: PatternField,
        group: usize,
    },
}

/// Trino validates the uppercased spelling, then matches the original spelling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryTypeCondition {
    Is(QueryType),
    /// An uppercase expansion passed validation but cannot match character by character.
    Never,
}

fn parse_query_type(text: &str) -> Option<QueryTypeCondition> {
    let kind = match text.to_uppercase().as_str() {
        "SELECT" => QueryType::Select,
        "EXPLAIN" => QueryType::Explain,
        "DESCRIBE" => QueryType::Describe,
        "INSERT" => QueryType::Insert,
        "UPDATE" => QueryType::Update,
        "DELETE" => QueryType::Delete,
        "ANALYZE" => QueryType::Analyze,
        "DATA_DEFINITION" => QueryType::DataDefinition,
        "ALTER_TABLE_EXECUTE" => QueryType::AlterTableExecute,
        "MERGE" => QueryType::Merge,
        _ => return None,
    };
    Some(if text.chars().all(|c| c.to_uppercase().len() == 1) {
        QueryTypeCondition::Is(kind)
    } else {
        QueryTypeCondition::Never
    })
}

/// A present range requires the request to carry that estimate, even when the
/// range has no bounds.
#[derive(Clone, Copy, Debug, Default)]
pub struct ResourceEstimates {
    pub execution_time: Option<Range<DurationValue>>,
    pub cpu_time: Option<Range<DurationValue>>,
    pub peak_memory: Option<Range<u64>>,
}

/// Both bounds are inclusive.
#[derive(Clone, Copy, Debug)]
pub struct Range<T> {
    pub min: Option<T>,
    pub max: Option<T>,
}

impl Selector {
    pub(crate) fn needs_capture(&self, field: PatternField) -> bool {
        self.capture_fields[field as usize]
    }

    pub fn pattern(&self, field: PatternField) -> Option<&JavaPattern> {
        match field {
            PatternField::User => &self.user,
            PatternField::OriginalUser => &self.original_user,
            PatternField::AuthenticatedUser => &self.authenticated_user,
            PatternField::Source => &self.source,
            PatternField::QueryText => &self.query_text,
        }
        .as_ref()
    }
}

pub(crate) fn read(
    configuration: &FileConfiguration,
    mut fields: Fields,
) -> Result<Selector, ContentError> {
    let mut selector = Selector {
        user: pattern(&mut fields, "user")?,
        user_group: pattern(&mut fields, "userGroup")?,
        original_user: pattern(&mut fields, "originalUser")?,
        authenticated_user: pattern(&mut fields, "authenticatedUser")?,
        source: pattern(&mut fields, "source")?,
        query_text: pattern(&mut fields, "queryText")?,
        query_type: fields
            .text("queryType")?
            .map(|text| {
                parse_query_type(&text).ok_or_else(|| {
                    fields.error("queryType", "Expected a Trino query type such as SELECT")
                })
            })
            .transpose()?,
        client_tags: client_tags(&mut fields)?,
        resource_estimates: resource_estimates(&mut fields)?,
        variables: BTreeMap::new(),
        target: Vec::new(),
        capture_fields: [false; PatternField::ALL.len()],
    };
    let target = fields.required_text("group")?;
    fields.finish()?;

    selector.variables = variables(&selector, &fields)?;
    selector.target = locate(configuration, &fields, &target)?;
    for name in selector
        .target
        .iter()
        .flat_map(|level| level.name.variables())
    {
        match selector.variables.get(name) {
            None => {
                return Err(fields.error("group", format!("Variable {name} is not defined")));
            }
            Some(VariableSource::Capture { field, group }) => {
                selector
                    .pattern(*field)
                    .expect("the condition defined this variable")
                    .check_capture(*group)
                    .map_err(|error| fields.error(field.name(), error.to_string()))?;
                selector.capture_fields[*field as usize] = true;
            }
            Some(VariableSource::User | VariableSource::Source) => {}
        }
    }
    Ok(selector)
}

/// An empty expression is the same as an omitted condition.
fn pattern(fields: &mut Fields, field: &str) -> Result<Option<JavaPattern>, ContentError> {
    fields
        .text(field)?
        .filter(|text| !text.is_empty())
        .map(|text| {
            JavaPattern::compile(&text).map_err(|error| fields.error(field, error.to_string()))
        })
        .transpose()
}

fn client_tags(fields: &mut Fields) -> Result<Vec<String>, ContentError> {
    fields
        .list("clientTags")?
        .unwrap_or_default()
        .into_iter()
        .map(|(path, value)| match value {
            Value::String(tag) => Ok(tag),
            _ => Err(ContentError::at(path, "Expected a string")),
        })
        .collect()
}

fn resource_estimates(fields: &mut Fields) -> Result<Option<ResourceEstimates>, ContentError> {
    let Some(mut fields) = fields.object("selectorResourceEstimate")? else {
        return Ok(None);
    };
    let estimates = ResourceEstimates {
        execution_time: range(&mut fields, "executionTime", Fields::duration)?,
        cpu_time: range(&mut fields, "cpuTime", Fields::duration)?,
        peak_memory: range(&mut fields, "peakMemory", Fields::data_size)?,
    };
    fields.finish()?;
    Ok(Some(estimates))
}

fn range<T>(
    fields: &mut Fields,
    field: &str,
    bound: fn(&mut Fields, &str) -> Result<Option<T>, ContentError>,
) -> Result<Option<Range<T>>, ContentError> {
    let Some(mut fields) = fields.object(field)? else {
        return Ok(None);
    };
    let range = Range {
        min: bound(&mut fields, "min")?,
        max: bound(&mut fields, "max")?,
    };
    fields.finish()?;
    Ok(Some(range))
}

fn variables(
    selector: &Selector,
    fields: &Fields,
) -> Result<BTreeMap<String, VariableSource>, ContentError> {
    let mut variables = BTreeMap::from([
        ("USER".to_owned(), VariableSource::User),
        ("SOURCE".to_owned(), VariableSource::Source),
    ]);
    for field in PatternField::ALL {
        let Some(pattern) = selector.pattern(field) else {
            continue;
        };
        for (name, group) in pattern.named_groups() {
            let source = VariableSource::Capture { field, group };
            if variables.insert(name.to_owned(), source).is_some() {
                return Err(fields.error(
                    field.name(),
                    format!("Variable {name} is already defined in this selector"),
                ));
            }
        }
    }
    Ok(variables)
}

/// Follow the names literally. A template never matches another static name.
fn locate(
    configuration: &FileConfiguration,
    fields: &Fields,
    text: &str,
) -> Result<Vec<Target>, ContentError> {
    let mut siblings = configuration.roots();
    let mut target = Vec::new();
    for name in text.split('.') {
        let name = Segment::parse(name).map_err(|reason| fields.error("group", reason))?;
        let group = siblings
            .iter()
            .copied()
            .find(|id| configuration.group(*id).name == name)
            .ok_or_else(|| {
                fields.error(
                    "group",
                    format!("No configured group matches {name} in {text}"),
                )
            })?;
        siblings = &configuration.group(group).children;
        target.push(Target { name, group });
    }
    Ok(target)
}
