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

mod fixtures;
mod group_tree;
mod official_samples;
mod selection;
mod selectors;
mod values;

use novarocks_file_resource_groups::{ContentError, FileConfiguration};
use serde_json::{Value, json};

fn parse(document: &Value) -> Result<FileConfiguration, ContentError> {
    FileConfiguration::parse(document.to_string().as_bytes())
}

fn accepted(document: &Value) -> FileConfiguration {
    parse(document).unwrap_or_else(|error| panic!("{document}: {error}"))
}

fn refused(document: &Value, path: &str, reason: &str) {
    let error = parse(document).expect_err(&document.to_string());
    assert_eq!(error.path.as_deref(), Some(path), "{document}: {error}");
    assert!(error.reason.contains(reason), "{document}: {error}");
}

/// Put `fields` over a valid group.
fn group(name: &str, fields: Value) -> Value {
    let mut group = json!({"name": name, "hardConcurrencyLimit": 1});
    group
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    group
}

fn file(groups: Vec<Value>, selectors: Vec<Value>) -> Value {
    json!({"rootGroups": groups, "selectors": selectors})
}
