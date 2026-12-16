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

use novarocks_http_access::Method;
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Default)]
pub enum Mapping {
    #[default]
    Identity,
    Pattern(String),
    File(PathBuf),
}

#[derive(Clone)]
pub struct PasswordFile {
    pub path: PathBuf,
    pub refresh: Duration,
    pub cache_size: usize,
}

#[derive(Clone, Copy)]
pub enum GroupCase {
    Keep,
    Lower,
    Upper,
}

#[derive(Clone)]
pub struct GroupFile {
    pub path: PathBuf,
    pub refresh: Duration,
    pub case: GroupCase,
}

#[derive(Clone)]
pub struct AuthenticationConfig {
    pub https_methods: Vec<Method>,
    pub allow_insecure_http: bool,
    pub management_user: Option<String>,
    pub management_https: bool,
    pub insecure_mapping: Mapping,
    pub password_mapping: Mapping,
    pub passwords: Vec<PasswordFile>,
    pub groups: Option<GroupFile>,
}
