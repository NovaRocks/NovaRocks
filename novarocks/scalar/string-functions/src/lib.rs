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

//! Builtin scalar authors for ordinary text and binary values.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
};

mod reverse;
mod split;

pub struct StringFunctions;

impl FunctionBundleContributor for StringFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar("string-functions", reverse::definition()?)?;
        builder.register_partial_scalar("string-functions", split::definition()?)
    }
}
