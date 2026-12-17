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

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
};

mod assert_true;
mod sleep;

pub struct SystemFunctions;

impl FunctionBundleContributor for SystemFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_name_diagnostic(
            "version",
            novarocks_functions::NameDiagnostic::Unavailable,
        )?;
        sleep::register(builder)?;
        assert_true::register(builder)?;
        builder.register_session_scalar(novarocks_functions::SessionScalar::current_groups())
    }
}
