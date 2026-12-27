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

//! SQL preparation and constant evaluation share each fixture's checked authors.
use super::*;
use novarocks_functions::{EngineFunctionCatalog, FunctionBundleContributor, testkit};

pub fn test_required_constant_interpreter() -> RequiredConstantInterpreter {
    RequiredConstantInterpreter::new(
        testkit::installed_bundles(&[&testkit::TextIdentity]),
        crate::preparation::completion_fixture::test_constant_policy(),
    )
}

pub fn test_constant_functions(
    bundles: &[&dyn FunctionBundleContributor],
) -> (RequiredConstantInterpreter, Arc<EngineFunctionCatalog>) {
    let sealed = testkit::installed_bundles(bundles);
    let metadata = Arc::new(sealed.metadata().clone());
    let interpreter = RequiredConstantInterpreter::new(
        sealed,
        crate::preparation::completion_fixture::test_constant_policy(),
    );
    (interpreter, metadata)
}
