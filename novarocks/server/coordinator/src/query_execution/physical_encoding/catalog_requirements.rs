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

use std::collections::BTreeSet;

use novarocks_connector_contract::CatalogHandle;
use novarocks_physical_plan::FragmentPackage;
use novarocks_type_contract::{CompileCheckpoints, CompileControlError};

/// Placement uses only the bindings present in this checked package.
/// A layout-key sender may consume a writer catalog with no writer node.
pub(super) fn required_catalogs(
    package: &FragmentPackage,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeSet<CatalogHandle>, CompileControlError> {
    let scans = package
        .scans()
        .values()
        .map(|scan| scan.scan().recipe().binding().catalog_handle());
    let writes = package
        .writes()
        .values()
        .map(|recipe| recipe.binding().catalog_handle());
    let layouts = package
        .layouts()
        .values()
        .map(|recipe| recipe.binding().catalog_handle());
    let mut required = BTreeSet::new();
    for handle in scans.chain(writes).chain(layouts) {
        work.step()?;
        required.insert(handle.clone());
    }
    Ok(required)
}
