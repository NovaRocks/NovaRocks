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

use std::sync::LazyLock;

use novarocks_functions::{EngineFunctionCatalogBuilder, PureEngineFunctionCatalog};

mod variant;

fn installed_catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOGUE: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        novarocks_value_functions::contribute_values(&mut builder).unwrap();
        builder.finish_partial_scalars().unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata.definitions() {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOGUE
}
