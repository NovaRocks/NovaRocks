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

//! Install only the functions requested by a lowering fixture. The test binaries
//! supply the real bundles so the compiler keeps its production dependencies.

use novarocks_functions::{
    EngineFunctionCatalog, FunctionBundleContributor, FunctionKind, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, installed_functions, scalar_subset},
};
use novarocks_scalar_types::OperatorFunction;
use std::sync::OnceLock;

type Bundle = &'static (dyn FunctionBundleContributor + Sync);

pub struct Catalogues {
    numeric: Bundle,
    value: Bundle,
    relational: [Bundle; 3],
    rng: OnceLock<PureEngineFunctionCatalog>,
    controls: OnceLock<EngineFunctionCatalog>,
    predicates: OnceLock<EngineFunctionCatalog>,
    relations: OnceLock<EngineFunctionCatalog>,
}

impl Catalogues {
    pub const fn new(numeric: Bundle, value: Bundle, relational: [Bundle; 3]) -> Self {
        Self {
            numeric,
            value,
            relational,
            rng: OnceLock::new(),
            controls: OnceLock::new(),
            predicates: OnceLock::new(),
            relations: OnceLock::new(),
        }
    }

    pub fn rng_subset(&self) -> PureEngineFunctionCatalog {
        self.rng
            .get_or_init(|| scalar_subset(&bundle_metadata(&[self.numeric]), &["rand"]))
            .clone()
    }

    pub fn controls(&self, names: &[&str]) -> PureEngineFunctionCatalog {
        let metadata = self
            .controls
            .get_or_init(|| bundle_metadata(&[self.numeric, self.value]));
        scalar_subset(metadata, names)
    }

    pub fn predicate(&self, operator: OperatorFunction) -> PureEngineFunctionCatalog {
        let metadata = self
            .predicates
            .get_or_init(|| bundle_metadata(&[self.value]));
        scalar_subset(metadata, &[operator.catalog_name()])
    }

    pub fn relational_metadata(&self) -> &EngineFunctionCatalog {
        self.relations.get_or_init(|| {
            let [aggregate, window, collection] = self.relational;
            bundle_metadata(&[aggregate, window, collection])
        })
    }

    pub fn relational(&self, calls: &[(&str, FunctionKind)]) -> PureEngineFunctionCatalog {
        relational(self.relational_metadata(), calls)
    }
}

pub(super) fn relational(
    metadata: &EngineFunctionCatalog,
    calls: &[(&str, FunctionKind)],
) -> PureEngineFunctionCatalog {
    installed_functions(|builder| {
        for &(name, kind) in calls {
            builder.register(metadata.definition(name, kind).unwrap().clone())?;
        }
        Ok(())
    })
}
