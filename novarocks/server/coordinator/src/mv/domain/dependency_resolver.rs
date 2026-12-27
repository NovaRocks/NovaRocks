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

use crate::mv::domain::analysis::ResolvedTableRef;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_mv::dependency::{
    MvDependencyObjectRef, MvDependencyObjectType, MvDependencyStorageEngine,
};
use novarocks_mv::persistence::dependency::CreateMvDependencyRequest;

#[derive(Debug)]
pub(crate) struct ResolvedCreateMvDependencies {
    pub(crate) base_refs: Vec<TableIdentity>,
    pub(crate) dependencies: Vec<CreateMvDependencyRequest>,
}

pub(crate) fn resolve_create_mv_dependencies(
    resolved_refs: &[ResolvedTableRef],
    created_at_ms: i64,
) -> Result<ResolvedCreateMvDependencies, String> {
    let mut base_refs = Vec::new();
    let mut dependencies = Vec::new();
    for table_ref in resolved_refs {
        match table_ref {
            ResolvedTableRef::Iceberg {
                catalog,
                namespace,
                table,
            } => {
                let base = TableIdentity {
                    catalog: catalog.clone(),
                    namespace: namespace.clone(),
                    table: table.clone(),
                };
                base_refs.push(base);
                // These are occurrence-preserving locators, not exact object
                // facts. CREATE classifies dependencies only after D has been
                // bound to connector identities in the product transaction.
                let upstream = MvDependencyObjectRef {
                    catalog: Some(catalog.clone()),
                    database_or_namespace: namespace.clone(),
                    name: table.clone(),
                    object_type: MvDependencyObjectType::Unclassified,
                    storage_engine: MvDependencyStorageEngine::Unclassified,
                };
                dependencies.push(CreateMvDependencyRequest {
                    upstream,
                    created_at_ms,
                });
            }
            ResolvedTableRef::Unsupported { display_name } => {
                return Err(format!(
                    "materialized view base table `{display_name}` requires an external catalog; internal tables are not supported"
                ));
            }
        }
    }
    Ok(ResolvedCreateMvDependencies {
        base_refs,
        dependencies,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_query_has_no_dependencies() {
        let resolved = resolve_create_mv_dependencies(&[], 123).unwrap();
        assert!(resolved.base_refs.is_empty());
        assert!(resolved.dependencies.is_empty());
    }

    #[test]
    fn create_preserves_repeated_locators_without_guessing_dependency_kind() {
        let source = ResolvedTableRef::Iceberg {
            catalog: "ice".to_string(),
            namespace: "sales".to_string(),
            table: "orders".to_string(),
        };
        let resolved = resolve_create_mv_dependencies(&[source.clone(), source], 123)
            .expect("CREATE retains source locator occurrences");

        assert_eq!(resolved.base_refs.len(), 2);
        assert_eq!(resolved.base_refs[0], resolved.base_refs[1]);
        assert_eq!(resolved.dependencies.len(), 2);
        for dependency in resolved.dependencies {
            assert_eq!(
                dependency.upstream.object_type,
                MvDependencyObjectType::Unclassified
            );
            assert_eq!(
                dependency.upstream.storage_engine,
                MvDependencyStorageEngine::Unclassified
            );
            assert_eq!(dependency.created_at_ms, 123);
        }
    }

    #[test]
    fn internal_mv_base_table_is_rejected() {
        let error = resolve_create_mv_dependencies(
            &[ResolvedTableRef::Unsupported {
                display_name: "sales.orders".to_string(),
            }],
            1,
        )
        .expect_err("internal MV base tables must stay unsupported");

        assert_eq!(
            error,
            "materialized view base table `sales.orders` requires an external catalog; internal tables are not supported"
        );
    }
}
