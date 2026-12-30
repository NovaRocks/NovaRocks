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

//! Role-local preparation of Trino-compatible deployment configuration.

mod node_properties;
mod properties;
mod references;

mod cache_managers;
mod catalog_batch;
mod catalog_declaration;
mod catalog_files;
mod catalog_scope_files;
mod declarations;
pub(crate) mod effective;
pub(crate) mod http;
mod impact;
mod plugins;
mod report;
mod resource;
mod resource_groups;
pub(crate) use resource::protection_request;
mod role_directory;
mod value;
mod web_ui;

pub use cache_managers::{PreparedCacheManagers, PreparedMemoryCache};
pub(crate) use catalog_batch::prepare_role_catalogs;
pub use catalog_batch::{
    PreparedCatalogDeployment, PreparedRoleCatalog, PreparedRoleIcebergCatalog, RoleIcebergCatalog,
};
pub use catalog_declaration::{
    IcebergRoleInputs, PreparedIcebergDeclaration, prepare_iceberg_catalog_definition,
};
pub use catalog_files::CatalogFiles;
pub use catalog_scope_files::{
    ICEBERG_DATA_SCOPE_FILE, ICEBERG_METADATA_SCOPE_FILE, prepare_iceberg_ecs_scopes,
};
pub(crate) use declarations::{DISCOVERY_URI, declared, public_declaration, roles_include};
pub use declarations::{
    DeclarationRegistry, DefaultPolicy, Policy, PropertyDeclaration, RegistryError, Roles,
    ValueSyntax,
};
pub(crate) use plugins::prepare_role_plugins;
pub(crate) use report::LauncherOverride;
pub use report::{
    ContentOrigin, DefaultSource, Diagnostic, DiagnosticKind, EffectiveReport, FilePurpose, Impact,
    PluginReport, PluginState, PropertiesFailure, PropertyDefault, PropertyReport, PropertyStatus,
    ReferenceUse, RuntimeState, Source,
};
pub use resource::{
    CapacityBasis, ConstraintKind, ProtectionConstraint, ProtectionKey, ProtectionMetric,
    ProtectionMode, ProtectionReport, ProtectionRequest, ProtectionScope, ProtectionStatus,
};

pub use references::WholeReferenceIdentity;
pub(crate) use role_directory::{
    DEFAULT_COORDINATOR_HINT, RoleDirectory, RoleObservation, RoleValue, cli_source,
    process_data_dir,
};

/// Exercise the production byte parser and deployment checks in cross-crate tests.
#[cfg(novarocks_dev_controls)]
pub fn resource_group_manager_for_test(
    bytes: &[u8],
) -> Result<
    std::sync::Arc<dyn novarocks_query_admission::ConfigurationManager>,
    novarocks_file_resource_groups::ContentError,
> {
    resource_groups::prepare(bytes).map_err(|(_, error)| error)
}
