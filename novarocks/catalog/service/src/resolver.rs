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

//! Backend target resolution for standalone connector dispatch.
//!
//! This is the one place that maps a parsed SQL object name plus session
//! context into the backend name and normalized catalog/namespace/table
//! identifiers used by connector traits.

use crate::CatalogApplicationPort;
use novarocks_catalog_types::naming::{resolve_catalog_namespace_name, resolve_catalog_table_name};
use novarocks_connector_types::ConnectorName;
use novarocks_sql::semantic::ObjectName;

/// Preserve typed virtual-target refusal before any external catalog lookup.
/// Existing target/preparation diagnostics retain their original text channel.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TargetResolutionError {
    Message(String),
    Unsupported(novarocks_connector_types::ConnectorError),
}
impl From<String> for TargetResolutionError {
    fn from(message: String) -> Self {
        Self::Message(message)
    }
}
impl std::fmt::Display for TargetResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(message) => f.write_str(message),
            Self::Unsupported(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for TargetResolutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Message(_) => None,
            Self::Unsupported(error) => Some(error),
        }
    }
}
impl TargetResolutionError {
    pub fn into_service(self) -> novarocks_query::session_error::QueryServiceError {
        use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
        match self {
            Self::Message(message) => {
                QueryServiceError::new(QueryServiceErrorKind::Internal, message)
            }
            Self::Unsupported(error) => QueryServiceError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            ),
        }
    }
}
impl From<TargetResolutionError> for novarocks_query::api::CommandError {
    fn from(error: TargetResolutionError) -> Self {
        match error {
            TargetResolutionError::Message(message) => Self::from(message),
            TargetResolutionError::Unsupported(error) => {
                Self::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
            }
        }
    }
}
pub fn require_external_target(
    catalog: &str,
    namespace: &str,
) -> Result<(), TargetResolutionError> {
    if novarocks_sql::system_table::is_system_table_name(catalog, namespace) {
        return Err(TargetResolutionError::Unsupported(
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "system catalogs and information_schema have no mutable external table target",
            ),
        ));
    }
    Ok(())
}

pub use novarocks_query::service::table_operation::ResolvedTableTarget;
const DEFAULT_CATALOG_NAME: &str = "default_catalog";

fn is_default_catalog(value: &str) -> bool {
    value.eq_ignore_ascii_case(DEFAULT_CATALOG_NAME)
}

fn default_catalog_error() -> String {
    "default_catalog is not a user table catalog; create an external catalog and SET catalog before using persistent tables".to_string()
}

fn missing_current_catalog_error(kind: &str) -> String {
    format!(
        "{kind} requires an external catalog; create one and SET catalog before using persistent tables"
    )
}

fn reject_default_catalog_reference(
    name: &ObjectName,
    current_catalog: Option<&str>,
) -> Result<(), String> {
    if current_catalog.is_some_and(is_default_catalog)
        || name
            .parts
            .first()
            .is_some_and(|part| is_default_catalog(part))
    {
        return Err(default_catalog_error());
    }
    Ok(())
}

/// The single catalog fact target resolution needs: the optional catalog
/// application that admits a catalog name.
///
/// Core owns this contract because target resolution is a Core operation, but
/// it deliberately owns no implementation: every implementor is a
/// composition-side capability value that holds the port, so each `impl` lives
/// with its own owner instead of being gathered here.
pub trait CatalogAdmission {
    fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort>;
}

pub fn resolve_table_target(
    admission: &impl CatalogAdmission,
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<ResolvedTableTarget, TargetResolutionError> {
    let resolved = resolve_catalog_table_name(
        name.parts.as_slice(),
        // The local session catalog is used only to identify virtual
        // targets. Missing external selection is rejected below, before
        // any connector admission; it grants no default external target.
        Some(current_catalog.unwrap_or(DEFAULT_CATALOG_NAME)),
        current_database,
    )?;
    require_external_target(&resolved.catalog, &resolved.namespace)?;
    reject_default_catalog_reference(name, current_catalog)?;
    if current_catalog.is_none() && name.parts.len() <= 2 {
        return Err(missing_current_catalog_error("CREATE TABLE").into());
    }

    let connector_name = require_catalog_admission(admission, &resolved.catalog)?;
    Ok(ResolvedTableTarget {
        connector_name,
        catalog: resolved.catalog,
        namespace: resolved.namespace,
        table: resolved.table,
    })
}

pub fn resolve_existing_table_target(
    admission: &impl CatalogAdmission,
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<ResolvedTableTarget, TargetResolutionError> {
    resolve_observed_table_target(admission, name, current_catalog, current_database)
        .map(|(target, _)| target)
}

/// Remember the target before acquiring its planning pin, then verify that
/// the same generation still owns the name. Source and policy lookups use
/// the same statement tables, including when a storage observer is attached.
pub fn bind_write_target<P>(
    admission: &impl CatalogAdmission,
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        (),
    >,
    acquire: impl FnOnce(&str) -> Result<P, String>,
) -> Result<(ResolvedTableTarget, P), TargetResolutionError> {
    let (target, observed) =
        resolve_observed_table_target(admission, name, current_catalog, current_database)?;
    bindings.bind_catalog(&observed).map_err(str::to_owned)?;
    let pin = acquire(&target.catalog)?;
    bindings
        .bind_catalog(&require_catalog_observation(admission, &target.catalog)?)
        .map_err(str::to_owned)?;
    Ok((target, pin))
}

/// Keep the admission generation when the same statement also binds a source.
fn resolve_observed_table_target(
    admission: &impl CatalogAdmission,
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<(ResolvedTableTarget, crate::CatalogRuntimeObservation), TargetResolutionError> {
    let resolved = resolve_catalog_table_name(
        name.parts.as_slice(),
        // The local session catalog is used only to identify virtual
        // targets. Missing external selection is rejected below, before
        // any connector admission; it grants no default external target.
        Some(current_catalog.unwrap_or(DEFAULT_CATALOG_NAME)),
        current_database,
    )?;
    require_external_target(&resolved.catalog, &resolved.namespace)?;
    reject_default_catalog_reference(name, current_catalog)?;
    if current_catalog.is_none() && name.parts.len() <= 2 {
        return Err(missing_current_catalog_error("Table operation").into());
    }

    let observed = require_catalog_observation(admission, &resolved.catalog)?;
    Ok((
        ResolvedTableTarget {
            connector_name: observed.connector_name.clone(),
            catalog: resolved.catalog,
            namespace: resolved.namespace,
            table: resolved.table,
        },
        observed,
    ))
}

#[derive(Debug)]
pub struct NamespaceTarget {
    pub connector_name: ConnectorName,
    pub catalog: String,
    pub namespace: String,
}

pub fn resolve_namespace_target(
    admission: &impl CatalogAdmission,
    name: &ObjectName,
    current_catalog: Option<&str>,
) -> Result<NamespaceTarget, TargetResolutionError> {
    let resolved = resolve_catalog_namespace_name(
        name.parts.as_slice(),
        Some(current_catalog.unwrap_or(DEFAULT_CATALOG_NAME)),
    )?;
    require_external_target(&resolved.catalog, &resolved.namespace)?;
    reject_default_catalog_reference(name, current_catalog)?;
    if current_catalog.is_none() && name.parts.len() == 1 {
        return Err(missing_current_catalog_error("CREATE DATABASE").into());
    }

    let connector_name = require_catalog_admission(admission, &resolved.catalog)?;
    Ok(NamespaceTarget {
        connector_name,
        catalog: resolved.catalog,
        namespace: resolved.namespace,
    })
}

fn require_catalog_admission(
    admission: &impl CatalogAdmission,
    catalog: &str,
) -> Result<ConnectorName, String> {
    require_catalog_observation(admission, catalog).map(|observation| observation.connector_name)
}

fn require_catalog_observation(
    admission: &impl CatalogAdmission,
    catalog: &str,
) -> Result<crate::CatalogRuntimeObservation, String> {
    let Some(application) = admission.catalog_application() else {
        return Err(format!(
            "catalog `{catalog}` cannot be resolved without the coordinator catalog application"
        ));
    };
    let catalog_name = novarocks_connector_types::CatalogName::parse(catalog)
        .map_err(|error| format!("invalid catalog name: {error}"))?;
    application
        .admit_catalog(&catalog_name)
        .require_ready(&catalog_name)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use novarocks_connector_types::CatalogName;
    use std::sync::Arc;

    use super::*;
    use crate::{CatalogAdmission, CatalogApplicationPort, CatalogRuntimeObservation};

    struct AbsentCatalogApplication;

    impl CatalogApplicationPort for AbsentCatalogApplication {
        fn admit_catalog(
            &self,
            _catalog_name: &novarocks_connector_types::CatalogName,
        ) -> CatalogAdmission {
            CatalogAdmission::Absent
        }
    }

    struct TestCatalogAdmission {
        application: Arc<dyn CatalogApplicationPort>,
    }

    impl super::CatalogAdmission for TestCatalogAdmission {
        fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
            Some(self.application.as_ref())
        }
    }

    struct ReadyCatalogApplication {
        connector_name: ConnectorName,
    }

    impl CatalogApplicationPort for ReadyCatalogApplication {
        fn admit_catalog(&self, catalog_name: &CatalogName) -> CatalogAdmission {
            CatalogAdmission::Ready(CatalogRuntimeObservation {
                source_entry_id: uuid::Uuid::nil(),
                catalog_name: catalog_name.clone(),
                connector_name: self.connector_name.clone(),
                generation: 7,
            })
        }
    }

    struct ForbiddenCatalogAdmission;
    impl super::CatalogAdmission for ForbiddenCatalogAdmission {
        fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
            panic!("virtual target refusal must precede external catalog admission")
        }
    }

    #[test]
    fn virtual_write_targets_are_typed_refusals_before_catalog_admission() {
        use novarocks_connector_types::ConnectorErrorKind;
        for (parts, catalog, database) in [
            (vec!["system", "metadata", "materialized_views"], None, "db"),
            (vec!["metadata", "materialized_views"], Some("system"), "db"),
            (vec!["materialized_views"], Some("SYSTEM"), "metadata"),
            (
                vec!["warehouse", "information_schema", "tables"],
                None,
                "db",
            ),
            (vec!["information_schema", "tables"], None, "db"),
            (vec!["tables"], Some("warehouse"), "INFORMATION_SCHEMA"),
        ] {
            let name = ObjectName {
                parts: parts.into_iter().map(str::to_owned).collect(),
            };
            for result in [
                resolve_table_target(&ForbiddenCatalogAdmission, &name, catalog, database),
                resolve_existing_table_target(&ForbiddenCatalogAdmission, &name, catalog, database),
            ] {
                let error = result.expect_err("virtual targets cannot be mutated");
                let TargetResolutionError::Unsupported(cause) = &error else {
                    panic!("readonly refusal must retain its typed Connector fact: {error}")
                };
                assert_eq!(cause.kind(), ConnectorErrorKind::Unsupported);
                let command = novarocks_query::api::CommandError::from(error.clone());
                assert!(command.failure_cause().is_some());
                assert!(error.into_service().failure_cause().is_some());
            }
        }
    }

    #[test]
    fn virtual_namespace_mutations_are_refused_before_external_admission() {
        for (parts, catalog) in [
            (vec!["system", "metadata"], None),
            (vec!["anything"], Some("system")),
            (vec!["warehouse", "information_schema"], None),
            (vec!["information_schema"], None),
        ] {
            let name = ObjectName {
                parts: parts.into_iter().map(str::to_owned).collect(),
            };
            assert!(matches!(
                resolve_namespace_target(&ForbiddenCatalogAdmission, &name, catalog),
                Err(TargetResolutionError::Unsupported(_))
            ));
        }
    }

    #[test]
    fn external_table_target_requires_catalog_admission_when_port_is_configured() {
        let admission = TestCatalogAdmission {
            application: Arc::new(AbsentCatalogApplication),
        };
        let error = resolve_existing_table_target(
            &admission,
            &ObjectName {
                parts: vec![
                    "warehouse".to_string(),
                    "sales".to_string(),
                    "orders".to_string(),
                ],
            },
            None,
            "default_db",
        )
        .expect_err("absent catalog must block an external table target");
        assert_eq!(error.to_string(), "unknown catalog `warehouse`");
    }

    #[test]
    fn persistent_table_target_without_current_catalog_is_rejected() {
        let admission = TestCatalogAdmission {
            application: Arc::new(AbsentCatalogApplication),
        };

        let error = resolve_table_target(
            &admission,
            &ObjectName {
                parts: vec!["t_no_catalog".to_string()],
            },
            None,
            "default_db",
        )
        .expect_err("CREATE TABLE without a current external catalog must fail");
        assert_eq!(
            error.to_string(),
            "CREATE TABLE requires an external catalog; create one and SET catalog before using persistent tables"
        );

        let error = resolve_namespace_target(
            &admission,
            &ObjectName {
                parts: vec!["db_no_catalog".to_string()],
            },
            None,
        )
        .expect_err("CREATE DATABASE without a current external catalog must fail");
        assert_eq!(
            error.to_string(),
            "CREATE DATABASE requires an external catalog; create one and SET catalog before using persistent tables"
        );
    }

    #[test]
    fn default_catalog_is_not_a_user_table_catalog() {
        let admission = TestCatalogAdmission {
            application: Arc::new(AbsentCatalogApplication),
        };
        let expected = "default_catalog is not a user table catalog; create an external catalog and SET catalog before using persistent tables";

        // Qualified by name, regardless of the session catalog.
        let error = resolve_table_target(
            &admission,
            &ObjectName {
                parts: vec![
                    "default_catalog".to_string(),
                    "db1".to_string(),
                    "t_default_catalog".to_string(),
                ],
            },
            None,
            "default_db",
        )
        .expect_err("a default_catalog-qualified table must be rejected");
        assert_eq!(error.to_string(), expected);

        // Selected through the session, with an unqualified name.
        let error = resolve_table_target(
            &admission,
            &ObjectName {
                parts: vec!["t_default_catalog".to_string()],
            },
            Some("default_catalog"),
            "db1",
        )
        .expect_err("a session on default_catalog must be rejected");
        assert_eq!(error.to_string(), expected);

        // The name check is case-insensitive, so casing cannot bypass it.
        let error = resolve_existing_table_target(
            &admission,
            &ObjectName {
                parts: vec![
                    "DEFAULT_CATALOG".to_string(),
                    "db1".to_string(),
                    "t_default_catalog".to_string(),
                ],
            },
            None,
            "default_db",
        )
        .expect_err("default_catalog rejection must ignore casing");
        assert_eq!(error.to_string(), expected);
    }

    #[test]
    fn external_target_uses_the_admitted_catalog_connector_identity() {
        let admission = TestCatalogAdmission {
            application: Arc::new(ReadyCatalogApplication {
                connector_name: ConnectorName::parse("paimon").expect("connector name"),
            }),
        };

        let target = resolve_existing_table_target(
            &admission,
            &ObjectName {
                parts: vec![
                    "warehouse".to_string(),
                    "sales".to_string(),
                    "orders".to_string(),
                ],
            },
            None,
            "default_db",
        )
        .expect("ready Paimon catalog target");

        assert_eq!(target.connector_name.as_str(), "paimon");
        assert_eq!(target.catalog, "warehouse");
        assert_eq!(target.namespace, "sales");
        assert_eq!(target.table, "orders");
    }

    #[test]
    fn source_and_policy_keep_the_write_targets_generation_after_installation() {
        use novarocks_query::preparation::bindings::BindingScope;
        let admission = TestCatalogAdmission {
            application: Arc::new(ReadyCatalogApplication {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
            }),
        };
        let bindings =
            BindingScope::<crate::query_bindings::StatementCatalog, ()>::try_new().unwrap();
        let name = ObjectName {
            parts: vec!["dst".into(), "report".into()],
        };
        bind_write_target(
            &admission,
            &name,
            Some("lake"),
            "src",
            &bindings,
            |catalog| {
                assert_eq!(catalog, "lake");
                assert!(
                    bindings
                        .bound_catalog(&CatalogName::parse(catalog).unwrap())
                        .is_some()
                );
                Ok(())
            },
        )
        .unwrap();
        let installed = bindings.with_storage(());
        let mut original = require_catalog_observation(&admission, "lake").unwrap();
        installed.bind_catalog(&original).unwrap();
        original.generation += 1;
        assert_eq!(
            installed.bind_catalog(&original),
            Err("catalog generation changed while acquiring its planning pin")
        );
        let other = require_catalog_observation(&admission, "other").unwrap();
        installed.bind_catalog(&other).unwrap();
    }
}
