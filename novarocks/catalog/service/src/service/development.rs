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

//! Design: ADR-0412 (docs/adr/ADR-0412-publish-development-catalogs-after-materialization.md).
//! Development DDL only. Readers use the control generation without taking this lock.

use super::*;
use crate::DevelopmentMutation;
use futures::FutureExt;
use novarocks_connector_api::connector::{
    CatalogScopeIdentity, ConnectorControlRoleBinding, ConnectorMaterializationError,
    ConnectorMaterializationErrorClass,
};
use novarocks_connector_types::{ConnectorError, LakePublicationDisposition};
use novarocks_failure_types::connector_reason::CatalogDdlFailure;

fn stopped() -> CatalogApplicationError {
    connector_error(ConnectorError::observed_cancellation(
        "Catalog statement stopped",
    ))
}

impl DevelopmentMutation {
    fn check_statement(&mut self) -> Result<(), CatalogApplicationError> {
        if self.deadline.is_some_and(|end| Instant::now() >= end)
            || self.cancelled.as_mut().now_or_never().is_some()
        {
            return Err(stopped());
        }
        Ok(())
    }

    /// Capacity and connector work share one deadline. The connector may
    /// retain its own blocking permit after this future has returned.
    async fn wait_for_attempt<T>(
        &mut self,
        context: &MaterializationContext,
        shutdown: StopToken,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, CatalogApplicationError> {
        let result = tokio::select! {
            biased;
            _ = &mut self.cancelled => Err(stopped()),
            _ = shutdown.stopped() => Err(super::stopped()),
            _ = tokio::time::sleep_until(context.deadline().into()) => Err(materialization_error(&ConnectorMaterializationError::new(
                ConnectorMaterializationErrorClass::Timeout,
                ConnectorMaterializationRetryDisposition::Transient,
                "connector materialization deadline elapsed",
            ))),
            result = work => Ok(result),
        };
        result.inspect_err(|_| context.cancel())
    }

    fn apply_change<T>(
        &mut self,
        change: impl FnOnce() -> Result<T, ConnectorError>,
    ) -> Result<T, CatalogApplicationError> {
        self.check_statement()?;
        let publication = self.request.open_publication().map_err(connector_error)?;
        publication.authorize().map_err(connector_error)?;
        let result = change();
        let effect = if result.is_ok() {
            LakePublicationDisposition::KnownCommitted
        } else {
            LakePublicationDisposition::KnownUncommitted
        };
        publication.observe(Some(effect), false, true);
        result.map_err(connector_error)
    }
}

fn existing(command: &CatalogCreateCommand) -> Result<(), CatalogApplicationError> {
    if command.if_not_exists {
        return Ok(());
    }
    Err(CatalogApplicationError::from_domain(
        CatalogApplicationErrorKind::AlreadyExists,
        CatalogDdlFailure::CatalogAlreadyExists(format!(
            "Catalog '{}' already exists",
            command.catalog_name.as_str()
        )),
    ))
}

impl CatalogApplicationService {
    async fn lock_development(
        &self,
        mutation: &mut DevelopmentMutation,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, CatalogApplicationError> {
        let shutdown = self.scheduler.shutdown.view();
        // The original cancellation future also wakes on the statement deadline.
        tokio::select! {
            biased;
            _ = &mut mutation.cancelled => Err(stopped()),
            _ = shutdown.stopped() => Err(super::stopped()),
            lock = self.development_ddl.lock() => {
                mutation.check_statement()?;
                Ok(lock)
            }
        }
    }

    async fn materialize_once(
        &self,
        mutation: &mut DevelopmentMutation,
        owner: &CatalogMaterializer,
        properties: NormalizedCatalogProperties,
    ) -> Result<ConnectorControlRoleBinding, CatalogApplicationError> {
        let limit = Instant::now() + self.scheduler.config.attempt_timeout;
        let deadline = mutation.deadline.map_or(limit, |end| end.min(limit));
        let context = MaterializationContext::new(deadline);
        let _permit = mutation
            .wait_for_attempt(
                &context,
                self.scheduler.shutdown.view(),
                self.scheduler.permits.acquire(),
            )
            .await?
            .map_err(|_| {
                CatalogApplicationError::new(
                    CatalogApplicationErrorKind::Internal,
                    "catalog materialization permits closed",
                )
            })?;
        mutation.check_statement()?;
        context
            .check_active()
            .map_err(|error| materialization_error(&error))?;
        let work = owner.factory.materialize(properties, context.clone());
        let binding = mutation
            .wait_for_attempt(&context, self.scheduler.shutdown.view(), work)
            .await?
            .map_err(|error| materialization_error(&error))?;
        context
            .check_active()
            .map_err(|error| materialization_error(&error))?;
        Ok(binding)
    }

    pub(super) async fn create_development_catalog(
        &self,
        command: CatalogCreateCommand,
        mut mutation: DevelopmentMutation,
    ) -> Result<(), CatalogApplicationError> {
        let source = self.source()?.require_development_authority()?;
        let name = &command.catalog_name;
        if crate::application::builtin(name) {
            return existing(&command);
        }
        let ddl = self.lock_development(&mut mutation).await?;
        if self
            .control
            .current_catalog(name)
            .map_err(connector_error)?
            .is_some()
        {
            return existing(&command);
        }
        let connector = parse_catalog_connector_name(&command.connector_name)?;
        let logical = crate::CatalogLogicalConfig::try_new(
            name.clone(),
            connector.clone(),
            command.display_name,
            command.properties,
            Vec::new(),
            1,
        )?;
        let candidate = source.prepare_create(logical)?;
        let factory = self
            .control
            .role_factory(&connector)
            .map_err(connector_error)?;
        let properties = factory
            .normalize_and_validate(candidate.properties().clone())
            .map_err(|e| materialization_error(&e))?;
        let identity = CatalogScopeIdentity::new(
            connector,
            name.clone(),
            candidate.desired().identity().as_uuid(),
        );
        let factory = factory.open_catalog(identity.clone());
        let owner = CatalogMaterializer {
            identity,
            reader: factory.activity_reader(),
            factory,
        };
        self.materializers()?.retain_draining(&owner);
        let binding = self
            .materialize_once(&mut mutation, &owner, properties)
            .await?;
        let published = self.publication(candidate.desired());
        {
            let state = self
                .scheduler
                .state
                .lock()
                .expect("catalog projection scheduler");
            if state.closed {
                return Err(super::stopped());
            }
            // Acquire the fallible activity guard before committing. Bookkeeping
            // after observation must not prevent the admission notification.
            let mut owners = self.materializers()?;
            mutation.apply_change(|| self.control.register_role_binding(binding, published))?;
            owners
                .draining
                .retain(|(identity, _)| identity != &owner.identity);
            owners.current.insert(name.clone(), owner);
        }
        drop(ddl);
        self.runtime_publisher.catalog_runtime_admitted(name);
        Ok(())
    }

    pub(super) async fn drop_development_catalog(
        &self,
        command: CatalogDropCommand,
        mut mutation: DevelopmentMutation,
    ) -> Result<(), CatalogApplicationError> {
        self.source()?.require_development_authority()?;
        let name = &command.catalog_name;
        if crate::application::builtin(name) {
            return Err(CatalogApplicationError::from_domain(
                CatalogApplicationErrorKind::UnsupportedOperation,
                CatalogDdlFailure::NotSupported(format!(
                    "Dropping {} catalog is not allowed",
                    name.as_str()
                )),
            ));
        }
        let ddl = self.lock_development(&mut mutation).await?;
        if self
            .control
            .current_catalog(name)
            .map_err(connector_error)?
            .is_none()
        {
            return if command.if_exists {
                Ok(())
            } else {
                Err(CatalogApplicationError::from_domain(
                    CatalogApplicationErrorKind::NotFound,
                    CatalogDdlFailure::CatalogNotFound(format!(
                        "Catalog '{}' not found",
                        name.as_str()
                    )),
                ))
            };
        }
        let (retired, materializer) = {
            let mut owners = self.materializers()?;
            let retired = mutation.apply_change(|| self.control.retire_current(name))?;
            let owner = owners.current.remove(name);
            if let Some(owner) = &owner {
                owners.retain_draining(owner);
            }
            (retired, owner)
        };
        drop(ddl);
        drop(materializer);
        drop(retired);
        Ok(())
    }

    pub(super) fn materializers(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, CatalogMaterializers>, CatalogApplicationError> {
        self.catalog_materializers.lock().map_err(|_| {
            CatalogApplicationError::new(
                CatalogApplicationErrorKind::Internal,
                "catalog activity owner lock is poisoned",
            )
        })
    }
}
