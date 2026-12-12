// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::sync::Arc;

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_mv::persistence::{
    codec::keyed::KeyedPublicationDocument, keyed_documents::MvPublicViewObservation,
};
use novarocks_scalar_types::StatementStartUtc;
use novarocks_sql::compiler::SqlCompileError;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct MvReadAccess {
    pub(crate) statement_start: Option<StatementStartUtc>,
    pub(crate) caller: Option<Arc<str>>,
    pub(crate) principal: Option<Arc<str>>,
}

pub(crate) struct MvDefinitionPrincipal(pub(crate) Option<Arc<str>>);

/// AUTH-5 supplies these decisions from the original statement's authorization
/// and the exact view and publication. The catalog facts cannot confer access.
pub(crate) trait MvReadAuthorization: Send + Sync {
    fn authorize_select(
        &self,
        relation: &TableIdentity,
        access: &MvReadAccess,
        context: &ConnectorRequestContext,
    ) -> Result<(), SqlCompileError>;

    /// A publication with an ineligible computation principal cannot serve.
    /// A positive decision supplies the principal for this layer's dependencies.
    fn admit_publication(
        &self,
        view: &MvPublicViewObservation,
        publication: &KeyedPublicationDocument,
        access: &MvReadAccess,
        context: &ConnectorRequestContext,
    ) -> Result<Option<MvDefinitionPrincipal>, SqlCompileError>;
}

impl MvReadAccess {
    pub(super) fn authorize_select(
        &self,
        authorization: Option<&dyn MvReadAuthorization>,
        relation: &TableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<(), SqlCompileError> {
        authorization.map_or(Ok(()), |authorization| {
            authorization.authorize_select(relation, self, context)
        })
    }

    pub(super) fn admit_publication(
        &self,
        authorization: Option<&dyn MvReadAuthorization>,
        view: &MvPublicViewObservation,
        publication: &KeyedPublicationDocument,
        context: &ConnectorRequestContext,
    ) -> Result<Option<Self>, SqlCompileError> {
        let Some(authorization) = authorization else {
            return Ok(Some(self.clone()));
        };
        Ok(authorization
            .admit_publication(view, publication, self, context)?
            .map(|principal| Self {
                principal: principal.0,
                ..self.clone()
            }))
    }
}

#[cfg(test)]
mod tests;
