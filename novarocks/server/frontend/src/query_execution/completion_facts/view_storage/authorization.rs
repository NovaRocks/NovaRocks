// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::sync::Arc;

use novarocks_mv::persistence::{
    codec::keyed::KeyedPublicationDocument, keyed_documents::MvPublicViewObservation,
};
use novarocks_spi::connector::ConnectorRequestContext;
use novarocks_sql::compiler::SqlCompileError;
use novarocks_type_contract::StatementStartUtc;
use novarocks_types::naming::TableIdentity;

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
mod tests {
    use super::*;
    use novarocks_mv::persistence::test_support::KeyedProjectionFixture;
    use novarocks_mv::product::MvTarget;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    struct Policy {
        upstream: MvPublicViewObservation,
        upstream_publication: KeyedPublicationDocument,
        upstream_owner: &'static str,
        reads: Mutex<Vec<(TableIdentity, MvReadAccess)>>,
    }

    impl MvReadAuthorization for Policy {
        fn authorize_select(
            &self,
            relation: &TableIdentity,
            access: &MvReadAccess,
            _: &ConnectorRequestContext,
        ) -> Result<(), SqlCompileError> {
            self.reads
                .lock()
                .unwrap()
                .push((relation.clone(), access.clone()));
            Ok(())
        }

        fn admit_publication(
            &self,
            view: &MvPublicViewObservation,
            publication: &KeyedPublicationDocument,
            access: &MvReadAccess,
            _: &ConnectorRequestContext,
        ) -> Result<Option<MvDefinitionPrincipal>, SqlCompileError> {
            assert_eq!(access.caller.as_deref(), Some("reader"));
            assert_eq!(access.statement_start, StatementStartUtc::try_new(42, 123));
            if *view == self.upstream {
                assert_eq!(*publication, self.upstream_publication);
                assert_eq!(access.principal.as_deref(), Some("downstream-owner"));
                return Ok((self.upstream_owner == "upstream-owner")
                    .then(|| MvDefinitionPrincipal(Some(self.upstream_owner.into()))));
            }
            assert_eq!(access.principal.as_deref(), Some("reader"));
            Ok(Some(MvDefinitionPrincipal(Some("downstream-owner".into()))))
        }
    }

    #[test]
    fn published_storage_uses_each_layer_authority_from_the_original_statement() {
        let observation = |name| {
            KeyedProjectionFixture::new(MvTarget::from_parts(Some("ice"), "sales", name), Some(17))
                .build_view_backed()
                .unwrap()
        };
        let downstream = observation("downstream");
        let upstream = observation("upstream");
        let upstream_view = upstream.public_view().unwrap();
        let upstream_publication = upstream.publication().unwrap();
        let mut policy = Policy {
            upstream: upstream_view.clone(),
            upstream_publication: upstream_publication.clone(),
            upstream_owner: "upstream-owner",
            reads: Mutex::new(Vec::new()),
        };
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_spi::connector::ConnectorStopOwner::new().view(),
            4096,
            64 * 1024,
        )
        .unwrap();
        let statement = MvReadAccess {
            statement_start: StatementStartUtc::try_new(42, 123),
            caller: Some("reader".into()),
            principal: Some("reader".into()),
        };
        let downstream_need = TableIdentity::new("ice", "sales", "downstream");
        let upstream_need = TableIdentity::new("ice", "sales", "upstream");
        let base_need = TableIdentity::new("ice", "sales", "base");

        statement
            .authorize_select(Some(&policy), &downstream_need, &context)
            .unwrap();
        let downstream_access = statement
            .admit_publication(
                Some(&policy),
                downstream.public_view().unwrap(),
                downstream.publication().unwrap(),
                &context,
            )
            .unwrap()
            .unwrap();
        downstream_access
            .authorize_select(Some(&policy), &upstream_need, &context)
            .unwrap();
        let upstream_access = downstream_access
            .admit_publication(Some(&policy), upstream_view, upstream_publication, &context)
            .unwrap()
            .unwrap();
        upstream_access
            .authorize_select(Some(&policy), &base_need, &context)
            .unwrap();
        assert_eq!(
            *policy.reads.lock().unwrap(),
            [
                (downstream_need, statement),
                (upstream_need, downstream_access.clone()),
                (base_need, upstream_access),
            ],
        );

        policy.upstream_owner = "new-upstream-owner";
        assert_eq!(
            downstream_access
                .admit_publication(Some(&policy), upstream_view, upstream_publication, &context)
                .unwrap(),
            None,
        );
    }
}
