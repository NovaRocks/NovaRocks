// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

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
            .build()
            .unwrap()
    };
    let downstream = observation("downstream");
    let upstream = observation("upstream");
    let upstream_view = upstream.public_view();
    let upstream_publication = upstream.publication().unwrap();
    let mut policy = Policy {
        upstream: upstream_view.clone(),
        upstream_publication: upstream_publication.clone(),
        upstream_owner: "upstream-owner",
        reads: Mutex::new(Vec::new()),
    };
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
        4096,
        64 * 1024,
        novarocks_connector_types::testkit::statement_operation_identity(),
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
            downstream.public_view(),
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
            (base_need, upstream_access.clone()),
        ],
    );

    policy.upstream_owner = "new-upstream-owner";
    assert_eq!(
        downstream_access
            .admit_publication(Some(&policy), upstream_view, upstream_publication, &context)
            .unwrap(),
        None,
    );
    policy.upstream_owner = "upstream-owner";
    let next = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
        4096,
        64 * 1024,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    assert_eq!(
        downstream_access
            .admit_publication(Some(&policy), upstream_view, upstream_publication, &next)
            .unwrap(),
        Some(upstream_access),
    );
}
