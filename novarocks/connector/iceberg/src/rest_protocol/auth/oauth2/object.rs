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

//! Request-local authorization for a loaded object. A fresh request has a
//! fresh scope, even when it resolves to an already observed metadata version.
use super::*;
use crate::iceberg::TableIdent;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, CredentialAcquisitionOwnerId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

pub(crate) const OBJECT_KEYS: [&str; 6] = [
    "token",
    "urn:ietf:params:oauth:token-type:id_token",
    "urn:ietf:params:oauth:token-type:access_token",
    "urn:ietf:params:oauth:token-type:jwt",
    "urn:ietf:params:oauth:token-type:saml2",
    "urn:ietf:params:oauth:token-type:saml1",
];

#[derive(Hash, Eq, PartialEq)]
struct Key {
    owner: CredentialAcquisitionOwnerId,
    table: TableIdent,
    view: bool,
    identity: Option<novarocks_connector_types::ConnectorIdentity>,
    definer: bool,
}

#[derive(Default)]
struct Operations(Mutex<HashMap<Key, Arc<ObjectSession>>>);

pub(crate) struct ObjectSession {
    id: [u8; 16],
    grant: Option<ChildGrant>,
    child: sessions::ChildSession,
    actor: Option<Token>,
    actor_credentials: Option<novarocks_connector_types::CatalogCredentials>,
}

impl ObjectSession {
    pub(crate) fn id(&self) -> [u8; 16] {
        self.id
    }

    pub(crate) async fn authorize(
        &self,
        owner: &RestAuthOwner,
        context: &RequestContext,
        headers: &mut HeaderMap,
    ) -> Result<(), AttemptFailure> {
        let now = Instant::now();
        // The table operation can outlive the request that acquired its
        // actor. Renew through the original source even during finalization.
        let original = self.actor_credentials.as_ref().map(|input| {
            context
                .clone()
                .with_catalog_credentials(Some(input.clone()))
        });
        let context = original.as_ref().unwrap_or(context);
        let client = self.grant.is_none()
            && self
                .actor_credentials
                .as_ref()
                .is_some_and(|input| input.get("credential").is_some());
        let refresh = owner
            .effective_policy()
            .is_some_and(|policy| policy.refresh && (policy.exchange || client));
        let token = match &self.grant {
            Some(grant) => {
                // An expired typed child may repeat its original exchange.
                // Reacquire the same actor only if both grants have expired.
                let actor = if refresh
                    && matches!(grant, ChildGrant::Typed { .. })
                    && self
                        .actor
                        .as_ref()
                        .is_some_and(|token| token.is_expired(now))
                    && self.child.expired(now)
                {
                    let super::super::Credential::Deployment(role) = &owner.credential else {
                        return Err(AttemptFailure::local(token_expired()));
                    };
                    role.authorization(owner, context).await?
                } else {
                    self.actor.clone()
                };
                self.child
                    .authorize(owner, context, grant.clone(), actor)
                    .await?
            }
            None => match &self.actor {
                Some(token) if token.reusable(now, refresh) => token.clone(),
                _ => return owner.authorize_in(headers, context).await,
            },
        };
        super::super::policy::delegation(headers, owner.persistent.vended);
        headers.insert(AUTHORIZATION, token.header);
        Ok(())
    }
}

fn denied() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::PermissionDenied,
        "Iceberg REST object authorization failed",
    )
}

impl crate::rest_protocol::endpoints::RestEndpoints {
    fn operation(
        &self,
        context: &RequestContext,
        table: &TableIdent,
        view: bool,
    ) -> Option<(Arc<Operations>, Key)> {
        let request = context.connector()?;
        let key = Key {
            owner: self.acquisition_owner(),
            table: table.clone(),
            view,
            identity: request.access_identity().cloned(),
            definer: request.is_definer(),
        };
        Some((
            request.request_scope_extension_or_insert_with(Operations::default),
            key,
        ))
    }

    pub(crate) fn object_session(
        &self,
        context: &RequestContext,
        table: &TableIdent,
        view: bool,
    ) -> Option<Arc<ObjectSession>> {
        let (operations, key) = self.operation(context, table, view)?;
        operations
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
    }

    pub(crate) async fn bind_object(
        &self,
        context: &RequestContext,
        table: &TableIdent,
        view: bool,
        config: &HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        self.bind_created_object(context, context, table, view, config)
            .await
    }
    pub(crate) async fn bind_created_object(
        &self,
        context: &RequestContext,
        scope: &RequestContext,
        table: &TableIdent,
        view: bool,
        config: &HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        if !self.owner().has_deployed_oauth() {
            return Ok(());
        }
        let actor = context.actor();
        if actor.is_none() && !self.owner().permits_absent_actor(context) {
            return Err(denied());
        }
        let choice = OBJECT_KEYS
            .into_iter()
            .find_map(|kind| config.get(kind).map(|value| (kind, value)));
        let grant = match choice {
            Some(("token", value)) => {
                let mut token = Token::new(
                    SecretValue::new(value.as_str()),
                    ACCESS_TOKEN_TYPE.into(),
                    Instant::now(),
                    None,
                )
                .map_err(|_| denied())?;
                if token.lifetime.is_none()
                    && let Some(millis) = config.get("token-expires-in-ms")
                {
                    token
                        .set_direct_lifetime(Instant::now(), millis.parse().map_err(|_| denied())?)
                        .map_err(|_| denied())?;
                }
                Some(ChildGrant::Direct(token))
            }
            Some((kind, value)) => Some(ChildGrant::Typed {
                subject: SecretValue::new(value.as_str()),
                kind,
            }),
            None => None,
        };
        let actor_credentials = context
            .catalog_credentials()
            .filter(|_| {
                !matches!(grant, Some(ChildGrant::Direct(_)))
                    && self.owner().access.as_ref().is_some_and(|access| {
                        access.session() == crate::catalog_config::IcebergRestSession::User
                    })
            })
            .cloned();
        let id = uuid::Uuid::now_v7();
        let session = Arc::new(ObjectSession {
            id: id.into_bytes(),
            actor,
            actor_credentials,
            grant,
            child: sessions::ChildSession::new(id.to_string()),
        });
        if session.grant.is_some() {
            session
                .authorize(self.owner(), context, &mut HeaderMap::new())
                .await
                .map_err(|failure| failure.into_connector(|_| denied()))?;
        }
        if let Some((operations, key)) = self.operation(scope, table, view) {
            operations
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key, session);
        }
        Ok(())
    }
}
