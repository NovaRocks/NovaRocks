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

//! Development-only observation of the actual role and management work.

use novarocks_dev_controls::scope::SessionScope;

pub use novarocks_dev_controls::{
    ROLE_AFTER_WORKER_DRAIN as AFTER_WORKER_DRAIN, ROLE_BEFORE_READY as BEFORE_READY,
    ROLE_LIFECYCLE_DOMAIN as DOMAIN, ROLE_METRICS_GATHER as METRICS_GATHER,
    ROLE_METRICS_GATHER_HEADER as METRICS_GATHER_HEADER,
};

pub fn has_point(scope: &SessionScope, point: &str) -> bool {
    scope
        .grants_for(DOMAIN)
        .iter()
        .any(|g| g.parameters().get("point").and_then(|p| p.as_str()) == Some(point))
}

pub async fn release_shared_panic(scope: &SessionScope) -> Result<bool, String> {
    let point = novarocks_dev_controls::ROLE_SHARED_PANIC;
    if !has_point(scope, point) {
        return Ok(false);
    }
    hold(scope, point).await?;
    Ok(true)
}

pub async fn hold(scope: &SessionScope, point: &'static str) -> Result<(), String> {
    hold_matching(scope, point, None).await
}

pub(crate) async fn hold_metrics(scope: &SessionScope, bearer: &str) -> Result<(), String> {
    hold_matching(scope, METRICS_GATHER, Some(bearer)).await
}

async fn hold_matching(
    scope: &SessionScope,
    point: &'static str,
    token: Option<&str>,
) -> Result<(), String> {
    let grants = scope.grants_for(DOMAIN);
    let mut matches = grants.iter().filter_map(|grant| {
        let parameters = grant.parameters().as_object()?;
        if parameters.len() != 2 || parameters.get("point")?.as_str()? != point {
            return None;
        }
        let grant_token = parameters.get("token")?.as_str()?;
        token
            .is_none_or(|token| token == grant_token)
            .then_some((grant, grant_token))
    });
    let Some((grant, token)) = matches.next() else {
        return Ok(());
    };
    if matches.next().is_some() {
        return Err(format!("multiple role lifecycle grants for {point}"));
    }

    #[cfg(unix)]
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let path = novarocks_dev_controls::role_lifecycle_hold_socket_path(token)?;
        let mut claim = grant
            .claim_once(scope.process())
            .map_err(|error| error.to_string())?;
        let cancellation = claim.cancellation();
        let rendezvous = async {
            let mut socket = tokio::net::UnixStream::connect(path).await?;
            socket.write_all(token.as_bytes()).await?;
            socket.shutdown().await?;
            claim.record_hit()?;
            println!(
                "{} point={point} pid={}",
                novarocks_observation_markers::ROLE_LIFECYCLE_HELD,
                std::process::id(),
            );
            let mut byte = [0];
            match socket.read(&mut byte).await? {
                0 => Ok(()),
                _ => Err(std::io::Error::other(
                    "role lifecycle runner sent data instead of release EOF",
                )),
            }
        };
        tokio::select! {
            _ = cancellation.cancelled() => Err(format!("role lifecycle observation closed while holding {point}")),
            result = rendezvous => result.map_err(|error| format!("role lifecycle observation failed at {point}: {error}")),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (grant, token);
        Err("role lifecycle observation requires Unix sockets".into())
    }
}

/// Each role launch owns a fresh, ordered list of single-use rendezvous.
/// The timer stays live while a runner holds the next authorized wakeup.
pub(crate) fn jwks_wakeups(
    scope: Option<SessionScope>,
) -> impl futures::Stream<Item = Result<(), String>> {
    use futures::{StreamExt, stream};
    use novarocks_dev_controls::ROLE_REFRESH_JWKS;
    let tokens = scope
        .as_ref()
        .into_iter()
        .flat_map(|s| s.grants_for(DOMAIN))
        .filter_map(|grant| {
            let params = grant.parameters().as_object()?;
            (params.len() == 2 && params.get("point")?.as_str()? == ROLE_REFRESH_JWKS)
                .then(|| params.get("token")?.as_str().map(str::to_owned))?
        })
        .collect::<Vec<_>>();
    stream::iter(tokens)
        .then(move |token| {
            let scope = scope.clone();
            async move {
                let scope = scope.as_ref().expect("role-bound JWKS control");
                hold_matching(scope, ROLE_REFRESH_JWKS, Some(&token)).await?;
                if !scope.is_active() {
                    return Err("JWKS control session closed".into());
                }
                Ok(())
            }
        })
        .chain(stream::pending())
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn only_exact_unused_grants_wake_the_bound_role() {
    use futures::{FutureExt, StreamExt};
    use novarocks_dev_controls::{
        ROLE_REFRESH_JWKS,
        liveness::{PreparedRoleSession, RunnerSession},
        role_lifecycle_hold_socket_path,
        scope::ProcessBinding,
        session::{DomainGrant, SessionRole},
        testkit::PrivateRoot,
    };
    use tokio::io::AsyncReadExt;
    let mut none = Box::pin(jwks_wakeups(None));
    assert!(none.next().now_or_never().is_none());
    let root = PrivateRoot::create();
    let mut declaration = root.declaration(10000);
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let tokens = [format!("{process}-1"), format!("{process}-2")];
    declaration.domain_grants = tokens
        .iter()
        .enumerate()
        .map(|(i, token)| DomainGrant {
            domain: DOMAIN.into(),
            grant_id: format!("keys-{i}"),
            parameters: serde_json::json!({"point":ROLE_REFRESH_JWKS,"token":token}),
        })
        .collect();
    let path = root.path().join("role.json");
    declaration.write_private(&path).unwrap();
    let mut runner = RunnerSession::start(declaration).unwrap();
    let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Worker).unwrap();
    let mut role = prepared.bind(ProcessBinding::Worker(process)).unwrap();
    let scope = role.scope();
    let replacement = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
    assert!(prepared.bind(replacement).is_err());
    let mut wake = Box::pin(jwks_wakeups(Some(scope.clone())));
    for (token, grant) in tokens.iter().zip(scope.grants_for(DOMAIN)) {
        assert!(grant.claim_once(replacement).is_err());
        let endpoint = role_lifecycle_hold_socket_path(token).unwrap();
        let listener = tokio::net::UnixListener::bind(&endpoint).unwrap();
        let release = async {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut body = String::new();
            peer.read_to_string(&mut body).await.unwrap();
            assert_eq!(&body, token);
        };
        let (event, ()) = tokio::join!(wake.next(), release);
        std::fs::remove_file(endpoint).unwrap();
        event.unwrap().unwrap();
        assert!(grant.claim_once(scope.process()).is_err());
    }
    assert!(wake.next().now_or_never().is_none());
    role.close_and_join().unwrap();
    runner.end_and_join().unwrap();
}
