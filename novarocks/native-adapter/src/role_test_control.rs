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

pub(crate) fn has_point(scope: &SessionScope, point: &str) -> bool {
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
