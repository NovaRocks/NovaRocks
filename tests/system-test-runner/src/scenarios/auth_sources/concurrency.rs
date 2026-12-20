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

use super::*;
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};

pub(super) fn configure(s: &State, launch: &mut ScenarioLaunchConfig) -> Result<()> {
    for (i, name) in ["first", "second"].into_iter().enumerate() {
        s.plugin(name,i,&format!("ldap.user-bind-pattern=uid=${{USER}},{BASE}\nldap.cache-ttl=1h\nldap.timeout.connect=2m"))?;
    }
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        set(
            launch,
            role,
            "http-server.authentication.type",
            "PASSWORD,JWT",
        );
        set(
            launch,
            role,
            "http-server.authentication.jwt.key-file",
            s.path("old.pem"),
        );
        s.passwords(launch, role, &["first", "second"]);
    }
    // This scenario holds requests intentionally, independent of the idle timer test.
    launch.config_overlay.delete(
        RoleTarget::Fe,
        RoleFile::Config,
        "http-server.net.max-idle-time",
    );
    Ok(())
}

pub(super) fn run(cx: &mut ScenarioContext, s: &State) -> Result<()> {
    let end = cx.deadline();
    let http = Primary::new(cx.handle(), end)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    for role in [0, 1] {
        let first = &s.proxies[0];
        let second = &s.proxies[1];
        http.check(role, &basic("alice"), 200, &[])?;
        let hits = first.binds("alice");
        let affected = first.binds("cold201");
        let shared = first.binds("cold203");
        let token = bearer(&s.old)?;
        let address = http.url(role, "/metrics");
        let result = rt.block_on(async {
            let client = reqwest::Client::builder()
                .no_proxy()
                .tls_built_in_root_certs(false)
                .add_root_certificate(http.root.clone())
                .build()?;
            let login = |n: usize| {
                let request = client
                    .get(&address)
                    .basic_auth(format!("cold{n}"), Some(PASSWORD));
                async move {
                    let response = request.send().await?;
                    ensure!(
                        response.status() == 200,
                        "cold login {n} returned {}",
                        response.status()
                    );
                    response.bytes().await?;
                    Ok::<_, anyhow::Error>(())
                }
            };
            let mut jobs = JoinSet::new();
            let outcome = async {
                first.reject_bind(Some("cold1"));
                second.pause_bind(Some("cold1"));
                let (later, earlier): (Vec<_>, Vec<_>) =
                    (1usize..=200).partition(|n| n.to_string().starts_with('1'));
                for n in later {
                    jobs.spawn(login(n));
                }
                while second.pending() != 111 {
                    ensure!(
                        jobs.is_empty() || jobs.try_join_next().is_none(),
                        "second plugin failed before saturation"
                    );
                    sleep(Duration::from_millis(10)).await;
                }
                first.pause_bind(Some("cold"));
                for n in earlier {
                    jobs.spawn(login(n));
                }
                while first.pending() != 89 {
                    ensure!(
                        jobs.try_join_next().is_none(),
                        "first plugin failed before saturation"
                    );
                    sleep(Duration::from_millis(10)).await;
                }
                let waiting = jobs.spawn(login(201));
                for (path, auth) in [
                    ("/metrics", Some(basic("alice"))),
                    ("/metrics", Some(token)),
                    ("/v1/info", None),
                ] {
                    let mut request = client.get(http.url(role, path));
                    if let Some(value) = auth {
                        request = request.header("authorization", value);
                    }
                    let response = request.send().await?;
                    ensure!(response.status() == 200);
                    response.bytes().await?;
                }
                // Run a blocking management probe off this client's runtime.
                std::thread::scope(|scope| {
                    scope
                        .spawn(|| cx.handle().launched_worker_topology())
                        .join()
                        .unwrap()
                })?;
                ensure!(
                    first.binds("alice") == hits
                        && first.binds("cold201") == affected
                        && !waiting.is_finished()
                );
                waiting.abort();
                ensure!(
                    jobs.join_next()
                        .await
                        .unwrap()
                        .is_err_and(|e| e.is_cancelled())
                );
                sleep(Duration::from_millis(200)).await;
                first.pause_bind(None);
                second.pause_bind(None);
                while let Some(result) = jobs.join_next().await {
                    result??;
                }
                ensure!(
                    first.binds("cold201") == affected,
                    "withdrawn login bound after capacity returned"
                );
                first.reject_bind(None);
                first.pause_bind(Some("cold203"));
                let original = jobs.spawn(login(203));
                while first.pending() != 1 {
                    sleep(Duration::from_millis(10)).await;
                }
                jobs.spawn(login(203));
                sleep(Duration::from_millis(200)).await;
                original.abort();
                ensure!(
                    jobs.join_next()
                        .await
                        .unwrap()
                        .is_err_and(|e| e.is_cancelled())
                );
                sleep(Duration::from_millis(200)).await;
                ensure!(first.pending() == 1);
                first.pause_bind(None);
                jobs.join_next().await.context("missing shared login")???;
                ensure!(first.binds("cold203") == shared + 1);
                login(201).await?;
                ensure!(first.binds("cold201") == affected + 1);
                Ok::<_, anyhow::Error>(())
            };
            let result = timeout(end.saturating_duration_since(Instant::now()), outcome).await;
            jobs.shutdown().await;
            result?
        });
        first.pause_bind(None);
        first.reject_bind(None);
        second.pause_bind(None);
        result.with_context(|| format!("LDAP saturation on {}", NAMES[role]))?;
        cx.action(format!("{} shared 89 + 111 binds across two plugins, withdrew waiter 201, retained login on disconnect and recovered",NAMES[role]));
    }
    Ok(())
}
