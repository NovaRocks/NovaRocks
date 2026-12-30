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

//! Exercise the original HTTPS submission and protected worker credentials.
use super::*;
use crate::scenarios::show_metadata_type_signatures::query;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use novarocks_cluster_harness::{PrimaryFixture, RpcTrustFixture};

pub(super) fn configure(launch: &mut ScenarioLaunchConfig, catalogs: &mut [RoleCatalogFixture]) {
    launch.rpc_trust_fixture =
        RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::AutomaticHttps {
            password_file: None,
        });
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        for (key, value) in [
            ("http-server.http.enabled", "false"),
            ("http-server.https.enabled", "true"),
            ("internal-communication.https.required", "true"),
        ] {
            launch
                .config_overlay
                .set(role, RoleFile::Config, key, value);
        }
    }
    for catalog in catalogs.iter_mut().filter(|c| c.name != "forced_text") {
        catalog.properties.extend([
            ("user-credential-name".into(), "shop_user".into()),
            ("password-credential-name".into(), "shop_password".into()),
            ("metadata.cache-ttl".into(), "5m".into()),
        ]);
    }
}

fn login(actor: &TrinoClient, (user, password): (&str, &str)) -> TrinoClient {
    actor.with_session(&[(
        "x-trino-extra-credential",
        &format!("shop_user={user},shop_password={password}"),
    )])
}

fn refused(actor: &TrinoClient, sql: &str) -> Result<()> {
    let pages = actor.execute(sql)?;
    let page = pages.last().context("missing refusal")?.json()?;
    let error = page.get("error").context("expected MySQL refusal")?;
    ensure!(
        !error.to_string().contains("nr_fixture_"),
        "credential in error"
    );
    Ok(())
}

impl Fixture {
    pub(super) fn query_logins(&self, cx: &mut ScenarioContext) -> Result<()> {
        let port = cx.trino_port();
        let cert = STANDARD.encode(cx.handle().automatic_http_root()?);
        let pem = format!("-----BEGIN CERTIFICATE-----\n{cert}\n-----END CERTIFICATE-----\n");
        let actor = TrinoClient::at_origin(
            &format!("https://127.0.0.1:{port}"),
            "writer",
            cx.deadline(),
            &cx.scenario_root().join("credentials"),
            Some((pem.as_bytes(), ([127, 0, 0, 1], port).into())),
        )?
        .with_private_responses();
        let side = MySqlSide::NovaRocks;
        let restricted = side.limited_credentials();
        let limited = login(&actor, restricted);
        let reader = login(&actor, side.credentials(true));
        let visible = "SELECT customer_id FROM writer.shop.orders WHERE order_id = 1";
        let ids = "SELECT count(order_id) FROM writer.shop.orders";
        let native = "SELECT * FROM TABLE(writer.system.query('SELECT customer_id FROM shop.orders WHERE order_id = 1'))";
        for sql in [visible, native] {
            ensure!(query(&actor, sql)?.1 == [json!([7])]);
            std::thread::scope(|scope| -> Result<()> {
                let allowed = scope.spawn(|| query(&reader, sql));
                refused(&limited, sql)?;
                ensure!(
                    allowed
                        .join()
                        .map_err(|_| anyhow::anyhow!("MySQL read panicked"))??
                        .1
                        == [json!([7])]
                );
                Ok(())
            })?;
        }
        ensure!(query(&limited, ids)?.1 == [json!([5])]);
        let identity = "SELECT * FROM TABLE(writer.system.query('SELECT CAST(CURRENT_USER() AS CHAR(64)) AS remote_login'))";
        for (client, account) in [
            (&reader, side.credentials(true).0),
            (&limited, restricted.0),
            (&actor, side.credentials(false).0),
        ] {
            ensure!(query(client, identity)?.1 == [json!([format!("{account}@%")])]);
        }
        let bad = actor.with_session(&[("x-trino-extra-credential", "shop_password=")]);
        refused(&bad, visible)?;
        ensure!(
            query(
                &bad,
                "SELECT customer_id FROM forced_text.shop.orders WHERE order_id = 1"
            )?
            .1 == [json!([7])]
        );
        let rotated = self.batch.rotate_limited_login()?;
        refused(&limited, ids)?;
        let fresh = login(&actor, (restricted.0, rotated));
        ensure!(query(&fresh, ids)?.1 == [json!([5])]);
        self.batch.revoke_limited_order_id()?;
        refused(&fresh, ids)?;
        cx.action(
            "Checked concurrent logins, native execution, password rotation and column revocation",
        );

        // Each catalog has the opposite static DROP permission.
        self.compensate(
            &login(&actor, side.credentials(false)),
            "keep_tables",
            false,
            false,
            cx.deadline(),
        )?;
        self.compensate(
            &login(&actor, side.no_drop_credentials()),
            "writer",
            true,
            false,
            cx.deadline(),
        )?;
        cx.action("Observed CTAS compensation under both original request accounts");
        Ok(())
    }
}
