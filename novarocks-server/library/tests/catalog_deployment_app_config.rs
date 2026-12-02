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

use std::fs;

use novarocks_server_application::app_config::NovaRocksConfig;

fn native_trust() -> &'static str {
    r#"
[native_trust]
deployment_id = "catalog-source-test"
shared_secret = "0123456789abcdef0123456789abcdef"
"#
}

fn fe_config(catalog: &str) -> String {
    format!(
        r#"
[cluster]
role = "fe"
{catalog}
{}"#,
        native_trust()
    )
}

#[test]
fn frontend_static_catalog_preflight_resolves_explicit_relative_directory() {
    let temp = tempfile::tempdir().unwrap();
    let catalogs = temp.path().join("role-catalogs");
    let config = temp.path().join("fe.toml");
    fs::write(
        &config,
        fe_config("[catalog]\nconfig_dir = 'role-catalogs'\n"),
    )
    .unwrap();
    let error = NovaRocksConfig::load_deployable_from_file(&config)
        .err()
        .expect("explicit properties directory is required");
    assert!(format!("{error:#}").contains("role-catalogs"));

    fs::create_dir(&catalogs).unwrap();
    fs::write(
        catalogs.join("analytics.properties"),
        concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=https://analytics.example\n",
        ),
    )
    .unwrap();
    NovaRocksConfig::load_deployable_from_file(&config).expect("valid local role configuration");
}

#[test]
fn deployable_frontend_reads_the_default_catalog_directory_before_starting() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("fe.toml");
    fs::write(&config, fe_config("")).unwrap();
    assert!(NovaRocksConfig::load_deployable_from_file(&config).is_ok());

    let catalogs = temp.path().join("catalog");
    fs::create_dir(&catalogs).unwrap();
    fs::write(
        catalogs.join("orders.properties"),
        "connector.name=iceberg\n",
    )
    .unwrap();
    let error = NovaRocksConfig::load_deployable_from_file(&config)
        .err()
        .expect("invalid local catalog");
    assert!(error.to_string().contains("orders.properties"));

    fs::write(
        catalogs.join("orders.properties"),
        concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=rest\n",
            "iceberg.rest-catalog.uri=https://orders.example\n",
        ),
    )
    .unwrap();
    assert!(NovaRocksConfig::load_deployable_from_file(&config).is_ok());
}

#[test]
fn deployable_roles_reject_old_catalog_authorities_with_migration_guidance() {
    let temp = tempfile::tempdir().unwrap();
    for role in ["fe", "be"] {
        let endpoint = if role == "be" {
            "frontend_endpoint = '127.0.0.1:9000'"
        } else {
            ""
        };
        for (retired, replacement) in [
            (
                "[catalog_source]\nmode = 'dynamic-state-store'",
                "role-local properties directories",
            ),
            (
                "[[connector.credentials]]\nkind = 's3'",
                "each role's catalog properties",
            ),
        ] {
            let config = temp.path().join(format!("{role}.toml"));
            fs::write(
                &config,
                format!(
                    "[server]\ncontrol_grpc_port = 9480\n[cluster]\nrole = '{role}'\n{endpoint}\n{retired}\n{}",
                    native_trust(),
                ),
            )
            .unwrap();
            let error = NovaRocksConfig::load_deployable_from_file(&config)
                .err()
                .expect("retired deployment input must fail");
            assert!(format!("{error:#}").contains(replacement));
        }
    }
}
