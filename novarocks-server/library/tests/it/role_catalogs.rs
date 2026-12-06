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

use std::{fs, path::Path};

use novarocks_server_application::launch::{
    ResolvedServerLaunch, parse_standalone_launch_args, resolve_server_launch,
};

const REST_DEFINITION: &str = concat!(
    "connector.name=iceberg\n",
    "iceberg.catalog.type=rest\n",
    "iceberg.rest-catalog.uri=https://catalog.example\n",
);

fn write_role(etc: &Path, data: &Path, role: &str, config: &str, private: &str) {
    fs::create_dir_all(etc).unwrap();
    fs::write(
        etc.join("node.properties"),
        format!(
            "node.environment=catalog_source_test\nnode.bind-ip=127.0.0.1\nnode.internal-address=127.0.0.1\nnode.data-dir={}\n",
            data.display()
        ),
    )
    .unwrap();
    fs::write(
        etc.join("config.properties"),
        format!(
            "coordinator={}\nhttp-server.http.port=0\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{config}",
            role == "fe"
        ),
    )
    .unwrap();
    let role_settings = match role {
        "fe" => "novarocks.local-client.port=0\n",
        "be" => {
            "novarocks.internal-communication.control-port=19082\nnovarocks.internal-communication.frontend-endpoint=127.0.0.1:19080\n"
        }
        _ => panic!("unknown test role"),
    };
    fs::write(
        etc.join("novarocks.properties"),
        format!("{role_settings}{private}"),
    )
    .unwrap();
}

fn resolve_role(role: &str, etc: &Path) -> anyhow::Result<ResolvedServerLaunch> {
    let command = vec![
        "--role".into(),
        role.into(),
        "--etc-dir".into(),
        etc.to_str().unwrap().into(),
    ];
    let args = parse_standalone_launch_args(&command).unwrap().unwrap();
    resolve_server_launch(args)
}

fn frontend_catalog_names(etc: &Path) -> Vec<String> {
    let ResolvedServerLaunch::Fe(role) = resolve_role("fe", etc).unwrap() else {
        panic!("expected frontend");
    };
    role.config
        .require_prepared_catalogs()
        .unwrap()
        .static_desired_state_snapshot()
        .unwrap()
        .unwrap()
        .catalog_properties()
        .unwrap()
        .iter()
        .map(|entry| entry.handle().catalog_name().as_str().to_owned())
        .collect()
}

#[test]
fn frontend_static_catalog_preflight_resolves_explicit_relative_directory() {
    let temp = tempfile::tempdir().unwrap();
    let etc = temp.path().join("role");
    let data = temp.path().join("data");
    let catalogs = data.join("role-catalogs");
    write_role(&etc, &data, "fe", "catalog.config-dir=role-catalogs\n", "");

    let error = resolve_role("fe", &etc)
        .err()
        .expect("explicit Properties directory is required");
    let visible = format!("{error:#}");
    assert!(visible.contains("role-catalogs"), "{visible}");
    assert!(visible.contains("catalog.config-dir"), "{visible}");
    assert!(!data.exists(), "preflight created the data directory");

    fs::create_dir_all(&catalogs).unwrap();
    fs::write(catalogs.join("analytics.properties"), REST_DEFINITION).unwrap();
    assert_eq!(frontend_catalog_names(&etc), ["analytics"]);
}

#[test]
fn deployable_frontend_reads_the_default_catalog_directory_before_starting() {
    let temp = tempfile::tempdir().unwrap();
    let etc = temp.path().join("role");
    let data = temp.path().join("data");
    write_role(&etc, &data, "fe", "", "");
    assert!(frontend_catalog_names(&etc).is_empty());

    let catalogs = etc.join("catalog");
    fs::create_dir(&catalogs).unwrap();
    let orders = catalogs.join("orders.properties");
    fs::write(&orders, "connector.name=iceberg\n").unwrap();
    let error = resolve_role("fe", &etc)
        .err()
        .expect("invalid local catalog");
    assert!(error.to_string().contains("orders.properties"));
    assert!(!data.exists(), "preflight created the data directory");

    fs::write(orders, REST_DEFINITION).unwrap();
    assert_eq!(frontend_catalog_names(&etc), ["orders"]);
}

#[test]
fn deployable_roles_reject_retired_deployment_keys_in_the_sidecar() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data");
    for role in ["fe", "be"] {
        let etc = temp.path().join(role);
        for (retired_key, value) in [
            ("novarocks.catalog-source.mode", "dynamic-state-store"),
            ("novarocks.connector.credentials.kind", "s3"),
            (concat!("novarocks.", "native.port"), "8040"),
        ] {
            write_role(&etc, &data, role, "", &format!("{retired_key}={value}\n"));
            let error = resolve_role(role, &etc)
                .err()
                .expect("retired deployment input must fail");
            let visible = format!("{error:#}");
            assert!(visible.contains("UnknownKey"), "{visible}");
            assert!(visible.contains("novarocks.properties"), "{visible}");
            assert!(visible.contains(retired_key), "{visible}");
            assert!(!data.exists(), "preflight created the data directory");
        }
    }
}
