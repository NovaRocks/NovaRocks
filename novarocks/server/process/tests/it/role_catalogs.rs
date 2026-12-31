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

use novarocks_server_process::launch::{
    ResolvedServerLaunch, parse_launch_args, resolve_server_launch,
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
            "coordinator={}\nhttp-server.http.port=0\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{}{config}",
            role == "fe",
            if role == "be" { "discovery.uri=http://127.0.0.1:19080\n" } else { "" }
        ),
    )
    .unwrap();
    let role_settings = match role {
        "fe" => "",
        "be" => "novarocks.internal-communication.control-port=19082\n",
        _ => panic!("unknown test role"),
    };
    fs::write(
        etc.join("novarocks.properties"),
        format!("{role_settings}{private}"),
    )
    .unwrap();
}

fn resolve_role(_role: &str, etc: &Path) -> anyhow::Result<ResolvedServerLaunch> {
    let command = vec![
        "run".into(),
        "--etc-dir".into(),
        etc.to_str().unwrap().into(),
    ];
    let args = parse_launch_args(&command).unwrap().unwrap();
    resolve_server_launch(args)
}

fn coordinator_catalog_names(etc: &Path) -> Vec<String> {
    let ResolvedServerLaunch::Fe(role) = resolve_role("fe", etc).unwrap() else {
        panic!("expected coordinator");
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
fn coordinator_static_catalog_preflight_resolves_explicit_relative_directory() {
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
    assert_eq!(coordinator_catalog_names(&etc), ["analytics"]);
}

#[test]
fn deployable_coordinator_reads_the_default_catalog_directory_before_starting() {
    let temp = tempfile::tempdir().unwrap();
    let etc = temp.path().join("role");
    let data = temp.path().join("data");
    write_role(&etc, &data, "fe", "", "");
    assert!(coordinator_catalog_names(&etc).is_empty());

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
    assert_eq!(coordinator_catalog_names(&etc), ["orders"]);
}

#[test]
fn role_preflight_separates_glue_and_file_service_configuration() {
    for role in ["fe", "be"] {
        let temp = tempfile::tempdir().unwrap();
        let etc = temp.path().join("role");
        let data = temp.path().join("data");
        write_role(&etc, &data, role, "", "");
        let catalogs = etc.join("catalog");
        fs::create_dir(&catalogs).unwrap();
        let path = catalogs.join("glue.properties");
        let definition = concat!(
            "connector.name=iceberg\niceberg.catalog.type=glue\n",
            "hive.metastore.glue.catalogid=123456789012\n",
            "hive.metastore.glue.endpoint-url=http://127.0.0.1:1\n",
            "hive.metastore.glue.aws-access-key=private-id\n",
            "hive.metastore.glue.aws-secret-key=private-key\n",
            "hive.metastore.glue.external-id=private-tenant\n",
            "fs.s3.enabled=true\ns3.region=eu-west-1\n",
        );
        fs::write(
            &path,
            format!("{definition}hive.metastore.glue.region=us-east-2\n"),
        )
        .unwrap();
        resolve_role(role, &etc).unwrap();
        if role == "fe" {
            assert_eq!(coordinator_catalog_names(&etc), ["glue"]);
            fs::write(&path, definition).unwrap();
            let error = resolve_role(role, &etc)
                .err()
                .expect("S3 region cannot select the Glue endpoint");
            let message = format!("{error:#}");
            assert!(message.contains("hive.metastore.glue.region"));
            assert!(!message.contains("private-"));
        }
        assert!(!data.exists());
    }
}

#[test]
fn cache_manager_paths_follow_the_role_data_root_and_precede_catalog_setup() {
    for role in ["fe", "be"] {
        let temp = tempfile::tempdir().unwrap();
        let etc = temp.path().join("role");
        let data = temp.path().join("data");
        write_role(
            &etc,
            &data,
            role,
            "cache-manager.config-files=cache.properties\n",
            "",
        );
        fs::create_dir(etc.join("catalog")).unwrap();
        fs::write(etc.join("catalog/orders.properties"), "invalid=hidden\n").unwrap();
        fs::write(etc.join("cache.properties"), "cache-manager.name=memory\n").unwrap();
        let selected = data.join("cache.properties");
        let error = resolve_role(role, &etc)
            .err()
            .expect("absent cache manager");
        let diagnostic = error
            .downcast_ref::<novarocks_server_process::deployment_config::Diagnostic>()
            .unwrap();
        assert_eq!(diagnostic.source.path, selected);
        assert!(!data.exists());

        fs::create_dir(&data).unwrap();
        fs::write(
            selected,
            "cache-manager.name=memory\nfs.memory-cache.max-size=64kB\n",
        )
        .unwrap();
        fs::write(etc.join("catalog/orders.properties"), REST_DEFINITION).unwrap();
        let config = match resolve_role(role, &etc).unwrap() {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => role.config,
            _ => panic!("expected one role"),
        };
        assert_eq!(
            config.prepared_cache_managers.memory.max_size(1_049),
            65_536
        );
    }
}

#[test]
fn cache_manager_memory_cannot_satisfy_a_catalog_request_for_disk() {
    for role in ["fe", "be"] {
        let temp = tempfile::tempdir().unwrap();
        let etc = temp.path().join("role");
        let data = temp.path().join("data");
        write_role(&etc, &data, role, "", "");
        fs::create_dir(etc.join("catalog")).unwrap();
        fs::write(
            etc.join("catalog/orders.properties"),
            format!("{REST_DEFINITION}fs.cache.enabled=true\n"),
        )
        .unwrap();
        let error = resolve_role(role, &etc)
            .err()
            .expect("missing disk manager");
        let visible = format!("{error:#}");
        assert!(visible.contains("orders.properties:4"), "{visible}");
        assert!(visible.contains("fs.cache.enabled"), "{visible}");
        assert!(!data.exists());
    }
}

#[test]
fn rest_sessions_are_public_catalog_settings_with_role_local_authentication() {
    use novarocks_iceberg::catalog_config::IcebergRestSession;
    use novarocks_server_process::deployment_config::{
        PreparedCatalogDeployment, PreparedRoleCatalog, RoleIcebergCatalog,
    };

    let temp = tempfile::tempdir().unwrap();
    let read = |role, options: &str| {
        let etc = temp.path().join(role);
        let data = etc.join("data");
        write_role(&etc, &data, role, "", "");
        fs::create_dir_all(etc.join("catalog")).unwrap();
        fs::write(
            etc.join("catalog/orders.properties"),
            format!("{REST_DEFINITION}{options}"),
        )
        .unwrap();
        let config = match resolve_role(role, &etc).unwrap() {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => role.config,
            _ => panic!("expected one role"),
        };
        let PreparedCatalogDeployment::Static(entries) =
            config.require_prepared_catalogs().unwrap()
        else {
            panic!("expected static catalogs")
        };
        let Some(PreparedRoleCatalog::Iceberg(entry)) = entries.values().next() else {
            panic!("expected an Iceberg catalog")
        };
        let RoleIcebergCatalog::Rest(rest) = &entry.catalog else {
            panic!("expected REST")
        };
        (entry.handle.clone(), rest.access.clone())
    };

    for auth in [
        "",
        "iceberg.rest-catalog.security=OAUTH2\niceberg.rest-catalog.oauth2.token=local-token\n",
    ] {
        let (default_handle, defaults) = read("fe", auth);
        assert_eq!(defaults.session(), IcebergRestSession::None);
        assert_eq!(defaults.session_timeout_ms(), 3_600_000);
        assert_eq!(defaults.oauth2().is_some(), !auth.is_empty());
        let explicit = format!(
            "{auth}iceberg.rest-catalog.session=none\niceberg.rest-catalog.session-timeout=60m\n"
        );
        assert_eq!(default_handle, read("be", &explicit).0);
        let user = format!("{auth}iceberg.rest-catalog.session=uSeR\n");
        let (user_handle, _) = read("fe", &user);
        assert_ne!(default_handle, user_handle);
        let zero = format!("{user}iceberg.rest-catalog.session-timeout=0ms\n");
        let (fe_handle, fe) = read("fe", &zero);
        let (be_handle, be) = read("be", &zero);
        assert_ne!(user_handle, fe_handle);
        assert_eq!(fe_handle, be_handle);
        assert_eq!(fe.session(), IcebergRestSession::User);
        assert_eq!(be.session(), IcebergRestSession::User);
        assert_eq!(fe.session_timeout_ms(), 0);
        assert_eq!(be.session_timeout_ms(), 0);
        assert_eq!(fe.oauth2().is_some(), !auth.is_empty());
        assert!(be.oauth2().is_none());
        let vended = format!(
            "{user}iceberg.rest-catalog.vended-credentials-enabled=true\nfs.s3.enabled=true\n"
        );
        let (fe_id, fe) = read("fe", &vended);
        let (be_id, be) = read("be", &vended);
        assert_eq!(fe_id, be_id);
        assert!(fe.vended_credentials_enabled() && be.vended_credentials_enabled());
        assert_eq!(be.oauth2().is_some(), !auth.is_empty());
    }
}

#[test]
fn rest_session_preflight_reports_the_offending_property_before_role_start() {
    let temp = tempfile::tempdir().unwrap();
    for role in ["fe", "be"] {
        let etc = temp.path().join(role);
        let data = etc.join("data");
        write_role(&etc, &data, role, "", "");
        fs::create_dir(etc.join("catalog")).unwrap();
        for (setting, key) in [
            ("session=unknown\n", "session"),
            ("session-timeout=-1ms\n", "session-timeout"),
            ("session-timeout=1day\n", "session-timeout"),
        ] {
            fs::write(
                etc.join("catalog/orders.properties"),
                format!("{REST_DEFINITION}iceberg.rest-catalog.{setting}"),
            )
            .unwrap();
            let error = resolve_role(role, &etc).err().expect("invalid session");
            let diagnostic = format!("{error:#}");
            assert!(diagnostic.contains("orders.properties:4"), "{diagnostic}");
            assert!(
                diagnostic.contains(&format!("iceberg.rest-catalog.{key}")),
                "{diagnostic}"
            );
            assert!(!data.exists());
        }
    }
}

#[test]
fn cache_manager_zero_ttl_disk_satisfies_both_roles_without_affecting_catalog_identity() {
    let temp = tempfile::tempdir().unwrap();
    let mut manifests = Vec::new();
    for role in ["fe", "be"] {
        let etc = temp.path().join(role);
        let data = etc.join("data");
        write_role(
            &etc,
            &data,
            role,
            &format!(
                "cache-manager.config-files={}/disk.properties\n",
                etc.display()
            ),
            "",
        );
        fs::write(
            etc.join("disk.properties"),
            format!("cache-manager.name=alluxio\nfs.cache.directories={}/cache\nfs.cache.max-sizes=1MB\nfs.cache.ttl=0s\n", data.display()),
        ).unwrap();
        fs::create_dir(etc.join("catalog")).unwrap();
        for metadata in ["true", "false"] {
            fs::write(
                etc.join(format!("catalog/orders_{metadata}.properties")),
                format!("{REST_DEFINITION}fs.cache.enabled=true\niceberg.metadata-cache.enabled={metadata}\n"),
            ).unwrap();
        }
        let config = match resolve_role(role, &etc).unwrap() {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => role.config,
            _ => panic!("expected one role"),
        };
        let disk = config.prepared_cache_managers.disk.as_ref().unwrap();
        assert!(disk.ttl.is_zero());
        assert_eq!(disk.directories[0].path, data.join("cache"));
        manifests.push(
            config
                .require_prepared_catalogs()
                .unwrap()
                .manifest()
                .unwrap(),
        );
        assert!(!data.exists());
    }
    assert_eq!(manifests[0].root(), manifests[1].root());
}

#[test]
fn a_static_hive_directory_can_be_prepared_without_contacting_the_metastore() {
    let temp = tempfile::tempdir().unwrap();
    for role in ["fe", "be"] {
        let etc = temp.path().join(role);
        let data = temp.path().join(format!("data-{role}"));
        write_role(&etc, &data, role, "", "");
        let directory = etc.join("catalog");
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("shop.properties"),"connector.name=hive\nhive.metastore=thrift\nhive.metastore.uri=thrift://hms.invalid:9083\nhive.metastore.thrift.catalog-name=warehouse\nhive.timestamp-precision=MICROSECONDS\n").unwrap();
        if role == "fe" {
            assert_eq!(coordinator_catalog_names(&etc), ["shop"])
        } else {
            resolve_role(role, &etc).unwrap();
        }
        assert!(!data.exists());
    }
}

#[test]
fn hive_declarations_match_their_own_484_profiles_and_aliases() {
    use novarocks_hive::properties::{DECLARATIONS, targets};
    let inventory: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../tools/trino-config-inventory/hive/trino_484_reference.json"
    )))
    .unwrap();
    let keys = inventory["keys"].as_array().unwrap();
    for declared in DECLARATIONS.properties {
        if novarocks_hive::properties::extension(declared.key) {
            assert!(!keys.iter().any(|k| k["spelling"] == declared.key));
            continue;
        }
        let matches: Vec<_> = keys
            .iter()
            .filter(|k| k["spelling"] == declared.key)
            .collect();
        assert!(!matches.is_empty(), "{}", declared.key);
        for key in &matches {
            assert!(declared.sensitive || key["sensitive"] == false);
            for role in ["hive-coordinator-", "hive-worker-"] {
                assert!(
                    key["profiles"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|id| id.as_str().unwrap().starts_with(role))
                );
            }
        }
        let mut actual = matches
            .iter()
            .map(|k| k["canonical"].as_str().unwrap_or(declared.key))
            .collect::<Vec<_>>();
        actual.sort_unstable();
        let single = [declared.key];
        assert_eq!(actual, targets(declared.key).unwrap_or(&single));
    }
}
