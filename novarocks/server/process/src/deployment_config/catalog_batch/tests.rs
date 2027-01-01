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

//! Observes catalog preflight lookup order and prepared role-local inputs before Connector installation.

use std::fs;

use super::*;

fn prepare_plugins_and_catalogs(
    directory: &mut RoleDirectory,
) -> Result<PreparedCatalogDeployment> {
    let plugins = crate::deployment_config::prepare_role_plugins(directory)?;
    prepare_role_catalogs(directory, plugins.cache_managers.disk.is_some())
}

fn write(root: &Path, relative: &str, properties: &str) {
    let path = root.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, properties).unwrap();
}

#[test]
fn prepares_both_roles_from_one_set_of_catalog_definitions() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let rest = concat!(
        "connector.name=iceberg\n",
        "iceberg.catalog.type=REST\n",
        "iceberg.rest-catalog.uri=${ENV:ENDPOINT}\n",
    );
    write(dir, "role/catalog/a.properties", rest);
    write(dir, "role/catalog/b.properties", rest);
    write(
        dir,
        "role/novarocks/catalog/lake.properties",
        "connector.name=paimon\npaimon.catalog.type=filesystem\nwarehouse=${ENV:PAUSED}\n",
    );
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    let lookups = std::rc::Rc::clone(&calls);
    let mut coordinator = role_directory(dir, ClusterRole::Coordinator, "", true, move |key| {
        assert_eq!(key, "ENDPOINT");
        lookups.set(lookups.get() + 1);
        Some("https://rest.example".into())
    })
    .unwrap();
    let fe = prepare_plugins_and_catalogs(&mut coordinator).unwrap();
    assert_eq!(calls.get(), 1);
    let mut worker = role_directory(dir, ClusterRole::Worker, "", true, |_| {
        panic!("data-only BE opened a REST or paused Paimon input")
    })
    .unwrap();
    let be = prepare_plugins_and_catalogs(&mut worker).unwrap();
    assert_eq!(fe.mode(), CatalogManagementMode::Static);
    let snapshot = fe.static_desired_state_snapshot().unwrap().unwrap();
    let public = snapshot.catalog_properties().unwrap();
    assert_eq!(public.len(), 3);
    assert!(public.iter().all(|entry| {
        entry.execution_properties().is_empty() && entry.credential_bindings().is_empty()
    }));
    let public_manifest =
        CatalogManifest::try_from_handles(public.into_iter().map(|entry| entry.handle().clone()))
            .unwrap();
    assert_eq!(public_manifest.root(), be.manifest().unwrap().root());
    let (PreparedCatalogDeployment::Static(fe), PreparedCatalogDeployment::Static(be)) = (fe, be)
    else {
        panic!("expected static catalogs")
    };
    assert_eq!(
        fe.values()
            .map(PreparedRoleCatalog::handle)
            .collect::<Vec<_>>(),
        be.values()
            .map(PreparedRoleCatalog::handle)
            .collect::<Vec<_>>()
    );
    let name = CatalogName::try_from_canonical("lake").unwrap();
    let PreparedRoleCatalog::PausedPaimon { configuration, .. } = &fe[&name] else {
        panic!("expected the paused catalog")
    };
    assert_eq!(configuration.warehouse(), "${ENV:PAUSED}");
}

#[test]
fn rejects_iceberg_in_the_novarocks_catalog_directory() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(
        dir,
        "role/novarocks/catalog/a.properties",
        "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=http://rest:8181\n",
    );
    let mut directory = role_directory(dir, ClusterRole::Coordinator, "", true, |_| {
        panic!("literal configuration must not look up environment")
    })
    .unwrap();
    let error = prepare_plugins_and_catalogs(&mut directory).err().unwrap();
    let error = format!("{error:#}");
    assert!(error.contains("a.properties"));
    assert!(error.contains("require a Trino-format definition"));
    assert!(error.contains("docs/guides/zh/user-guide/configuration/catalogs.md"));
}

#[test]
fn rejects_absent_and_hadoop_catalog_types_in_trino_definitions() {
    for kind in ["", "iceberg.catalog.type=hadoop\n"] {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        write(
            dir,
            "role/catalog/a.properties",
            &format!("connector.name=iceberg\n{kind}"),
        );
        let mut directory = role_directory(dir, ClusterRole::Coordinator, "", true, |_| {
            panic!("invalid configuration must not look up environment")
        })
        .unwrap();
        let error = prepare_plugins_and_catalogs(&mut directory).err().unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("iceberg.catalog.type"));
        assert!(error.contains("REST, GLUE or HIVE_METASTORE"));
        assert!(error.contains("docs/guides/zh/user-guide/configuration/catalogs.md"));
    }
}

#[test]
fn public_paimon_files_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(
        dir,
        "role/catalog/lake.properties",
        "connector.name=paimon\npaimon.catalog.type=filesystem\nwarehouse=file:///warehouse\n",
    );
    let mut directory = role_directory(dir, ClusterRole::Coordinator, "", true, missing).unwrap();
    let failure = prepare_plugins_and_catalogs(&mut directory).err().unwrap();
    assert!(format!("{failure:#}").contains("Paimon requires a NovaRocks catalog file"));
}

fn role_directory(
    root: &Path,
    role: ClusterRole,
    extra_config: &str,
    development_controls: bool,
    lookup: impl FnMut(&str) -> Option<OsString> + 'static,
) -> Result<RoleDirectory> {
    write(
        root,
        "role/config.properties",
        &format!(
            "coordinator={}\nnode.environment=blue_\n{extra_config}",
            role == ClusterRole::Coordinator,
        ),
    );
    RoleDirectory::read_with_env(
        Path::new("role"),
        root,
        root,
        role,
        development_controls,
        lookup,
    )
}

fn missing(_: &str) -> Option<OsString> {
    None
}

#[test]
fn role_directory_distinguishes_default_absence_explicit_paths_and_alias_conflict() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut default = role_directory(root, ClusterRole::Coordinator, "", true, missing).unwrap();
    assert!(matches!(
        prepare_plugins_and_catalogs(&mut default).unwrap(),
        PreparedCatalogDeployment::Static(entries) if entries.is_empty()
    ));

    for key in ["catalog.config-dir", "plugin.config-dir"] {
        let config = format!("{key}=etc/catalog\n");
        let mut explicit =
            role_directory(root, ClusterRole::Coordinator, &config, true, missing).unwrap();
        let error = prepare_plugins_and_catalogs(&mut explicit).err().unwrap();
        let visible = format!("{error:#}");
        assert!(visible.contains(key), "{visible}");
        assert!(visible.contains("NotFound"), "{visible}");
    }

    let error = role_directory(
        root,
        ClusterRole::Coordinator,
        "catalog.config-dir=etc/catalog\nplugin.config-dir=elsewhere\n",
        true,
        missing,
    )
    .err()
    .unwrap();
    assert!(error.to_string().contains("AliasConflict"));
}

#[test]
fn role_directory_resolves_catalog_roots_and_matches_literal_skip_names() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    write(root, "role/node.properties", "node.data-dir=data\n");
    write(
        root,
        "role/novarocks.properties",
        concat!(
            r#"novarocks.catalog.skip-catalogs=["lake,archive"," north ", "${ENV:IGNORE}"]"#,
            "\n"
        ),
    );
    for name in ["lake,archive", " north ", "${ENV:IGNORE}", "disabled"] {
        write(
            root,
            &format!("data/projected/{name}.properties"),
            "connector.name=${ENV:MUST_NOT_LOOK_UP}\n",
        );
        write(
            root,
            &format!("role/novarocks/catalog-extensions/{name}.properties"),
            "s3.session-token=${ENV:MUST_NOT_LOOK_UP}\n",
        );
    }
    let rest = concat!(
        "connector.name=iceberg\n",
        "iceberg.catalog.type=REST\n",
        "iceberg.rest-catalog.uri=https://rest.example\n",
        "fs.s3.enabled=true\n",
        "s3.endpoint=https://s3.example\n",
        "s3.region=us-east-1\n",
    );
    write(root, "data/projected/lake.properties", rest);
    write(
        root,
        "role/novarocks/catalog-extensions/lake.properties",
        "s3.credential-source=aliyun-ecs-ram-role\ns3.role-name=test-role\ns3.metadata.scope-prefixes-file=scopes/metadata.json\ns3.data.scope-prefixes-file=scopes/data.json\nnovarocks.publication.evidence-timeout-ms=8123\n",
    );
    write(
        root,
        "role/novarocks/catalog-extensions/scopes/metadata.json",
        r#"["s3://lake/metadata/"]"#,
    );
    write(
        root,
        "role/novarocks/catalog-extensions/scopes/data.json",
        r#"["s3://lake/data/"]"#,
    );
    write(
        root,
        "role/novarocks/catalog/paused.properties",
        "connector.name=paimon\npaimon.catalog.type=filesystem\nwarehouse=file:///unused\n",
    );

    let mut directory = role_directory(
        root,
        ClusterRole::Coordinator,
        "plugin.config-dir=projected\ncatalog.disabled-catalogs=disabled\n",
        true,
        |key| panic!("unexpected lookup for {key}"),
    )
    .unwrap();
    let PreparedCatalogDeployment::Static(prepared) =
        prepare_plugins_and_catalogs(&mut directory).unwrap()
    else {
        panic!("expected static catalogs");
    };
    assert_eq!(
        prepared.keys().map(|id| id.as_str()).collect::<Vec<_>>(),
        ["lake", "paused"],
    );
    let path = directory
        .report_mut()
        .properties
        .iter()
        .find(|row| row.property == "catalog.config-dir")
        .unwrap();
    assert_eq!(path.source.key.as_deref(), Some("plugin.config-dir"));
    assert!(path.legacy_alias);
    let lake = CatalogName::try_from_canonical("lake").unwrap();
    let PreparedRoleCatalog::Iceberg(iceberg) = &prepared[&lake] else {
        panic!("expected Iceberg");
    };
    assert!(iceberg.storage.is_some());
    let RoleIcebergCatalog::Rest(rest) = &iceberg.catalog else {
        panic!("expected REST");
    };
    assert!(
        rest.catalog.properties.iter().any(|(key, value)| key
            == "novarocks.publication.evidence-timeout-ms"
            && value == "8123")
    );

    write(
        root,
        "data/projected/system.properties",
        "connector.name=iceberg\n",
    );
    write(
        root,
        "role/novarocks.properties",
        "novarocks.catalog.skip-catalogs=[\"system\"]\n",
    );
    let mut reserved = role_directory(
        root,
        ClusterRole::Coordinator,
        "catalog.config-dir=projected\n",
        true,
        missing,
    )
    .unwrap();
    assert!(
        format!(
            "{:#}",
            prepare_plugins_and_catalogs(&mut reserved).err().unwrap()
        )
        .contains("reserved catalog name")
    );
}

#[test]
fn role_directory_rejects_invalid_skip_and_redacts_the_entire_private_directory_error() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    for invalid in ["one,two", "[1]", "{}"] {
        write(
            root,
            "role/novarocks.properties",
            &format!("novarocks.catalog.skip-catalogs={invalid}\n"),
        );
        let mut directory =
            role_directory(root, ClusterRole::Coordinator, "", true, missing).unwrap();
        let error = prepare_plugins_and_catalogs(&mut directory).err().unwrap();
        assert!(error.to_string().contains("JSON string array"), "{error:#}");
    }

    write(root, "role/novarocks.properties", "");
    write(root, "private-directory-canary", "");
    let path = root
        .join("private-directory-canary/catalog")
        .into_os_string();
    let mut directory = role_directory(
        root,
        ClusterRole::Coordinator,
        "catalog.config-dir=${ENV:CATALOG_DIR}\n",
        true,
        move |key| {
            assert_eq!(key, "CATALOG_DIR");
            Some(path.clone())
        },
    )
    .unwrap();
    let error = prepare_plugins_and_catalogs(&mut directory).err().unwrap();
    let visible = format!("{error:#} {error:?}");
    for fragment in ["catalog.config-dir", "config.properties", "NotADirectory"] {
        assert!(visible.contains(fragment), "{visible}");
    }
    assert!(!visible.contains("private-directory-canary"), "{visible}");
    assert!(!visible.contains("CATALOG_DIR"), "{visible}");
}

#[test]
fn role_directory_freezes_declarations_before_using_one_role_reference_cache() {
    use std::cell::Cell;
    use std::rc::Rc;

    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let definition = concat!(
        "connector.name=iceberg\n",
        "iceberg.catalog.type=REST\n",
        "iceberg.rest-catalog.uri=https://rest.example\n",
        "iceberg.rest-catalog.security=OAUTH2\n",
        "iceberg.rest-catalog.oauth2.token=${SITE:OAUTH}\n",
    );
    write(
        root,
        "role/secrets.toml",
        "[site]\nsecrets-provider.name=\"env\"\n",
    );
    write(root, "role/catalog/a.properties", definition);
    write(root, "role/catalog/b.properties", "connector.name=broken\n");
    let mut invalid = role_directory(root, ClusterRole::Coordinator, "", true, |_| {
        panic!("lookup before all definitions are frozen")
    })
    .unwrap();
    let error = prepare_plugins_and_catalogs(&mut invalid).err().unwrap();
    assert!(format!("{error:#}").contains("not a supported catalog connector"));

    let vended = format!(
        "{definition}iceberg.rest-catalog.vended-credentials-enabled=true\nfs.s3.enabled=true\ns3.endpoint=https://s3.example\ns3.region=us-east-1\n"
    );
    write(root, "role/catalog/b.properties", &vended);
    let names = [
        (ClusterRole::Coordinator, "dev-private-fe-canary"),
        (ClusterRole::Worker, "dev-private-be-canary"),
    ];
    let mut roots = Vec::new();
    for (role, value) in names {
        let count = Rc::new(Cell::new(0));
        let counter = Rc::clone(&count);
        let mut directory = role_directory(root, role, "", true, move |key| {
            assert_eq!(key, "OAUTH");
            counter.set(counter.get() + 1);
            Some(value.into())
        })
        .unwrap();
        let prepared = prepare_plugins_and_catalogs(&mut directory).unwrap();
        assert_eq!(count.get(), 1);
        assert!(!format!("{:?}", directory.report_mut()).contains(value));
        roots.push(prepared.manifest().unwrap().root());
    }
    assert_eq!(roots[0], roots[1]);

    let mut vended_missing = role_directory(root, ClusterRole::Worker, "", true, missing).unwrap();
    let error = prepare_plugins_and_catalogs(&mut vended_missing)
        .err()
        .unwrap();
    let visible = format!("{error:#}");
    assert!(
        visible.contains("b.properties") && visible.contains("MissingEnvironment"),
        "{visible}"
    );
    assert!(!visible.contains("SITE:OAUTH"), "{visible}");
    fs::remove_file(root.join("role/catalog/b.properties")).unwrap();
    let mut non_vended_missing = role_directory(root, ClusterRole::Worker, "", true, |_| {
        panic!("non-vended BE read a REST credential")
    })
    .unwrap();
    assert!(prepare_plugins_and_catalogs(&mut non_vended_missing).is_ok());
}

#[test]
fn role_directory_opens_memory_store_only_for_dynamic_coordinator_and_resolves_winners() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let dynamic = "catalog.management=dynamic\n";
    let memory = "catalog.management=dynamic\ncatalog.store=memory\n";
    for content in [
        None,
        Some(""),
        Some("# Comment\n  \n"),
        Some("x=1\n"),
        Some("x=${ENV:BAD}\nx=1\n"),
    ] {
        if let Some(content) = content {
            write(root, "role/catalog-store.properties", content);
        }
        let mut role = role_directory(root, ClusterRole::Coordinator, memory, true, |_| {
            panic!("there is no winning reference")
        })
        .unwrap();
        assert_eq!(
            prepare_plugins_and_catalogs(&mut role).unwrap().mode(),
            CatalogManagementMode::DevMemory
        );
    }

    write(
        root,
        "role/catalog-store.properties",
        "x=1\nx=${ENV:STORE_CANARY}\n",
    );
    let mut role = role_directory(root, ClusterRole::Coordinator, memory, true, missing).unwrap();
    let error = prepare_plugins_and_catalogs(&mut role).err().unwrap();
    let visible = format!("{error:#}");
    assert!(
        visible.contains("MissingEnvironment") && visible.contains("line 2"),
        "{visible}"
    );
    assert!(!visible.contains("STORE_CANARY"), "{visible}");

    fs::remove_file(root.join("role/catalog-store.properties")).unwrap();
    fs::create_dir(root.join("role/catalog-store.properties")).unwrap();
    let mut role = role_directory(root, ClusterRole::Coordinator, memory, true, missing).unwrap();
    let error = prepare_plugins_and_catalogs(&mut role).err().unwrap();
    assert!(error.to_string().contains("IsADirectory"), "{error:#}");
    for (role, config, expected) in [
        (ClusterRole::Coordinator, "", CatalogManagementMode::Static),
        (ClusterRole::Worker, "", CatalogManagementMode::Static),
        (
            ClusterRole::Worker,
            dynamic,
            CatalogManagementMode::DevMemory,
        ),
    ] {
        let mut role = role_directory(root, role, config, true, missing).unwrap();
        assert_eq!(
            prepare_plugins_and_catalogs(&mut role).unwrap().mode(),
            expected
        );
    }

    let file = "catalog.management=dynamic\ncatalog.store=file\n";
    for (role, config, development_controls) in [
        (ClusterRole::Coordinator, file, true),
        (ClusterRole::Worker, file, true),
        (ClusterRole::Coordinator, "catalog.store=memory\n", true),
        (ClusterRole::Coordinator, dynamic, true),
        (ClusterRole::Worker, memory, true),
        (ClusterRole::Coordinator, memory, false),
        (ClusterRole::Worker, dynamic, false),
        (
            ClusterRole::Coordinator,
            "catalog.management=dynamic\ncatalog.store=memory\ncatalog.config-dir=${ENV:MUST_NOT_LOOK_UP}\n",
            true,
        ),
    ] {
        let error = role_directory(root, role, config, development_controls, |_| {
            panic!("reference resolved before control settings were admitted")
        })
        .err()
        .unwrap();
        assert!(
            error.to_string().contains("catalog.")
                || error.to_string().contains("plugin.config-dir")
        );
    }
}

#[test]
fn role_directory_observes_default_and_explicit_plugin_selection_without_password_io() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    fs::create_dir_all(root.join("role/password-authenticator.properties")).unwrap();
    let mut unselected = role_directory(root, ClusterRole::Coordinator, "", true, missing).unwrap();
    assert!(prepare_plugins_and_catalogs(&mut unselected).is_ok());

    write(
        root,
        "role/access-control.properties",
        "access-control.name=example\n",
    );
    let mut default = role_directory(root, ClusterRole::Coordinator, "", true, missing).unwrap();
    let error = default.system_access_control().err().unwrap();
    assert!(
        error.to_string().contains("UnsupportedPlugin(Security)"),
        "{error:#}"
    );

    let config = "access-control.config-files=etc/alternative.properties\n";
    let mut explicit =
        role_directory(root, ClusterRole::Coordinator, config, true, missing).unwrap();
    let error = explicit.system_access_control().err().unwrap();
    let visible = error.to_string();
    assert!(
        visible.contains("alternative.properties") && visible.contains("MissingFile"),
        "{visible}"
    );
    assert!(!visible.contains("access-control.properties"), "{visible}");

    write(
        root,
        "role/alternative.properties",
        "access-control.name=example\n",
    );
    let mut explicit =
        role_directory(root, ClusterRole::Coordinator, config, true, missing).unwrap();
    let error = explicit.system_access_control().err().unwrap();
    let visible = error.to_string();
    assert!(
        visible.contains("alternative.properties") && visible.contains("UnsupportedPlugin"),
        "{visible}"
    );
}

#[test]
fn ordered_system_access_control_preflight_does_not_fetch_rules() {
    use novarocks_access_control_rules::SystemPolicy;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let mut default = role_directory(dir, ClusterRole::Coordinator, "", true, missing).unwrap();
    assert!(matches!(
        default.system_access_control().unwrap().as_slice(),
        [SystemPolicy::Default]
    ));
    for (path, body) in [
        ("access-control", "access-control.name=read-only\n"),
        ("first", "access-control.name=allow-all\n"),
        (
            "second",
            "access-control.name=file\nsecurity.config-file=https://rules.invalid/secret\nsecurity.json-pointer=/roles\nsecurity.refresh-period=1ms\n",
        ),
    ] {
        write(dir, &format!("role/{path}.properties"), body);
    }
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let mut implicit = role_directory(dir, role, "", true, missing).unwrap();
        assert!(matches!(
            implicit.system_access_control().unwrap().as_slice(),
            [SystemPolicy::ReadOnly]
        ));
        let mut explicit = role_directory(
            dir,
            role,
            "access-control.config-files=etc/first.properties,etc/second.properties\n",
            true,
            missing,
        )
        .unwrap();
        assert!(matches!(
            explicit.system_access_control().unwrap().as_slice(),
            [SystemPolicy::AllowAll, SystemPolicy::File(_)]
        ));
        let row = explicit
            .report_mut()
            .properties
            .iter()
            .find(|row| row.source.key.as_deref() == Some("security.config-file"))
            .unwrap();
        assert_eq!(row.runtime, RuntimeState::Redacted);
    }
}

#[test]
fn invalid_system_access_control_preflight_preserves_key_and_redacts_values() {
    for (body, key) in [
        (
            "access-control.name=read-only\nsecurity.config-file=secret\n",
            "security.config-file",
        ),
        (
            "access-control.name=file\nsecurity.config-file=secret\nsecurity.refresh-period=999us\n",
            "security.refresh-period",
        ),
        (
            "access-control.name=file\nsecurity.config-file=secret\nsecurity.json-pointer=invalid\n",
            "security.json-pointer",
        ),
        (
            "access-control.name=file\nsecurity.config-file=secret\naccess-control.http-client.request-timeout=1s\n",
            "access-control.http-client.request-timeout",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        write(root.path(), "role/access-control.properties", body);
        let mut input =
            role_directory(root.path(), ClusterRole::Worker, "", true, missing).unwrap();
        let error = input.system_access_control().err().unwrap();
        assert_eq!(error.source.key.as_deref(), Some(key));
        assert!(!error.to_string().contains("secret"));
    }
}

#[test]
fn file_catalog_is_frozen_before_role_local_authorization_lookup() {
    use novarocks_access_control_rules::ConnectorPolicy;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(
        dir,
        "role/catalog/lake.properties",
        concat!(
            "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=https://rest.invalid\n",
            "iceberg.security=FILE\nsecurity.config-file=${ENV:RULE_URL}\n",
            "security.json-pointer=${ENV:POINTER}\nsecurity.refresh-period=${ENV:PERIOD}\n",
        ),
    );
    let mut coordinator = role_directory(dir, ClusterRole::Coordinator, "", true, |name| {
        Some(
            match name {
                "RULE_URL" => "https://rules.invalid/secret",
                "POINTER" => "/iceberg",
                "PERIOD" => "1ms",
                _ => panic!("unexpected lookup"),
            }
            .into(),
        )
    })
    .unwrap();
    let mut worker = role_directory(dir, ClusterRole::Worker, "", true, |_| {
        panic!("worker must not fetch rule inputs")
    })
    .unwrap();
    let fe = prepare_plugins_and_catalogs(&mut coordinator).unwrap();
    let be = prepare_plugins_and_catalogs(&mut worker).unwrap();
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    let (PreparedCatalogDeployment::Static(fe), PreparedCatalogDeployment::Static(be)) = (fe, be)
    else {
        panic!("expected static deployments");
    };
    let (Some(PreparedRoleCatalog::Iceberg(fe)), Some(PreparedRoleCatalog::Iceberg(be))) =
        (fe.values().next(), be.values().next())
    else {
        panic!("missing Iceberg catalogs");
    };
    assert!(matches!(&fe.access_control, Some(ConnectorPolicy::File(_))));
    assert!(be.access_control.is_none());
    for key in novarocks_iceberg::catalog_config::declarations::FILE_SECURITY_KEYS {
        let rows = &worker.report_mut().catalog_properties;
        assert!(
            rows.iter()
                .any(|row| row.property.source.key.as_deref() == Some(*key)
                    && row.property.runtime == RuntimeState::Redacted)
        );
    }
}

#[test]
fn unsupported_or_misbound_iceberg_security_settings_fail_preflight() {
    for settings in [
        "iceberg.security=SYSTEM\n",
        "iceberg.security=FILE\n",
        "iceberg.security=ALLOW_ALL\nsecurity.config-file=secret\n",
        "iceberg.security=FILE\nsecurity.config-file=https://rules.invalid/secret\naccess-control.http-client.request-timeout=1s\n",
        "iceberg.security=FILE\nsecurity.config-file=secret\nsecurity.refresh-period=0ms\n",
    ] {
        let root = tempfile::tempdir().unwrap();
        write(
            root.path(),
            "role/catalog/lake.properties",
            &format!(
                "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=https://rest.invalid\n{settings}"
            ),
        );
        let mut input =
            role_directory(root.path(), ClusterRole::Coordinator, "", true, missing).unwrap();
        let error = prepare_plugins_and_catalogs(&mut input).err().unwrap();
        assert!(!format!("{error:#}").contains("secret"));
    }
}

#[test]
fn glue_credentials_are_coordinator_local_and_never_enter_the_worker_manifest() {
    let root = tempfile::tempdir().unwrap();
    write(
        root.path(),
        "role/catalog/orders.properties",
        concat!(
            "connector.name=iceberg\niceberg.catalog.type=glue\n",
            "hive.metastore.glue.catalogid=123456789012\nhive.metastore.glue.region=eu-west-1\n",
            "hive.metastore.glue.aws-access-key=${ENV:GLUE_ID}\n",
            "hive.metastore.glue.aws-secret-key=${ENV:GLUE_SECRET}\n",
            "iceberg.metadata.parallelism=1\niceberg.unique-table-location=false\n",
            "iceberg.glue.cache-table-metadata=false\n",
        ),
    );
    let mut worker = role_directory(root.path(), ClusterRole::Worker, "", true, |_| {
        panic!("worker resolved a Glue credential")
    })
    .unwrap();
    let be = prepare_plugins_and_catalogs(&mut worker).unwrap();
    for secret in ["first-secret", "rotated-secret"] {
        let mut coordinator = role_directory(
            root.path(),
            ClusterRole::Coordinator,
            "",
            true,
            move |key| match key {
                "GLUE_ID" => Some("catalog-user".into()),
                "GLUE_SECRET" => Some(secret.into()),
                _ => None,
            },
        )
        .unwrap();
        let fe = prepare_plugins_and_catalogs(&mut coordinator).unwrap();
        assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
        let PreparedCatalogDeployment::Static(catalogs) = fe else {
            panic!("expected static deployment")
        };
        let PreparedRoleCatalog::Iceberg(entry) =
            &catalogs[&CatalogName::try_from_canonical("orders").unwrap()]
        else {
            panic!("expected Iceberg")
        };
        let RoleIcebergCatalog::Glue(Some(config)) = &entry.catalog else {
            panic!("expected Glue control")
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains(secret) && !debug.contains("catalog-user"));
    }
}

#[test]
fn mysql_static_roles_resolve_credentials_locally_and_keep_catalog_versions_separate() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let declaration = "connector.name=mysql\nconnection-user=reader\nconnection-password=${ENV:MYSQL_PASSWORD}\nconnection-url=jdbc:mysql://db:3306/\n";
    write(dir, "role/catalog/shop.properties", declaration);
    write(
        dir,
        "role/catalog/orders.properties",
        &declaration.replace(":3306", ":3307"),
    );
    let load = |role, secret: &'static str| {
        let mut role = role_directory(dir, role, "", true, move |key| {
            assert_eq!(key, "MYSQL_PASSWORD");
            Some(secret.into())
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut role).unwrap()
    };
    let fe = load(ClusterRole::Coordinator, "fe-test-only");
    let be = load(ClusterRole::Worker, "be-test-only");
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    let snapshot = fe.static_desired_state_snapshot().unwrap().unwrap();
    let public = snapshot.catalog_properties().unwrap();
    assert_eq!(public.len(), 2);
    assert_ne!(public[0].handle().version(), public[1].handle().version());
    assert!(
        public
            .iter()
            .all(|entry| entry.execution_properties().is_empty()
                && entry.credential_bindings().is_empty())
    );
    let PreparedCatalogDeployment::Static(catalogs) = fe else {
        panic!("expected static catalogs")
    };
    let name = CatalogName::parse("shop").unwrap();
    let PreparedRoleCatalog::MySql { configuration, .. } = &catalogs[&name] else {
        panic!("expected MySQL")
    };
    assert_eq!(configuration.endpoint().unwrap().port, 3306);
    write(
        dir,
        "role/catalog/orders.properties",
        &declaration.replace(":3306", ":3308"),
    );
    let PreparedCatalogDeployment::Static(next) = load(ClusterRole::Coordinator, "new-test-only")
    else {
        panic!("expected static catalogs")
    };
    assert_eq!(next[&name].handle(), catalogs[&name].handle());
}

#[test]
fn mysql_generation_includes_resolved_request_key_names_but_not_role_logins() {
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "role/catalog/shop.properties",
        "connector.name=mysql\nconnection-url=jdbc:mysql://db/\nconnection-user=${ENV:LOGIN}\nconnection-password=${ENV:PASSWORD}\nuser-credential-name=${ENV:USER_KEY}\npassword-credential-name=${ENV:PASSWORD_KEY}\n",
    );
    let handle = |role, user: &'static str, password: &'static str| {
        let mut deployment = role_directory(dir.path(), role, "", true, move |key| {
            Some(
                match key {
                    "USER_KEY" => user,
                    "PASSWORD_KEY" => password,
                    "LOGIN" | "PASSWORD" => {
                        if role == ClusterRole::Coordinator {
                            "fe"
                        } else {
                            "be"
                        }
                    }
                    _ => panic!("unexpected variable"),
                }
                .into(),
            )
        })
        .unwrap();
        let PreparedCatalogDeployment::Static(catalogs) =
            prepare_plugins_and_catalogs(&mut deployment).unwrap()
        else {
            panic!("expected static catalogs")
        };
        catalogs[&CatalogName::parse("shop").unwrap()]
            .handle()
            .clone()
    };
    let original = handle(ClusterRole::Coordinator, "shop_user", "shop_password");
    assert_eq!(
        original,
        handle(ClusterRole::Worker, "shop_user", "shop_password")
    );
    assert_ne!(
        original,
        handle(ClusterRole::Worker, "other_user", "shop_password")
    );
    assert_ne!(
        original,
        handle(ClusterRole::Worker, "shop_user", "other_password")
    );
}

#[test]
fn cache_manager_preview_reports_local_choices_capacity_and_automatic_memory() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    write(
        root,
        "role/disk.properties",
        &format!(
            "cache-manager.name=alluxio\nfs.cache.directories={}/pages\nfs.cache.max-disk-usage-percentages=1\n",
            root.display()
        ),
    );
    let rest = "connector.name=iceberg\niceberg.catalog.type=rest\niceberg.rest-catalog.uri=https://rest.example\n";
    write(root, "role/catalog/archive.properties", rest);
    write(
        root,
        "role/catalog/sales.properties",
        &format!("{rest}fs.cache.enabled=true\n"),
    );
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        let mut directory = role_directory(
            root,
            role,
            "cache-manager.config-files=etc/disk.properties\n",
            true,
            missing,
        )
        .unwrap();
        prepare_plugins_and_catalogs(&mut directory).unwrap();
        let report = directory.report_mut();
        let choice = |catalog: &str| {
            report
                .catalog_properties
                .iter()
                .find(|row| row.catalog == catalog && row.property.property == FS_CACHE_ENABLED)
                .unwrap()
                .property
                .description
        };
        assert!(choice("sales").contains("alluxio"));
        assert!(choice("archive").contains(match role {
            ClusterRole::Coordinator => "memory",
            ClusterRole::Worker => "No file system cache manager",
        }));
        assert!(report.properties.iter().any(|row| {
            row.property == "fs.cache.max-disk-usage-percentages"
                && row.source.line == Some(3)
                && matches!(&row.runtime, RuntimeState::Effective(value) if value.starts_with("1 (") && value.ends_with("B)"))
        }));
        for (key, value) in [
            ("fs.cache.ttl", "7d"),
            ("fs.cache.page-size", "1MB"),
            ("cache-manager.name", "memory"),
        ] {
            assert!(report.properties.iter().any(|row| {
                row.property == key
                    && row.source.line.is_none()
                    && row.runtime == RuntimeState::Effective(value.to_owned())
            }));
        }
        assert!(!root.join("pages").exists());
    }
}

const PAIMON_S3: &str = "connector.name=paimon
paimon.catalog.type=filesystem
warehouse=${ENV:WAREHOUSE}
fs.s3.enabled=true
s3.endpoint=https://s3.example.test
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:ID}
s3.aws-secret-key=${ENV:SECRET}
";

#[test]
fn paimon_generation_uses_the_resolved_warehouse_but_not_local_secrets() {
    let root = tempfile::tempdir().unwrap();
    write(
        root.path(),
        "role/novarocks/catalog/lake.properties",
        PAIMON_S3,
    );
    let load = |role, warehouse: &'static str, local: &'static str| {
        let mut directory = role_directory(root.path(), role, "", true, move |key| {
            Some(
                match key {
                    "WAREHOUSE" => warehouse,
                    "ID" | "SECRET" => local,
                    _ => panic!("unexpected lookup"),
                }
                .into(),
            )
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut directory).unwrap()
    };
    let fe = load(ClusterRole::Coordinator, "s3://lake/one", "frontend-only");
    let be = load(ClusterRole::Worker, "s3://lake/one/", "backend-only");
    let other = load(ClusterRole::Worker, "s3://lake/two", "backend-only");
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    assert_ne!(
        fe.manifest().unwrap().root(),
        other.manifest().unwrap().root()
    );
    let public = fe
        .static_desired_state_snapshot()
        .unwrap()
        .unwrap()
        .catalog_properties()
        .unwrap();
    assert!(public[0].execution_properties().is_empty());
    assert!(public[0].credential_bindings().is_empty());
}

#[test]
fn paimon_rejects_invalid_batch_before_lookup_and_requires_cache_manager() {
    let root = tempfile::tempdir().unwrap();
    write(
        root.path(),
        "role/novarocks/catalog/a.properties",
        PAIMON_S3,
    );
    for suffix in ["s3.credential-source=unknown", "fs.cache.enabled=wrong"] {
        write(
            root.path(),
            "role/novarocks/catalog/z.properties",
            &format!("{PAIMON_S3}{suffix}\n"),
        );
        let mut role = role_directory(root.path(), ClusterRole::Worker, "", true, |_| {
            panic!("early lookup")
        })
        .unwrap();
        assert!(prepare_plugins_and_catalogs(&mut role).is_err());
    }
    write(
        root.path(),
        "role/novarocks/catalog/z.properties",
        &format!("{PAIMON_S3}fs.cache.enabled=true\n"),
    );
    let mut role = role_directory(root.path(), ClusterRole::Worker, "", true, |key| {
        Some(
            if key == "WAREHOUSE" {
                "s3://lake/one"
            } else {
                "role-secret"
            }
            .into(),
        )
    })
    .unwrap();
    let error = prepare_plugins_and_catalogs(&mut role).err().unwrap();
    assert!(format!("{error:#}").contains("alluxio"));
    assert!(!format!("{error:#}").contains("role-secret"));
}

mod paimon_io;
mod paimon_split;

#[test]
fn paimon_hms_generation_separates_endpoints_and_namespaces_without_exporting_credentials() {
    let root = tempfile::tempdir().unwrap();
    let load = |role, endpoint: &str, props: &str, local: &'static str| {
        let hive = PAIMON_S3.replace("type=filesystem", "type=hive");
        write(
            root.path(),
            "role/novarocks/catalog/lake.properties",
            &format!(
                "{hive}hive.metastore.uri=thrift://{endpoint}:9083\nhive.metastore.username=${{ENV:USER}}\n{props}"
            ),
        );
        let mut directory = role_directory(root.path(), role, "", true, move |key| {
            Some(
                match key {
                    "WAREHOUSE" => "s3://lake/prod",
                    "ID" | "SECRET" | "USER" => local,
                    _ => panic!("unexpected lookup"),
                }
                .into(),
            )
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut directory).unwrap()
    };
    let eu = "hive.metastore.thrift.catalog-name=eu\n";
    let fe = load(ClusterRole::Coordinator, "one", eu, "login-a");
    let be = load(ClusterRole::Worker, "one", eu, "login-b");
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    for other in [
        load(ClusterRole::Worker, "two", eu, "login-b"),
        load(ClusterRole::Worker, "one", "", "login-b"),
    ] {
        assert_ne!(
            fe.manifest().unwrap().root(),
            other.manifest().unwrap().root()
        );
    }
}

#[test]
fn hive_catalog_identity_tracks_resolved_namespace_and_excludes_coordinator_inputs() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    write(
        dir,
        "role/catalog/shop.properties",
        concat!(
            "connector.name=hive\nhive.metastore.uri=thrift://hms:9083\n",
            "hive.metastore.thrift.catalog-name=${ENV:CAT}\nhive.metastore.username=${ENV:FIXED_USER}\n",
            "hive.security=read-only\nhive.metastore-timeout=4s\nhive.metastore.impersonation-enabled=false\n",
        ),
    );
    let load = |role, catalog: &'static str, user: &'static str| {
        let mut directory = role_directory(dir, role, "", true, move |name| match name {
            "CAT" => Some(catalog.into()),
            "FIXED_USER" if role == ClusterRole::Coordinator => Some(user.into()),
            _ => panic!("unexpected lookup {name}"),
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut directory).unwrap()
    };
    let fe = load(ClusterRole::Coordinator, "east", "reader-a");
    let be = load(ClusterRole::Worker, "east", "unused");
    let root = fe.manifest().unwrap().root().to_owned();
    assert_eq!(root, be.manifest().unwrap().root().to_owned());
    assert_eq!(
        root,
        load(ClusterRole::Coordinator, "east", "reader-b")
            .manifest()
            .unwrap()
            .root()
            .to_owned()
    );
    assert_ne!(
        root,
        load(ClusterRole::Worker, "west", "unused")
            .manifest()
            .unwrap()
            .root()
            .to_owned()
    );
    let snapshot = fe.static_desired_state_snapshot().unwrap().unwrap();
    let public = snapshot.catalog_properties().unwrap();
    assert_eq!(public[0].connector_name().as_str(), "hive");
    assert!(
        public[0].execution_properties().is_empty() && public[0].credential_bindings().is_empty()
    );
    let PreparedCatalogDeployment::Static(catalogs) = fe else {
        panic!("static")
    };
    let PreparedRoleCatalog::Hive { configuration, .. } =
        &catalogs[&CatalogName::parse("shop").unwrap()]
    else {
        panic!("Hive")
    };
    assert!(matches!(
        configuration.policy,
        Some(novarocks_access_control_rules::ConnectorPolicy::ReadOnly)
    ));
}

#[test]
fn hive_file_count_aliases_convert_resolved_integers_before_manifest_comparison() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let prepare = |role, extra: &str, limit: &'static str| {
        write(
            dir,
            "role/catalog/shop.properties",
            &format!("connector.name=hive\nhive.metastore.uri=thrift://hms:9083\n{extra}"),
        );
        let mut directory = role_directory(dir, role, "", true, move |name| match name {
            "LIMIT" => Some(limit.into()),
            _ => panic!("unexpected lookup {name}"),
        })
        .unwrap();
        prepare_plugins_and_catalogs(&mut directory)
    };
    let old = "hive.file-status-cache-size=${ENV:LIMIT}\nhive.per-transaction-file-status-cache-maximum-size=4";
    let current = "hive.file-status-cache.max-retained-size=3kB\nhive.per-transaction-file-status-cache.max-retained-size=4kB";
    let fe = prepare(ClusterRole::Coordinator, old, "3").unwrap();
    let be = prepare(ClusterRole::Worker, current, "").unwrap();
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
        assert!(prepare(role, old, "1.5").is_err());
        assert!(prepare(role, &format!("{old}\n{current}"), "3").is_err());
    }
}

#[test]
fn hive_workers_validate_public_settings_without_loading_coordinator_tls_files() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let prepare = |role, extra: &str| {
        write(
            dir,
            "role/catalog/shop.properties",
            &format!("connector.name=hive\nhive.metastore.uri=thrift://hms:9083\n{extra}"),
        );
        let mut directory = role_directory(dir, role, "", true, missing).unwrap();
        prepare_plugins_and_catalogs(&mut directory)
    };
    let tls = "hive.metastore.thrift.client.ssl.enabled=true\nhive.metastore.thrift.client.ssl.trust-certificate=/coordinator-only.pem\n";
    assert!(prepare(ClusterRole::Worker, tls).is_ok());
    assert!(prepare(ClusterRole::Coordinator, tls).is_err());
    for extra in [
        "hive.metastore.thrift.impersonation.enabled=true",
        "hive.security=file",
        "hive.security=sql-standard",
        "hive.security=system\nsecurity.config-file=private",
        "hive.security=read-only\nsecurity.refresh-period=1s",
        "security.json-pointer=/private",
        "hive.metastore.authentication.type=kerberos",
        "hive.metastore.thrift.client.read-timeout=no",
        "hive.metastore-timeout=1s\nhive.metastore.thrift.client.connect-timeout=2s",
        "hive.timestamp-precision=SECONDS",
        "parquet.selected-positions-pushdown-enabled=true",
        "parquet.selected-positions-pushdown-enabled=false",
        "parquet.experimental.vectorized-decoding.enabled=true",
        "parquet.experimental.vectorized-decoding.enabled=false",
        "iceberg.catalog.type=HIVE_METASTORE",
        "hive.unknown=private",
    ] {
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let error = prepare(role, extra).err().expect(extra);
            assert!(!format!("{error:#}").contains("private"));
        }
    }
}

#[test]
fn hive_rule_parameters_are_coordinator_local_and_require_file_mode() {
    use novarocks_access_control_rules::ConnectorPolicy;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let prepare = |role, extra: &str| {
        write(
            dir,
            "role/catalog/shop.properties",
            &format!("connector.name=hive\nhive.metastore.uri=thrift://hms:9083\n{extra}"),
        );
        let mut input = role_directory(dir, role, "", true, move |key| {
            assert_eq!(role, ClusterRole::Coordinator);
            Some(
                match key {
                    "URL" => "https://rules.invalid/private",
                    "POINTER" => "/shop",
                    "REFRESH" => "1ms",
                    _ => panic!("unexpected input"),
                }
                .into(),
            )
        })
        .unwrap();
        let result = prepare_plugins_and_catalogs(&mut input);
        let rows = &input.report_mut().catalog_properties;
        for row in rows
            .iter()
            .filter(|r| r.property.property.starts_with("security."))
        {
            assert_eq!(row.property.runtime, RuntimeState::Redacted);
        }
        result
    };
    let settings = concat!(
        "hive.security=FILE\nsecurity.config-file=${ENV:URL}\n",
        "security.json-pointer=${ENV:POINTER}\nsecurity.refresh-period=${ENV:REFRESH}\n"
    );
    let fe = prepare(ClusterRole::Coordinator, settings).unwrap();
    let be = prepare(ClusterRole::Worker, settings).unwrap();
    assert_eq!(fe.manifest().unwrap().root(), be.manifest().unwrap().root());
    for (deployment, coordinator) in [(fe, true), (be, false)] {
        let PreparedCatalogDeployment::Static(entries) = deployment else {
            panic!("static")
        };
        let PreparedRoleCatalog::Hive { configuration, .. } = entries.values().next().unwrap()
        else {
            panic!("Hive")
        };
        if coordinator {
            assert!(matches!(
                configuration.policy,
                Some(ConnectorPolicy::File(_))
            ));
        } else {
            assert!(configuration.policy.is_none());
        }
    }
    for bad in [
        "security.json-pointer=broken",
        "security.refresh-period=999us",
    ] {
        let value = format!("hive.security=file\nsecurity.config-file=private\n{bad}");
        let error = prepare(ClusterRole::Coordinator, &value).err().expect(bad);
        assert!(!format!("{error:#}").contains("private"));
    }
}

mod hive;
