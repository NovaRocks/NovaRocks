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
use serde_json::json;

fn declaration_root() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let fixture = root.path().join("docker/fixture-inputs");
    fs::create_dir_all(&fixture).unwrap();
    fs::write(
        fixture.join("versions.json"),
        include_str!("../../../../docker/fixture-inputs/versions.json"),
    )
    .unwrap();
    root
}

#[test]
fn mysql_image_resolves_only_the_selected_native_variant() {
    let root = declaration_root();
    let path = root.path().join("docker/fixture-inputs/versions.json");
    let declared = reference_lock(root.path()).unwrap();
    let platform = host_platform().unwrap();
    for (line, version) in [(8, "8.4.13.1"), (9, "9.7.4.1")] {
        let name = format!("mysql-{line}");
        let mut lock = json!({"schema": 1, "images": {}});
        lock["images"][&name] = declared["images"][&name].clone();
        fs::write(&path, lock.to_string()).unwrap();
        let image = mysql_image(root.path(), line).unwrap();
        assert_eq!(image.name, name);
        assert_eq!(image.version, version);
        assert_eq!(image.platform, platform);
        assert_eq!(image.alias, format!("novarocks/fixture-mysql:{version}"));

        lock["images"][&name]["variants"][platform]["platform"] = json!("linux/other");
        fs::write(&path, lock.to_string()).unwrap();
        assert!(mysql_image(root.path(), line).is_err());
    }
    assert!(mysql_image(root.path(), 5).is_err());
}

#[test]
fn image_only_binds_declared_alias_without_a_docker_observation_or_non_image_paths() {
    let root = declaration_root();
    let reference = resolve_with_config(
        root.path(),
        &BTreeSet::from([ReferenceInput::TrinoImage]),
        &ReferenceInputsConfig::default(),
        root.path(),
    )
    .unwrap();
    let image = reference.trino_image.unwrap();
    assert!(image.alias.contains("trino"));
    assert!(image.image_id.is_none());
    assert!(reference.trino_jdbc_driver.is_none());
    assert!(reference.trino_python_client.is_none());
    assert_eq!(
        resolve_with_config(
            Path::new("/unavailable"),
            &BTreeSet::new(),
            &ReferenceInputsConfig::default(),
            root.path()
        )
        .unwrap(),
        ResolvedReference::default()
    );
}

#[test]
fn selected_jdbc_receipt_resolves_relative_to_config_and_checks_driver_identity() {
    let root = declaration_root();
    let config_dir = root.path().join("config");
    fs::create_dir(&config_dir).unwrap();
    let declaration_path = root.path().join("docker/fixture-inputs/versions.json");
    let mut lock = reference_lock(root.path()).unwrap();
    let name = required_string(&lock["images"]["trino"], "jdbc_artifact")
        .unwrap()
        .to_owned();
    lock["artifacts"][name.as_str()]["sha256"] =
        json!(crate::effective_launch_config::sha256_bytes(b"driver"));
    fs::write(&declaration_path, lock.to_string()).unwrap();
    let jar = root.path().join(name);
    fs::write(&jar, b"driver").unwrap();
    fs::write(
        config_dir.join("driver.json"),
        json!({"artifact_dir":root.path()}).to_string(),
    )
    .unwrap();
    let config = ReferenceInputsConfig {
        trino_jdbc_driver: Some("driver.json".into()),
        trino_helm_directories: Some("unselected.json".into()),
        ..Default::default()
    };
    let selected = BTreeSet::from([ReferenceInput::TrinoJdbcDriver]);
    let reference = resolve_with_config(root.path(), &selected, &config, &config_dir).unwrap();
    assert_eq!(reference.trino_jdbc_driver.unwrap().path, jar);
    assert!(reference.trino_image.is_none());
    assert!(reference.trino_helm_directories.is_none());
    fs::write(jar, b"changed").unwrap();
    assert!(
        resolve_with_config(root.path(), &selected, &config, &config_dir)
            .unwrap_err()
            .to_string()
            .contains("driver digest")
    );
    assert!(
        resolve_with_config(
            root.path(),
            &selected,
            &ReferenceInputsConfig::default(),
            &config_dir
        )
        .unwrap_err()
        .to_string()
        .contains("missing reference_inputs.trino_jdbc_driver")
    );
}

#[test]
fn preflight_checks_recipes_without_invoking_the_builder_or_reading_cached_artifacts() {
    let root = tempfile::tempdir().unwrap();
    let fixture_root = root.path().join("docker/fixture-inputs");
    fs::create_dir_all(&fixture_root).unwrap();
    // This cannot be executed. A successful preflight proves it was only inspected.
    fs::write(fixture_root.join("provision.sh"), "intentionally invalid").unwrap();
    let declaration_path = fixture_root.join("versions.json");
    let mut declaration: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../docker/fixture-inputs/versions.json"
    ))
    .unwrap();
    fs::write(&declaration_path, declaration.to_string()).unwrap();
    let inputs = BTreeSet::from([
        ReferenceInput::TrinoImage,
        ReferenceInput::TrinoJdbcDriver,
        ReferenceInput::TrinoHelmDirectories,
        ReferenceInput::TrinoPythonClient,
    ]);
    check_static_inputs(root.path(), &inputs).unwrap();

    declaration["images"]["helm"]["variants"] = serde_json::json!({});
    fs::write(&declaration_path, declaration.to_string()).unwrap();
    check_static_inputs(
        root.path(),
        &BTreeSet::from([ReferenceInput::TrinoJdbcDriver]),
    )
    .unwrap();
    let error = check_static_inputs(root.path(), &inputs).unwrap_err();
    assert!(error.to_string().contains("reference image helm has no"));
}

#[test]
fn system_python_requires_prepared_interpreter_and_actual_identity() {
    let client = PythonEnvironmentRef {
        path: "/venv/bin/python".into(),
        version: "0.340.0".into(),
        platform: "linux/amd64".into(),
        abi: "cpython-314-x86_64-linux-gnu".into(),
    };
    let facts = json!([
        client.path,
        "cpython",
        "3.14",
        client.platform,
        client.abi,
        client.version
    ]);
    check_python_identity(&client, "3.14", &facts).unwrap();
    for index in 0..6 {
        let mut changed = facts.clone();
        changed[index] = json!("other");
        assert!(check_python_identity(&client, "3.14", &changed).is_err());
    }
}

#[test]
fn gateway_database_and_proxy_are_scoped_to_their_consumer() {
    let root = declaration_root();
    let inputs = BTreeSet::from([ReferenceInput::GatewayImages]);
    check_static_inputs(root.path(), &inputs).unwrap();
    let bound = resolve_with_config(
        root.path(),
        &inputs,
        &ReferenceInputsConfig::default(),
        root.path(),
    )
    .unwrap();
    assert_eq!(bound.gateway_images.len(), 2);
    assert_eq!(bound.gateway_images[0].version, "23");
    assert!(
        bound
            .gateway_images
            .iter()
            .all(|image| image.bound_id().is_err())
    );
    assert!(
        bound
            .subset(&BTreeSet::from([ReferenceInput::TrinoImage]))
            .gateway_images
            .is_empty()
    );
    assert!(bound.trino_image.is_none());
}
