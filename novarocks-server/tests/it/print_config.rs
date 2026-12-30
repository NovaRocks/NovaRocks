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

use super::support::*;

#[test]
fn print_config_uses_the_launch_preparation_and_never_initializes_the_role() {
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let fe = pair.fe_config.path().to_str().unwrap();
    let base = ["run", "--etc-dir", fe];
    let run = |tail: &[&str]| {
        let mut args = base.to_vec();
        args.extend_from_slice(tail);
        run_binary(&args)
    };
    let expect_ambiguous = |tail: &[&str], message: &str| {
        let mut args = base.to_vec();
        args.extend_from_slice(tail);
        assert_rejected(&args, message);
    };
    expect_ambiguous(&["--format", "json"], "--format");
    if cfg!(debug_assertions) {
        expect_ambiguous(
            &[
                "--print-config",
                "--test-session",
                "unread-declaration.json",
            ],
            "--print-config",
        );
    }

    // Trino deployments write the worker's grace period to every node.
    let config = pair.fe_config.path().join("config.properties");
    let original = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{original}shutdown.grace-period=90s\n")).unwrap();

    #[cfg(unix)]
    let original_permissions = {
        use std::os::unix::fs::PermissionsExt;
        let original = std::fs::metadata(fe).unwrap().permissions();
        std::fs::set_permissions(fe, std::fs::Permissions::from_mode(0o555)).unwrap();
        original
    };
    // All five port reservations are still live during both output modes.
    let output = run(&["--print-config", "--format", "json"]);
    let table = run(&["--print-config"]);
    #[cfg(unix)]
    std::fs::set_permissions(fe, original_permissions).unwrap();
    assert!(output.status.success(), "{:?}", output);
    assert!(table.status.success(), "{:?}", table);
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(document["schema_version"], 2);
    assert_eq!(document["outcome"], "prepared");
    let role = &document["roles"][0];
    assert_eq!(role["role"], "coordinator");
    assert_eq!(role["node"], "fe");
    let properties = role["properties"].as_array().unwrap();
    let secret = properties
        .iter()
        .find(|row| row["key"] == "internal-communication.shared-secret")
        .unwrap();
    assert_eq!(secret["value"]["state"], "redacted");
    assert!(secret["value"]["text"].is_null() && secret["default"]["value"].is_null());
    let gaps = role["missing_default_protections"].as_array().unwrap();
    assert!(
        gaps.iter()
            .any(|gap| gap["key"] == "query.max-memory-per-node"
                && gap["owner"] == "novarocks-memory")
    );
    for (key, gb) in [
        ("query.max-memory", 20_u64),
        ("query.max-total-memory", 40_u64),
    ] {
        assert!(!gaps.iter().any(|gap| gap["key"] == key));
        let row = properties.iter().find(|row| row["key"] == key).unwrap();
        assert_eq!(row["protection"]["status"], "satisfied");
        assert_eq!(row["protection"]["actual"]["bytes"], gb << 30);
    }
    let policy = properties
        .iter()
        .find(|row| row["key"] == "query.low-memory-killer.policy")
        .unwrap();
    assert_eq!(
        policy["value"]["text"],
        "total-reservation-on-blocked-nodes"
    );
    let grace_period = properties
        .iter()
        .find(|row| row["key"] == "shutdown.grace-period")
        .unwrap();
    assert_eq!(grace_period["value"]["state"], "accepted-no-effect");
    const SECRET: &str = "0123456789abcdef0123456789abcdef";
    let table = String::from_utf8(table.stdout).unwrap();
    assert!(!table.contains(SECRET));
    assert!(!String::from_utf8(output.stdout).unwrap().contains(SECRET));
    assert!(!pair.runtime.path().join("data").exists());
    assert!(!pair.runtime.path().join("logs").exists());

    let config = pair.fe_config.path().join("config.properties");
    let original = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!("{original}plugin.dir=/example/plugins\nquery.max-memory=1GB\n"),
    )
    .unwrap();
    let rejected = run(&["--print-config", "--format", "json"]);
    let startup = run(&[]);
    assert!(!rejected.status.success() && !startup.status.success());
    let rejected: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
    assert_eq!(rejected["outcome"], "rejected");
    let message = rejected["diagnostics"][0]["message"].as_str().unwrap();
    assert!(String::from_utf8_lossy(&startup.stderr).contains(message));
    let required_changes = rejected["roles"][0]["required_changes"].as_array().unwrap();
    assert!(
        required_changes
            .iter()
            .any(|change| change["action"] == "delete-key" && change["key"] == "plugin.dir")
    );
    assert!(
        !required_changes
            .iter()
            .any(|change| change["key"] == "query.max-memory")
    );
    std::fs::write(&config, format!("{original}query.max-memory=1GB\n")).unwrap();
    let preview = run(&["--print-config", "--format", "json"]);
    assert!(preview.status.success());
    let preview: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    let rows = preview["roles"][0]["properties"].as_array().unwrap();
    let total = rows
        .iter()
        .find(|row| row["key"] == "query.max-total-memory")
        .unwrap();
    assert_eq!(total["protection"]["actual"]["bytes"], 2_u64 << 30);
    std::fs::write(
        &config,
        format!("{original}query.low-memory-killer.policy=NoNe\n"),
    )
    .unwrap();
    for tail in [&["--print-config", "--format", "json"][..], &[][..]] {
        let rejected = run(tail);
        assert!(!rejected.status.success());
        let diagnostic = format!(
            "{}{}",
            String::from_utf8_lossy(&rejected.stdout),
            String::from_utf8_lossy(&rejected.stderr)
        );
        assert!(
            diagnostic.contains("query.low-memory-killer.policy"),
            "{diagnostic}"
        );
        assert!(!diagnostic.contains(SECRET));
    }
    std::fs::write(
        pair.fe_config.path().join("mapping.json"),
        r#"{"rules":[{"pattern":"(.+)"},{"pattern":"private["}]}"#,
    )
    .unwrap();
    const MAPPING: &str = "http-server.authentication.insecure.user-mapping.file";
    std::fs::write(&config, format!("{original}{MAPPING}=etc/mapping.json\n")).unwrap();
    let rejected = run(&["--print-config", "--format", "json"]);
    let startup = run(&[]);
    assert!(!rejected.status.success() && !startup.status.success());
    assert!(!String::from_utf8_lossy(&rejected.stdout).contains("private"));
    let rejected: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
    let diagnostic = &rejected["diagnostics"][0];
    assert_eq!(diagnostic["key"], MAPPING);
    assert_eq!(diagnostic["content"]["path"], "rules[1].pattern");
    assert_eq!(diagnostic["recovery"], "Correct rules[1].pattern");
    let message = diagnostic["message"].as_str().unwrap();
    assert!(message.contains(diagnostic["content"]["reason"].as_str().unwrap()));
    assert!(String::from_utf8_lossy(&startup.stderr).contains(message));
    let required_changes = rejected["roles"][0]["required_changes"].as_array();
    assert!(required_changes.is_none_or(|changes| {
        !changes
            .iter()
            .any(|change| change["action"] == "delete-key")
    }));
    std::fs::write(&config, &original).unwrap();

    std::fs::write(
        pair.fe_config.path().join("groups.json"),
        r#"{"rootGroups":[{"name":"a","hardConcurrencyLimit":1}],"selectors":[{"group":"b"}]}"#,
    )
    .unwrap();
    let groups = pair.fe_config.path().join("resource-groups.properties");
    std::fs::write(
        &groups,
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/groups.json\n",
    )
    .unwrap();
    let rejected = run(&["--print-config", "--format", "json"]);
    let startup = run(&[]);
    assert!(!rejected.status.success() && !startup.status.success());
    let rejected: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
    let diagnostic = &rejected["diagnostics"][0];
    assert_eq!(diagnostic["file"], "resource-groups.properties");
    assert_eq!(diagnostic["key"], "resource-groups.config-file");
    assert_eq!(diagnostic["line"], 2);
    assert_eq!(diagnostic["content"]["path"], "selectors[0].group");
    assert!(!rejected.to_string().contains("delete-key"));
    let message = diagnostic["message"].as_str().unwrap();
    assert!(String::from_utf8_lossy(&startup.stderr).contains(message));
    assert!(!pair.runtime.path().join("data").exists());
    assert!(!pair.runtime.path().join("logs").exists());
    std::fs::remove_file(groups).unwrap();

    pair.release_fe();
    let mut process = spawn_novarocks("fe", pair.fe_config.path());
    let log = process.log_contents().unwrap();
    for expected in table.lines() {
        assert!(
            log.lines().any(|line| line.contains(expected)),
            "missing startup INFO line {expected:?}"
        );
    }
    assert!(!log.contains(SECRET));
    process.stop().unwrap();
}

#[test]
fn file_resource_groups_are_prepared_for_the_coordinator_only() {
    use std::fs;
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let preview = |dir: &std::path::Path, expected: &str| {
        let output = run_binary(&[
            "run",
            "--etc-dir",
            dir.to_str().unwrap(),
            "--print-config",
            "--format",
            "json",
        ]);
        assert!(output.status.success(), "{output:?}");
        let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let role = &document["roles"][0];
        let groups = role["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "resource-groups")
            .unwrap();
        assert_eq!(groups["state"], expected);
        if expected == "active" {
            for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
                let entry = role["properties"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["key"] == key)
                    .unwrap();
                assert_eq!(entry["status"], "accepted-no-effect", "{entry}");
                assert_eq!(entry["value"]["state"], "accepted-no-effect");
            }
        }
    };
    let root = pair.fe_config.path();
    preview(root, "absent");
    fs::write(
        pair.be_config.path().join("resource-groups.properties"),
        "invalid",
    )
    .unwrap();
    preview(pair.be_config.path(), "not-applicable");
    fs::write(root.join("resource-groups.properties"),
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/resource-groups.json\n").unwrap();
    let groups = root.join("resource-groups.json");
    let valid = r#"{
        "rootGroups": [{
            "name": "global",
            "hardConcurrencyLimit": 2, "maxQueued": 2, "schedulingPolicy": "fair",
            "subGroups": [
                {"name": "interactive", "hardConcurrencyLimit": 1, "maxQueued": 2},
                {"name": "batch", "hardConcurrencyLimit": 1, "maxQueued": 2}
            ]
        }],
        "selectors": [
            {"source": "jdbc.*", "group": "global.interactive"},
            {"group": "global.batch"}
        ]
    }"#;
    fs::write(&groups, valid).unwrap();
    preview(root, "active");
    let config = root.join("config.properties");
    let original = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        format!("{original}\nquery.max-concurrent-queries=1\nquery.max-queued-queries=1\n"),
    )
    .unwrap();
    preview(root, "active");

    let limits = valid.replace(
        r#""name": "global""#,
        r#""name": "global", "softMemoryLimit": "80%", "jmxExport": true"#,
    );
    fs::write(&groups, &limits).unwrap();
    preview(root, "active");
    let invalid = limits.replace("80%", "101%");
    fs::write(&groups, invalid).unwrap();
    let fe = root.to_str().unwrap();
    let rejected = run_binary(&["run", "--etc-dir", fe, "--print-config", "--format", "json"]);
    let startup = run_binary(&["run", "--etc-dir", fe]);
    assert!(!rejected.status.success() && !startup.status.success());
    let report: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
    let diagnostic = &report["diagnostics"][0];
    assert_eq!(diagnostic["key"], "resource-groups.config-file");
    assert_eq!(
        diagnostic["content"]["path"],
        "rootGroups[0].softMemoryLimit"
    );
    assert_eq!(
        diagnostic["content"]["reason"],
        "The percentage cannot be greater than 100%"
    );
    let recovery = diagnostic["recovery"].as_str().unwrap();
    assert!(recovery.contains("rootGroups[0].softMemoryLimit"));
    assert!(recovery.contains("resource-groups.json"));
    assert!(!report.to_string().contains("delete-key"));
    let message = diagnostic["message"].as_str().unwrap();
    assert!(String::from_utf8_lossy(&startup.stderr).contains(message));
    assert!(!pair.runtime.path().join("data").exists());
    fs::write(groups, limits).unwrap();
    pair.release_fe();
    let mut process = spawn_novarocks("fe", pair.fe_config.path());
    process.stop().unwrap();
}

#[test]
fn preview_and_startup_agree_on_the_installed_web_ui() {
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let install = pair.runtime.path().canonicalize().unwrap().join("install");
    let binary = install_binary(&install);
    let root = pair.fe_config.path().to_owned();
    let config = root.join("config.properties");
    let original = std::fs::read_to_string(&config).unwrap();
    let base = ["run", "--etc-dir", root.to_str().unwrap()];
    let mut preview = |settings: &str| {
        std::fs::write(&config, format!("{original}{settings}\n")).unwrap();
        let mut args = base.to_vec();
        args.extend(["--print-config", "--format", "json"]);
        let output = run_installed(&binary, &args);
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(!report.to_string().contains("ui-session-material"));
        (output.status.success(), report)
    };
    let enabled = |report: &serde_json::Value| {
        let properties = report["roles"][0]["properties"].as_array().unwrap();
        let row = properties
            .iter()
            .find(|row| row["property"] == "web-ui.enabled");
        row.expect("the UI decision")["runtime"].clone()
    };

    let (accepted, absent) = preview("");
    assert!(accepted);
    let off = enabled(&absent);
    let (accepted, disabled) = preview("web-ui.enabled=false\nweb-ui.session-timeout=1h");
    assert!(accepted);
    assert_eq!(enabled(&disabled), off);

    let mut refused = |settings: &str, key: &str| {
        let (accepted, report) = preview(settings);
        assert!(!accepted, "{settings}");
        let diagnostic = &report["diagnostics"][0];
        assert_eq!(diagnostic["key"], key);
        let startup = run_installed(&binary, &base);
        assert!(!startup.status.success());
        let stderr = String::from_utf8_lossy(&startup.stderr);
        assert!(
            stderr.contains(diagnostic["message"].as_str().unwrap()),
            "{stderr}"
        );
        assert!(!stderr.contains("ui-session-material"));
    };
    refused("web-ui.enabled=true", "web-ui.enabled");
    // A directory that is one level too deep is a fault, not an absent UI.
    std::fs::create_dir_all(install.join("web-ui/dist")).unwrap();
    refused("", "web-ui.enabled");
    std::fs::remove_dir_all(install.join("web-ui")).unwrap();
    install_web_ui(&install);
    refused("web-ui.user=viewer", "web-ui.user");
    refused("web-ui.preview.enabled=true", "web-ui.preview.enabled");
    assert!(!pair.runtime.path().join("data").exists());

    let settings = "web-ui.session-timeout=1h\nweb-ui.shared-secret=ui-session-material";
    let (accepted, installed) = preview(settings);
    assert!(accepted);
    assert_ne!(enabled(&installed), off);
    pair.release_fe();
    spawn_installed(&binary, "fe", &root).stop().unwrap();
}
