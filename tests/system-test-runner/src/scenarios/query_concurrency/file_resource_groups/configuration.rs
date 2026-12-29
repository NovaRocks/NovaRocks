// SPDX-License-Identifier: Apache-2.0

//! A single immutable file for one coordinator lifetime. Sources are disjoint
//! except where first-match behavior itself is under test.

use super::{ScenarioDeclaration, ScenarioLaunchConfig};
use crate::scenario::{ScenarioContext, definition_input};
use anyhow::{Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget, role_template_digest};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::{Value, json};
use std::fs::{self, OpenOptions};
use std::path::Path;

const BASE: &str = "tools/ci/fixtures/system-scenarios-base";
const ROLES: [&str; 2] = ["fe", "be"];
const FILES: [&str; 3] = [
    "config.properties",
    "node.properties",
    "novarocks.properties",
];
const PROPERTIES: &str =
    "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/groups.json\n";

pub(super) fn declare(mut declaration: ScenarioDeclaration) -> ScenarioDeclaration {
    declaration.owned_inputs.push(definition_input(
        super::scheduling::SOURCE,
        InputKind::Member,
    ));
    declaration.owned_inputs.push(definition_input(
        super::statistics::SOURCE,
        InputKind::Member,
    ));
    shared_inputs(declaration)
}

pub(in crate::scenarios::query_concurrency) fn shared_inputs(
    mut declaration: ScenarioDeclaration,
) -> ScenarioDeclaration {
    for source in [
        file!(),
        super::client::SOURCE,
        "src/scenarios/query_concurrency.rs",
        "src/scenarios/trino_protocol.rs",
        "src/scenarios/trino_protocol/query_observation.rs",
    ] {
        declaration
            .owned_inputs
            .push(definition_input(source, InputKind::Container));
    }
    for role in ROLES {
        for name in FILES {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("{BASE}/{role}/{name}"),
                kind: InputKind::Container,
            });
        }
    }
    declaration
}

pub(in crate::scenarios::query_concurrency) fn template(
    root: &Path,
    groups: &str,
) -> Result<std::path::PathBuf> {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(BASE);
    let template = root.join("role-template");
    fs::create_dir(&template)?;
    for role in ROLES {
        let directory = template.join(role);
        fs::create_dir(&directory)?;
        for name in FILES {
            let original = source.join(role).join(name);
            let target = directory.join(name);
            fs::copy(&original, &target)?;
            ensure!(
                fs::read(&original)? == fs::read(&target)?,
                "copy differs for {role}/{name}"
            );
        }
    }
    let fe = template.join("fe");
    fs::write(fe.join("resource-groups.properties"), PROPERTIES)?;
    fs::write(fe.join("groups.json"), groups)?;
    Ok(template)
}

pub(super) fn launch(root: &Path) -> Result<ScenarioLaunchConfig> {
    let template = template(root, GROUPS)?;
    let fe = template.join("fe");
    let rules = json!({
        "system_information": [{"user":"novarocks-test", "allow":["read"]}],
        "queries": [
            {"user":"observer", "allow":["execute","view","kill"]},
            {"user":"blind", "allow":["execute"]},
            {"user":"alice|restricted|root|novarocks-test", "allow":["execute"]}
        ],
        "system_session_properties": [
            {"user":"restricted", "property":"join_distribution_type", "allow":false},
            {"allow":true}
        ],
        "procedures": [
            {"catalog":"system","schema":"runtime","procedure":"kill_query","privileges":["EXECUTE"]}
        ]
    });
    fs::write(fe.join("rules.json"), serde_json::to_vec_pretty(&rules)?)?;
    fs::write(
        fe.join("policy.properties"),
        "access-control.name=file\nsecurity.config-file=etc/rules.json\n",
    )?;
    fs::write(
        root.join("role-template.sha256"),
        format!("{}\n", role_template_digest(&template)?),
    )?;
    let mut launch = ScenarioLaunchConfig {
        role_template_dir: Some(template),
        ..Default::default()
    };
    launch.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "access-control.config-files",
        "etc/policy.properties",
    );
    // The five simultaneous grants below must not be capped by these settings.
    for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
        launch
            .config_overlay
            .set(RoleTarget::Fe, RoleFile::Config, key, "1");
    }
    Ok(launch)
}

pub(super) fn rejected_preview(context: &ScenarioContext) -> Result<()> {
    let root = context.scenario_root().join("rejected-preview");
    fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    fs::write(
        root.join("node.properties"),
        format!(
            "node.environment=preview\nnode.id=preview\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}/data\n",
            root.display()
        ),
    )?;
    fs::write(
        root.join("config.properties"),
        "coordinator=true\ninternal-communication.shared-secret=${ENV:PREVIEW_SECRET}\n",
    )?;
    fs::write(root.join("resource-groups.properties"), PROPERTIES)?;
    let mut invalid: Value = serde_json::from_str(GROUPS)?;
    invalid["rootGroups"][0]["softMemoryLimit"] = json!("101%");
    fs::write(
        root.join("groups.json"),
        serde_json::to_vec_pretty(&invalid)?,
    )?;
    let deadline = context.deadline();
    let mut command = ManagedCommand::new(context.server_binary());
    command
        .args(["run", "--etc-dir"])
        .arg(&root)
        .args(["--print-config", "--format", "json"])
        .env("PREVIEW_SECRET", "preview-only-not-a-shared-deployment");
    command.observe_group_exit_until(deadline);
    let log = |name| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join(name))
    };
    let captured =
        capture_command_until(command, log("output.json")?, log("stderr.log")?, deadline)?;
    ensure!(
        captured.group_exit_observed()
            && !captured.timed_out
            && captured.failures.is_empty()
            && captured.output.status.code() == Some(1),
        "invalid resource group preview did not exit cleanly with configuration failure"
    );
    let report: Value = serde_json::from_slice(&captured.output.stdout)?;
    let diagnostic = &report["diagnostics"][0];
    ensure!(
        report["schema_version"] == 2
            && report["outcome"] == "rejected"
            && diagnostic["key"] == "resource-groups.config-file"
            && diagnostic["content"]["path"] == "rootGroups[0].softMemoryLimit"
            && diagnostic["content"]["reason"] == "The percentage cannot be greater than 100%"
            && !root.join("data").exists(),
        "unexpected resource group rejection: {diagnostic}"
    );
    captured.release_diagnostics()?;
    Ok(())
}

const GROUPS: &str = r#"{
  "rootGroups": [
    {"name":"global","hardConcurrencyLimit":2,"maxQueued":2,"schedulingPolicy":"fair","subGroups":[
      {"name":"interactive","hardConcurrencyLimit":1,"maxQueued":2},
      {"name":"batch","hardConcurrencyLimit":1,"maxQueued":2}
    ]},
    {"name":"probe","hardConcurrencyLimit":1},
    {"name":"inspection","hardConcurrencyLimit":1},
    {"name":"text","hardConcurrencyLimit":1},
    {"name":"tags","hardConcurrencyLimit":1},
    {"name":"other","hardConcurrencyLimit":1},
    {"name":"g","softMemoryLimit":"100%","hardConcurrencyLimit":1,"maxQueued":1,"subGroups":[
      {"name":"child","softMemoryLimit":"100%","hardConcurrencyLimit":1,"maxQueued":1}
    ]},
    {"name":"acl","hardConcurrencyLimit":1,"maxQueued":1,"subGroups":[
      {"name":"child","hardConcurrencyLimit":1,"maxQueued":1}
    ]},
    {"name":"expand","hardConcurrencyLimit":1,"subGroups":[
      {"name":"${part}","hardConcurrencyLimit":1}
    ]},
    {"name":"zero","hardConcurrencyLimit":1,"maxQueued":1},
    {"name":"retry","schedulingPolicy":"query_priority","hardConcurrencyLimit":4,"maxQueued":4,"subGroups":[
      {"name":"alice","hardConcurrencyLimit":3,"maxQueued":2,"schedulingPolicy":"fair"},
      {"name":"${USER}","hardConcurrencyLimit":1,"maxQueued":0}
    ]},
    {"name":"busy","hardConcurrencyLimit":1,"maxQueued":1,"subGroups":[
      {"name":"child","hardConcurrencyLimit":1}
    ]},
    {"name":"segments","hardConcurrencyLimit":2,"subGroups":[
      {"name":"${part}","hardConcurrencyLimit":1},
      {"name":"a","hardConcurrencyLimit":1,"subGroups":[{"name":"b","hardConcurrencyLimit":1}]}
    ]},
    {"name":"direct","hardConcurrencyLimit":2,"maxQueued":1,"subGroups":[
      {"name":"a","hardConcurrencyLimit":1,"maxQueued":1},
      {"name":"b","hardConcurrencyLimit":1,"maxQueued":1}
    ]},
    {"name":"rotate","hardConcurrencyLimit":1,"maxQueued":3,"schedulingPolicy":"fair","subGroups":[
      {"name":"a","hardConcurrencyLimit":2,"maxQueued":2},
      {"name":"b","hardConcurrencyLimit":1,"maxQueued":1},
      {"name":"c","hardConcurrencyLimit":1}
    ]},
    {"name":"priority","hardConcurrencyLimit":1,"maxQueued":2,"schedulingPolicy":"query_priority","subGroups":[
      {"name":"a","hardConcurrencyLimit":1,"maxQueued":1,"subGroups":[
        {"name":"child","hardConcurrencyLimit":1,"maxQueued":1}
      ]},
      {"name":"b","hardConcurrencyLimit":1,"maxQueued":1},
      {"name":"c","hardConcurrencyLimit":1}
    ]},
    {"name":"share","hardConcurrencyLimit":5,"maxQueued":2,"schedulingPolicy":"weighted_fair","subGroups":[
      {"name":"a","schedulingWeight":1,"hardConcurrencyLimit":2,"maxQueued":1},
      {"name":"b","schedulingWeight":3,"hardConcurrencyLimit":4,"maxQueued":1},
      {"name":"c","schedulingWeight":1,"hardConcurrencyLimit":1}
    ]},
    {"name":"draw","hardConcurrencyLimit":1,"maxQueued":4,"schedulingPolicy":"weighted","subGroups":[
      {"name":"a","schedulingWeight":1,"hardConcurrencyLimit":1,"maxQueued":2},
      {"name":"b","schedulingWeight":3,"hardConcurrencyLimit":1,"maxQueued":2},
      {"name":"c","schedulingWeight":1,"hardConcurrencyLimit":1}
    ]},
    {"name":"manage","hardConcurrencyLimit":1,"maxQueued":1,"subGroups":[
      {"name":"a","hardConcurrencyLimit":1,"maxQueued":1},
      {"name":"b","hardConcurrencyLimit":1,"maxQueued":1}
    ]},
    {"name":"internal","hardConcurrencyLimit":1,"maxQueued":0},
    {"name":"exported","hardConcurrencyLimit":3,"jmxExport":true,"softMemoryLimit":"80%","schedulingPolicy":"weighted","subGroups":[
      {"name":"${part}","hardConcurrencyLimit":2,"jmxExport":true,"schedulingWeight":7},
      {"name":"hidden","hardConcurrencyLimit":2,"schedulingWeight":1}
    ]},
    {"name":"private","hardConcurrencyLimit":3,"subGroups":[
      {"name":"public","hardConcurrencyLimit":2,"jmxExport":true}
    ]},
    {"name":"privacy","hardConcurrencyLimit":1,"subGroups":[
      {"name":"${Q}","hardConcurrencyLimit":0,"maxQueued":0}
    ]}
  ],
  "selectors": [
    {"user":"novarocks-test|root","group":"probe"},
    {"user":"observer|blind","group":"inspection"},
    {"source":"count-(?<part>.*)","group":"exported.${part}"},
    {"source":"outer","group":"exported.hidden"},
    {"source":"inner","group":"private.public"},
    {"source":"jdbc.*","group":"global.interactive"},
    {"source":"batch","group":"global.batch"},
    {"source":"prepared","queryText":"EXPLAIN .* EXECUTE p","queryType":"EXPLAIN","group":"text"},
    {"source":"prepared","queryType":"EXPLAIN","group":"other"},
    {"source":"prepared","queryText":"EXECUTE p","queryType":"SELECT","group":"text"},
    {"source":"prepared","queryType":"SELECT","group":"other"},
    {"source":"tagged","clientTags":["a","A"],"group":"tags"},
    {"source":"tagged","group":"other"},
    {"source":"child","group":"g.child"},
    {"source":"parent","group":"g"},
    {"source":"acl-child","group":"acl.child"},
    {"source":"acl-parent","group":"acl"},
    {"source":"expand(?:#(?<part>.*))?","group":"expand.${part}"},
    {"source":"expand.*","group":"other"},
    {"source":"zero","group":"zero"},
    {"source":"fixed","group":"retry.alice"},
    {"source":"dynamic","group":"retry.${USER}"},
    {"source":"retry-parent","group":"retry"},
    {"source":"busy","group":"busy"},
    {"source":"busy-child","group":"busy.child"},
    {"source":"one-(?<part>a[.]b)","group":"segments.${part}"},
    {"source":"two","group":"segments.a.b"},
    {"source":"direct-a","group":"direct.a"},
    {"source":"direct-b","group":"direct.b"},
    {"source":"rotate-a","group":"rotate.a"},
    {"source":"rotate-b","group":"rotate.b"},
    {"source":"rotate-c","group":"rotate.c"},
    {"source":"priority-a","group":"priority.a.child"},
    {"source":"priority-b","group":"priority.b"},
    {"source":"priority-c","group":"priority.c"},
    {"source":"share-a","group":"share.a"},
    {"source":"share-b","group":"share.b"},
    {"source":"share-c","group":"share.c"},
    {"source":"draw-a","group":"draw.a"},
    {"source":"draw-b","group":"draw.b"},
    {"source":"draw-c","group":"draw.c"},
    {"source":"manage-a","group":"manage.a"},
    {"source":"manage-b","group":"manage.b"},
    {"source":"internal","group":"internal"},
    {"source":"privacy","queryText":"(?<Q>SELECT .*)","group":"privacy.${Q}"}
  ]
}"#;
