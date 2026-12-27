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

use super::{
    clients::{peer, roster},
    deployment::{Deployment, template},
};
use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    time::{Duration, Instant},
};

fn copy_role(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let dest = target.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_role(&entry.path(), &dest)?;
        } else {
            ensure!(kind.is_file(), "unexpected example role entry");
            fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

struct Role<'a> {
    directory: &'a Path,
    name: &'a str,
    env: BTreeMap<String, String>,
    private_values: Vec<String>,
}

impl Role<'_> {
    fn observe(
        &self,
        cx: &ScenarioContext,
        preview: bool,
        invalid: Option<(&str, &str)>,
    ) -> Result<Value> {
        let deadline = cx.deadline().min(Instant::now() + Duration::from_secs(30));
        let mut command = ManagedCommand::new(cx.primary_binary());
        command
            .args(["run", "--etc-dir"])
            .arg(self.directory)
            .envs(&self.env);
        if preview {
            command.args(["--print-config", "--format", "json"]);
        }
        command.observe_group_exit_until(deadline);
        let run = capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        let exit = run.output.status.code();
        let clean = run.group_exit_observed() && !run.timed_out && run.failures.is_empty();
        let stdout = String::from_utf8_lossy(&run.output.stdout);
        let stderr = String::from_utf8_lossy(&run.output.stderr);
        let protected = self
            .private_values
            .iter()
            .all(|v| !stdout.contains(v) && !stderr.contains(v));
        let located = if preview {
            serde_json::from_slice::<Value>(&run.output.stdout).is_ok_and(
                |document| match invalid {
                    None => document["outcome"] == "prepared",
                    Some((file, key)) => {
                        let d = &document["diagnostics"][0];
                        document["outcome"] == "rejected"
                            && d["role"] == self.name
                            && d["file"]
                                .as_str()
                                .is_some_and(|path| Path::new(path).ends_with(file))
                            && d["key"] == key
                    }
                },
            )
        } else {
            invalid.is_some_and(|(file, key)| {
                [self.name, file, key].iter().all(|s| stderr.contains(*s))
            })
        };
        run.release_diagnostics()?;
        ensure!(
            clean && protected && located && exit == Some(i32::from(invalid.is_some())),
            "unexpected {} configuration result for {:?} (preview={preview}, exit={exit:?}, clean={clean}, redacted={protected}, source={located})",
            self.name,
            invalid
        );
        Ok(
            json!({"role":self.name,"input":invalid,"preview":preview,"exit":exit,
            "source_verified":located,"redacted":protected,"group_exited":clean}),
        )
    }
}

fn validate(cx: &ScenarioContext, d: &Deployment) -> Result<()> {
    let env = d.launch()?.child_environment;
    let mut observations = vec![];
    for (short, name, mut env) in [("fe", "coordinator", env.fe), ("be", "worker", env.be)] {
        let etc = d.private.join(format!("invalid-{short}"));
        copy_role(&template().join(short), &etc)?;
        let shared = uuid::Uuid::now_v7().simple().to_string();
        let mut private_values = vec![
            shared.clone(),
            env.get("NR_S3_SECRET")
                .context("missing S3 secret")?
                .clone(),
        ];
        for entry in fs::read_dir(&d.private)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "password") {
                private_values.push(fs::read_to_string(path)?);
            }
        }
        private_values.extend(
            fs::read_to_string(d.private.join("passwords"))?
                .lines()
                .map(str::to_owned),
        );
        env.extend([
            ("NR_NODE_ID".into(), format!("validation-{short}")),
            (
                "NR_DATA_DIR".into(),
                d.private
                    .join(format!("data-{short}"))
                    .display()
                    .to_string(),
            ),
            ("NR_NODE_ADDRESS".into(), "127-0-0-1.ip".into()),
            ("NR_BIND_IP".into(), "127.0.0.1".into()),
            ("NR_DISCOVERY_URI".into(), "https://127.0.0.1:8443".into()),
            (
                "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET".into(),
                shared,
            ),
        ]);
        let role = Role {
            directory: &etc,
            name,
            env,
            private_values,
        };
        observations.push(role.observe(cx, true, None)?);
        let missing = d.private.join("missing.pem");
        for (filename, key, value) in [
            (
                "password-authenticator.properties",
                "password-authenticator.name",
                "unsupported",
            ),
            (
                "config.properties",
                "http-server.authentication.type",
                "UNRECOGNIZED",
            ),
            (
                "config.properties",
                "http-server.https.keystore.path",
                missing.to_str().context("invalid PEM path")?,
            ),
        ] {
            let path = etc.join(filename);
            let original = fs::read_to_string(&path)?;
            let prefix = format!("{key}=");
            let line = original
                .lines()
                .find(|s| s.starts_with(&prefix))
                .context("missing role property")?;
            fs::write(
                &path,
                original.replacen(line, &format!("{prefix}{value}"), 1),
            )?;
            let attempted = [true, false]
                .into_iter()
                .map(|preview| role.observe(cx, preview, Some((filename, key))))
                .collect::<Result<Vec<_>>>();
            fs::write(&path, &original)?;
            observations.extend(attempted?);
            fs::write(
                d.root.join("configuration-errors.json"),
                serde_json::to_vec_pretty(&observations)?,
            )?;
        }
        role.observe(cx, true, None)?;
    }
    Ok(())
}

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    d.invoke("https_client.py", &["primary"], cx.deadline())?;
    validate(cx, d)?;
    peer(cx, d, "restored", d.launch()?, |cluster| {
        roster(cluster)?;
        d.invoke("https_client.py", &["restored"], cx.deadline())
    })?;
    cx.action("Rejected invalid role inputs during preparation and startup, restored all four roles and authenticated a fresh request");
    Ok(())
}
