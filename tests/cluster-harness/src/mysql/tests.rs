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
use crate::resource_registration::{ObservedResourceState, collect};
use std::io::Write;
use std::net::TcpListener;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Output};
use std::sync::Mutex;

#[test]
fn batch_text_preserves_exact_rows_and_empty_results() {
    let result = NativeRows::decode(
        b"key\tstatus\tescaped\tfinal\n18446744073709551615\tPAID \t\\0\\n\\t\\\\n\t\n",
    )
    .unwrap();
    assert_eq!(result.columns, ["key", "status", "escaped", "final"]);
    assert_eq!(
        result.rows[0],
        ["18446744073709551615", "PAID ", "\0\n\t\\n", ""]
    );
    assert_eq!(NativeRows::decode(b"id\n").unwrap().rows.len(), 0);
    assert_eq!(NativeRows::decode(b"id\n\n").unwrap().rows[0], [""]);
    assert_eq!(NativeRows::decode(b"id\nNULL\n").unwrap().rows[0], ["NULL"]);
    for bad in [
        b"".as_slice(),
        b"id\n1",
        b"id\n\xff\n",
        b"id\n\\\n",
        b"a\tb\n1\n",
    ] {
        assert!(NativeRows::decode(bad).is_err());
    }
}

#[test]
fn failed_client_never_delivers_a_complete_looking_prefix() {
    let partial = Output {
        stdout: b"id\n41\n".to_vec(),
        stderr: b"access denied".to_vec(),
        status: ExitStatus::from_raw(1 << 8),
    };
    let error = client::checked_stdout(partial).unwrap_err();
    assert!(error.to_string().contains("access denied"));
}

#[derive(Default)]
struct Fake {
    docker: Mutex<Vec<String>>,
    native: Mutex<Vec<(String, String, String)>>,
    launch_interrupted: bool,
    removal_failed: bool,
}

const SAMPLE: &str = "CREATE TABLE orders (id INT);";

impl Fake {
    fn start(self: &Arc<Self>, root: &Path, shop: &str) -> Result<MySqlBatch> {
        self.start_mode(root, shop, GtidMode::Off)
    }

    fn start_mode(self: &Arc<Self>, root: &Path, shop: &str, mode: GtidMode) -> Result<MySqlBatch> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let fake = self.clone();
        let resources = Resources::new(
            root,
            Duration::from_secs(10),
            Arc::new(move |command, _| {
                let args: Vec<_> = command.get_args().map(|s| s.to_str().unwrap()).collect();
                if command.get_program() == "docker" {
                    fake.docker.lock().unwrap().push(args.join(" "));
                    return match args[0] {
                        "run" if fake.launch_interrupted => bail!("lost launch reply"),
                        "run" => Ok(b"owned-cid\n".to_vec()),
                        "port" => {
                            assert_eq!(args, ["port", "owned-cid", "3306/tcp"]);
                            let socket = listener.try_clone()?;
                            std::thread::spawn(move || {
                                let (mut stream, _) = socket.accept().unwrap();
                                stream.write_all(&[1, 0, 0, 0, 10]).unwrap();
                            });
                            Ok(address.to_string().into_bytes())
                        }
                        "ps" => Ok(b"owned-cid\n".to_vec()),
                        "network" if args[1] == "ls" => Ok(b"owned-network\n".to_vec()),
                        "rm" if fake.removal_failed => bail!("cannot remove container"),
                        _ => Ok(vec![]),
                    };
                }
                assert_eq!(command.get_program(), "python3");
                assert!(args[0].ends_with("docker/iceberg-rest/mysql_client.py"));
                assert_eq!(args[2], "owned-cid");
                let sql = fs::read_to_string(args[1])?;
                fake.native.lock().unwrap().push((
                    args[3].to_owned(),
                    args[4].to_owned(),
                    sql.clone(),
                ));
                match sql.as_str() {
                    "SELECT VERSION();" => Ok(b"VERSION()\n8.4.13\n".to_vec()),
                    "SELECT id FROM receipt;" => Ok(b"id\n41\n".to_vec()),
                    "bad shop" => bail!("shop initialization failed"),
                    text if text.starts_with("unknown") => bail!("lost prepare reply"),
                    _ => Ok(vec![]),
                }
            }),
        );
        let batch = MySqlBatch::launch(root, resources, "sha256:bound", shop, None, mode)?;
        assert_eq!(batch.host_address(), address);
        assert_eq!(batch.container_address(), "mysql:3306");
        assert_eq!(batch.server_version(), "8.4.13");
        Ok(batch)
    }
}

#[test]
fn native_clients_use_side_specific_accounts_and_fresh_databases() {
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let batch = fake.start(root.path(), SAMPLE).unwrap();
    let workspace = batch.resources.workspace.clone();
    let init = workspace.join("clients/accounts.sql");
    let setup = fs::read_to_string(&init).unwrap();
    let shared = batch.bind(MySqlSide::Trino, None).unwrap();
    assert!(shared.prepare("invalid").is_err());
    assert!(shared.read(false, "invalid").is_err());
    assert!(batch.bind(MySqlSide::Trino, Some("shop")).is_err());

    let first = private_database();
    let second = private_database();
    assert_ne!(first, second);
    let input = "SET sql_mode=''; CREATE TABLE receipt (id INT); INSERT INTO receipt VALUES (41);";
    for (side, database) in [(MySqlSide::Trino, &first), (MySqlSide::NovaRocks, &second)] {
        let binding = batch.bind(side, Some(database)).unwrap();
        assert_eq!(binding.database(), Some(database.as_str()));
        binding.prepare(input).unwrap();
        let rows = binding.read(false, "SELECT id FROM receipt;").unwrap();
        assert_eq!(rows.rows[0], ["41"]);
    }
    batch.close().unwrap();
    assert!(!workspace.exists());
    let calls = fake.native.lock().unwrap();
    assert!(setup.contains("GRANT SELECT ON shop.* TO 'trino'@'%'"));
    assert!(!setup.contains("ALL PRIVILEGES"));
    assert!(!setup.contains("TO 'trino_setup'"));
    assert_eq!(calls.iter().filter(|(_, _, sql)| sql == SAMPLE).count(), 1);
    for (user, database) in [("trino", first), ("novarocks", second)] {
        let grants = calls
            .iter()
            .find(|(_, _, sql)| sql.starts_with(&format!("CREATE DATABASE {database}")))
            .unwrap();
        assert!(grants.2.contains(&format!(
            "GRANT ALL PRIVILEGES ON {database}.* TO '{user}'@'%'"
        )));
        assert!(
            grants
                .2
                .contains(&format!("GRANT SELECT ON {database}.* TO '{user}_ro'@'%'"))
        );
        assert!(!grants.2.contains("GRANT OPTION"));
        assert!(!grants.2.contains("ON *.*"));
        let restricted = grants
            .2
            .lines()
            .filter(|line| line.contains("_no_drop"))
            .collect::<Vec<_>>();
        assert_eq!(
            restricted,
            [format!(
                "GRANT CREATE, ALTER, SELECT, INSERT ON {database}.* TO '{user}_no_drop'@'%';"
            )]
        );
        let local: Vec<_> = calls.iter().filter(|(_, db, _)| db == &database).collect();
        assert_eq!(local.len(), 2);
        assert_eq!(local[0].0, format!("{user}_setup"));
        assert!(local[0].2.starts_with(input));
        assert!(local[0].2.ends_with("COMMIT;\n"));
        assert_eq!(local[1].0, format!("{user}_observer"));
    }
    let commands = fake.docker.lock().unwrap();
    assert!(commands[1].contains("--pull never"));
    assert!(commands[1].contains("--gtid-mode=OFF"));
    assert!(!commands[1].contains("--enforce-gtid-consistency=ON"));
    assert!(commands[1].contains("--publish 127.0.0.1::3306"));
    assert!(commands[1].contains("--volume /var/lib/mysql"));
    assert!(commands[1].contains("MYSQL_ROOT_HOST=localhost"));
    assert!(commands[1].contains(&format!(
        "{}:/docker-entrypoint-initdb.d/accounts.sql:ro",
        init.display()
    )));
    assert!(commands[1].contains("sha256:bound"));
    assert!(commands.iter().any(|s| s == "rm -f -v owned-cid"));
    assert_eq!(commands.last().unwrap(), "network rm owned-network");
}

#[test]
fn gtid_server_enables_consistency_before_loading_any_sample() {
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let batch = fake.start_mode(root.path(), SAMPLE, GtidMode::On).unwrap();
    batch.close().unwrap();
    let commands = fake.docker.lock().unwrap();
    assert!(commands[1].contains("--gtid-mode=ON --enforce-gtid-consistency=ON"));
    assert!(!commands[1].contains("--gtid-mode=OFF"));
}

#[test]
fn lost_reply_never_replays_a_write_or_reuses_its_database() {
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let batch = fake.start(root.path(), SAMPLE).unwrap();
    let first = batch
        .bind(MySqlSide::Trino, Some(&private_database()))
        .unwrap();
    assert!(first.prepare("unknown").is_err());
    batch.check_ready().unwrap();
    let second = batch
        .bind(MySqlSide::Trino, Some(&private_database()))
        .unwrap();
    assert_ne!(first.database(), second.database());
    second.prepare("INSERT INTO receipt VALUES (41);").unwrap();
    let calls = fake.native.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, sql)| sql.starts_with("unknown"))
            .count(),
        1
    );
    batch.close().unwrap();
}

#[test]
fn interrupted_launch_and_failed_setup_settle_all_owned_resources() {
    for launch_interrupted in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake {
            launch_interrupted,
            removal_failed: !launch_interrupted,
            ..Default::default()
        });
        let error = fake.start(root.path(), "bad shop").err().unwrap();
        let message = format!("{error:#}");
        if launch_interrupted {
            assert!(message.contains("lost launch reply"));
            assert!(fake.native.lock().unwrap().is_empty());
        } else {
            assert!(message.contains("shop initialization failed"));
            assert!(message.contains("cannot remove container"));
        }
        let records = collect(root.path(), &Default::default(), std::process::id()).unwrap();
        assert_eq!(records.len(), 3);
        for entry in records {
            let expected =
                if fake.removal_failed && entry.owner.as_deref() == Some("mysql-container") {
                    ObservedResourceState::CleanupFailed
                } else {
                    ObservedResourceState::Released
                };
            assert_eq!(entry.state, expected);
        }
    }
}
