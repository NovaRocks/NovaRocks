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

//! A disposable MySQL service shared by one SQL runner batch. Each side
//! gets a separate catalog identity and a fresh database for each writer.
mod client;
mod resources;
mod tls;
pub use tls::MySqlTestTls;

use anyhow::{Context, Result, bail, ensure};
use client::Client;
pub use client::NativeRows;
use novarocks_test_support::ManagedCommand;
use resources::{Resource, Resources};
use std::fs;
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CONTAINER_ADDRESS: &str = "mysql:3306";
const ROOT_PASSWORD: &str = "nr_fixture_root";
const PASSWORD: &str = "nr_fixture_user";
const SQL_MODE: &str = "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION";

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MySqlSide {
    Trino,
    NovaRocks,
}

/// Each mode needs its own server. Avoid global mode transitions on a live batch.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum GtidMode {
    Off,
    On,
}

impl GtidMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::On => "ON",
        }
    }
}

impl MySqlSide {
    pub fn credentials(self, read_only: bool) -> (&'static str, &'static str) {
        let user = match (self, read_only) {
            (Self::Trino, false) => "trino",
            (Self::Trino, true) => "trino_ro",
            (Self::NovaRocks, false) => "novarocks",
            (Self::NovaRocks, true) => "novarocks_ro",
        };
        (user, PASSWORD)
    }

    pub fn limited_credentials(self) -> (&'static str, &'static str) {
        (
            match self {
                Self::Trino => "trino_limited",
                Self::NovaRocks => "novarocks_limited",
            },
            PASSWORD,
        )
    }

    pub fn no_drop_credentials(self) -> (&'static str, &'static str) {
        let user = match self {
            Self::Trino => "trino_no_drop",
            Self::NovaRocks => "novarocks_no_drop",
        };
        (user, PASSWORD)
    }

    fn setup(self) -> String {
        format!("{}_setup", self.credentials(false).0)
    }

    fn observer(self) -> String {
        format!("{}_observer", self.credentials(false).0)
    }

    fn private_grants(self, database: &str) -> String {
        format!(
            "CREATE DATABASE {database};\n\
             GRANT ALL PRIVILEGES ON {database}.* TO '{}'@'%';\n\
             GRANT ALL PRIVILEGES ON {database}.* TO '{}'@'localhost';\n\
             GRANT CREATE, ALTER, SELECT, INSERT ON {database}.* TO '{}'@'%';\n\
             GRANT SELECT ON {database}.* TO '{}'@'%';\n\
             GRANT SELECT ON {database}.* TO '{}'@'localhost';\n",
            self.credentials(false).0,
            self.setup(),
            self.no_drop_credentials().0,
            self.credentials(true).0,
            self.observer()
        )
    }
}

fn accounts(directory: &Path) -> Result<String> {
    let write_client = |user: &str, password: &str| {
        let path = directory.join(format!("{user}.cnf"));
        fs::write(
            &path,
            format!("[client]\nuser={user}\npassword={password}\nprotocol=socket\n"),
        )?;
        // mysql ignores world-writable option files, even in a private mount.
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    };
    write_client("root", ROOT_PASSWORD)?;
    let mut sql = String::from("CREATE DATABASE shop;\n");
    for side in [MySqlSide::Trino, MySqlSide::NovaRocks] {
        let setup = side.setup();
        let observer = side.observer();
        write_client(&setup, PASSWORD)?;
        write_client(&observer, PASSWORD)?;
        for (user, host) in [
            (side.credentials(false).0, "%"),
            (side.credentials(true).0, "%"),
            (side.no_drop_credentials().0, "%"),
            (observer.as_str(), "localhost"),
            (setup.as_str(), "localhost"),
        ] {
            sql.push_str(&format!(
                "CREATE USER '{user}'@'{host}' IDENTIFIED WITH caching_sha2_password BY '{PASSWORD}';\n"
            ));
            if user != setup.as_str() {
                sql.push_str(&format!("GRANT SELECT ON shop.* TO '{user}'@'{host}';\n"));
            }
        }
    }
    Ok(sql)
}

pub struct MySqlBatch {
    resources: Resources,
    client: Client,
    address: SocketAddr,
    version: String,
}

/// Allocate the SQL identifier before the runner parses an engine statement.
pub fn private_database() -> String {
    format!("m{}", uuid::Uuid::now_v7().simple())
}

impl MySqlBatch {
    /// The caller has already resolved the selected recipe to a local image ID.
    pub fn start(
        repo_root: &Path,
        registration_root: &Path,
        image_id: &str,
        shop_sql: &str,
        timeout: Duration,
        cancelled: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Self> {
        // Cancellation of an in-flight statement must leave cleanup commands usable.
        let resources = Resources::new(
            registration_root,
            timeout,
            Arc::new(|cmd, end| client::capture(cmd, end, || false)),
        );
        let mut batch = Self::launch(
            repo_root,
            resources,
            image_id,
            shop_sql,
            None,
            GtidMode::Off,
        )?;
        batch.client.run = Arc::new(move |cmd, end| {
            client::capture(cmd, end, || {
                cancelled.load(std::sync::atomic::Ordering::Relaxed)
            })
        });
        Ok(batch)
    }

    fn launch(
        repo_root: &Path,
        mut resources: Resources,
        image_id: &str,
        shop_sql: &str,
        tls: Option<&MySqlTestTls>,
        gtid: GtidMode,
    ) -> Result<Self> {
        match initialize(repo_root, &mut resources, image_id, shop_sql, tls, gtid) {
            Ok((client, address, version)) => Ok(Self {
                resources,
                client,
                address,
                version,
            }),
            Err(error) => {
                if let Err(cleanup) = resources.close() {
                    bail!("MySQL initialization: {error:#}; {cleanup:#}");
                }
                Err(error.context("MySQL initialization"))
            }
        }
    }

    pub fn network(&self) -> &str {
        &self.resources.name
    }

    pub fn container_address(&self) -> &str {
        CONTAINER_ADDRESS
    }

    pub fn host_address(&self) -> SocketAddr {
        self.address
    }

    pub fn server_version(&self) -> &str {
        &self.version
    }

    pub fn check_ready(&self) -> Result<()> {
        self.client.execute(
            &MySqlSide::Trino.observer(),
            "shop",
            "SELECT 1;",
            Instant::now() + self.client.timeout,
        )?;
        Ok(())
    }

    /// Private names contain no LIKE metacharacters in database-level GRANTs.
    /// The batch owns every allocated database until the data volume goes away.
    pub fn bind(&self, side: MySqlSide, database: Option<&str>) -> Result<CaseBinding> {
        if let Some(name) = database {
            ensure!(
                name.len() == 33
                    && name.starts_with('m')
                    && name[1..]
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                "invalid MySQL case database identifier"
            );
            self.client.execute(
                "root",
                "mysql",
                &side.private_grants(name),
                Instant::now() + self.client.timeout,
            )?;
        }
        Ok(CaseBinding {
            client: self.client.clone(),
            side,
            database: database.map(str::to_owned),
        })
    }

    /// Record prepared execution independently of the connector. The log stays
    /// inside this disposable batch. No production client can read it.
    pub fn observe_statements(&self) -> Result<()> {
        self.client.execute(
            "root",
            "mysql",
            "SET GLOBAL log_output='TABLE'; SET GLOBAL general_log=ON; SET GLOBAL long_query_time=0; SET GLOBAL slow_query_log=ON;",
            Instant::now() + self.client.timeout,
        )?;
        Ok(())
    }
    /// Observe native preparation separately from execution for the two
    /// application accounts. Exclude observer and fixture administration SQL.
    pub fn native_calls(&self) -> Result<NativeRows> {
        let data=self.client.execute("root","mysql",
            "SELECT thread_id, command_type, CONVERT(argument USING utf8mb4) AS statement_text FROM mysql.general_log WHERE command_type IN ('Prepare','Execute') AND SUBSTRING_INDEX(user_host,'[',1) IN ('novarocks_ro','novarocks') ORDER BY event_time,thread_id;",
            Instant::now()+self.client.timeout)?;
        NativeRows::decode(&data)
    }

    pub fn writer_waiting(&self) -> Result<bool> {
        let data=self.client.execute("root","mysql",
            "SELECT PROCESSLIST_ID AS id FROM performance_schema.threads WHERE PROCESSLIST_USER='novarocks' AND PROCESSLIST_STATE='User lock';",
            Instant::now()+self.client.timeout)?;
        Ok(!NativeRows::decode(&data)?.rows.is_empty())
    }

    /// Record only statements sent by the application's writer accounts. An
    /// Execute here proves dispatch, not successful commit or delivery of an OK.
    pub fn writer_commands(&self, deadline: Instant) -> Result<NativeRows> {
        let data = self.client.execute(
            "root", "mysql",
            "SELECT thread_id, SUBSTRING_INDEX(user_host,'[',1) AS writer, command_type, CONVERT(argument USING utf8mb4) AS statement_text FROM mysql.general_log WHERE command_type IN ('Prepare','Execute','Query') AND SUBSTRING_INDEX(user_host,'[',1) IN ('novarocks','novarocks_no_drop') AND UPPER(CONVERT(argument USING utf8mb4)) REGEXP '^(CREATE|ALTER|DROP|INSERT|COMMIT)' ORDER BY event_time, thread_id;",
            deadline,
        )?;
        NativeRows::decode(&data)
    }

    pub fn executed_reads(&self) -> Result<NativeRows> {
        let data=self.client.execute("root","mysql",
            "SELECT thread_id, CONVERT(argument USING utf8mb4) AS statement_text FROM mysql.general_log WHERE command_type='Execute' AND SUBSTRING_INDEX(user_host,'[',1)='novarocks_ro' ORDER BY event_time, thread_id;",
            Instant::now()+self.client.timeout)?;
        NativeRows::decode(&data)
    }
    /// Inspect completed statements only. MySQL records the actual transfer
    /// separately from the general log's execution-start entry.
    pub fn completed_reads(&self) -> Result<NativeRows> {
        let data=self.client.execute("root","mysql",
            "SELECT thread_id, rows_sent, CONVERT(sql_text USING utf8mb4) AS statement_text FROM mysql.slow_log WHERE SUBSTRING_INDEX(user_host,'[',1)='novarocks_ro' ORDER BY start_time,thread_id;",
            Instant::now()+self.client.timeout)?;
        NativeRows::decode(&data)
    }
    pub fn reader_states(&self) -> Result<NativeRows> {
        let data=self.client.execute("root","mysql",
            "SELECT PROCESSLIST_ID AS connection_id, COALESCE(PROCESSLIST_STATE,'') AS state FROM performance_schema.threads WHERE PROCESSLIST_USER='novarocks_ro';",
            Instant::now()+self.client.timeout)?;
        NativeRows::decode(&data)
    }

    /// Only the metadata fixture depends on the orders table.
    pub fn grant_order_id_only(&self) -> Result<()> {
        for side in [MySqlSide::Trino, MySqlSide::NovaRocks] {
            let (user, password) = side.limited_credentials();
            self.client.execute("root","shop",&format!("CREATE USER '{user}'@'%' IDENTIFIED WITH caching_sha2_password BY '{password}'; GRANT SELECT (order_id) ON shop.orders TO '{user}'@'%';"),Instant::now()+self.client.timeout)?;
        }
        Ok(())
    }

    /// Change only the isolated account created by grant_order_id_only.
    pub fn rotate_limited_login(&self) -> Result<&'static str> {
        let password = "nr_fixture_rotated";
        self.client.execute(
            "root",
            "shop",
            &format!("ALTER USER 'novarocks_limited'@'%' IDENTIFIED BY '{password}';"),
            Instant::now() + self.client.timeout,
        )?;
        Ok(password)
    }

    pub fn revoke_limited_order_id(&self) -> Result<()> {
        self.client.execute(
            "root",
            "shop",
            "REVOKE SELECT (order_id) ON shop.orders FROM 'novarocks_limited'@'%';",
            Instant::now() + self.client.timeout,
        )?;
        Ok(())
    }

    pub fn close(mut self) -> Result<()> {
        self.resources.close()
    }
}

fn initialize(
    repo_root: &Path,
    resources: &mut Resources,
    image_id: &str,
    shop_sql: &str,
    tls: Option<&MySqlTestTls>,
    gtid: GtidMode,
) -> Result<(Client, SocketAddr, String)> {
    let deadline = Instant::now() + resources.timeout;
    let directory = resources.create_workspace()?;
    // With only root@localhost MySQL rejects the Docker bridge before sending
    // a greeting. Install the catalog accounts during socket-only initialization.
    let init = directory.join("accounts.sql");
    fs::write(&init, accounts(&directory)?)?;
    fs::set_permissions(&init, fs::Permissions::from_mode(0o644))?;
    resources.register(Resource::Network)?;
    resources.docker(
        &[
            "network",
            "create",
            "--label",
            &resources.label,
            &resources.name,
        ],
        deadline,
    )?;

    resources.register(Resource::Container)?;
    let mut command = ManagedCommand::new("docker");
    command.env("MYSQL_ROOT_PASSWORD", ROOT_PASSWORD).args([
        "run",
        "--detach",
        "--pull",
        "never",
        "--label",
        &resources.label,
        "--name",
        &resources.name,
        "--network",
        &resources.name,
        "--network-alias",
        "mysql",
        "--publish",
        "127.0.0.1::3306",
        "--volume",
        "/var/lib/mysql",
        "--volume",
        &format!("{}:/nr-mysql:ro", directory.display()),
        "--volume",
        &format!(
            "{}:/docker-entrypoint-initdb.d/accounts.sql:ro",
            init.display()
        ),
        "--env",
        "MYSQL_ROOT_HOST=localhost",
        "--env",
        "MYSQL_ROOT_PASSWORD",
        image_id,
        "--default-storage-engine=InnoDB",
        "--character-set-server=utf8mb4",
        "--default-time-zone=+00:00",
        &format!("--sql-mode={SQL_MODE}"),
        &format!("--gtid-mode={}", gtid.name()),
    ]);
    if gtid == GtidMode::On {
        command.arg("--enforce-gtid-consistency=ON");
    }
    if let Some(tls) = tls {
        tls.install(&directory, &mut command)?;
    }
    let container_id = resources::docker_text((resources.run)(command, deadline)?)?;
    ensure!(
        !container_id.is_empty(),
        "Docker omitted the MySQL container ID"
    );
    let port = resources.docker(&["port", &container_id, "3306/tcp"], deadline)?;
    let address = port
        .parse::<SocketAddr>()
        .context("invalid published MySQL port")?;
    ensure!(
        address.ip() == Ipv4Addr::LOCALHOST && address.port() != 0,
        "invalid MySQL address {address}"
    );
    wait_for_greeting(address, deadline)?;
    let client = Client {
        run: resources.run.clone(),
        adapter: repo_root.join("docker/iceberg-rest/mysql_client.py"),
        workspace: resources.workspace.clone(),
        container_id,
        timeout: resources.timeout,
    };
    let result = client.execute("root", "mysql", "SELECT VERSION();", deadline)?;
    let decoded = NativeRows::decode(&result)?;
    let [row] = decoded.rows.as_slice() else {
        bail!("MySQL VERSION() did not return one row")
    };
    let version = row[0].clone();
    client
        .execute("root", "shop", shop_sql, deadline)
        .context("load MySQL shop.sql")?;
    client.execute(&MySqlSide::Trino.observer(), "shop", "SELECT 1;", deadline)?;
    Ok((client, address, version))
}

/// The image initializes its data directory under a socket-only daemon.
/// Require a greeting on the actual published port before using the socket.
fn wait_for_greeting(address: SocketAddr, deadline: Instant) -> Result<()> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let result = TcpStream::connect_timeout(&address, remaining).and_then(|mut stream| {
            stream.set_read_timeout(Some(deadline.saturating_duration_since(Instant::now())))?;
            let mut greeting = [0; 5];
            stream.read_exact(&mut greeting)?;
            Ok(greeting)
        });
        match result {
            // The first byte after the 4-byte packet header is the protocol version.
            Ok([_, _, _, 0, 10]) => return Ok(()),
            Ok(_) => bail!("unexpected MySQL greeting on {address}"),
            Err(error) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(error)
                        .with_context(|| format!("await MySQL greeting on {address}"));
                }
                std::thread::sleep(remaining.min(Duration::from_millis(100)));
            }
        }
    }
}

/// No connection or cleanup obligation survives an individual action.
pub struct CaseBinding {
    client: Client,
    side: MySqlSide,
    database: Option<String>,
}

impl CaseBinding {
    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    fn private(&self) -> Result<&str> {
        self.database()
            .context("native MySQL action requires a private database")
    }

    pub fn prepare(&self, sql: &str) -> Result<()> {
        // Preserve the entire block in one session, including explicit transactions.
        let separator = if sql.trim_end().ends_with(';') {
            ""
        } else {
            ";"
        };
        self.client.execute(
            &self.side.setup(),
            self.private()?,
            &format!("{sql}\n{separator}\nCOMMIT;\n"),
            Instant::now() + self.client.timeout,
        )?;
        Ok(())
    }

    pub fn read(&self, shop: bool, sql: &str) -> Result<NativeRows> {
        let database = if shop { "shop" } else { self.private()? };
        let result = self.client.execute(
            &self.side.observer(),
            database,
            sql,
            Instant::now() + self.client.timeout,
        )?;
        NativeRows::decode(&result)
    }
}

#[cfg(test)]
mod tests;
