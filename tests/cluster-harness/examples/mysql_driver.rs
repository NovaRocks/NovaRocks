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

//! Explicit, two-version MySQL compatibility probe. Requires the cached G0 images.
#[path = "mysql_driver/interrupt.rs"]
mod interrupt;
#[path = "mysql_driver/orders.rs"]
mod orders;
#[path = "mysql_driver/types.rs"]
mod types;
use anyhow::{Result, ensure};
use novarocks_cluster_harness::mysql::{
    CaseBinding, MySqlBatch, MySqlSide, MySqlTestTls, private_database,
};
use novarocks_mysql::{
    Endpoint, Failure, ReadEnd, Row, SecretValue, SessionOffset, Stage, Tls, Value,
};
use std::{ops::ControlFlow, path::Path, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    for line in [8, 9] {
        let root = tempfile::tempdir()?;
        let tls = MySqlTestTls::generate()?;
        let batch = MySqlBatch::start_driver_probe(
            &repo,
            root.path(),
            line,
            &tls,
            Duration::from_secs(120),
        )?;
        let result = tokio::time::timeout(Duration::from_secs(120), verify(&batch, &tls)).await;
        let cleanup = batch.close();
        cleanup?;
        result??;
        println!("MySQL {line} probe passed and batch closed");
    }
    Ok(())
}

async fn query(endpoint: &Endpoint, sql: &str, params: Vec<Value>) -> Result<Vec<Row>> {
    let mut rows = vec![];
    let end = endpoint
        .read()
        .await?
        .stream(sql, params, async |row| {
            rows.push(row);
            ControlFlow::Continue(())
        })
        .await?;
    ensure!(end == ReadEnd::Eof);
    Ok(rows)
}

async fn verify(batch: &MySqlBatch, tls: &MySqlTestTls) -> Result<()> {
    batch.check_driver_authentication()?;
    let side = MySqlSide::NovaRocks;
    let db = private_database();
    let binding: CaseBinding = batch.bind(side, Some(&db))?;
    let (user, password) = side.credentials(false);
    let mut endpoint = Endpoint {
        host: "127.0.0.1".into(),
        port: batch.host_address().port(),
        user: user.into(),
        password: SecretValue::new(password),
        offset: SessionOffset(0),
        tls: Tls::Disabled,
    };
    let status = "SHOW SESSION STATUS LIKE 'Ssl_cipher'";
    let mut plain_endpoint = endpoint.clone();
    let (reader, reader_password) = side.credentials(true);
    plain_endpoint.user = reader.into();
    plain_endpoint.password = SecretValue::new(reader_password);
    let plain = query(&plain_endpoint, status, vec![]).await?;
    ensure!(plain[0][1] == Value::Bytes(vec![]));
    endpoint.tls = Tls::VerifyIdentity {
        ca_pem: tls.ca.as_bytes().to_owned(),
    };
    let encrypted = query(&endpoint, status, vec![]).await?;
    ensure!(matches!(&encrypted[0][1],Value::Bytes(cipher) if !cipher.is_empty()));
    println!("TLS {}", encrypted[0].get::<String, _>(1).unwrap());
    let mut untrusted = endpoint.clone();
    untrusted.tls = Tls::VerifyIdentity {
        ca_pem: MySqlTestTls::generate()?.ca.into_bytes(),
    };
    let mut mismatch = endpoint.clone();
    mismatch.host = "localhost".into();
    for bad in [untrusted, mismatch] {
        ensure!(matches!(
            bad.read().await,
            Err(Failure::CertificateRejected)
        ));
    }
    binding.prepare("CREATE TABLE receipt(id INT PRIMARY KEY, note VARCHAR(80));")?;
    let write = format!("INSERT INTO {db}.receipt VALUES (1,'a;b') /* ; */");
    ensure!(matches!(
        endpoint.read().await?.describe(&write).await,
        Err(Failure::Rejected {
            stage: Stage::Prepare,
            code: 1792,
            ..
        })
    ));
    ensure!(endpoint.write().await?.describe(&write).await?.is_empty());
    ensure!(matches!(
        endpoint
            .write()
            .await?
            .command("SELECT 1 WHERE FALSE", vec![])
            .await,
        Err(Failure::UnexpectedResult)
    ));
    let observe = || binding.read(false, "SELECT id,note FROM receipt ORDER BY id;");
    ensure!(observe()?.rows.is_empty());
    let double = format!("{write}; INSERT INTO {db}.receipt VALUES (2,'second')");
    ensure!(matches!(
        endpoint.write().await?.command(&double, vec![]).await,
        Err(Failure::Rejected {
            stage: Stage::Prepare,
            ..
        })
    ));
    ensure!(observe()?.rows.is_empty());
    ensure!(endpoint.write().await?.command(&write, vec![]).await? == 1);
    ensure!(observe()?.rows == [["1", "a;b"]]);
    for (key, note, count) in [(1, "a;b", 1), (1, "changed", 1), (2, "absent", 0)] {
        let actual = endpoint
            .write()
            .await?
            .command(
                &format!("UPDATE {db}.receipt SET note=? WHERE id=?"),
                vec![note.into(), Value::Int(key)],
            )
            .await?;
        ensure!(actual == count);
        println!("matched {actual}");
    }
    ensure!(observe()?.rows == [["1", "changed"]]);
    types::verify(&endpoint, &binding, &db).await?;
    interrupt::verify(&endpoint).await?;
    orders::verify(&endpoint, &binding, &db).await?;
    Ok(())
}
