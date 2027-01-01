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

//! Explicit-only. The controller owns two temporary keys under a fresh prefix.
//! NOVA_PAI2_STORE is a private JSON file with endpoint, alias, fe_id, fe_secret,
//! be_id and be_secret. The mc alias may write only to the dedicated test bucket.
//! Never pass a secret value to a subprocess on the command line.
use super::*;
use novarocks_connector_api::connector::{ConnectorIoBytes, ConnectorRequestContext};
use novarocks_connector_types::ConnectorRangeScope;
use novarocks_fs::{
    FileRangeScope, FileRangeService, FsAccessResolver, FsAccessResources, ObjectStoreProviderPool,
    TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
    file_system_cache::disk::{DiskConfig, DiskDirectory, DiskStore},
};
use std::{
    num::NonZeroUsize,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) fn store() -> BTreeMap<String, String> {
    let path = std::env::var_os("NOVA_PAI2_STORE").expect("required private MinIO inputs");
    serde_json::from_slice(&fs::read(path).unwrap()).expect("read private input file")
}

fn data(generation: u8) -> Vec<u8> {
    (0..16384)
        .map(|i| (i as u8).wrapping_add(generation))
        .collect()
}

struct Object(String);
impl Drop for Object {
    fn drop(&mut self) {
        if let Ok(status) = Command::new("mc").args(["rm", "--force", &self.0]).status()
            && status.success()
        {
            return;
        }
        eprintln!("Paimon fixture cleanup failed for {}", self.0);
        if !std::thread::panicking() {
            panic!("MinIO fixture object retained");
        }
    }
}

#[test]
#[ignore = "requires isolated external MinIO and two role-local reader identities"]
fn paimon_managed_object_store() {
    let config = store();
    let alias = &config["alias"];
    assert!(alias.bytes().all(|b| b.is_ascii_alphanumeric()) && !alias.is_empty());
    assert!(
        config["fe_id"] != config["be_id"],
        "use separate reader identities"
    );
    let prefix = format!("pai2-{}", uuid::Uuid::now_v7());
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("data");
    let key = format!("{alias}/novarocks/{prefix}/data");
    let copy = |generation| {
        fs::write(&file, data(generation)).unwrap();
        assert!(
            Command::new("mc")
                .arg("cp")
                .arg(&file)
                .arg(&key)
                .status()
                .unwrap()
                .success()
        );
    };
    copy(1);
    let object = Object(key.clone());
    for role in ["fe", "be", "direct"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "deployment_config::catalog_batch::tests::paimon_io::isolated_role",
            ])
            .env("NOVA_PAI2_ROLE", role)
            .env("NOVA_PAI2_PREFIX", &prefix)
            .env("NOVA_PAI2_SIGNAL", root.path())
            .spawn()
            .unwrap();
        let mut child = status;
        if role == "be" {
            let deadline = Instant::now() + Duration::from_secs(60);
            while !root.path().join("replace").exists() {
                if child.try_wait().unwrap().is_some() || Instant::now() > deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("missing replacement barrier");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            copy(2);
            fs::write(root.path().join("replaced"), []).unwrap();
        }
        assert!(child.wait().unwrap().success());
        assert!(root.path().join(role).is_file());
    }
    drop(object);
    assert!(
        !Command::new("mc")
            .args(["stat", &key])
            .output()
            .unwrap()
            .status
            .success()
    );
}

#[tokio::test]
#[ignore = "controller-owned Paimon role helper"]
async fn isolated_role() {
    let role = std::env::var("NOVA_PAI2_ROLE").expect("controller required");
    let prefix = std::env::var("NOVA_PAI2_PREFIX").unwrap();
    let signal = std::path::PathBuf::from(std::env::var_os("NOVA_PAI2_SIGNAL").unwrap());
    let replay = role.starts_with("split-");
    let warehouse = if replay {
        std::env::var("NOVA_PAI2_WAREHOUSE").unwrap()
    } else {
        format!("s3://novarocks/{prefix}")
    };
    let path = format!("{warehouse}/data");
    let is_fe = role == "fe" || role == "split-fe";
    let cache = role == "be";
    let local = if is_fe { "fe" } else { "be" };
    let kind = if is_fe {
        ClusterRole::Coordinator
    } else {
        ClusterRole::Worker
    };
    let root = tempfile::tempdir().unwrap();
    let config = store();
    let declaration = PAIMON_S3.replace("https://s3.example.test", "${ENV:ENDPOINT}");
    write(
        root.path(),
        "role/novarocks/catalog/lake.properties",
        &format!("{declaration}fs.cache.enabled={cache}\n"),
    );
    let selected = warehouse.clone();
    let mut directory = role_directory(root.path(), kind, "", true, move |key| {
        Some(
            match key {
                "WAREHOUSE" => selected.clone(),
                "ENDPOINT" => config["endpoint"].clone(),
                "ID" => config[&format!("{local}_id")].clone(),
                "SECRET" => config[&format!("{local}_secret")].clone(),
                _ => panic!("undeclared reference"),
            }
            .into(),
        )
    })
    .unwrap();
    let PreparedCatalogDeployment::Static(mut catalogs) =
        prepare_role_catalogs(&mut directory, cache).unwrap()
    else {
        panic!("expected static catalog");
    };
    let PreparedRoleCatalog::PausedPaimon {
        handle,
        mut configuration,
    } = catalogs.pop_first().unwrap().1
    else {
        panic!("expected a Paimon catalog");
    };
    let current = tokio::runtime::Handle::current();
    let spawner = Arc::new(TokioFileIoSpawner::new(current.clone()));
    let mut resources = FsAccessResources::new(
        Arc::new(ObjectStoreProviderPool::new(Default::default()).unwrap()),
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(current.clone())),
        Arc::new(TokioRefreshExecutor::new(current)),
        spawner.clone(),
    );
    if cache {
        let disk = DiskStore::open_on(
            DiskConfig {
                directories: vec![DiskDirectory {
                    path: root.path().join("pages"),
                    capacity: 1048576,
                }],
                page_size: 8192,
                ttl: Duration::from_secs(120),
            },
            Default::default(),
            spawner.clone(),
            1,
        )
        .unwrap();
        disk.recover().unwrap();
        resources = resources.with_disk_store(disk);
    }
    let one = NonZeroUsize::MIN;
    let service = (!is_fe).then(|| FileRangeService::new(one, one, one, spawner));
    configuration
        .install(&handle, &resources, service.clone())
        .unwrap();
    let installation = configuration.installation().unwrap();
    if replay {
        super::paimon_split::exercise(
            &role,
            &prefix,
            &signal,
            handle,
            installation,
            service.as_ref(),
        )
        .await;
        return;
    }
    let meter = ConnectorIoBytes::default();
    let open = || {
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_physical_read_bytes(meter.clone());
        let scope = ConnectorRangeScope::admitted(1, 2, 1, 3, 4, 0).unwrap();
        let ranges = service.as_ref().map(|s| {
            s.bind(
                FileRangeScope::from_connector(&scope),
                Default::default(),
                Default::default(),
            )
        });
        installation.open(context, ranges).unwrap()
    };
    let io = open();
    assert_eq!(io.size(&path).await.unwrap(), 16384);
    assert!(
        io.read_range(&format!("{warehouse}_backup/data"), 0..1)
            .await
            .is_err()
    );
    if is_fe {
        assert_eq!(io.list(&warehouse).await.unwrap(), [path.as_str()]);
        assert_eq!(
            io.read_range(&path, 0..16384).await.unwrap().as_ref(),
            data(1)
        );
    } else if let Some(disk) = resources.disk_store() {
        assert_eq!(
            io.read_range(&path, 8192..16384).await.unwrap().as_ref(),
            &data(1)[8192..]
        );
        assert_eq!(
            io.read_range(&path, 4096..8192).await.unwrap().as_ref(),
            &data(1)[4096..8192]
        );
        assert_eq!(meter.snapshot(), Some(12288));
        drop(io);
        tokio::time::timeout(Duration::from_secs(10), async {
            while disk.snapshot()[0].entries < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let before = disk.catalog_stats()["lake"].clone();
        let warm = open();
        assert_eq!(
            warm.read_range(&path, 8192..16384).await.unwrap().as_ref(),
            &data(1)[8192..]
        );
        assert_eq!(meter.snapshot(), Some(20480));
        let after = disk.catalog_stats()["lake"].clone();
        assert!(after.hits > before.hits);
        assert_eq!(
            after.bytes_read_from_cache - before.bytes_read_from_cache,
            8192
        );
        assert_eq!(after.bytes_read_externally, before.bytes_read_externally);
        fs::write(signal.join("replace"), []).unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !signal.join("replaced").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            open()
                .read_range(&path, 8192..16384)
                .await
                .unwrap()
                .as_ref(),
            &data(2)[8192..]
        );
        disk.stop();
    } else {
        assert_eq!(
            io.read_range(&path, 8192..16384).await.unwrap().as_ref(),
            &data(2)[8192..]
        );
    }
    if let Some(service) = &service {
        service.close_admission();
        service.drain().await.unwrap();
    }
    fs::write(signal.join(role), []).unwrap();
}
