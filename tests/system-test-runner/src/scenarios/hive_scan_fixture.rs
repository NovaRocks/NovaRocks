// SPDX-License-Identifier: Apache-2.0

//! Binary HMS peer for a single installed table, with a separate loopback
//! object service. Requests are matched against the IDL, not the client codec.
use super::{connector::ACCEPTANCE_WORKERS, mv_uea7::install_role_local_catalogs};
use crate::scenario::{ScenarioDeclaration, ScenarioLaunchConfig, definition_input};
use anyhow::Result;
use novarocks_cluster_harness::{
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture},
    preconfigured_catalog::RoleCatalogFixture,
};
use novarocks_test_functional_catalog::InputKind;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Runtime,
};

pub(super) const READERS: [&str; 4] = ["list", "read-a", "read-b", "read-c"];

pub(super) fn declaration(file: &str) -> ScenarioDeclaration {
    let mut d = ScenarioDeclaration::member(file).with_workers(ACCEPTANCE_WORKERS);
    d.owned_inputs
        .push(definition_input(file!(), InputKind::Container));
    d
}

pub(super) struct Fixture {
    pub(super) runtime: Runtime,
    pub(super) storage: LoopbackS3Fixture,
    calls: Arc<Mutex<Calls>>,
}

#[derive(Default)]
struct Calls {
    replies: Vec<Reply>,
    observed: Vec<String>,
    paused: Option<(String, tokio::sync::oneshot::Receiver<()>)>,
}

#[derive(Clone)]
pub(super) struct Reply {
    pub(super) user: &'static str,
    pub(super) tag: String,
    pub(super) request: Vec<u8>,
    pub(super) answer: Vec<u8>,
}

impl Fixture {
    pub(super) fn start(root: &Path) -> Result<(Self, ScenarioLaunchConfig)> {
        Self::start_with(root, |_| Vec::new())
    }

    pub(super) fn start_with(
        root: &Path,
        additional: impl FnOnce(&RoleCatalogFixture) -> Vec<RoleCatalogFixture>,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let calls = Arc::new(Mutex::new(Calls::default()));
        let (runtime, uri) = metastore(calls.clone())?;
        let storage = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key(READERS[0]))?;
        storage.allow_test_principals(&READERS);
        let catalog = RoleCatalogFixture {
            name: "shop".into(),
            trino_compatible: true,
            extension: None,
            properties: BTreeMap::from([
                ("connector.name".into(), "hive".into()),
                ("hive.metastore.uri".into(), uri),
                (
                    "hive.metastore.thrift.client.max-retries".into(),
                    "0".into(),
                ),
                ("hive.metastore.username".into(), "warehouse_reader".into()),
                ("hive.metastore.thrift.catalog-name".into(), "east".into()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.endpoint".into(), storage.endpoint().into()),
                ("s3.path-style-access".into(), "true".into()),
                ("s3.aws-access-key".into(), "${ENV:HIVE_ACCESS}".into()),
                ("s3.aws-secret-key".into(), "${ENV:HIVE_SECRET}".into()),
            ]),
        };
        let mut launch = ScenarioLaunchConfig::default();
        let mut catalogs = additional(&catalog);
        catalogs.push(catalog);
        // Apply the script default after deriving each catalog. Some tests
        // reuse the metastore and storage settings with an Iceberg connector.
        for catalog in &mut catalogs {
            if catalog.properties.get("connector.name").map(String::as_str) == Some("hive") {
                catalog
                    .properties
                    .entry("hive.table-statistics-enabled".into())
                    .or_insert_with(|| "false".into());
            }
        }
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        let env = &mut launch.child_environment;
        env.fe.insert("HIVE_ACCESS".into(), READERS[0].into());
        for role in [&mut env.fe, &mut env.be] {
            role.insert("HIVE_SECRET".into(), "fixture-secret".into());
        }
        for (index, reader) in READERS[1..].iter().enumerate() {
            env.be_by_index
                .entry(index)
                .or_default()
                .insert("HIVE_ACCESS".into(), (*reader).into());
        }

        Ok((
            Self {
                runtime,
                storage,
                calls,
            },
            launch,
        ))
    }
    pub(super) fn put_amounts(&self, path: &str, amounts: &[i64]) -> Result<()> {
        self.put_amounts_in("current", path, amounts)
    }
    pub(super) fn put_amounts_in(&self, bucket: &str, path: &str, amounts: &[i64]) -> Result<()> {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
        use parquet::arrow::ArrowWriter;

        let rows = RecordBatch::try_from_iter([(
            "amount",
            Arc::new(Int64Array::from(amounts.to_vec())) as ArrayRef,
        )])?;
        let mut w = ArrowWriter::try_new(Vec::new(), rows.schema(), None)?;
        w.write(&rows)?;
        self.storage.replace_object_for_test(LoopbackS3Object {
            bucket: bucket.into(),
            key: path.into(),
            bytes: w.into_inner()?,
        })
    }
    pub(super) fn install(&self, replies: Vec<Reply>) {
        *self.calls.lock().unwrap() = Calls {
            replies,
            ..Default::default()
        };
    }
    pub(super) fn pause_reply(&self, tag: &str) -> tokio::sync::oneshot::Sender<()> {
        let (resume, wait) = tokio::sync::oneshot::channel();
        self.calls.lock().unwrap().paused = Some((tag.to_owned(), wait));
        resume
    }

    pub(super) fn observed(&self) -> Vec<String> {
        self.calls.lock().unwrap().observed.clone()
    }
}

fn metastore(calls: Arc<Mutex<Calls>>) -> Result<(Runtime, String)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let peer = runtime.block_on(TcpListener::bind("127.0.0.1:0"))?;
    let uri = format!("thrift://{}", peer.local_addr()?);
    runtime.spawn(async move {
        while let Ok((mut socket, _)) = peer.accept().await {
            let calls = calls.clone();
            tokio::spawn(async move {
                let mut offered = calls.lock().unwrap().replies.clone();
                let mut identity = header("set_ugi", 1, 1);
                identity.extend([11, 0, 1]);
                let mut request = vec![0; identity.len()];
                if socket.read_exact(&mut request).await.is_err() || request != identity {
                    return;
                }
                let Ok(len) = socket.read_u32().await else {
                    return;
                };
                offered.retain(|reply| reply.user.len() == len as usize);
                if offered.is_empty() {
                    return;
                }
                request.resize(len as usize + 9, 0);
                if socket.read_exact(&mut request).await.is_err() {
                    return;
                }
                offered.retain(|reply| {
                    request[..len as usize] == *reply.user.as_bytes()
                        && request[len as usize..] == [15, 0, 2, 11, 0, 0, 0, 0, 0]
                });
                if offered.is_empty() {
                    return;
                }
                let groups = [header("set_ugi", 2, 1), vec![15, 0, 0, 11, 0, 0, 0, 0, 0]].concat();
                if socket.write_all(&groups).await.is_err() {
                    return;
                }
                request.clear();
                while let Some(size) = offered.iter().map(|reply| reply.request.len()).min() {
                    let start = request.len();
                    request.resize(size, 0);
                    if socket.read_exact(&mut request[start..]).await.is_err() {
                        return;
                    }
                    if let Some(reply) = offered.iter().find(|reply| reply.request == request) {
                        let paused = {
                            let mut calls = calls.lock().unwrap();
                            calls.observed.push(reply.tag.clone());
                            calls.paused.take_if(|(tag, _)| *tag == reply.tag)
                        };
                        if let Some((_, wait)) = paused {
                            let _ = wait.await;
                        }
                        let _ = socket.write_all(&reply.answer).await;
                        return;
                    }
                    offered.retain(|reply| reply.request.starts_with(&request));
                }
                calls
                    .lock()
                    .unwrap()
                    .observed
                    .push("unexpected call".into());
            });
        }
    });
    Ok((runtime, uri))
}

pub(super) fn text(s: &str) -> Vec<u8> {
    [(s.len() as i32).to_be_bytes().as_slice(), s.as_bytes()].concat()
}
pub(super) fn field(id: u8, s: &str) -> Vec<u8> {
    [vec![11, 0, id], text(s)].concat()
}
pub(super) fn header(method: &str, kind: u8, seq: u8) -> Vec<u8> {
    [vec![128, 1, 0, kind], text(method), vec![0, 0, 0, seq]].concat()
}

pub(super) fn list(id: u8, ty: u8, items: &[Vec<u8>]) -> Vec<u8> {
    [
        vec![15, 0, id, ty],
        (items.len() as i32).to_be_bytes().to_vec(),
        items.concat(),
    ]
    .concat()
}

pub(super) fn strings(id: u8, values: &[&str]) -> Vec<u8> {
    list(id, 11, &values.iter().map(|v| text(v)).collect::<Vec<_>>())
}
fn columns(id: u8, fields: &[(&str, &str)]) -> Vec<u8> {
    list(
        id,
        12,
        &fields
            .iter()
            .map(|(n, t)| [field(1, n), field(2, t), vec![0]].concat())
            .collect::<Vec<_>>(),
    )
}

#[derive(Clone, Copy)]
pub(super) enum Format {
    Parquet,
    Orc,
    SymlinkParquet,
    SymlinkOrc,
}

fn descriptor(id: u8, path: &str, cols: &[(&str, &str)], input: Format) -> Vec<u8> {
    let format = match input {
        Format::Parquet => "parquet.MapredParquetInputFormat",
        Format::Orc => "orc.OrcInputFormat",
        Format::SymlinkParquet | Format::SymlinkOrc => "SymlinkTextInputFormat",
    };
    let serde = match input {
        Format::Parquet | Format::SymlinkParquet => "parquet.serde.ParquetHiveSerDe",
        Format::Orc | Format::SymlinkOrc => "orc.OrcSerde",
    };
    [
        vec![12, 0, id],
        columns(1, cols),
        field(2, path),
        field(3, &format!("org.apache.hadoop.hive.ql.io.{format}")),
        vec![12, 0, 7],
        field(2, &format!("org.apache.hadoop.hive.ql.io.{serde}")),
        vec![0, 0],
    ]
    .concat()
}

pub(super) fn table(cols: &[(&str, &str)], keys: &[(&str, &str)], managed: bool) -> Reply {
    table_with(cols, keys, managed, None)
}

pub(super) fn table_with(
    cols: &[(&str, &str)],
    keys: &[(&str, &str)],
    managed: bool,
    properties: Option<&[(&str, &str)]>,
) -> Reply {
    let format = if keys.is_empty() || properties.is_some() {
        Format::Parquet
    } else {
        Format::Orc
    };
    table_at(
        cols,
        keys,
        managed,
        properties,
        "s3://warehouse/sales",
        format,
    )
}

pub(super) fn table_at(
    cols: &[(&str, &str)],
    keys: &[(&str, &str)],
    managed: bool,
    properties: Option<&[(&str, &str)]>,
    location: &str,
    format: Format,
) -> Reply {
    let mut parameters = Vec::new();
    if let Some(p) = properties {
        parameters.extend([13, 0, 9, 11, 11]);
        parameters.extend((p.len() as i32).to_be_bytes());
        for (k, v) in p {
            parameters.extend(text(k));
            parameters.extend(text(v));
        }
    }
    let call = [
        header("get_table_req", 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, "items"),
        vec![12, 0, 3, 15, 0, 1, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0],
        field(4, "east"),
        vec![0, 0],
    ]
    .concat();

    let answer = [
        header("get_table_req", 2, 2),
        vec![12, 0, 0, 12, 0, 1],
        field(1, "items"),
        field(2, "sales"),
        descriptor(7, location, cols, format),
        columns(8, keys),
        parameters,
        field(
            12,
            if managed {
                "MANAGED_TABLE"
            } else {
                "EXTERNAL_TABLE"
            },
        ),
        field(17, "east"),
        vec![0, 0, 0],
    ]
    .concat();
    Reply {
        user: "warehouse_reader",
        tag: "table".into(),
        request: call,
        answer,
    }
}

pub(super) fn filtered_names(keys: &[&str], names: &[&str]) -> Reply {
    let method = "get_partition_names_ps";
    Reply {
        user: "warehouse_reader",
        tag: format!("parts {keys:?}"),
        request: [
            header(method, 1, 2),
            field(1, "@east#sales"),
            field(2, "items"),
            strings(3, keys),
            vec![6, 0, 4, 255, 255, 0],
        ]
        .concat(),
        answer: [header(method, 2, 2), strings(0, names), vec![0]].concat(),
    }
}

pub(super) fn names(names: &[&str]) -> Reply {
    let method = "get_partition_names";
    Reply {
        user: "warehouse_reader",
        tag: "names".into(),
        request: [
            header(method, 1, 2),
            field(1, "@east#sales"),
            field(2, "items"),
            vec![6, 0, 3, 255, 255, 0],
        ]
        .concat(),
        answer: [header(method, 2, 2), strings(0, names), vec![0]].concat(),
    }
}

pub(super) fn part(value: &str, directory: &str, parquet: bool) -> Vec<u8> {
    partition(value, directory, &[("amount", "bigint")], parquet)
}
pub(super) fn partition(
    value: &str,
    directory: &str,
    fields: &[(&str, &str)],
    parquet: bool,
) -> Vec<u8> {
    partition_at(
        value,
        directory,
        fields,
        if parquet {
            Format::Parquet
        } else {
            Format::Orc
        },
    )
}
pub(super) fn partition_at(
    value: &str,
    directory: &str,
    fields: &[(&str, &str)],
    format: Format,
) -> Vec<u8> {
    [
        strings(1, &[value]),
        field(2, "sales"),
        field(3, "items"),
        descriptor(6, directory, fields, format),
        field(9, "east"),
        vec![0],
    ]
    .concat()
}

pub(super) fn details(names: &[&str], results: &[Vec<u8>]) -> Reply {
    let method = "get_partitions_by_names";
    Reply {
        user: "warehouse_reader",
        tag: format!("details {}", names.join(",")),
        request: [
            header(method, 1, 2),
            field(1, "@east#sales"),
            field(2, "items"),
            strings(3, names),
            vec![0],
        ]
        .concat(),
        answer: [header(method, 2, 2), list(0, 12, results), vec![0]].concat(),
    }
}
