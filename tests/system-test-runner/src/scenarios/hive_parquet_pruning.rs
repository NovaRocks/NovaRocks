// SPDX-License-Identifier: Apache-2.0

//! Observe bytes actually delivered to workers, independently of reader metrics.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, Format, READERS, declaration, table_at},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use parquet::{
    data_type::{ByteArray, ByteArrayType, Int32Type},
    file::{
        metadata::{PageIndexPolicy, ParquetMetaDataReader},
        properties::WriterProperties,
        writer::SerializedFileWriter,
    },
    schema::parser::parse_message_type,
};
use serde_json::json;
use std::{
    fs,
    ops::Range,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(super) struct HiveParquetPruning(Mutex<Option<Fixture>>);

fn pages() -> Result<Vec<u8>> {
    let schema = parse_message_type(
        "message t {required int32 a; required int32 b; required int32 id; required binary payload (UTF8);}",
    )?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        // Each explicit write is one mini-batch of at least 20 rows.
        // Let its row count close the page without byte-budget subdivision.
        .set_data_page_row_count_limit(20)
        .set_write_batch_size(100)
        .build();
    let mut writer = SerializedFileWriter::new(Vec::new(), Arc::new(schema), Arc::new(props))?;
    for base in [0, 100] {
        let mut group = writer.next_row_group()?;
        for (leaf, ends) in [&[40, 100][..], &[25, 70, 100], &[20, 40, 60, 80, 100]]
            .into_iter()
            .enumerate()
        {
            let mut col = group.next_column()?.context("integer column")?;
            let mut start = 0;
            for &end in ends {
                let values = (start..end)
                    .map(|i| match leaf {
                        0 => i32::from(base == 0 && (i == 10 || i == 32)),
                        1 => i32::from(i == 32 || i == 69),
                        _ => base + i,
                    })
                    .collect::<Vec<_>>();
                col.typed::<Int32Type>().write_batch(&values, None, None)?;
                start = end;
            }
            col.close()?;
        }
        let mut wide = group.next_column()?.context("wide column")?;
        for page in 0..5 {
            let values = (0..20)
                .map(|i| ByteArray::from(vec![b'x'; 4096 + base as usize + page * 20 + i]))
                .collect::<Vec<_>>();
            wide.typed::<ByteArrayType>()
                .write_batch(&values, None, None)?;
        }
        wide.close()?;
        group.close()?;
    }
    Ok(writer.into_inner()?)
}

fn gap(dictionary: bool) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dictionary)
        .set_bloom_filter_enabled(!dictionary)
        .build();
    let schema = parse_message_type("message t {required int32 k;}")?;
    let mut writer = SerializedFileWriter::new(Vec::new(), Arc::new(schema), Arc::new(props))?;
    let mut group = writer.next_row_group()?;
    let mut col = group.next_column()?.context("gap column")?;
    col.typed::<Int32Type>()
        .write_batch(&[0, 2, 2, 0], None, None)?;
    col.close()?;
    group.close()?;
    Ok(writer.into_inner()?)
}

fn locations(data: &[u8], leaf: usize) -> Result<Vec<Range<usize>>> {
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&Bytes::copy_from_slice(data))?;
    let index = metadata.page_index().context("page index")?;
    let mut pages = Vec::new();
    for group in 0..metadata.num_row_groups() {
        if leaf == 3 {
            for (column, expected) in [
                &[0, 40][..],
                &[0, 25, 70],
                &[0, 20, 40, 60, 80],
                &[0, 20, 40, 60, 80],
            ]
            .into_iter()
            .enumerate()
            {
                let starts = index
                    .offset_index(group, column)
                    .context("page starts")?
                    .page_locations()
                    .iter()
                    .map(|p| p.first_row_index)
                    .collect::<Vec<_>>();
                ensure!(starts == expected, "column {column} page starts {starts:?}");
            }
        }
        for p in index
            .offset_index(group, leaf)
            .context("column offsets")?
            .page_locations()
        {
            let start = usize::try_from(p.offset)?;
            pages.push(start..start + usize::try_from(p.compressed_page_size)?);
        }
    }
    Ok(pages)
}

impl Scenario for HiveParquetPruning {
    fn name(&self) -> &'static str {
        "connector/hive-parquet-pruning"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "object-storage",
            secondary: &[
                "optimizer.predicate",
                "scan.parallelism",
                "catalog.planning",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |shop| {
            let mut probe = shop.clone();
            probe.name = "probe".into();
            for (key, value) in [
                ("parquet.footer-read-size", "8B"),
                ("parquet.max-merge-distance", "0B"),
                ("parquet.small-file-threshold", "0B"),
            ] {
                probe.properties.insert(key.into(), value.into());
            }
            vec![probe]
        })?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().context("missing Hive pruning fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = vec![];
        let mut check = |fields: &[(&str, &str)],
                         sql: &str,
                         expected: serde_json::Value,
                         pages: &[Range<usize>],
                         wanted: &[usize]|
         -> Result<()> {
            f.install(vec![table_at(
                fields,
                &[],
                false,
                None,
                "s3://warehouse/ranges",
                Format::Parquet,
            )]);
            let mark = f.storage.request_log().len();
            let (columns, rows) = query(&actor, sql).with_context(|| sql.to_owned())?;
            let requests = f.storage.request_log().split_off(mark);
            let mut ranges = Vec::new();
            for request in &requests {
                if let Some(delivered) = request.delivered() {
                    ensure!(
                        request
                            .credential_key_id
                            .as_ref()
                            .is_some_and(|id| READERS[1..].contains(&id.as_str())),
                        "unexpected reader for {sql}"
                    );
                    ranges.push(delivered);
                }
            }
            let touched = pages
                .iter()
                .enumerate()
                .filter_map(|(i, p)| {
                    ranges
                        .iter()
                        .any(|r| r.start < p.end && p.start < r.end)
                        .then_some(i)
                })
                .collect::<Vec<_>>();
            checks.push(json!({"sql":sql,"columns":columns,"rows":rows,"pages":pages,"delivered":ranges,"touched":touched}));
            ensure!(expected == json!(rows), "{sql}: {rows:?}");
            ensure!(
                !ranges.is_empty() && touched == wanted,
                "{sql}: touched {touched:?}, expected {wanted:?}, delivered {ranges:?}"
            );
            Ok(())
        };
        let put = |bytes| {
            f.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "warehouse".into(),
                key: "ranges/data".into(),
                bytes,
            })
        };
        let result = (|| -> Result<()> {
            cx.action("compare disjoint column boundaries, residual SQL and worker deliveries");
            let data = pages()?;
            let payload = locations(&data, 3)?;
            ensure!(payload.len() == 10);
            put(data)?;
            let fields = &[
                ("a", "int"),
                ("b", "int"),
                ("id", "int"),
                ("payload", "string"),
            ];
            let query = "SELECT id,length(payload) FROM probe.sales.items WHERE a=1 AND b=1";
            let whole = (0..10).collect::<Vec<_>>();
            for (setting, wanted) in [
                ("", &[1][..]),
                (
                    "WITH SESSION probe.parquet_use_column_index=false ",
                    &[0, 1, 2, 3, 4],
                ),
                (
                    "WITH SESSION probe.parquet_ignore_statistics=true ",
                    whole.as_slice(),
                ),
                (
                    "WITH SESSION probe.parquet_small_file_threshold='3MB' ",
                    whole.as_slice(),
                ),
                (
                    "WITH SESSION probe.parquet_max_read_block_row_count=128 ",
                    &[1],
                ),
                ("WITH SESSION probe.parquet_max_read_block_size='1B' ", &[1]),
            ] {
                check(
                    fields,
                    &format!("{setting}{query}"),
                    json!([[32, 4128]]),
                    &payload,
                    wanted,
                )?;
            }
            for (sql, expected) in [
                ("SELECT count(*) FROM probe.sales.items", 200),
                (
                    "SELECT count(*) FROM probe.sales.items WHERE a=1 AND b=1",
                    1,
                ),
            ] {
                check(fields, sql, json!([[expected]]), &payload, &[])?;
            }
            cx.action("distinguish a dictionary from a Bloom filter when the requested value lies between the bounds");
            for dictionary in [false, true] {
                let data = gap(dictionary)?;
                let pages = locations(&data, 0)?;
                ensure!(pages.len() == 1);
                put(data)?;
                for (setting, read) in [
                    ("", false),
                    (
                        "WITH SESSION probe.parquet_use_bloom_filter=false ",
                        !dictionary,
                    ),
                    ("WITH SESSION probe.parquet_ignore_statistics=true ", true),
                ] {
                    check(
                        &[("k", "int")],
                        &format!("{setting}SELECT k FROM probe.sales.items WHERE k=1"),
                        json!([]),
                        &pages,
                        if read { &[0] } else { &[] },
                    )?;
                }
                check(
                    &[("k", "int")],
                    "SELECT k FROM probe.sales.items WHERE k=2",
                    json!([[2], [2]]),
                    &pages,
                    &[0],
                )?;
            }
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("pruning.json"),
            serde_json::to_vec_pretty(&checks)?,
        )?;
        result
    }
}
