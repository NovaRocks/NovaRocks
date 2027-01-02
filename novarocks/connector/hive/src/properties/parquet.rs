// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_fs::{FileReaderOptions, ParquetLeafOptions, ReaderSizing};
use std::num::NonZeroUsize;
pub const IGNORE: &str = "parquet.ignore-statistics";
pub const SESSION_IGNORE: &str = "parquet_ignore_statistics";
pub const INDEX: &str = "parquet.use-column-index";
pub const SESSION_INDEX: &str = "parquet_use_column_index";
pub const BLOOM: &str = "parquet.use-bloom-filter";
pub const SESSION_BLOOM: &str = "parquet_use_bloom_filter";
pub const BLOCK: &str = "parquet.max-read-block-size";
pub const SESSION_BLOCK: &str = "parquet_max_read_block_size";
pub const ROWS: &str = "parquet.max-read-block-row-count";
pub const SESSION_ROWS: &str = "parquet_max_read_block_row_count";
pub const SMALL: &str = "parquet.small-file-threshold";
pub const SESSION_SMALL: &str = "parquet_small_file_threshold";
pub const GAP: &str = "parquet.max-merge-distance";
pub const BUFFER: &str = "parquet.max-buffer-size";
pub const FOOTER: &str = "parquet.footer-read-size";
pub const MAX_FOOTER: &str = "parquet.max-footer-read-size";
pub const MAX_PAGE: &str = "parquet.max-page-read-size";

pub(crate) const MAX_SMALL_FILE_BYTES: u64 = 15 * 1024 * 1024;

pub fn size(key: &str, raw: &str) -> Option<u64> {
    const MB: u64 = 1024 * 1024;
    let bytes = novarocks_config_value::parse_data_size(raw).ok()?;
    match key {
        SMALL if bytes > MAX_SMALL_FILE_BYTES => None,
        BUFFER if bytes < MB => None,
        FOOTER if !(8..=128 * MB).contains(&bytes) => None,
        MAX_PAGE if bytes < 4 * MB => None,
        _ => Some(bytes),
    }
}
pub fn row_count(n: i32) -> Option<NonZeroUsize> {
    (128..=65536)
        .contains(&n)
        .then(|| NonZeroUsize::new(n as usize).unwrap())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Settings {
    pub ignore_statistics: bool,
    pub io: FileReaderOptions,
    pub leaf: ParquetLeafOptions,
    pub sizing: ReaderSizing,
}

impl Settings {
    pub(crate) fn parse(values: &BTreeMap<String, String>) -> Result<Self> {
        let text = |key: &str, default: &'static str| {
            values.get(key).map(String::as_str).unwrap_or(default)
        };
        let bytes = |key, default| {
            size(key, text(key, default))
                .ok_or_else(|| anyhow::anyhow!("Invalid data size for {key}"))
        };
        let flag = |key, default| {
            novarocks_config_value::parse_boolean(text(key, default))
                .map_err(|_| anyhow::anyhow!("{key} requires true or false"))
        };
        Ok(Self {
            ignore_statistics: flag(IGNORE, "false")?,
            io: FileReaderOptions {
                enable_parquet_reader_page_index: flag(INDEX, "true")?,
                coalesce_reads: true,
                coalesce_max_gap: bytes(GAP, "1MB")?,
                coalesce_max_bytes: bytes(BUFFER, "8MB")?,
            },
            leaf: ParquetLeafOptions {
                use_bloom_filter: flag(BLOOM, "true")?,
                small_file_threshold: bytes(SMALL, "3MB")?,
                footer_read_size: bytes(FOOTER, "48kB")?,
                max_footer_read_size: bytes(MAX_FOOTER, "15MB")?,
                max_page_read_size: bytes(MAX_PAGE, "500MB")?,
            },
            sizing: ReaderSizing {
                max_read_rows: text(ROWS, "8192")
                    .parse()
                    .ok()
                    .and_then(row_count)
                    .ok_or_else(|| anyhow::anyhow!("{ROWS} requires 128 to 65536 rows"))?,
                max_read_bytes: bytes(BLOCK, "16MB")?,
            },
        })
    }
}
