// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Limits for the physical leaf reader. All sizes are in bytes.
#[derive(Clone, Copy, Debug)]
pub struct ParquetLeafOptions {
    pub small_file_threshold: u64,
    pub footer_read_size: u64,
    pub max_footer_read_size: u64,
    pub max_page_read_size: u64,
    pub use_bloom_filter: bool,
}

pub struct ParquetLeafFooter {
    pub(super) inner: ParquetFooterRead,
    pub(super) options: ParquetLeafOptions,
}

impl ParquetLeafOptions {
    pub async fn read_footer(self, request: FileReadRequest) -> FileResult<ParquetLeafFooter> {
        let FileFormat::Parquet(policy) = request.format else {
            return Err(FileError::invalid("Parquet leaves require Parquet format"));
        };
        let mut open = ReaderOpen::try_new(&request, policy, None)?;
        open.chunk_reader.small_file_threshold = self.small_file_threshold;
        let reader = &open.chunk_reader;
        let size = reader.file_size();
        let initial = self.footer_read_size.min(size);
        if initial < FOOTER_SIZE as u64 {
            return Err(corrupt("Incomplete Parquet footer"));
        }
        let suffix = reader
            .read_bytes_async(size - initial, initial as usize)
            .await?;
        let (metadata, tail) = suffix.split_at(suffix.len() - FOOTER_SIZE);
        let tail = FooterTail::try_new(tail.try_into().expect("exact footer length"))
            .map_err(|e| parquet_error("decode Parquet tail", e))?;
        if tail.is_encrypted_footer() {
            return Err(FileError::unsupported("Encrypted Parquet footer"));
        }
        let length = tail.metadata_length();
        let total = length as u64 + FOOTER_SIZE as u64;
        if total > self.max_footer_read_size {
            return Err(corrupt(
                "Parquet footer exceeds parquet.max-footer-read-size",
            ));
        }
        if total > size.saturating_sub(4) {
            return Err(corrupt("Invalid Parquet footer length"));
        }
        let mut joined;
        let bytes = if metadata.len() >= length {
            &metadata[metadata.len() - length..]
        } else {
            let prefix = reader
                .read_bytes_async(size - total, length - metadata.len())
                .await?;
            joined = Vec::with_capacity(length);
            joined.extend_from_slice(&prefix);
            joined.extend_from_slice(metadata);
            &joined[..]
        };
        let decoded = ParquetMetaDataReader::decode_metadata(bytes)
            .map_err(|e| parquet_error("decode Parquet footer", e))?;
        let footer = bind_footer(decoded, size, policy, "open Parquet leaf metadata")?;
        Ok(ParquetLeafFooter {
            inner: ParquetFooterRead {
                request,
                open,
                footer,
            },
            options: self,
        })
    }
}
