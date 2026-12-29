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

//! Each private file contains the body followed by one checksummed, fixed-width
//! trailer. A fill computes CRCs from source bytes, never by trusting a reread.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crc32c::{crc32c, crc32c_append, crc32c_combine};
use tempfile::{Builder, NamedTempFile};

use super::PageKey;

const MAGIC: &[u8; 8] = b"NRPAGE01";
const TRAILER: usize = 8 + 32 + 1 + 8 + 8 + 4 + 4 + 4;
const PREFIX: &str = "nr-page-";
const TOKEN: usize = 16;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct FileId([u8; TOKEN]);

impl FileId {
    pub(super) fn parse(path: &Path) -> Option<(Self, bool)> {
        let stem = path.file_stem()?.to_str()?.strip_prefix(PREFIX)?;
        let temporary = match path.extension()?.to_str()? {
            "tmp" => true,
            "page" => false,
            _ => return None,
        };
        let token = stem.as_bytes().try_into().ok()?;
        stem.bytes()
            .all(|c| c.is_ascii_alphanumeric())
            .then_some((Self(token), temporary))
    }

    pub(super) fn path(self, root: &Path) -> PathBuf {
        let token = std::str::from_utf8(&self.0).expect("ASCII page name");
        root.join(format!("{PREFIX}{token}.page"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Entry {
    pub id: FileId,
    pub len: u64,
    pub written: SystemTime,
}

impl Entry {
    pub(super) fn fresh(self, now: SystemTime, ttl: Duration) -> bool {
        now.duration_since(self.written).is_ok_and(|age| age < ttl)
    }

    pub(super) fn inspect(id: FileId, file: &mut File) -> io::Result<(PageKey, Self, u32)> {
        let bytes = file.seek(SeekFrom::End(-(TRAILER as i64)))?;
        let mut buf = [0; TRAILER];
        file.read_exact(&mut buf)?;
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "Invalid disk page");
        fn take<const N: usize>(input: &mut &[u8]) -> [u8; N] {
            let (field, rest) = input.split_first_chunk::<N>().expect("fixed trailer field");
            *input = rest;
            *field
        }
        let mut input = buf.as_slice();
        if &take::<8>(&mut input) != MAGIC {
            return Err(invalid());
        }
        let digest = take(&mut input);
        let persistent = match take::<1>(&mut input) {
            [0] => false,
            [1] => true,
            _ => return Err(invalid()),
        };
        let len = u64::from_le_bytes(take(&mut input));
        let seconds = u64::from_le_bytes(take(&mut input));
        let nanos = u32::from_le_bytes(take(&mut input));
        let body = u32::from_le_bytes(take(&mut input));
        let checksum = u32::from_le_bytes(take(&mut input));
        if bytes != len
            || len == 0
            || nanos >= 1_000_000_000
            || crc32c(&buf[..TRAILER - 4]) != checksum
        {
            return Err(invalid());
        }
        let written = UNIX_EPOCH
            .checked_add(Duration::new(seconds, nanos))
            .ok_or_else(invalid)?;
        Ok((
            PageKey { digest, persistent },
            Self { id, len, written },
            body,
        ))
    }

    // Copy only the requested slice. Bytes in the target remain provisional
    // until the original file descriptor passes the full body check.
    pub(super) fn read(
        self,
        root: &Path,
        key: PageKey,
        offset: usize,
        target: &mut [u8],
    ) -> io::Result<bool> {
        let mut file = File::open(self.id.path(root))?;
        let (stored, entry, body) = Self::inspect(self.id, &mut file)?;
        if stored != key || entry != self {
            return Ok(false);
        }
        file.rewind()?;
        let crc = skip(&mut file, 0, offset)?;
        file.read_exact(target)?;
        let rest = self.len as usize - offset - target.len();
        Ok(skip(&mut file, crc32c_append(crc, target), rest)? == body)
    }

    fn seal(self, file: &mut File, key: PageKey, body: u32) -> io::Result<()> {
        let time = self
            .written
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?;
        let mut buf = [0; TRAILER];
        let mut out = buf.as_mut_slice();
        out.write_all(MAGIC)?;
        out.write_all(&key.digest)?;
        out.write_all(&[u8::from(key.persistent)])?;
        out.write_all(&self.len.to_le_bytes())?;
        out.write_all(&time.as_secs().to_le_bytes())?;
        out.write_all(&time.subsec_nanos().to_le_bytes())?;
        out.write_all(&body.to_le_bytes())?;
        let checksum = crc32c(&buf[..TRAILER - 4]);
        buf[TRAILER - 4..].copy_from_slice(&checksum.to_le_bytes());
        file.seek(SeekFrom::Start(self.len))?;
        file.write_all(&buf)
    }
}

fn skip(file: &mut File, mut crc: u32, mut remaining: usize) -> io::Result<u32> {
    let mut scratch = [0; 8192];
    while remaining != 0 {
        let n = remaining.min(scratch.len());
        file.read_exact(&mut scratch[..n])?;
        crc = crc32c_append(crc, &scratch[..n]);
        remaining -= n;
    }
    Ok(crc)
}

pub(super) struct Writing {
    pub id: FileId,
    pub file: NamedTempFile,
    runs: Vec<(Range<usize>, u32)>,
    completed: Vec<Range<usize>>,
}

impl Writing {
    pub(super) fn create(root: &Path) -> io::Result<Self> {
        let file = Builder::new()
            .prefix(PREFIX)
            .rand_bytes(TOKEN)
            .suffix(".tmp")
            .tempfile_in(root)?;
        let (id, _) = FileId::parse(file.path()).expect("private temporary page");
        Ok(Self {
            id,
            file,
            runs: Vec::new(),
            completed: Vec::new(),
        })
    }

    pub(super) fn write(&mut self, offset: usize, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.file.seek(SeekFrom::Start(offset as u64))?;
        self.file.write_all(data)?;
        // Coalesce streamed chunks as they arrive. Only out-of-order source
        // segments need separate CRCs, which we combine once at publication.
        if let Some((run, crc)) = self.runs.iter_mut().find(|(run, _)| run.end == offset) {
            *crc = crc32c_append(*crc, data);
            run.end += data.len();
        } else {
            self.runs.push((offset..offset + data.len(), crc32c(data)));
        }
        Ok(())
    }

    pub(super) fn complete(&mut self, range: Range<usize>, len: usize) -> bool {
        self.completed.push(range);
        self.completed.sort_unstable_by_key(|range| range.start);
        let mut cursor = 0;
        for span in &self.completed {
            if span.start != cursor {
                return false;
            }
            cursor = span.end;
        }
        cursor == len
    }

    pub(super) fn seal(
        &mut self,
        key: PageKey,
        len: usize,
        written: SystemTime,
    ) -> io::Result<Entry> {
        self.runs.sort_unstable_by_key(|(run, _)| run.start);
        let mut cursor = 0;
        let mut checksum = 0;
        for (run, crc) in &self.runs {
            if run.start != cursor {
                break;
            }
            checksum = if cursor == 0 {
                *crc
            } else {
                crc32c_combine(checksum, *crc, run.len())
            };
            cursor = run.end;
        }
        if cursor != len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Incomplete disk page",
            ));
        }
        let entry = Entry {
            id: self.id,
            len: len as u64,
            written,
        };
        entry.seal(self.file.as_file_mut(), key, checksum)?;
        Ok(entry)
    }
}
