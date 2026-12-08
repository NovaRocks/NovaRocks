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

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use chrono::{Datelike, Local, Timelike};
use tracing::Level;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Registry, fmt as tracing_fmt};

use crate::deployment_config::{
    DefaultSource, Diagnostic, DiagnosticKind, FilePurpose, Impact, LauncherOverride,
    RoleDirectory, RoleValue, RuntimeState, Source, cli_source, public_declaration,
};

const DEFAULT_MAX_FILE_BYTES: u64 = 100 << 20;
const DEFAULT_MAX_TOTAL_BYTES: u64 = 1 << 30;

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct LoggingSettings {
    console: bool,
    file: Option<LogFile>,
    levels: BTreeMap<String, LogLevel>,
}

#[derive(Clone)]
struct LogFile {
    path: PathBuf,
    max_file_bytes: u64,
    max_total_bytes: u64,
    open_diagnostic: Diagnostic,
}

impl PartialEq for LogFile {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.max_file_bytes == other.max_file_bytes
            && self.max_total_bytes == other.max_total_bytes
    }
}

impl Eq for LogFile {}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum LogLevel {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "OFF" => Some(Self::Off),
            "ERROR" => Some(Self::Error),
            "WARN" => Some(Self::Warn),
            "INFO" => Some(Self::Info),
            "DEBUG" => Some(Self::Debug),
            "TRACE" => Some(Self::Trace),
            _ => None,
        }
    }

    fn enabled(self, level: &Level) -> bool {
        self >= match *level {
            Level::ERROR => Self::Error,
            Level::WARN => Self::Warn,
            Level::INFO => Self::Info,
            Level::DEBUG => Self::Debug,
            Level::TRACE => Self::Trace,
        }
    }
}

impl LoggingSettings {
    pub(crate) fn prepare_for_launch(
        input: &mut RoleDirectory,
        background_log: Option<Option<PathBuf>>,
    ) -> Result<Self> {
        let console = crate::app_config::role_settings::public_bool(
            input,
            "log.enable-console",
            true,
            "Console log output",
        )?;
        let file = input.take_public(public_declaration("log.path"))?;
        let max_file_bytes = log_size(input, "log.max-size", DEFAULT_MAX_FILE_BYTES)?;
        let max_total_bytes = log_size(input, "log.max-total-size", DEFAULT_MAX_TOTAL_BYTES)?;
        let file = file
            .map(|value| {
                if value.as_str().starts_with("tcp://") {
                    return Err(input.error(
                        &value.source,
                        DiagnosticKind::Unsupported(Impact::Observability),
                        Some("TCP log targets are unsupported"),
                    ));
                }
                if value.as_str().is_empty() {
                    return Err(input.error(
                        &value.source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected a log file path"),
                    ));
                }
                let path = input.resolve_loader_path(&value).path().to_owned();
                let open_diagnostic = input.error(
                    &value.source,
                    DiagnosticKind::UnreadableFile(io::ErrorKind::Other),
                    Some("Cannot open the configured log file"),
                );
                crate::app_config::role_settings::public_record(
                    input,
                    "log.path",
                    &value,
                    path.display(),
                    "Rolling log file",
                );
                Ok(LogFile {
                    path,
                    max_file_bytes,
                    max_total_bytes,
                    open_diagnostic,
                })
            })
            .transpose()?;
        if file.is_none() {
            input.record_default(
                FilePurpose::Server,
                "log.path",
                RuntimeState::Unavailable,
                DefaultSource::Trino,
                "No file target",
            );
        }
        let mut levels = BTreeMap::new();
        if let Some(entries) = input.take_logging_levels()? {
            for (logger, value) in entries {
                let Some(level) = LogLevel::parse(value.as_str()) else {
                    return Err(input
                        .error(
                            &value.source,
                            DiagnosticKind::InvalidValue,
                            Some("Invalid logging level"),
                        )
                        .into());
                };
                if matches!(
                    logger.split('.').next(),
                    Some("io" | "com" | "java" | "javax" | "org")
                ) {
                    input.record_value(
                        &logger,
                        &value,
                        RuntimeState::AcceptedNoEffect,
                        "Java logger has no NovaRocks producer",
                    );
                } else {
                    crate::app_config::role_settings::public_record(
                        input,
                        &logger,
                        &value,
                        value.as_str(),
                        "Logger level",
                    );
                    levels.insert(logger.replace("::", "."), level);
                }
            }
        }
        let (console, file) = if let Some(explicit) = background_log {
            let is_explicit = explicit.is_some();
            let path = explicit.unwrap_or_else(|| input.data_dir().join("var/log/server.log"));
            let source = Source {
                path: path.clone(),
                ..cli_source("--server-log-file")
            };
            let open_diagnostic = input.error(
                &source,
                DiagnosticKind::UnreadableFile(io::ErrorKind::Other),
                Some(if is_explicit {
                    "Cannot open --server-log-file"
                } else {
                    "Cannot open the default background application log"
                }),
            );
            for row in &mut input.report_mut().properties {
                match row.property.as_str() {
                    "log.path" => {
                        row.launcher_override = Some(LauncherOverride {
                            explicit: is_explicit,
                            value: path.display().to_string(),
                        })
                    }
                    "log.enable-console" => {
                        row.launcher_override = Some(LauncherOverride {
                            explicit: false,
                            value: "false".to_owned(),
                        })
                    }
                    _ => {}
                }
            }
            (
                false,
                Some(LogFile {
                    path,
                    max_file_bytes,
                    max_total_bytes,
                    open_diagnostic,
                }),
            )
        } else {
            (console, file)
        };
        Ok(Self {
            console,
            file,
            levels,
        })
    }

    pub(crate) fn file_path(&self) -> Option<&Path> {
        self.file.as_ref().map(|file| file.path.as_path())
    }

    fn enabled(&self, target: &str, level: &Level) -> bool {
        let target = target.replace("::", ".");
        let mut logger = target.as_str();
        loop {
            if let Some(configured) = self.levels.get(logger) {
                return configured.enabled(level);
            }
            let Some((parent, _)) = logger.rsplit_once('.') else {
                return self
                    .levels
                    .get("")
                    .copied()
                    .unwrap_or(LogLevel::Info)
                    .enabled(level);
            };
            logger = parent;
        }
    }
}

fn log_size(input: &mut RoleDirectory, key: &str, default: u64) -> Result<u64, Diagnostic> {
    let Some(value): Option<RoleValue> = input.take_public(public_declaration(key))? else {
        crate::app_config::role_settings::public_default(input, key, default, "Bytes");
        return Ok(default);
    };
    let size = novarocks_config_value::parse_data_size(value.as_str())
        .ok()
        .filter(|size| *size > 0)
        .ok_or_else(|| {
            input.error(
                &value.source,
                DiagnosticKind::InvalidValue,
                Some("Expected a positive log size"),
            )
        })?;
    crate::app_config::role_settings::public_record(input, key, &value, size, "Bytes");
    Ok(size)
}

struct RotatingFile {
    path: PathBuf,
    file: File,
    active_bytes: u64,
    archived_bytes: u64,
    max_file_bytes: u64,
    max_total_bytes: u64,
}

impl RotatingFile {
    fn open(settings: &LogFile) -> io::Result<Self> {
        if let Some(parent) = settings
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        let file = open_append(&settings.path)?;
        let active_bytes = file.metadata()?.len();
        let mut log = Self {
            path: settings.path.clone(),
            file,
            active_bytes,
            archived_bytes: 0,
            max_file_bytes: settings.max_file_bytes,
            max_total_bytes: settings.max_total_bytes,
        };
        log.cleanup()?;
        Ok(log)
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let next_size = self.active_bytes.saturating_add(bytes.len() as u64);
        if self.active_bytes > 0 && next_size > self.max_file_bytes.min(self.max_total_bytes) {
            self.rotate()?;
        }
        self.file.write_all(bytes)?;
        self.active_bytes = self.active_bytes.saturating_add(bytes.len() as u64);
        if self.active_bytes.saturating_add(self.archived_bytes) > self.max_total_bytes {
            self.cleanup()?;
        }
        Ok(())
    }

    fn archive_prefix(&self) -> String {
        format!(
            "{}.archive.",
            self.path.file_name().unwrap_or_default().to_string_lossy()
        )
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.file.flush()?;
        let now = Local::now().format("%Y%m%d-%H%M%S-%9f");
        let archive = self
            .path
            .with_file_name(format!("{}{now}", self.archive_prefix()));
        fs::rename(&self.path, archive)?;
        self.archived_bytes = self.archived_bytes.saturating_add(self.active_bytes);
        self.file = open_append(&self.path)?;
        self.active_bytes = self.file.metadata()?.len();
        Ok(())
    }

    fn cleanup(&mut self) -> io::Result<()> {
        let prefix = self.archive_prefix();
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut archives = Vec::new();
        let mut total = self.active_bytes;
        for entry in fs::read_dir(parent)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_string_lossy()
                .strip_prefix(&prefix)
                .is_some_and(is_archive_timestamp)
                && entry.file_type()?.is_file()
            {
                let bytes = entry.metadata()?.len();
                total = total.saturating_add(bytes);
                archives.push((entry.file_name(), entry.path(), bytes));
            }
        }
        archives.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        for (_, path, bytes) in archives {
            if total <= self.max_total_bytes {
                break;
            }
            fs::remove_file(path)?;
            total -= bytes;
        }
        self.archived_bytes = total.saturating_sub(self.active_bytes);
        Ok(())
    }
}

fn is_archive_timestamp(suffix: &str) -> bool {
    let parts = suffix.as_bytes();
    parts.len() == 25
        && parts.iter().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 15) {
                *byte == b'-'
            } else {
                byte.is_ascii_digit()
            }
        })
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

struct FileMakeWriter(Arc<Mutex<RotatingFile>>);

struct EventWriter<'a> {
    file: &'a Mutex<RotatingFile>,
    buffer: Vec<u8>,
}

impl<'a> MakeWriter<'a> for FileMakeWriter {
    type Writer = EventWriter<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        EventWriter {
            file: &self.0,
            buffer: Vec::new(),
        }
    }
}

impl Write for EventWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let mut file = self
                .file
                .lock()
                .map_err(|_| io::Error::other("Log file lock poisoned"))?;
            file.append(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }
}

impl Drop for EventWriter<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.flush() {
            eprintln!("Unable to write configured log file ({:?})", error.kind());
        }
    }
}

#[derive(Clone, Copy)]
struct ServerLogFormatter;
impl<S, N> FormatEvent<S, N> for ServerLogFormatter
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &tracing_fmt::FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let level_char = match *metadata.level() {
            Level::ERROR => 'E',
            Level::WARN => 'W',
            Level::INFO => 'I',
            Level::DEBUG => 'D',
            Level::TRACE => 'T',
        };

        let now = Local::now();
        let timestamp = format!(
            "{}{:02}{:02} {:02}:{:02}:{:02}.{:06}",
            now.year() % 10000,
            now.month(),
            now.day(),
            now.hour(),
            now.minute(),
            now.second(),
            now.timestamp_subsec_micros()
        );

        let thread_id = format!("{:?}", std::thread::current().id())
            .trim_start_matches("ThreadId(")
            .trim_end_matches(")")
            .parse::<u64>()
            .unwrap_or(0);
        let file = metadata.file().unwrap_or("unknown");
        let line = metadata.line().unwrap_or(0);

        write!(
            writer,
            "{}{} {} {}:{}] ",
            level_char, timestamp, thread_id, file, line
        )?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

pub(crate) fn init_role(settings: &LoggingSettings) -> Result<()> {
    let file = settings
        .file
        .as_ref()
        .map(|configured| {
            RotatingFile::open(configured).map_err(|error| {
                let mut diagnostic = configured.open_diagnostic.clone();
                diagnostic.kind = DiagnosticKind::UnreadableFile(error.kind());
                diagnostic
            })
        })
        .transpose()?;
    let console = settings.console.then(|| {
        tracing_fmt::layer()
            .with_ansi(io::stderr().is_terminal())
            .with_writer(io::stderr)
            .event_format(ServerLogFormatter)
    });
    let file = file.map(|writer| {
        tracing_fmt::layer()
            .with_ansi(false)
            .with_writer(FileMakeWriter(Arc::new(Mutex::new(writer))))
            .event_format(ServerLogFormatter)
    });
    let settings = settings.clone();
    Registry::default()
        .with(console)
        .with(file)
        .with(filter_fn(move |metadata| {
            settings.enabled(metadata.target(), metadata.level())
        }))
        .try_init()?;
    Ok(())
}

pub fn init() {
    let _ = init_role(&LoggingSettings {
        console: true,
        file: None,
        levels: BTreeMap::new(),
    });
}

pub use tracing::instrument;
pub use tracing::{debug, error, info, trace, warn};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logger_config_uses_the_longest_matching_name() {
        let settings = LoggingSettings {
            console: true,
            file: None,
            levels: BTreeMap::from([
                ("novarocks".into(), LogLevel::Error),
                ("novarocks.sql".into(), LogLevel::Debug),
            ]),
        };
        assert!(!settings.enabled("novarocks::fe", &Level::WARN));
        assert!(settings.enabled("novarocks::sql::parser", &Level::DEBUG));
        assert!(!settings.enabled("novarocks::sql_other", &Level::DEBUG));
        assert!(settings.enabled("other", &Level::INFO));
    }

    #[test]
    fn byte_retention_counts_the_active_log_and_only_owns_matching_archives() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("server.log");
        let sibling = path.with_file_name("server.log.archive.notes");
        fs::write(&sibling, "keep").unwrap();
        let mut file = RotatingFile {
            file: open_append(&path).unwrap(),
            path: path.clone(),
            active_bytes: 0,
            archived_bytes: 0,
            max_file_bytes: 10,
            max_total_bytes: 15,
        };
        file.append(b"first line").unwrap();
        file.append(b"next line!").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"next line!");
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
        assert!(sibling.exists());
    }
}
