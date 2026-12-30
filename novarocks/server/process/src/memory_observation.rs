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

//! The shipping process's allocation observer (MEM-1 allocation observation).
//!
//! Installs [`AttributingAllocator`] as this process's `#[global_allocator]` and
//! states, once at startup, what that observation covers and what it
//! structurally cannot see.
//!
//! # Why the shipping binary installs the wrapper
//!
//! The observation tier is worth nothing in a test that opts into it. Hard
//! governance knows only what an owner declared, so a real deployment can be
//! honest about every account it keeps and still be over its bound; the only
//! number that closes that gap is the bytes the process actually asked the
//! allocator for, and that number exists only if the wrapper is the process
//! allocator of the binary operators run. Declaring it here — in the server
//! *library*, not in `main` — is also what lets it observe allocations made
//! before `main` is entered, because a `#[global_allocator]` static is
//! resolved at link time rather than installed by code.
//!
//! # What a reading here is, and is not
//!
//! It measures inner requested layouts. Tagged requests include an eight-byte
//! source token, or a 24-byte footer for ordinary growth shared by two delivery
//! groups. The original publisher separately checks Work commitment from the
//! prepared groups. Small ambient allocations stay process-visible without a
//! query source.
//!
//! Counts and lane facts are independently sampled requested bytes, not physical
//! memory or a settlement proof. The unreachable sources remain typed data in
//! [`CoverageDescriptor::blind_spots`] and are never folded into lane facts.
//!
//! # Startup line, and wave 2
//!
//! [`log_installed`] emits exactly one line, whose field names are frozen:
//! `live_bytes`, `allocations`, `covers`, `blind_spots`; frozen attribution
//! threshold, token, batch and record-capacity fields are appended. It is a statement of
//! coverage at a moment when nothing interesting has been allocated yet, not a
//! measurement — its value is that an operator reading the log knows which
//! sources the process can account for before any query runs.
//!
//! Wave-2 pressure sampling reuses [`snapshot`]: it is allocation-free and
//! lock-free, so a sampler owns its own cadence and its own observed maximum.
//! No peak is kept here, because a peak would need one contended cache line
//! for every allocation in the process.
//!
//! # Which allocator serves the memory
//!
//! jemalloc, behind the `jemalloc` Cargo feature that is on by default. It is
//! the only supported production allocator: its internal statistics are the
//! process's second physical reading, and later governance builds on its size
//! classes. A Rust global allocator is fixed at link time, so the choice is a
//! build choice and never a runtime switch. Building without the feature keeps
//! the system allocator for same-revision baselines and for tools that need
//! it; such a build is not a supported deployment, and it says so through
//! [`process_allocator`] and [`log_allocator_configuration`].
//!
//! jemalloc's defaults are compiled in, background purge threads only on
//! Linux: jemalloc is built without them on macOS, where asking for them makes
//! its initialisation fail. Linux links the ordinary C allocation symbols,
//! so jemalloc reads `MALLOC_CONF` there. Prefixed targets such as macOS use
//! `_RJEM_MALLOC_CONF`. Direct C allocations on the same heap appear in
//! jemalloc statistics but bypass Rust query attribution.

use novarocks_memory::observe::{
    AllocatorInternalsReading, AllocatorSample, AllocatorSnapshot, AllocatorUnavailable,
    CoverageDescriptor, PhysicalMemoryReading,
};
use novarocks_memory::pressure::PurgeError;
use std::time::SystemTime;

use crate::cgroup_memory;
use crate::memory_limit::{self, CgroupFinding};
use novarocks_memory::attribution::readout::AttributionSnapshot;
use novarocks_memory::attribution::{
    ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES, AttributingAllocator,
};
use novarocks_memory::lane::{MAX_RECORDS, SLOT_QUANTUM_BYTES, global_store};

/// This process's allocator: jemalloc, counted.
///
/// jemalloc serves memory; the wrapper records request counters and source
/// facts with the same frozen format used by the System baseline build.
// Design: ADR-0148 (docs/adr/ADR-0148-process-memory-capacity-authority.md)
// Design: ADR-0163 (docs/adr/ADR-0163-jemalloc-process-allocator-and-cgroup-memory-bound.md)
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: AttributingAllocator<tikv_jemallocator::Jemalloc> =
    AttributingAllocator::new(tikv_jemallocator::Jemalloc);

/// This process's allocator in a build without the `jemalloc` feature: the
/// system allocator, counted.
#[cfg(not(feature = "jemalloc"))]
#[global_allocator]
static GLOBAL: AttributingAllocator<std::alloc::System> =
    AttributingAllocator::new(std::alloc::System);

/// The allocator that actually serves this process's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessAllocator {
    /// jemalloc: the only supported production allocator.
    Jemalloc,
    /// The platform allocator of a build without the `jemalloc` feature, kept
    /// for same-revision baselines and for tools that need it.
    System,
}

impl ProcessAllocator {
    /// Returns the stable label used in logs and metrics.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Jemalloc => "jemalloc",
            Self::System => "system",
        }
    }
}

/// Returns the allocator this build installed.
pub const fn process_allocator() -> ProcessAllocator {
    if cfg!(feature = "jemalloc") {
        ProcessAllocator::Jemalloc
    } else {
        ProcessAllocator::System
    }
}

/// The jemalloc configuration that took effect in this process.
///
/// Read back through `mallctl` rather than restated from the build, because
/// the allocator's startup environment can override the compiled defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JemallocConfiguration {
    /// The single startup key selected by the linked jemalloc prefix.
    pub malloc_conf_env: &'static str,
    pub statistics: bool,
    /// `opt.background_thread`. The process never changes it at run time, so
    /// the option is also the running state.
    pub background_thread: bool,
    /// `opt.dirty_decay_ms`; `-1` disables decay-based purging.
    pub dirty_decay_ms: i64,
    /// `opt.muzzy_decay_ms`; `-1` disables decay-based purging.
    pub muzzy_decay_ms: i64,
    /// `config.malloc_conf`: the defaults compiled into this binary.
    pub compiled_malloc_conf: &'static str,
}

/// Reads the jemalloc configuration that took effect.
///
/// `Ok(None)` means this build has no jemalloc. An error names the option
/// that could not be read; it is reported as such and never replaced by a
/// guessed default.
pub fn jemalloc_configuration() -> Result<Option<JemallocConfiguration>, String> {
    #[cfg(feature = "jemalloc")]
    {
        jemalloc::configuration().map(Some)
    }
    #[cfg(not(feature = "jemalloc"))]
    {
        Ok(None)
    }
}

#[cfg(feature = "jemalloc")]
mod jemalloc {
    use novarocks_memory::observe::JemallocStats;
    use tikv_jemalloc_ctl::{config, opt, raw, stats};

    use super::{AllocatorUnavailable, JemallocConfiguration, PurgeError};

    /// Reads jemalloc's statistics after refreshing them: jemalloc caches its
    /// statistics until the epoch advances.
    pub(super) fn internals() -> Result<JemallocStats, AllocatorUnavailable> {
        read_statistics(|| {})
    }
    pub(super) fn read_statistics(
        after_active: impl FnOnce(),
    ) -> Result<JemallocStats, AllocatorUnavailable> {
        fn bytes(value: Result<usize, impl std::fmt::Display>) -> Result<u64, String> {
            value
                .map(|bytes| bytes as u64)
                .map_err(|error| error.to_string())
        }
        let epoch = tikv_jemalloc_ctl::epoch::advance()
            .map_err(|error| AllocatorUnavailable::JemallocRefreshFailed(error.to_string()))?;
        Ok(JemallocStats {
            epoch,
            allocated_bytes: bytes(stats::allocated::read()),
            active_bytes: bytes(stats::active::read()),
            resident_bytes: {
                after_active();
                bytes(stats::resident::read())
            },
        })
    }

    pub(super) fn purge() -> Result<(), PurgeError> {
        use std::ptr::null_mut;
        // SAFETY: In jemalloc 5.3.1 MALLCTL_ARENAS_ALL is 4096. The
        // NUL-terminated purge command takes no input and returns no data,
        // so oldp, oldlenp and newp must be null and newlen must be zero.
        let status = unsafe {
            tikv_jemalloc_sys::mallctl(
                c"arena.4096.purge".as_ptr(),
                null_mut(),
                null_mut(),
                null_mut(),
                0,
            )
        };
        match status {
            0 => Ok(()),
            code => Err(PurgeError::Mallctl(code)),
        }
    }

    pub(super) fn configuration() -> Result<JemallocConfiguration, String> {
        let background_thread = opt::background_thread::read()
            .map_err(|error| format!("read opt.background_thread: {error}"))?;
        let dirty_decay_ms = read_decay(b"opt.dirty_decay_ms\0")?;
        let muzzy_decay_ms = read_decay(b"opt.muzzy_decay_ms\0")?;
        // tikv-jemalloc-ctl returns C strings with their terminating NUL.
        let compiled_malloc_conf = config::malloc_conf::read()
            .map_err(|error| format!("read config.malloc_conf: {error}"))?
            .trim_end_matches('\0');
        Ok(JemallocConfiguration {
            // SAFETY: config.stats has the jemalloc bool type.
            statistics: unsafe { raw::read::<bool>(b"config.stats\0") }
                .map_err(|error| format!("read config.stats: {error}"))?,
            malloc_conf_env: if cfg!(target_os = "linux") {
                "MALLOC_CONF"
            } else {
                "_RJEM_MALLOC_CONF"
            },
            background_thread,
            dirty_decay_ms,
            muzzy_decay_ms,
            compiled_malloc_conf,
        })
    }

    fn read_decay(name: &'static [u8]) -> Result<i64, String> {
        // SAFETY: jemalloc declares both decay options as `ssize_t`, and
        // `name` is one of those two NUL-terminated option names.
        let printable = || String::from_utf8_lossy(&name[..name.len() - 1]).into_owned();
        let value = unsafe { raw::read::<libc::ssize_t>(name) }
            .map_err(|error| format!("read {}: {error}", printable()))?;
        i64::try_from(value).map_err(|_| format!("read {}: {value} exceeds i64", printable()))
    }
}

/// Reads this process's current allocation counters.
///
/// Exposed as a function rather than by exposing `GLOBAL` so a caller cannot
/// reach the allocator itself and cannot mistake a shard for a thread. The
/// read is allocation-free and lock-free and never panics, so any diagnostic
/// or sampling path may call it at any time; the returned reading is
/// eventually consistent and is a lower bound under concurrency.
pub fn snapshot() -> AllocatorSnapshot {
    GLOBAL.snapshot()
}

/// Samples bounded lane facts beside the process bands. This may read the
/// hook-external drain queue lock; it is never called from allocator callbacks.
pub fn attribution_snapshot() -> AttributionSnapshot {
    AttributionSnapshot::sample(global_store(), GLOBAL.band_snapshot())
}

/// Returns what a [`snapshot`] of this process covers, and what it cannot see.
///
/// Constant data, not a measurement: the blind spots are a property of
/// wrapping the Rust global allocator, so every consumer states the same
/// coverage instead of paraphrasing it at each call site.
pub fn coverage() -> CoverageDescriptor {
    CoverageDescriptor::RUST_GLOBAL_ALLOCATOR
}

/// Samples what the operating system and the allocator report about this
/// process.
///
/// When a cgroup limit bounds the process the cgroup's anonymous memory is
/// read, otherwise the resident set. The allocator's statistics are read in a
/// jemalloc build and are unknown in any other. A source that cannot be read
/// stays unknown rather than zero. This reads files and allocator statistics,
/// so it belongs to scrape and sampling paths, never to an allocator callback.
pub fn sample_physical() -> PhysicalMemoryReading {
    let mut reading = sample_os();
    let allocator = sample_allocator();
    if let (Some(allocated_bytes), Some(active_bytes), Some(resident_bytes)) = (
        allocator.allocated_bytes(),
        allocator.active_bytes(),
        allocator.resident_bytes(),
    ) {
        reading.allocator_internals = Some(AllocatorInternalsReading {
            allocated_bytes,
            active_bytes,
            resident_bytes,
        });
    }
    reading
}

/// Worker metrics take only these live OS readings. Their allocator readings
/// come separately from the last published pressure cycle.
pub fn sample_os() -> PhysicalMemoryReading {
    let limited_cgroup = memory_limit::visible_memory().and_then(|visible| match &visible.cgroup {
        CgroupFinding::Limited { layout, .. } => Some(layout),
        _ => None,
    });
    let (cgroup_anonymous_bytes, process_resident_bytes) = match limited_cgroup {
        Some(layout) => (
            cgroup_memory::anonymous_bytes(layout, |path| std::fs::read_to_string(path)).ok(),
            None,
        ),
        None => (None, process_resident_bytes()),
    };
    PhysicalMemoryReading {
        cgroup_anonymous_bytes,
        process_resident_bytes,
        allocator_internals: None,
    }
}

#[cfg(all(test, feature = "jemalloc"))]
pub(crate) fn sample_with_interleaving(after_active: impl FnOnce()) -> AllocatorSample {
    AllocatorSample {
        stats: jemalloc::read_statistics(after_active),
        sampled_at: SystemTime::now(),
    }
}

/// Attempt a single refresh. Only the Worker sampling loop advances its
/// epoch, independently of metrics scrapes.
pub fn sample_allocator() -> AllocatorSample {
    #[cfg(feature = "jemalloc")]
    let stats = jemalloc::internals();
    #[cfg(not(feature = "jemalloc"))]
    let stats = Err(AllocatorUnavailable::SystemAllocator);
    AllocatorSample {
        sampled_at: SystemTime::now(),
        stats,
    }
}

/// Success acknowledges the command, with no claim about bytes released.
pub fn purge_all_arenas() -> Result<(), PurgeError> {
    #[cfg(feature = "jemalloc")]
    {
        jemalloc::purge()
    }
    #[cfg(not(feature = "jemalloc"))]
    {
        Err(PurgeError::SystemAllocator)
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn process_resident_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    // SAFETY: `sysconf` has no preconditions.
    let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    resident_bytes_from_statm(&statm, page_size)
}

/// `/proc/self/statm` lists sizes in pages; its second field is the resident
/// set.
#[cfg(any(target_os = "linux", test))]
fn resident_bytes_from_statm(statm: &str, page_size: u64) -> Option<u64> {
    statm
        .split_whitespace()
        .nth(1)?
        .parse::<u64>()
        .ok()?
        .checked_mul(page_size)
}

#[cfg(target_os = "macos")]
pub(crate) fn process_resident_bytes() -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::proc_taskinfo>::zeroed();
    let size = libc::c_int::try_from(std::mem::size_of::<libc::proc_taskinfo>()).ok()?;
    // SAFETY: the buffer is one `proc_taskinfo` of exactly `size` bytes, which
    // is what `PROC_PIDTASKINFO` writes for the calling process.
    let written = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if written != size {
        return None;
    }
    // SAFETY: `proc_pidinfo` filled the whole struct.
    Some(unsafe { info.assume_init() }.pti_resident_size)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn process_resident_bytes() -> Option<u64> {
    None
}

/// Emits the one startup line that records the observer is installed.
///
/// Called once from process initialisation, after logging is ready and before
/// any runtime is built, so the line is the earliest evidence in the log that
/// this process can account for its own allocations at all. The field names
/// are a contract with wave-2 consumers and must not be renamed.
pub fn log_installed() {
    let snapshot = snapshot();
    let coverage = coverage();
    let blind_spots = blind_spot_labels(coverage);
    tracing::info!(
        target: "novarocks::memory_observation",
        live_bytes = snapshot.live_bytes,
        allocations = snapshot.allocations,
        covers = coverage.covered_description(),
        blind_spots = %blind_spots,
        attribution_threshold_bytes = ATTRIBUTION_THRESHOLD_BYTES,
        token_bytes = ATTRIBUTION_TOKEN_BYTES,
        thread_delta_quantum_bytes = SLOT_QUANTUM_BYTES,
        lane_record_capacity = MAX_RECORDS,
        "process allocator observation installed"
    );
}

/// Emits the startup line that says which allocator serves this process and,
/// for jemalloc, the configuration that took effect.
///
/// A line of its own rather than extra fields on [`log_installed`], whose
/// original fields remain frozen. An unreadable jemalloc option is logged as a warning
/// with its reason, not filled in.
pub fn log_allocator_configuration() {
    let allocator = process_allocator().label();
    match jemalloc_configuration() {
        Ok(Some(configuration)) => tracing::info!(
            target: "novarocks::memory_observation",
            allocator,
            malloc_conf_env = configuration.malloc_conf_env,
            statistics = configuration.statistics,
            background_thread = configuration.background_thread,
            dirty_decay_ms = configuration.dirty_decay_ms,
            muzzy_decay_ms = configuration.muzzy_decay_ms,
            compiled_malloc_conf = configuration.compiled_malloc_conf,
            "process allocator configured"
        ),
        Ok(None) => tracing::info!(
            target: "novarocks::memory_observation",
            allocator,
            allocator_internals = "unknown",
            "process allocator configured"
        ),
        Err(error) => tracing::warn!(
            target: "novarocks::memory_observation",
            allocator,
            %error,
            "process allocator configuration unreadable"
        ),
    }
}

/// Joins a descriptor's blind-spot labels into one comma-separated field value.
///
/// The stable labels are used rather than the prose descriptions so the field
/// stays a token list a later consumer can split, and the whole set is
/// rendered rather than a count so the log names *which* sources are missing.
/// Building a `String` is fine here: this runs on the startup path, never
/// inside an allocator callback, where allocating would recurse.
fn blind_spot_labels(coverage: CoverageDescriptor) -> String {
    coverage
        .blind_spots()
        .iter()
        .map(|spot| spot.label())
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(all(test, target_os = "linux", feature = "jemalloc"))]
mod linux;

#[cfg(test)]
mod tests {
    use novarocks_memory::observe::BlindSpot;

    use super::*;

    #[test]
    fn the_installed_allocator_counts_this_process() {
        let before = snapshot();
        // A heap allocation the optimiser cannot remove, large enough that no
        // small-allocation shortcut can serve it without the allocator.
        let held = std::hint::black_box(vec![0u8; 1 << 20]);
        let after = snapshot();
        assert!(
            after.allocations > before.allocations,
            "installed wrapper counted no allocation: {before:?} then {after:?}"
        );
        assert!(
            after.allocated_total_bytes >= before.allocated_total_bytes + (1 << 20),
            "installed wrapper missed a 1 MiB request: {before:?} then {after:?}"
        );
        drop(held);
    }

    #[test]
    fn the_installed_allocator_preserves_tail_format_and_alignment() {
        use novarocks_memory::attribution::binding;
        use novarocks_memory::lane::{RecordRef, RecordStorePin, ResponsibilityClass};
        use std::alloc::{GlobalAlloc, Layout};
        let owner = RecordStorePin::global()
            .acquire(
                7,
                ResponsibilityClass::Service,
                novarocks_memory::lane::RecordRegion::Observation,
            )
            .unwrap();
        for align in [1, 8, 64, 4096] {
            for size in [511, 512, 513, 4096] {
                let layout = Layout::from_size_align(size, align).unwrap();
                let previous = unsafe { binding::install_ambient(owner.reference()) };
                let pointer = unsafe { GLOBAL.alloc_zeroed(layout) };
                unsafe { binding::restore_ambient(previous) };
                assert!(!pointer.is_null());
                assert_eq!(pointer.addr() % align, 0);
                assert!(
                    unsafe { std::slice::from_raw_parts(pointer, size) }
                        .iter()
                        .all(|b| *b == 0)
                );
                if size >= ATTRIBUTION_THRESHOLD_BYTES {
                    assert_eq!(
                        unsafe { RecordRef::read(pointer.add(size)) },
                        owner.reference()
                    );
                }
                unsafe { GLOBAL.dealloc(pointer, layout) };
                assert_eq!(
                    global_store()
                        .snapshot_ref(owner.reference())
                        .unwrap()
                        .tagged_bytes,
                    0
                );
            }
        }
    }

    #[test]
    fn the_installed_allocator_resize_keeps_source_and_handles_threshold_crossings() {
        use novarocks_memory::attribution::binding;
        use novarocks_memory::lane::{RecordRef, RecordStorePin, ResponsibilityClass};
        use std::alloc::{GlobalAlloc, Layout};
        let first = RecordStorePin::global()
            .acquire(
                7,
                ResponsibilityClass::Service,
                novarocks_memory::lane::RecordRegion::Observation,
            )
            .unwrap();
        let second = RecordStorePin::global()
            .acquire(
                8,
                ResponsibilityClass::Service,
                novarocks_memory::lane::RecordRegion::Observation,
            )
            .unwrap();
        let small = Layout::from_size_align(128, 8).unwrap();
        let pointer = unsafe { GLOBAL.alloc(small) };
        assert!(!pointer.is_null());
        let previous = unsafe { binding::install_ambient(first.reference()) };
        let pointer = unsafe { GLOBAL.realloc(pointer, small, 512) };
        unsafe { binding::restore_ambient(previous) };
        assert!(!pointer.is_null());
        let tagged = Layout::from_size_align(512, 8).unwrap();
        let previous = unsafe { binding::install_ambient(second.reference()) };
        let pointer = unsafe { GLOBAL.realloc(pointer, tagged, 4097) };
        unsafe { binding::restore_ambient(previous) };
        assert!(!pointer.is_null());
        assert_eq!(
            unsafe { RecordRef::read(pointer.add(4097)) },
            first.reference()
        );
        assert_eq!(
            global_store()
                .snapshot_ref(first.reference())
                .unwrap()
                .tagged_bytes,
            4105
        );
        assert_eq!(
            global_store()
                .snapshot_ref(second.reference())
                .unwrap()
                .tagged_bytes,
            0
        );
        let grown = Layout::from_size_align(4097, 8).unwrap();
        assert!(unsafe { GLOBAL.realloc(pointer, grown, isize::MAX as usize - 7) }.is_null());
        assert_eq!(
            unsafe { RecordRef::read(pointer.add(4097)) },
            first.reference()
        );
        assert_eq!(
            global_store()
                .snapshot_ref(first.reference())
                .unwrap()
                .tagged_bytes,
            4105
        );
        let pointer = unsafe { GLOBAL.realloc(pointer, grown, 128) };
        assert!(!pointer.is_null());
        assert_eq!(
            global_store()
                .snapshot_ref(first.reference())
                .unwrap()
                .tagged_bytes,
            0
        );
        unsafe { GLOBAL.dealloc(pointer, small) };
    }

    #[test]
    fn startup_preserves_frozen_fields_and_appends_the_attribution_format() {
        use std::io::Write;
        use std::sync::{Arc, Mutex};
        #[derive(Clone)]
        struct Recorder(Arc<Mutex<Vec<u8>>>);
        impl Write for Recorder {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let output = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Recorder(Arc::clone(&captured)))
            .finish();
        tracing::subscriber::with_default(subscriber, log_installed);
        let rendered = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        for field in [
            "live_bytes=",
            "allocations=",
            "covers=",
            "blind_spots=",
            "attribution_threshold_bytes=512",
            "token_bytes=8",
            "thread_delta_quantum_bytes=1048576",
            "lane_record_capacity=262144",
        ] {
            assert!(rendered.contains(field), "missing {field} in {rendered}");
        }
    }

    #[test]
    fn the_logged_blind_spots_name_every_source_the_reading_misses() {
        let rendered = blind_spot_labels(coverage());
        let labels: Vec<&str> = rendered.split(',').collect();
        assert_eq!(labels.len(), BlindSpot::ALL.len());
        for spot in BlindSpot::ALL {
            assert!(labels.contains(&spot.label()), "{rendered}");
        }
    }

    #[test]
    fn the_reported_allocator_is_the_one_this_build_installed() {
        let expected = if cfg!(feature = "jemalloc") {
            ProcessAllocator::Jemalloc
        } else {
            ProcessAllocator::System
        };
        assert_eq!(process_allocator(), expected);
    }

    #[cfg(feature = "jemalloc")]
    #[test]
    fn jemalloc_runs_background_threads_on_linux_only() {
        let configuration = jemalloc_configuration()
            .expect("jemalloc configuration is readable")
            .expect("a jemalloc build reports its configuration");
        #[cfg(target_os = "linux")]
        assert_eq!(configuration.malloc_conf_env, "MALLOC_CONF");
        #[cfg(target_os = "macos")]
        assert_eq!(configuration.malloc_conf_env, "_RJEM_MALLOC_CONF");
        assert_eq!(
            configuration.background_thread,
            cfg!(target_os = "linux"),
            "{configuration:?}"
        );
        assert_eq!(
            configuration
                .compiled_malloc_conf
                .contains("background_thread:true"),
            cfg!(target_os = "linux"),
            "{configuration:?}"
        );
        assert!(
            !configuration.compiled_malloc_conf.contains('\0'),
            "{configuration:?}"
        );
    }

    #[cfg(not(feature = "jemalloc"))]
    #[test]
    fn a_build_without_jemalloc_reports_no_jemalloc_configuration() {
        assert_eq!(jemalloc_configuration(), Ok(None));
    }

    #[cfg(feature = "jemalloc")]
    #[test]
    fn purge_all_arenas_allows_a_fresh_epoch_even_without_a_resident_drop() {
        let before = sample_allocator();
        let result = purge_all_arenas();
        let after = sample_allocator();
        eprintln!(
            "allocator={:?} before={before:?} purge={result:?} after={after:?}",
            process_allocator()
        );
        assert_eq!(result, Ok(()));
        for sample in [&before, &after] {
            assert!(sample.allocated_bytes().is_some());
            assert!(sample.active_bytes().is_some());
            assert!(sample.resident_bytes().is_some());
        }
        assert!(after.stats.unwrap().epoch > before.stats.unwrap().epoch);
        assert!(sample_os().allocator_internals.is_none());
    }

    #[cfg(not(feature = "jemalloc"))]
    #[test]
    fn system_allocator_has_no_physical_pressure_controls() {
        let sample = sample_allocator();
        assert_eq!(sample.stats, Err(AllocatorUnavailable::SystemAllocator));
        assert_eq!(sample.allocated_bytes(), None);
        assert_eq!(sample.active_bytes(), None);
        assert_eq!(sample.resident_bytes(), None);
        assert_eq!(purge_all_arenas(), Err(PurgeError::SystemAllocator));
    }

    #[test]
    fn a_physical_sample_reads_the_cgroup_or_the_resident_set() {
        let reading = sample_physical();
        assert!(
            reading.cgroup_anonymous_bytes.is_some() || reading.process_resident_bytes.is_some(),
            "{reading:?}"
        );
    }

    #[cfg(feature = "jemalloc")]
    #[test]
    fn a_jemalloc_build_samples_allocator_statistics() {
        let held = std::hint::black_box(vec![1u8; 8 << 20]);
        let internals = sample_physical()
            .allocator_internals
            .expect("jemalloc publishes statistics");
        assert!(internals.allocated_bytes >= 8 << 20, "{internals:?}");
        assert!(
            internals.active_bytes >= internals.allocated_bytes,
            "{internals:?}"
        );
        assert!(internals.resident_bytes > 0, "{internals:?}");
        drop(held);
    }

    #[cfg(not(feature = "jemalloc"))]
    #[test]
    fn a_build_without_jemalloc_reports_allocator_statistics_as_unknown() {
        let reading = sample_physical();
        assert_eq!(reading.allocator_internals, None);
        assert_eq!(reading.allocator_internals_line().measured_bytes(), None);
    }

    #[test]
    fn statm_resident_pages_become_bytes() {
        assert_eq!(
            resident_bytes_from_statm("2500 1200 300 10 0 800 0\n", 4096),
            Some(1200 * 4096)
        );
        assert_eq!(resident_bytes_from_statm("", 4096), None);
    }

    #[test]
    fn coverage_describes_the_rust_global_allocator() {
        assert_eq!(coverage(), CoverageDescriptor::RUST_GLOBAL_ALLOCATOR);
        assert!(
            coverage()
                .covered_description()
                .contains("global allocator"),
            "{}",
            coverage().covered_description()
        );
    }
}
