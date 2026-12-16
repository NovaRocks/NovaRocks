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
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use crate::runtime::mem_tracker::MemTracker;

#[derive(Clone, Debug)]
struct CounterSnapshot {
    name: String,
    parent_name: String,
    unit: ProfileUnit,
    strategy: CounterStrategy,
    value: i64,
    min_value: Option<i64>,
    max_value: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct RuntimeProfile {
    inner: Arc<RuntimeProfileInner>,
}

pub type Profiler = RuntimeProfile;

/// Merges driver-level pipeline profiles into the fragment-level profile shape
/// consumed by report transports. This is execution-domain logic; protocol
/// adapters are responsible only for serializing the resulting profile.
pub fn merge_pipeline_profiles(profiler: &Profiler) -> Profiler {
    let merged = Profiler::new(profiler.name());
    merged.set_metadata(profiler.metadata());
    if let Some(identity) = profiler.compiled_operator() {
        merged.set_compiled_operator(identity);
    }
    merged.copy_all_info_strings_from(profiler);
    merged.copy_all_counters_from(profiler);

    for child in profiler.children() {
        let name = child.name();
        if !name.starts_with("Pipeline (id=") {
            merged.add_child(child);
            continue;
        }

        let grand_children = child.children();
        let has_driver_level = grand_children
            .first()
            .map(|c| c.name().starts_with("PipelineDriver (id="))
            .unwrap_or(false);
        if !has_driver_level {
            merged.add_child(child);
            continue;
        }

        if grand_children.is_empty() {
            continue;
        }

        let merged_driver = Profiler::merge_isomorphic_profiles(&grand_children);
        merged_driver.set_name(child.name());
        merged_driver.copy_all_info_strings_from(&child);
        merged_driver.copy_all_counters_from(&child);
        merged.add_child(merged_driver);
    }

    merged
}

pub const RUNTIME_FILTER_INPUT_ROWS: &str = "RuntimeFilterInputRows";
pub const RUNTIME_FILTER_OUTPUT_ROWS: &str = "RuntimeFilterOutputRows";
pub const SCAN_SOURCE_ROWS_READ: &str = "RowsRead";
pub const OPERATOR_PEAK_MEMORY_USAGE: &str = "OperatorPeakMemoryUsage";

/// The root profile of one fragment instance.
///
/// The root's name carries the fragment's own plan-node id, which is how every
/// reader keys a tree back to the fragment that produced it. Both role-side
/// fragment entrypoints build it here so that key has one spelling.
pub fn fragment_root_profiler(root_plan_node_id: i32) -> Profiler {
    let profiler = Profiler::new(format!(
        "execute_fragment (plan_node_id={root_plan_node_id})"
    ));
    profiler.set_metadata(i64::from(root_plan_node_id));
    profiler
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProfileUnit {
    Unit,
    CpuTicks,
    Bytes,
    TimeNs,
    TimeMs,
    TimeS,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CounterAggregateType {
    Sum,
    Max,
    Avg,
    SumAvg,
    AvgSum,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CounterMergeType {
    MergeAll,
    SkipAll,
    SkipFirstMerge,
    SkipSecondMerge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CounterMinMaxType {
    MinMaxAll,
    SkipAll,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CounterStrategy {
    aggregate_type: CounterAggregateType,
    merge_type: CounterMergeType,
    display_threshold: i64,
    min_max_type: Option<CounterMinMaxType>,
}

impl CounterStrategy {
    pub fn new(aggregate_type: CounterAggregateType) -> Self {
        Self {
            aggregate_type,
            merge_type: CounterMergeType::MergeAll,
            display_threshold: 0,
            min_max_type: Some(CounterMinMaxType::MinMaxAll),
        }
    }

    pub fn custom(
        aggregate_type: CounterAggregateType,
        merge_type: CounterMergeType,
        display_threshold: i64,
        min_max_type: Option<CounterMinMaxType>,
    ) -> Self {
        Self {
            aggregate_type,
            merge_type,
            display_threshold,
            min_max_type,
        }
    }

    pub fn aggregate_type(self) -> CounterAggregateType {
        self.aggregate_type
    }

    pub fn merge_type(self) -> CounterMergeType {
        self.merge_type
    }

    pub fn display_threshold(self) -> i64 {
        self.display_threshold
    }

    pub fn min_max_type(self) -> Option<CounterMinMaxType> {
        self.min_max_type
    }
}

pub fn default_counter_strategy(unit: ProfileUnit) -> CounterStrategy {
    let aggregate_type = match unit {
        ProfileUnit::CpuTicks | ProfileUnit::TimeNs | ProfileUnit::TimeMs | ProfileUnit::TimeS => {
            CounterAggregateType::Avg
        }
        ProfileUnit::Unit | ProfileUnit::Bytes | ProfileUnit::None => CounterAggregateType::Sum,
    };
    CounterStrategy::new(aggregate_type)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeProfileTree {
    pub root: ProfileNode,
}

/// Physical diagnostic sources for one runtime factory, separate from routing.
/// Several runtime factories may reference the same physical owner. This is
/// not a copy of a local operator identity or its cost-ownership record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledOperatorProfile {
    pub sources: Box<[novarocks_local_program::DiagnosticSourceNodeId]>,
    pub label: String,
}

impl CompiledOperatorProfile {
    pub fn single_plan_node_id(&self) -> Option<i32> {
        match self.sources.as_ref() {
            [source] => i32::try_from(source.get()).ok(),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileNode {
    pub name: String,
    pub compiled_operator: Option<Arc<CompiledOperatorProfile>>,
    pub node_id: i32,
    pub counters: Vec<ProfileCounter>,
    pub info_strings: BTreeMap<String, String>,
    pub children: Vec<ProfileNode>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileCounter {
    pub name: String,
    pub parent_name: String,
    pub unit: ProfileUnit,
    pub strategy: CounterStrategy,
    pub value: i64,
    pub min_value: Option<i64>,
    pub max_value: Option<i64>,
}

#[derive(Debug)]
struct RuntimeProfileInner {
    compiled_operator: Mutex<Option<Arc<CompiledOperatorProfile>>>,
    name: RwLock<String>,
    metadata: AtomicI64,
    counters: Mutex<HashMap<String, CounterEntry>>,
    info_strings: Mutex<BTreeMap<String, String>>,
    children: Mutex<Vec<RuntimeProfile>>,
    child_map: Mutex<HashMap<String, RuntimeProfile>>,
}

const ROOT_COUNTER: &str = "";

#[derive(Clone, Debug)]
struct CounterEntry {
    counter: CounterRef,
    parent_name: String,
}

impl RuntimeProfile {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(RuntimeProfileInner {
                compiled_operator: Mutex::new(None),
                name: RwLock::new(name.into()),
                metadata: AtomicI64::new(0),
                counters: Mutex::new(HashMap::new()),
                info_strings: Mutex::new(BTreeMap::new()),
                children: Mutex::new(Vec::new()),
                child_map: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn name(&self) -> String {
        self.inner
            .name
            .read()
            .map(|s| s.clone())
            .unwrap_or_else(|e| e.into_inner().clone())
    }

    pub fn set_name(&self, name: impl Into<String>) {
        let mut guard = self.inner.name.write().unwrap_or_else(|e| e.into_inner());
        *guard = name.into();
    }

    pub fn metadata(&self) -> i64 {
        self.inner.metadata.load(Ordering::Relaxed)
    }

    pub fn set_metadata(&self, md: i64) {
        self.inner.metadata.store(md, Ordering::Relaxed);
    }

    pub fn compiled_operator(&self) -> Option<Arc<CompiledOperatorProfile>> {
        self.inner
            .compiled_operator
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_compiled_operator(&self, identity: Arc<CompiledOperatorProfile>) {
        self.set_metadata(i64::from(identity.single_plan_node_id().unwrap_or(-1)));
        *self
            .inner
            .compiled_operator
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(identity);
    }

    pub fn get_child(&self, name: &str) -> Option<RuntimeProfile> {
        self.inner
            .child_map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned()
    }

    pub fn children(&self) -> Vec<RuntimeProfile> {
        self.inner
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn add_child(&self, child: RuntimeProfile) {
        let child_name = child.name();
        {
            let mut map = self
                .inner
                .child_map
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if map.contains_key(&child_name) {
                return;
            }
            map.insert(child_name.clone(), child.clone());
        }
        let mut children = self
            .inner
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        children.push(child);
    }

    pub fn child(&self, name: impl Into<String>) -> RuntimeProfile {
        let name = name.into();
        if let Some(existing) = self
            .inner
            .child_map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&name)
            .cloned()
        {
            return existing;
        }
        let child = RuntimeProfile::new(name);
        self.add_child(child.clone());
        child
    }

    pub fn add_info_string(&self, key: impl Into<String>, value: impl Into<String>) {
        let mut guard = self
            .inner
            .info_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.insert(key.into(), value.into());
    }

    pub fn get_info_string(&self, key: &str) -> Option<String> {
        self.inner
            .info_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    pub fn copy_all_info_strings_from(&self, other: &RuntimeProfile) {
        let snapshot = other
            .inner
            .info_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut guard = self
            .inner
            .info_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (k, v) in snapshot {
            guard.insert(k, v);
        }
    }

    pub fn copy_all_counters_from(&self, other: &RuntimeProfile) {
        let snapshots = other.counter_snapshots();
        for s in snapshots {
            let c = self.add_counter_with_parent_and_strategy(
                s.name,
                s.unit,
                s.strategy,
                s.parent_name,
            );
            c.set(s.value);
            if let Some(min) = s.min_value {
                c.set_min(min);
            }
            if let Some(max) = s.max_value {
                c.set_max(max);
            }
        }
    }

    pub fn add_counter(&self, name: impl Into<String>, unit: ProfileUnit) -> CounterRef {
        let name = name.into();
        let strategy = if unit == ProfileUnit::Bytes && name == OPERATOR_PEAK_MEMORY_USAGE {
            CounterStrategy::new(CounterAggregateType::Max)
        } else {
            default_counter_strategy(unit)
        };
        self.add_counter_with_parent_and_strategy(name, unit, strategy, ROOT_COUNTER)
    }

    pub fn add_unit_counter(&self, name: impl Into<String>) -> CounterRef {
        self.add_counter(name, ProfileUnit::Unit)
    }

    pub fn add_bytes_counter(&self, name: impl Into<String>) -> CounterRef {
        self.add_counter(name, ProfileUnit::Bytes)
    }

    pub fn add_child_counter(
        &self,
        name: impl Into<String>,
        unit: ProfileUnit,
        parent_name: impl Into<String>,
    ) -> CounterRef {
        self.add_counter_with_parent_and_strategy(
            name,
            unit,
            default_counter_strategy(unit),
            parent_name,
        )
    }

    pub fn add_counter_with_strategy(
        &self,
        name: impl Into<String>,
        unit: ProfileUnit,
        strategy: CounterStrategy,
    ) -> CounterRef {
        self.add_counter_with_parent_and_strategy(name, unit, strategy, ROOT_COUNTER)
    }

    pub fn add_counter_with_parent_and_strategy(
        &self,
        name: impl Into<String>,
        unit: ProfileUnit,
        strategy: CounterStrategy,
        parent_name: impl Into<String>,
    ) -> CounterRef {
        let name = name.into();
        let parent_name = parent_name.into();
        let mut guard = self
            .inner
            .counters
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.get(&name) {
            return Arc::clone(&entry.counter);
        }
        let counter = Arc::new(Counter::new(name.clone(), unit, strategy));
        guard.insert(
            name,
            CounterEntry {
                counter: Arc::clone(&counter),
                parent_name,
            },
        );
        counter
    }

    pub fn counter_add(&self, name: &str, unit: ProfileUnit, delta: i64) {
        let c = self.add_counter(name.to_string(), unit);
        c.add(delta);
    }

    pub fn counter_add_unit(&self, name: &str, delta: i64) {
        self.counter_add(name, ProfileUnit::Unit, delta);
    }

    pub fn counter_add_bytes(&self, name: &str, delta: i64) {
        self.counter_add(name, ProfileUnit::Bytes, delta);
    }

    pub fn counter_add_with_parent(
        &self,
        name: &str,
        unit: ProfileUnit,
        delta: i64,
        parent_name: &str,
    ) {
        let c = self.add_child_counter(name.to_string(), unit, parent_name.to_string());
        c.add(delta);
    }

    pub fn counter_set(&self, name: &str, unit: ProfileUnit, value: i64) {
        let c = self.add_counter(name.to_string(), unit);
        c.set(value);
    }

    pub fn counter_set_unit(&self, name: &str, value: i64) {
        self.counter_set(name, ProfileUnit::Unit, value);
    }

    pub fn counter_set_bytes(&self, name: &str, value: i64) {
        self.counter_set(name, ProfileUnit::Bytes, value);
    }

    pub fn counter_value(&self, name: &str) -> Option<i64> {
        self.counter_snapshot(name).map(|snapshot| snapshot.value)
    }

    pub fn counter_value_min_max(&self, name: &str) -> Option<(i64, i64, i64)> {
        self.counter_snapshot(name).map(|snapshot| {
            let value = snapshot.value;
            (
                value,
                snapshot.min_value.unwrap_or(value),
                snapshot.max_value.unwrap_or(value),
            )
        })
    }

    pub fn add_timer(&self, name: impl Into<String>) -> CounterRef {
        self.add_counter(name, ProfileUnit::TimeNs)
    }

    pub fn add_child_timer(
        &self,
        name: impl Into<String>,
        parent_name: impl Into<String>,
    ) -> CounterRef {
        self.add_child_counter(name, ProfileUnit::TimeNs, parent_name)
    }

    pub fn scoped_timer(&self, name: impl Into<String>) -> ScopedTimer {
        let counter = self.add_timer(name);
        ScopedTimer::new(counter)
    }

    pub fn to_tree(&self) -> RuntimeProfileTree {
        RuntimeProfileTree {
            root: self.to_node(),
        }
    }

    pub fn merge_isomorphic_profiles(profiles: &[RuntimeProfile]) -> RuntimeProfile {
        let first = profiles
            .first()
            .expect("merge_isomorphic_profiles requires non-empty input");

        let merged = RuntimeProfile::new(first.name());
        merged.set_metadata(first.metadata());
        if let Some(identity) = first.compiled_operator() {
            merged.set_compiled_operator(identity);
        }
        merged.copy_all_info_strings_from(first);

        let all_counter_names: BTreeSet<String> = profiles
            .iter()
            .flat_map(|p| {
                p.inner
                    .counters
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect();

        for name in all_counter_names {
            let snapshots: Vec<CounterSnapshot> = profiles
                .iter()
                .filter_map(|p| p.counter_snapshot(&name))
                .collect();
            if snapshots.is_empty() {
                continue;
            }
            let unit = snapshots[0].unit;
            let strategy = snapshots[0].strategy;
            let parent_name = snapshots[0].parent_name.clone();
            let values: Vec<i64> = snapshots.iter().map(|s| s.value).collect();
            let (merged_value, min_value, max_value) = merge_counter_values(&strategy, &values);

            let c = merged.add_counter_with_parent_and_strategy(name, unit, strategy, parent_name);
            c.set(merged_value);
            c.set_min(min_value);
            c.set_max(max_value);
        }

        let children = first.children();
        for child in children {
            let child_name = child.name();
            let mut child_profiles = Vec::with_capacity(profiles.len());
            for p in profiles {
                if let Some(c) = p.get_child(&child_name) {
                    child_profiles.push(c);
                }
            }
            if child_profiles.len() != profiles.len() {
                continue;
            }
            let merged_child = RuntimeProfile::merge_isomorphic_profiles(&child_profiles);
            merged.add_child(merged_child);
        }

        merged
    }

    fn to_node(&self) -> ProfileNode {
        let info_strings = self
            .inner
            .info_strings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut counter_snapshots = self.counter_snapshots();
        counter_snapshots.sort_by(|left, right| {
            left.parent_name
                .cmp(&right.parent_name)
                .then_with(|| left.name.cmp(&right.name))
        });
        let counters = counter_snapshots
            .into_iter()
            .map(counter_snapshot_to)
            .collect();
        let children = self
            .children()
            .into_iter()
            .map(|child| child.to_node())
            .collect();

        ProfileNode {
            name: self.name(),
            compiled_operator: self.compiled_operator(),
            node_id: metadata_to_proto_node_id(self.metadata()),
            counters,
            info_strings,
            children,
        }
    }

    fn counter_snapshot(&self, name: &str) -> Option<CounterSnapshot> {
        let guard = self
            .inner
            .counters
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.get(name)?;
        let c = &entry.counter;
        let min_value = *c.min_value.lock().unwrap_or_else(|e| e.into_inner());
        let max_value = *c.max_value.lock().unwrap_or_else(|e| e.into_inner());
        Some(CounterSnapshot {
            name: c.name.clone(),
            parent_name: entry.parent_name.clone(),
            unit: c.unit,
            strategy: c.strategy,
            value: c.value(),
            min_value,
            max_value,
        })
    }

    fn counter_snapshots(&self) -> Vec<CounterSnapshot> {
        let guard = self
            .inner
            .counters
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .values()
            .map(|entry| {
                let c = &entry.counter;
                let min_value = *c.min_value.lock().unwrap_or_else(|e| e.into_inner());
                let max_value = *c.max_value.lock().unwrap_or_else(|e| e.into_inner());
                CounterSnapshot {
                    name: c.name.clone(),
                    parent_name: entry.parent_name.clone(),
                    unit: c.unit,
                    strategy: c.strategy,
                    value: c.value(),
                    min_value,
                    max_value,
                }
            })
            .collect()
    }
}

fn metadata_to_proto_node_id(metadata: i64) -> i32 {
    match i32::try_from(metadata) {
        Ok(value) => value,
        Err(_) if metadata.is_negative() => i32::MIN,
        Err(_) => i32::MAX,
    }
}

fn counter_snapshot_to(snapshot: CounterSnapshot) -> ProfileCounter {
    ProfileCounter {
        name: snapshot.name,
        parent_name: snapshot.parent_name,
        unit: snapshot.unit,
        strategy: snapshot.strategy,
        value: snapshot.value,
        min_value: snapshot.min_value,
        max_value: snapshot.max_value,
    }
}

pub type CounterRef = Arc<Counter>;

#[derive(Debug)]
pub struct Counter {
    name: String,
    unit: ProfileUnit,
    strategy: CounterStrategy,
    value: AtomicI64,
    min_value: Mutex<Option<i64>>,
    max_value: Mutex<Option<i64>>,
}

impl Counter {
    pub fn new(name: impl Into<String>, unit: ProfileUnit, strategy: CounterStrategy) -> Self {
        Self {
            name: name.into(),
            unit,
            strategy,
            value: AtomicI64::new(0),
            min_value: Mutex::new(None),
            max_value: Mutex::new(None),
        }
    }

    pub fn add(&self, delta: i64) {
        self.value.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn set(&self, value: i64) {
        self.value.store(value, Ordering::Relaxed);
    }

    pub fn value(&self) -> i64 {
        self.value.load(Ordering::Relaxed)
    }

    pub fn set_min(&self, min: i64) {
        let mut guard = self.min_value.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(min);
    }

    pub fn set_max(&self, max: i64) {
        let mut guard = self.max_value.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(max);
    }
}

pub struct ScopedTimer {
    counter: CounterRef,
    start: Instant,
}

impl ScopedTimer {
    pub fn new(counter: CounterRef) -> Self {
        Self {
            counter,
            start: Instant::now(),
        }
    }
}

impl Drop for ScopedTimer {
    fn drop(&mut self) {
        let elapsed_ns = self.start.elapsed().as_nanos();
        let elapsed_ns = i64::try_from(elapsed_ns).unwrap_or(i64::MAX);
        self.counter.add(elapsed_ns);
    }
}

#[derive(Clone, Debug)]
pub struct OperatorProfiles {
    pub operator: RuntimeProfile,
    pub common: RuntimeProfile,
    pub unique: RuntimeProfile,
}

impl OperatorProfiles {
    pub(crate) fn input_encoding_counters(&self) -> [CounterRef; 7] {
        [
            "DictInputRows",
            "DictInputColumns",
            "DictKeptRows",
            "DictKeptColumns",
            "DictHydratedRows",
            "DictHydratedColumns",
            "DictUnsupportedColumns",
        ]
        .map(|name| self.unique.add_counter(name, ProfileUnit::Unit))
    }
    pub fn new(operator: RuntimeProfile) -> Self {
        let common = operator.child("CommonMetrics");
        let unique = operator.child("UniqueMetrics");
        let profiles = Self {
            operator,
            common,
            unique,
        };
        let _ = profiles.input_encoding_counters();
        profiles
    }
}

/// The profile node the memory hierarchy hangs under.
///
/// Named once and shared, because a reader of a profile tree has to be able to
/// tell this subtree apart: tracker labels intentionally mirror operator names,
/// so anything that walks the tree looking for operators must stop here.
pub const MEM_TRACKER_PROFILE_NODE: &str = "MemTracker";

pub fn attach_mem_tracker_tree(profile: &RuntimeProfile, root: &Arc<MemTracker>) {
    let mem_root = profile.child(MEM_TRACKER_PROFILE_NODE);
    fill_mem_tracker_profile(&mem_root, root);
}

fn fill_mem_tracker_profile(profile: &RuntimeProfile, tracker: &Arc<MemTracker>) {
    profile.add_info_string("Label", tracker.label());
    let common = profile.child("CommonMetrics");
    common.counter_set("CurrentMemoryBytes", ProfileUnit::Bytes, tracker.current());
    common.counter_set("PeakMemoryBytes", ProfileUnit::Bytes, tracker.peak());
    common.counter_set(
        "AllocatedMemoryBytes",
        ProfileUnit::Bytes,
        tracker.allocated(),
    );
    common.counter_set(
        "DeallocatedMemoryBytes",
        ProfileUnit::Bytes,
        tracker.deallocated(),
    );
    let _ = profile.child("UniqueMetrics");
    for child in tracker.children() {
        let child_profile = profile.child(child.label().to_string());
        fill_mem_tracker_profile(&child_profile, &child);
    }
}

pub fn clamp_u128_to_i64(value: u128) -> i64 {
    if value > i64::MAX as u128 {
        i64::MAX
    } else {
        value as i64
    }
}

fn merge_counter_values(strategy: &CounterStrategy, values: &[i64]) -> (i64, i64, i64) {
    let min_value = values.iter().copied().min().unwrap_or(0);
    let max_value = values.iter().copied().max().unwrap_or(0);
    let n = i64::try_from(values.len()).unwrap_or(i64::MAX);
    let sum = values
        .iter()
        .copied()
        .fold(0i64, |acc, v| acc.saturating_add(v));
    let avg = if n <= 0 { 0 } else { sum / n };
    let value = match strategy.aggregate_type() {
        CounterAggregateType::Sum => sum,
        CounterAggregateType::Max => max_value,
        CounterAggregateType::Avg => avg,
        CounterAggregateType::SumAvg => sum,
        CounterAggregateType::AvgSum => avg,
    };
    (value, min_value, max_value)
}

#[cfg(test)]
mod tests {
    use super::{
        CounterAggregateType, CounterMergeType, CounterMinMaxType, CounterStrategy, ProfileUnit,
        ROOT_COUNTER, RuntimeProfile, default_counter_strategy,
    };

    #[test]
    fn operator_peak_preserves_the_largest_instance_across_nested_merges() {
        let sample = |bytes| {
            let node = RuntimeProfile::new("CommonMetrics");
            node.counter_set_bytes(super::OPERATOR_PEAK_MEMORY_USAGE, bytes);
            node.counter_set_bytes("OperatorAllocatedMemoryUsage", bytes);
            node
        };
        let pair = RuntimeProfile::merge_isomorphic_profiles(&[sample(64), sample(32)]);
        let merged = RuntimeProfile::merge_isomorphic_profiles(&[pair, sample(48)]);
        assert_eq!(
            merged.counter_value(super::OPERATOR_PEAK_MEMORY_USAGE),
            Some(64)
        );
        assert_eq!(
            merged.counter_value("OperatorAllocatedMemoryUsage"),
            Some(144)
        );
    }

    #[test]
    fn counter_strategy_defaults_match_existing_merge_behavior() {
        let cases = [
            (ProfileUnit::Unit, CounterAggregateType::Sum),
            (ProfileUnit::CpuTicks, CounterAggregateType::Avg),
            (ProfileUnit::Bytes, CounterAggregateType::Sum),
            (ProfileUnit::TimeNs, CounterAggregateType::Avg),
            (ProfileUnit::TimeMs, CounterAggregateType::Avg),
            (ProfileUnit::TimeS, CounterAggregateType::Avg),
            (ProfileUnit::None, CounterAggregateType::Sum),
        ];
        for (unit, aggregate_type) in cases {
            let strategy = default_counter_strategy(unit);
            assert_eq!(
                strategy.aggregate_type(),
                aggregate_type,
                "aggregate strategy for {unit:?} must match existing merge behavior"
            );
            assert_eq!(strategy.merge_type(), CounterMergeType::MergeAll);
            assert_eq!(strategy.display_threshold(), 0);
            assert_eq!(strategy.min_max_type(), Some(CounterMinMaxType::MinMaxAll));
        }
    }

    #[test]
    fn runtime_profile_counters_use_units() {
        let profile = RuntimeProfile::new("profile");
        profile.counter_set("RowsRead", ProfileUnit::Unit, 7);
        profile.counter_set("ScanTime", ProfileUnit::TimeNs, 11);

        let rows = profile
            .counter_snapshot("RowsRead")
            .expect("RowsRead counter");
        let scan = profile
            .counter_snapshot("ScanTime")
            .expect("ScanTime counter");

        assert_eq!(rows.unit, ProfileUnit::Unit);
        assert_eq!(scan.unit, ProfileUnit::TimeNs);
        assert_eq!(rows.strategy.aggregate_type(), CounterAggregateType::Sum);
        assert_eq!(scan.strategy.aggregate_type(), CounterAggregateType::Avg);
    }

    #[test]
    fn runtime_profile_builds_tree_with_recursive_children() {
        let profile = RuntimeProfile::new("Root");
        profile.set_metadata(10);
        profile.counter_set("RowsRead", ProfileUnit::Unit, 3);
        let child = profile.child("Child");
        child.set_metadata(20);
        child.counter_set("ScanTime", ProfileUnit::TimeNs, 5);

        let tree = profile.to_tree();

        assert_eq!(tree.root.name, "Root");
        assert_eq!(tree.root.node_id, 10);
        assert_eq!(tree.root.counters[0].unit, ProfileUnit::Unit);
        assert_eq!(tree.root.children.len(), 1);
        assert_eq!(tree.root.children[0].name, "Child");
        assert_eq!(tree.root.children[0].node_id, 20);
        assert_eq!(tree.root.children[0].counters[0].unit, ProfileUnit::TimeNs);
    }

    #[test]
    fn tree_preserves_counter_strategy_fields() {
        let profile = RuntimeProfile::new("strategy-profile");
        let counter = profile.add_counter_with_strategy(
            "CustomCounter",
            ProfileUnit::TimeMs,
            CounterStrategy::custom(
                CounterAggregateType::SumAvg,
                CounterMergeType::SkipFirstMerge,
                42,
                Some(CounterMinMaxType::SkipAll),
            ),
        );
        counter.set(99);
        counter.set_min(7);
        counter.set_max(123);

        let tree = profile.to_tree();
        let profile_counter = tree
            .root
            .counters
            .iter()
            .find(|counter| counter.name == "CustomCounter")
            .expect("custom counter");

        assert_eq!(profile_counter.unit, ProfileUnit::TimeMs);
        assert_eq!(profile_counter.value, 99);
        assert_eq!(profile_counter.min_value, Some(7));
        assert_eq!(profile_counter.max_value, Some(123));
        assert_eq!(
            profile_counter.strategy.aggregate_type(),
            CounterAggregateType::SumAvg
        );
        assert_eq!(
            profile_counter.strategy.merge_type(),
            CounterMergeType::SkipFirstMerge
        );
        assert_eq!(profile_counter.strategy.display_threshold(), 42);
        assert_eq!(
            profile_counter.strategy.min_max_type(),
            Some(CounterMinMaxType::SkipAll)
        );
    }

    #[test]
    fn tree_keeps_child_counter_hierarchy() {
        let profile = RuntimeProfile::new("test");
        profile.counter_add("IOTaskExecTime", ProfileUnit::TimeNs, 10);
        profile.counter_add_with_parent("ColumnReadTime", ProfileUnit::TimeNs, 5, "IOTaskExecTime");
        let _ = profile.add_child_counter("InputStream", ProfileUnit::None, "IOTaskExecTime");
        profile.counter_add_with_parent("AppIOTime", ProfileUnit::TimeNs, 3, "InputStream");

        let tree = profile.to_tree();
        let parent_name = |name: &str| {
            tree.root
                .counters
                .iter()
                .find(|counter| counter.name == name)
                .map(|counter| counter.parent_name.as_str())
        };

        assert_eq!(parent_name("IOTaskExecTime"), Some(ROOT_COUNTER));
        assert_eq!(parent_name("ColumnReadTime"), Some("IOTaskExecTime"));
        assert_eq!(parent_name("InputStream"), Some("IOTaskExecTime"));
        assert_eq!(parent_name("AppIOTime"), Some("InputStream"));
    }

    #[test]
    fn merge_isomorphic_profiles_keeps_counter_parent() {
        let p1 = RuntimeProfile::new("p");
        p1.counter_add("IOTaskExecTime", ProfileUnit::TimeNs, 10);
        p1.counter_add_with_parent("OpenFile", ProfileUnit::TimeNs, 4, "IOTaskExecTime");

        let p2 = RuntimeProfile::new("p");
        p2.counter_add("IOTaskExecTime", ProfileUnit::TimeNs, 12);
        p2.counter_add_with_parent("OpenFile", ProfileUnit::TimeNs, 5, "IOTaskExecTime");

        let merged = RuntimeProfile::merge_isomorphic_profiles(&[p1, p2]);
        let tree = merged.to_tree();
        let open_file = tree
            .root
            .counters
            .iter()
            .find(|counter| counter.name == "OpenFile")
            .expect("OpenFile counter");
        assert_eq!(open_file.parent_name, "IOTaskExecTime");
    }
}
