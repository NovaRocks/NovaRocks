// SPDX-License-Identifier: Apache-2.0
//! Only the role owns these references. A stopped Task leaves neither a
//! runnable request nor its action claim here.
use super::{Location, RpcFaultClaim};
use arrow::array::{LargeStringArray, RecordBatch, StringArray, StringViewArray};
use bytes::Bytes;
use novarocks_dev_controls::{
    memory::{PAGE_DOMAIN, PagePlan, PageWindow},
    scope::{ControlCancellation, SessionScope},
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// Count distinct materialized string bytes, including shared/sliced buffers
/// once. Inline view data is not independent wide payload.
pub(super) fn payload_bytes(batch: &RecordBatch) -> usize {
    let mut ranges = Vec::new();
    let mut add = |value: &str| {
        let start = value.as_ptr().addr();
        ranges.push((start, start + value.len()));
    };
    for column in batch.columns() {
        let column = column.as_ref();
        if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
            values.iter().flatten().for_each(&mut add);
        } else if let Some(values) = column.as_any().downcast_ref::<LargeStringArray>() {
            values.iter().flatten().for_each(&mut add);
        } else if let Some(values) = column.as_any().downcast_ref::<StringViewArray>() {
            values
                .iter()
                .flatten()
                // Arrow byte views inline strings of at most twelve bytes.
                .filter(|value| value.len() > 12)
                .for_each(&mut add);
        }
    }
    ranges.sort_unstable();
    let mut through = 0;
    let mut bytes = 0;
    for (start, end) in ranges {
        bytes += end.saturating_sub(start.max(through));
        through = through.max(end);
    }
    bytes
}

pub(super) enum Data {
    Input(RecordBatch),
    Segment(Bytes),
}

impl Data {
    fn info(&self) -> (&'static str, usize) {
        match self {
            Self::Input(batch) => ("input", payload_bytes(batch)),
            Self::Segment(bytes) => ("segment", bytes.len()),
        }
    }
}

struct Retained {
    data: Data,
    location: Arc<Location>,
    sequence: u64,
}

impl Retained {
    fn release(self) {
        let (backing, bytes) = self.data.info();
        drop(self.data);
        self.location
            .observe("relinquished", backing, bytes, self.sequence, false);
    }
}

enum State {
    Available,
    Held(Retained),
    Released,
}

pub(crate) struct Slot {
    root: PathBuf,
    backend: usize,
    window: PathBuf,
    cancellation: ControlCancellation,
    pub(super) input: bool,
    state: Mutex<State>,
}

impl Slot {
    pub(super) fn open(&self) -> bool {
        self.cancellation.is_active()
            && matches!(
                *self.state.lock().unwrap_or_else(|e| e.into_inner()),
                State::Available
            )
    }

    pub(super) fn retain(&self, data: Data, location: &Arc<Location>, sequence: u64) {
        let (kind, bytes) = data.info();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*state, State::Available) || !self.cancellation.is_active() {
            return;
        }
        *state = State::Held(Retained {
            data,
            location: location.clone(),
            sequence,
        });
        let receipt = location.snapshot("retained", kind, bytes, sequence, false);
        drop(state);
        eprintln!("{receipt}");
    }

    pub(super) fn close(&self) {
        let old = std::mem::replace(
            &mut *self.state.lock().unwrap_or_else(|e| e.into_inner()),
            State::Released,
        );
        if let State::Held(retained) = old {
            retained.release();
        }
    }
}

#[derive(Default)]
pub(crate) struct RootBackings(HashMap<String, Arc<Slot>>);

impl std::fmt::Debug for RootBackings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RootBackings")
            .field("slots", &self.0.len())
            .finish()
    }
}

impl RootBackings {
    pub(crate) fn bind(scope: &SessionScope) -> Result<Self, String> {
        let mut slots = HashMap::new();
        for grant in scope.grants_for(PAGE_DOMAIN) {
            let window: PageWindow =
                serde_json::from_value(grant.parameters().clone()).map_err(|e| e.to_string())?;
            if !matches!(window.plan, PagePlan::SlowExit | PagePlan::Escalation) {
                continue;
            }
            let [first, _, third] = window.participants.as_slice() else {
                return Err("missing SlowExit Root participants".into());
            };
            for (token, input) in [(first, true), (third, false)] {
                if !input && window.plan != PagePlan::Escalation {
                    continue;
                }
                let slot = Arc::new(Slot {
                    root: window.root.clone(),
                    backend: window.backend_index,
                    window: window.directory.clone(),
                    cancellation: grant.cancellation(),
                    input,
                    state: Mutex::new(State::Available),
                });
                if slots.insert(token.clone(), slot).is_some() {
                    return Err("duplicate Root backing action".into());
                }
            }
        }
        Ok(Self(slots))
    }

    pub(super) fn selected(&self, claim: &RpcFaultClaim) -> Option<Arc<Slot>> {
        self.0
            .get(&claim.token)
            .filter(|slot| {
                slot.root == claim.root()
                    && slot.backend == claim.backend_index
                    && slot.cancellation.process() == claim.cancellation().process()
                    && slot.cancellation.launch_id() == claim.cancellation().launch_id()
                    && slot.open()
            })
            .cloned()
    }

    pub(crate) fn release(&self, directory: Option<&Path>) {
        for slot in self
            .0
            .values()
            .filter(|s| directory.is_none_or(|p| p == s.window))
        {
            slot.close();
        }
    }
}
