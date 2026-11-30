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

//! Allocation-local ordinary delivery facts.
use super::{ATTRIBUTION_TOKEN_BYTES, tls};
use crate::lane::delivery::{DELIVERY_STORE, RECORD_CAPACITY};
use crate::lane::{DeliveryError, RecordRef};
use std::alloc::Layout;

const ORDINARY: u32 = 1 << 31;
const MIXED: u32 = 1 << 30;
const EXTRA_DELIVERED: u32 = 1 << 29;
const FORMAT: u32 = ORDINARY | MIXED | EXTRA_DELIVERED;
const MIXED_FORMAT: u32 = ORDINARY | MIXED;
// The intervening bits stay zero and keep non-delivery sentinels distinct.
const INDEX_MASK: u32 = (1 << 20) - 1;
const EXTRA_BYTES: usize = 16;
pub(super) const MIXED_TOKEN_BYTES: usize = ATTRIBUTION_TOKEN_BYTES + EXTRA_BYTES;

const _: () = assert!(crate::lane::MAX_RECORDS <= EXTRA_DELIVERED);
const _: () = assert!(RECORD_CAPACITY <= INDEX_MASK + 1);
const _: () = assert!(INDEX_MASK & FORMAT == 0);
const _: () = assert!(size_of::<RecordRef>() == ATTRIBUTION_TOKEN_BYTES);

struct RestoreDelivery(RecordRef);
impl Drop for RestoreDelivery {
    fn drop(&mut self) {
        tls::replace_delivery(self.0);
    }
}

pub(crate) fn with_delivery<R>(
    source: RecordRef,
    run: impl FnOnce() -> R,
) -> Result<R, DeliveryError> {
    let previous = tls::replace_delivery(source).ok_or(DeliveryError::BindingUnavailable)?;
    let _restore = RestoreDelivery(previous);
    Ok(run())
}

pub(crate) fn without_delivery<R>(run: impl FnOnce() -> R) -> R {
    let _restore = tls::replace_delivery(RecordRef::NONE).map(RestoreDelivery);
    run()
}

#[derive(Clone, Copy)]
pub(super) struct DeliveryFooter {
    original: RecordRef,
    growth: Option<Growth>,
}

#[derive(Clone, Copy)]
struct Growth {
    source: RecordRef,
    prefix: usize,
    extra_delivered: bool,
}

impl DeliveryFooter {
    pub(super) fn basic(original: RecordRef) -> Self {
        Self {
            original,
            growth: None,
        }
    }

    /// Reads the extension only when the already-initialized base requests it.
    /// Caller retains the original allocation and supplies its exact layout.
    pub(super) unsafe fn read(base: RecordRef, tail: *const u8) -> Option<Self> {
        let format = base.index & FORMAT;
        if base.index & !(FORMAT | INDEX_MASK) != 0
            || !matches!(format, ORDINARY | MIXED_FORMAT | FORMAT)
        {
            return None;
        }
        let original = RecordRef {
            index: base.index & !FORMAT,
            generation: base.generation,
        };
        let growth = (base.index & MIXED != 0).then(|| {
            // SAFETY: MIXED means this allocation has the full extension.
            unsafe {
                Growth {
                    source: RecordRef::read(tail.add(ATTRIBUTION_TOKEN_BYTES)),
                    prefix: tail
                        .add(ATTRIBUTION_TOKEN_BYTES * 2)
                        .cast::<u64>()
                        .read_unaligned() as usize,
                    extra_delivered: base.index & EXTRA_DELIVERED != 0,
                }
            }
        });
        Some(Self { original, growth })
    }

    /// Caller has just reserved the exact tail requested by this footer.
    pub(super) unsafe fn write(self, tail: *mut u8) {
        let mut base = self.original;
        base.index |= ORDINARY;
        if let Some(growth) = self.growth {
            base.index |= MIXED;
            if growth.extra_delivered {
                base.index |= EXTRA_DELIVERED;
            }
            // SAFETY: the extended layout includes both additional fields.
            unsafe {
                growth.source.write(tail.add(ATTRIBUTION_TOKEN_BYTES));
                tail.add(ATTRIBUTION_TOKEN_BYTES * 2)
                    .cast::<u64>()
                    .write_unaligned(growth.prefix as u64);
            }
        }
        // SAFETY: every ordinary layout has the base marker.
        unsafe { base.write(tail) };
    }

    pub(super) fn layout(self, user: Layout) -> Option<Layout> {
        let footer = if self.growth.is_some() {
            MIXED_TOKEN_BYTES
        } else {
            ATTRIBUTION_TOKEN_BYTES
        };
        Layout::from_size_align(user.size().checked_add(footer)?, user.align()).ok()
    }

    fn parts(self, size: usize) -> [Option<(RecordRef, usize)>; 2] {
        match self.growth {
            None => [Some((self.original, size + ATTRIBUTION_TOKEN_BYTES)), None],
            Some(growth) => {
                let extra = if growth.extra_delivered {
                    EXTRA_BYTES
                } else {
                    0
                };
                [
                    Some((
                        self.original,
                        growth.prefix + ATTRIBUTION_TOKEN_BYTES + extra,
                    )),
                    Some((growth.source, size - growth.prefix + (EXTRA_BYTES - extra))),
                ]
            }
        }
    }
}

pub(super) struct DeliveryResize {
    old: Option<DeliveryFooter>,
    new: Option<DeliveryFooter>,
    old_user: usize,
    new_user: usize,
    merge_committed: bool,
    unowned_growth: bool,
}

impl DeliveryResize {
    /// Plans a layout without touching data, facts, or pins. The caller
    /// protects the old backing and any current open producer scope.
    pub(super) unsafe fn plan(
        old: Option<DeliveryFooter>,
        old_user: usize,
        new_user: usize,
        new_tagged: bool,
        active: Option<RecordRef>,
    ) -> Self {
        let mut result = Self {
            old,
            new: None,
            old_user,
            new_user,
            merge_committed: false,
            unowned_growth: false,
        };
        if !new_tagged {
            return result;
        }
        let Some(footer) = old else {
            result.new = active.map(DeliveryFooter::basic);
            return result;
        };
        let growing = new_user > old_user;
        // SAFETY: footer identities belong to the still-live backing.
        let pending = footer
            .growth
            .filter(|growth| unsafe { !DELIVERY_STORE.is_committed(growth.source) });
        if let Some(mut growth) = pending {
            result.unowned_growth = growing && active != Some(growth.source);
            growth.prefix = growth.prefix.min(new_user);
            result.new = Some(DeliveryFooter {
                growth: Some(growth),
                ..footer
            });
            return result;
        }

        result.merge_committed = footer.growth.is_some();
        // SAFETY: the original backing and the current scope are pinned.
        let original_committed = unsafe { DELIVERY_STORE.is_committed(footer.original) };
        let grow_under = active.filter(|candidate| {
            *candidate != footer.original
                && unsafe { DELIVERY_STORE.same_account(footer.original, *candidate) }
        });
        result.new = Some(match (growing, original_committed, grow_under) {
            (true, true, Some(source)) => DeliveryFooter {
                original: footer.original,
                growth: Some(Growth {
                    source,
                    prefix: old_user,
                    extra_delivered: result.merge_committed,
                }),
            },
            _ => {
                result.unowned_growth =
                    growing && (original_committed || active != Some(footer.original));
                DeliveryFooter::basic(footer.original)
            }
        });
        result
    }

    pub(super) fn new_layout(&self, user: Layout) -> Option<Layout> {
        match self.new {
            Some(footer) => footer.layout(user),
            None => Some(user),
        }
    }

    /// Called only after the underlying allocator accepts the new layout.
    /// Old backing pins are retained until all old facts have been refunded.
    pub(super) unsafe fn apply(self, next: *mut u8) {
        // SAFETY: with the new layout committed, the computed tail is writable.
        if let Some(new) = self.new {
            unsafe { new.write(next.add(self.new_user)) };
        }
        // SAFETY: a stored old footer represents exact, still-pinned identities.
        let mut old_parts = self.old.map_or([None; 2], |old| old.parts(self.old_user));
        if self.merge_committed {
            let [Some((original, base)), Some((growth, excess))] = old_parts else {
                unreachable!()
            };
            // The same Work already owns both portions. Exchange their
            // record-local facts without changing Work's paid balance.
            unsafe {
                DELIVERY_STORE.adjust(original, excess as i64, false);
                DELIVERY_STORE.adjust(growth, -(excess as i64), false);
                DELIVERY_STORE.release(growth);
            }
            old_parts = [Some((original, base + excess)), None];
        }
        let new_parts = self.new.map_or([None; 2], |new| new.parts(self.new_user));
        // Record the exact coverage failure separately from physical success.
        if self.unowned_growth
            && let Some(old) = self.old
        {
            unsafe { DELIVERY_STORE.flag_coverage(old.original) };
        }
        for (source, bytes) in new_parts.into_iter().flatten() {
            match old_parts
                .into_iter()
                .flatten()
                .find(|(old, _)| *old == source)
            {
                Some((_, before)) => unsafe {
                    DELIVERY_STORE.adjust(source, bytes as i64 - before as i64, true);
                },
                None => unsafe {
                    DELIVERY_STORE.retain(source);
                    DELIVERY_STORE.adjust(source, bytes as i64, true);
                },
            }
        }
        for (source, bytes) in old_parts.into_iter().flatten() {
            if new_parts
                .into_iter()
                .flatten()
                .all(|(new, _)| new != source)
            {
                unsafe {
                    DELIVERY_STORE.adjust(source, -(bytes as i64), true);
                    DELIVERY_STORE.release(source);
                }
            }
        }
    }
}

/// Safety: the producer holds the current group and reserved the basic layout.
pub(super) unsafe fn publish_allocation(source: RecordRef, pointer: *mut u8, size: usize) {
    unsafe {
        DELIVERY_STORE.retain(source);
        DELIVERY_STORE.adjust(source, (size + ATTRIBUTION_TOKEN_BYTES) as i64, true);
        DeliveryFooter::basic(source).write(pointer.add(size));
    }
}

/// Safety: the genuine backing has released its physical storage exactly once.
pub(super) unsafe fn release(footer: DeliveryFooter, user_size: usize) {
    for (source, bytes) in footer.parts(user_size).into_iter().flatten() {
        // SAFETY: the distinct footer sources each retain one backing pin.
        unsafe {
            DELIVERY_STORE.adjust(source, -(bytes as i64), true);
            DELIVERY_STORE.release(source);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_footer_preserves_wide_indices_and_layout() {
        let original = RecordRef {
            index: 0x000f_ffff,
            generation: 1,
        };
        let source = RecordRef {
            index: 0x000f_fffe,
            generation: 2,
        };
        let user = Layout::from_size_align(1024, 64).unwrap();
        let mut bytes = [0_u8; MIXED_TOKEN_BYTES];
        let tail = bytes.as_mut_ptr();
        let basic = DeliveryFooter::basic(original);
        let mixed = |extra_delivered| DeliveryFooter {
            original,
            growth: Some(Growth {
                source,
                prefix: user.size() / 2,
                extra_delivered,
            }),
        };
        for footer in [basic, mixed(false), mixed(true)] {
            // SAFETY: enough writable bytes for each footer. Write initializes
            // the base and any extension the reader will use.
            let decoded = unsafe {
                footer.write(tail);
                DeliveryFooter::read(RecordRef::read(tail), tail).unwrap()
            };
            assert_eq!(decoded.layout(user), footer.layout(user));
            assert_eq!(decoded.parts(user.size()), footer.parts(user.size()));
        }
        // SAFETY: the initialized storage also covers a potential extension.
        assert!(unsafe { DeliveryFooter::read(RecordRef::NONE, tail) }.is_none());
        assert!(unsafe { DeliveryFooter::read(RecordRef::SHADOW, tail) }.is_none());
    }
}
