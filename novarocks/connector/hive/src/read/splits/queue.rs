// SPDX-License-Identifier: Apache-2.0

//! Each descriptor owns its path and selected partition. Catalog and table
//! state is shared across the scan and does not scale with queue depth.
use super::*;

impl File {
    pub(super) fn retained_bytes(&self) -> u64 {
        (size_of::<Self>()
            + self.path.len()
            + self
                .partition
                .as_ref()
                .map_or(0, partition::Selected::heap_bytes)) as u64
    }
}

pub(super) struct Queue {
    descriptors: std::collections::VecDeque<File>,
    capacity: usize,
    byte_limit: u64,
    retained: u64,
    pub(super) profile: SplitSourceProfile,
}

impl Queue {
    pub(super) fn new(capacity: usize, byte_limit: u64) -> Self {
        Self {
            descriptors: Default::default(),
            capacity,
            byte_limit,
            retained: 0,
            profile: Default::default(),
        }
    }
    pub(super) fn clear(&mut self) {
        self.descriptors.clear();
        self.retained = 0;
    }
    pub(super) fn len(&self) -> usize {
        self.descriptors.len()
    }
    pub(super) fn has_space(&self) -> bool {
        self.len() < self.capacity
    }
    pub(super) fn push(&mut self, file: File) -> Result<(), Error> {
        let bytes = self.retained + file.retained_bytes();
        if bytes > self.byte_limit {
            return Err(Error::hive_split_buffering_limit(bytes, self.byte_limit));
        }
        self.retained = bytes;
        self.descriptors.push_back(file);
        self.profile.files_considered += 1;
        Ok(())
    }
    // Visit each borrowed descriptor once. A partial range stays charged
    // and goes to the back, even if the caller requested a larger batch.
    pub(super) fn borrow(
        &mut self,
        count: usize,
        mut take: impl FnMut(&mut File) -> Result<Option<FileSplit>, Error>,
    ) -> Result<Vec<Split>, Error> {
        let mut splits = Vec::with_capacity(count);
        for _ in 0..count {
            let mut file = self
                .descriptors
                .pop_front()
                .expect("borrow is bounded by the queue length");
            let first = file.start == 0;
            if let Some(split) = take(&mut file)? {
                self.profile.files_expanded += u64::from(first);
                self.profile.splits_emitted += 1;
                splits.push(Split::File(Box::new(split)));
                if file.start < file.size {
                    self.descriptors.push_back(file);
                    continue;
                }
            } else if first {
                self.profile.files_pruned += 1;
            }
            self.retained -= file.retained_bytes();
        }
        Ok(splits)
    }
}
