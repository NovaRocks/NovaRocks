// SPDX-License-Identifier: Apache-2.0

use std::fmt;

#[derive(Default)]
pub(super) struct DebugSink {
    pub(super) bytes: usize,
    pub(super) fail_after: Option<usize>,
}

impl fmt::Write for DebugSink {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.bytes += text.len();
        if self.fail_after.is_some_and(|limit| self.bytes > limit) {
            return Err(fmt::Error);
        }
        Ok(())
    }
}
