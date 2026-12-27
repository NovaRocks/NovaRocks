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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Trino COLOR uses a signed palette index or an unsigned 24-bit RGB value.

const SYSTEM_COLORS: [&str; 8] = [
    "black", "red", "green", "yellow", "blue", "magenta", "cyan", "white",
];

/// A validated COLOR payload. Named colors retain their identity even when
/// their terminal palette entry happens to look like a particular RGB color.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Color(i32);

impl Color {
    pub const fn from_raw(raw: i32) -> Option<Self> {
        if raw >= -(SYSTEM_COLORS.len() as i32) && raw <= 0xff_ffff {
            Some(Self(raw))
        } else {
            None
        }
    }

    pub const fn raw(self) -> i32 {
        self.0
    }

    pub const fn rgb(red: u8, green: u8, blue: u8) -> Self {
        Self(i32::from_be_bytes([0, red, green, blue]))
    }

    pub fn system_name(self) -> Option<&'static str> {
        self.system_index()
            .map(|index| SYSTEM_COLORS[usize::from(index)])
    }

    pub const fn system_index(self) -> Option<u8> {
        if self.0 < 0 {
            Some((-1 - self.0) as u8)
        } else {
            None
        }
    }

    pub fn from_system_index(index: u8) -> Option<Self> {
        Self::from_raw(-1 - i32::from(index))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn color_preserves_the_two_domains_and_rejects_invalid_payloads() {
        for (i, name) in SYSTEM_COLORS.into_iter().enumerate() {
            let color = Color::from_system_index(i as u8).unwrap();
            assert_eq!(color.raw(), -1 - i as i32);
            assert_eq!(color.system_name(), Some(name));
        }
        assert_ne!(Color::from_raw(-2), Some(Color::rgb(255, 0, 0)));
        assert_eq!(Color::rgb(255, 255, 255).raw(), 0xff_ffff);
        assert_eq!(Color::rgb(0, 0, 0).system_name(), None);
        assert_eq!(Color::from_raw(-9), None);
        assert_eq!(Color::from_raw(0x100_0000), None);
    }
}
