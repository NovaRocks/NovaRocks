// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Task transport message sizes supplied by role configuration.

/// Receiver settings for Exchange. Only the packing target leaves the receiver.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ExchangeReceiveLimits {
    pub response_size: usize,
    pub content_length: usize,
}

impl ExchangeReceiveLimits {
    pub const MIN_RESPONSE_SIZE: usize = 1024 * 1024;

    pub fn content_length_fits_frame(bytes: usize) -> bool {
        bytes > 0 && u32::try_from(bytes).is_ok() && bytes.checked_add(5).is_some()
    }

    pub const DEFAULT: Self = Self {
        response_size: 16 * 1024 * 1024,
        content_length: 64 * 1024 * 1024,
    };

    pub fn target_bytes(self) -> std::num::NonZeroU32 {
        std::num::NonZeroU32::new(
            self.response_size
                .min(self.content_length)
                .try_into()
                .expect("validated gRPC message length"),
        )
        .expect("positive Exchange target")
    }
}

/// Effective unary message limits supplied by role configuration. These are
/// protobuf message lengths; gRPC owns its separate five-byte frame header.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TransportMessageLimits {
    pub exchange: ExchangeReceiveLimits,
    pub ordinary_request_max_bytes: usize,
    pub ordinary_response_max_bytes: usize,
    pub control_request_max_bytes: usize,
    pub control_response_max_bytes: usize,
}

impl TransportMessageLimits {
    pub const DEFAULT: Self = Self {
        exchange: ExchangeReceiveLimits::DEFAULT,
        ordinary_request_max_bytes: 64 * 1024 * 1024,
        ordinary_response_max_bytes: 64 * 1024 * 1024,
        control_request_max_bytes: 1024 * 1024,
        control_response_max_bytes: 64 * 1024 * 1024,
    };

    pub fn validate(self) -> Option<Self> {
        for bytes in [
            self.ordinary_request_max_bytes,
            self.ordinary_response_max_bytes,
            self.control_request_max_bytes,
            self.control_response_max_bytes,
        ] {
            if bytes == 0 || u32::try_from(bytes).is_err() {
                return None;
            }
        }
        if self.exchange.response_size < ExchangeReceiveLimits::MIN_RESPONSE_SIZE
            || !ExchangeReceiveLimits::content_length_fits_frame(self.exchange.content_length)
            || self.control_request_max_bytes > self.ordinary_request_max_bytes
            || self.control_response_max_bytes > self.ordinary_response_max_bytes
        {
            return None;
        }
        Some(self)
    }

    pub const fn request_max_bytes(self, control: bool) -> usize {
        if control {
            self.control_request_max_bytes
        } else {
            self.ordinary_request_max_bytes
        }
    }
    pub const fn response_max_bytes(self, control: bool) -> usize {
        if control {
            self.control_response_max_bytes
        } else {
            self.ordinary_response_max_bytes
        }
    }
}

/// Validated method limits for encoding and decoding an Apply request.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TransportBudget {
    message_limits: TransportMessageLimits,
}

impl TransportBudget {
    pub const DEFAULT: Self = Self {
        message_limits: TransportMessageLimits::DEFAULT,
    };
    pub fn new(message_limits: TransportMessageLimits) -> Option<Self> {
        Some(Self {
            message_limits: message_limits.validate()?,
        })
    }
    pub const fn message_limits(self) -> TransportMessageLimits {
        self.message_limits
    }
    pub const fn batch_fits(self, control: bool, encoded_bytes: usize) -> bool {
        encoded_bytes > 0 && encoded_bytes <= self.message_limits.request_max_bytes(control)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn message_limits_follow_grpc_length_representation() {
        let limits = TransportMessageLimits {
            ordinary_request_max_bytes: 128 * 1024 * 1024,
            ordinary_response_max_bytes: 128 * 1024 * 1024,
            ..TransportMessageLimits::DEFAULT
        };
        assert_eq!(limits.validate(), Some(limits));
        assert!(
            TransportMessageLimits {
                ordinary_request_max_bytes: u32::MAX as usize + 1,
                ..limits
            }
            .validate()
            .is_none()
        );
        assert!(
            TransportMessageLimits {
                control_request_max_bytes: 0,
                ..limits
            }
            .validate()
            .is_none()
        );
    }
}
