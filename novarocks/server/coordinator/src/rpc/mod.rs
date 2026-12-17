//! Coordinator-owned RPC transport.
//!
//! Generated Tonic stubs are deliberately private: Coordinator implements Core's
//! carrier-neutral ports but does not re-export a role-neutral transport API.

pub(crate) mod apply_send_owner;
pub(crate) mod data_runtime;
pub(crate) mod fragment_encoder;
mod root_result_codec;
pub(crate) mod task_result_transport;
pub(crate) mod task_transport;
#[cfg(test)]
mod tests;
pub(crate) mod transport;
