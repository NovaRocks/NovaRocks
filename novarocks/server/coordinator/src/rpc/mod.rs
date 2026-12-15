//! Coordinator-owned RPC transport.
//!
//! Generated Tonic stubs are deliberately private: Coordinator implements Core's
//! carrier-neutral ports but does not re-export a role-neutral transport API.

#[cfg(test)]
mod actor_send_tests;
pub(crate) mod apply_send_owner;
pub(crate) mod data_runtime;
pub(crate) mod fragment_encoder;
mod root_result_codec;
pub(crate) mod task_result_transport;
pub(crate) mod task_transport;
pub(crate) mod transport;
#[cfg(test)]
pub(crate) mod transport_supervisor;

pub(crate) mod transport_capacity;
