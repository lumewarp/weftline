//! Weftline: an agent runtime whose behaviour is extended by out-of-process plugins.
//!
//! `docs/protocol.md` is the specification. `types`, `settings` and `ports` are
//! the contract between modules; every other module depends on those, not on
//! each other.

pub mod fault;
pub mod ports;
pub mod settings;
pub mod types;

pub mod app;
pub mod config;
pub mod engine;
pub mod hooks;
pub mod llm;
pub mod rpc;
pub mod scheduler;
pub mod server;
pub mod store;
pub mod tools;
