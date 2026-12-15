//! Weftline: the kernel of an agent harness. Whatever can live outside core without
//! breaking a guarantee is an out-of-process plugin.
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
