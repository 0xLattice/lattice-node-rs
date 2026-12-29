//! Node runtime, durable journals, and ordered effect execution.
pub mod config;
pub mod identity;
pub mod log;
pub mod private_file;
pub mod storage;

pub mod core;

pub mod runtime;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
