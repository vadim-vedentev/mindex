//! MCP v2.x (`2026-07-28`) server and multi-process UDS auto-broker for Memory Index (`mindex`).

pub mod broker;
pub mod prompts;
pub mod resources;
pub mod server;
pub mod tools;

pub use server::{DEFAULT_HTTP_ADDR, MindexServer, build_http_router, serve_http};
