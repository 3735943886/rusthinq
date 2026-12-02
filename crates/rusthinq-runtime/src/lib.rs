//! Sans-IO app runtime (L6 core). No tokio, sockets, clock or files; `rusthinq-app` is the
//! tokio host. See `docs/sans-io-runtime.md`.
use rusthinq_lifecycle::SessionKey;

pub mod state;

/// Opaque publication scope; independent of the optional Rhai engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Context {
    pub device: String,
    pub session: SessionKey,
    pub generation: u64,
}
