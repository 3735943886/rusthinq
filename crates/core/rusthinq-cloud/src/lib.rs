//! Sans-IO LG cloud side of the bridge: what one bridged appliance says to LG and what LG may say
//! back ([`session`]), and the LG HTTP API as flows ([`api`], [`pairing`]) over [`effects`]. No
//! tokio, sockets, clock, files or OpenSSL. The host owns connections, the clock (a `Duration`
//! since its own epoch), randomness, keys and X.509, delivery to the appliance and logging; see
//! `docs/sans-io-bridge.md`. `rusthinq-bridge` is the daemon's host.
//!
//! The core writes no logs: flows await `Effect::Log` and the bridge returns `Output::Log`.
//! [`firmware`] decides which firmware downloads the host relays to LG's real servers.
pub mod account;
pub mod api;
pub mod bridge;
pub mod effects;
pub mod firmware;
pub mod link;
pub mod notifications;
pub mod pairing;
pub mod pairings;
pub mod session;
