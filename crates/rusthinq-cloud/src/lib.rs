//! Sans-IO LG cloud sessions (the bridge's L4 core): what one bridged appliance says to LG and
//! what LG may say back. No tokio, sockets, clock or files. The host owns the connection, the
//! clock (a `Duration` since its own epoch), delivery to the appliance and logging; see
//! `docs/sans-io-bridge.md`. `rusthinq-bridge::session` is the tokio host.
pub mod session;
