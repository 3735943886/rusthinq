//! L1: deterministic protocol decisions. No transport, clock reads, or lifecycle store.
pub mod aabb;
pub mod lg_compat;
pub mod thinq1;
pub mod thinq1_http;
pub mod thinq2;

pub mod client_hello;
pub mod crc16;
pub mod hex;
pub mod mqtt;
pub mod provisioning;
pub mod tlv;

pub mod packet_codec;

pub mod json_splitter;
pub mod mtosp;

pub mod decode;
