//! L4 LG account, the host of the LG bridge (`rusthinq_cloud::link`) and verified outbound
//! transports.
//! Application orchestration and durable registration ownership live in rusthinq-app.
pub mod firmware;
pub mod passthrough;
pub mod resolver;

pub mod cloud;

pub mod pairing;

pub mod account;
pub mod host;

pub mod transport;

pub mod rti;

pub mod notifications;
