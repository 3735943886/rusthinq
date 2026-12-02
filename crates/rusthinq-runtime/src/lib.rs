//! Sans-IO app runtime (L6 core). No tokio, sockets, clock or files; `rusthinq-app` is the
//! tokio host. See `docs/sans-io-runtime.md`.
use rusthinq_broker::{Delivery, Metadata, Reject, SessionId};
use rusthinq_lifecycle::{Action, SessionKey};

#[cfg(feature = "scripting")]
pub mod bindings;
pub mod runtime;
pub mod state;

/// Opaque publication scope; independent of the optional Rhai engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Context {
    pub device: String,
    pub session: SessionKey,
    pub generation: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    CloudChanged {
        device: String,
    },
    Injected {
        session: SessionId,
        data: Vec<u8>,
        to_device: bool,
    },
    ScriptOutput {
        context: Context,
        payload: String,
    },
    ScriptStopped {
        context: Context,
        error: Option<String>,
    },
    ScriptExecuted {
        sequence: u64,
        context: Context,
        error: Option<String>,
    },
    ScriptDelivery {
        context: Context,
        delivery: Delivery,
    },
    Metadata(Metadata),
    GenerationExtended {
        ceiling: u64,
    },
    GenerationRefillFailed {
        reason: String,
    },
    CleanupFailed {
        reason: String,
    },
    MetadataStored,
    Lifecycle(Action),
    Transport(rusthinq_broker::Event),
    Lost {
        transport_events: u64,
    },
    Rejected {
        device: String,
        reason: String,
    },
}
#[derive(Clone, Debug, Default)]
pub struct Callbacks {
    pub response: Option<String>,
    /// Receives LG notification JSON, including account events without a device ID.
    pub cloud: Option<String>,
    pub data: Option<String>,
    pub ready: Option<String>,
    pub timer: Option<String>,
    pub shutdown: Option<String>,
    pub data_encoding: DataEncoding,
}
#[derive(Clone, Debug, Default)]
pub enum DataEncoding {
    #[default]
    Utf8,
    /// Lowercase hex preserves every byte without interpreting device semantics or model framing.
    Hex,
}
impl DataEncoding {
    pub fn encode(&self, data: &[u8]) -> Result<String, String> {
        match self {
            Self::Utf8 => String::from_utf8(data.to_vec()).map_err(|error| error.to_string()),
            Self::Hex => Ok(rusthinq_protocol::hex::encode(data)),
        }
    }
}
pub fn deploy_field<'a>(deploy: &'a serde_json::Value, field: &str, max: usize) -> Option<&'a str> {
    deploy
        .pointer(&format!("/data/appInfo/{field}"))
        .and_then(serde_json::Value::as_str)
        .filter(|v| !v.is_empty() && v.len() <= max && !v.chars().any(char::is_control))
}

/// Some modems leave `softVer` empty and report their firmware only in `appVersion`
/// (upstream rethink d52f6457; 1WPU4CIGCR__2 and 2RSFL2DBN3K_Z show no version here).
pub fn deploy_sw_version(deploy: &serde_json::Value) -> Option<&str> {
    deploy_field(deploy, "softVer", 256).or_else(|| deploy_field(deploy, "appVersion", 256))
}

pub fn command_payload(
    seed: u64,
    id: &str,
    cmd: &str,
    msg_type: i64,
    data: serde_json::Value,
) -> Result<Vec<u8>, Reject> {
    if cmd.is_empty() || cmd.len() > 256 || cmd.chars().any(char::is_control) {
        return Err(Reject::InvalidConfig);
    }
    let mid = rusthinq_protocol::thinq2::command_mid(seed).ok_or(Reject::Stopped)?;
    let payload = serde_json::json!({"did":id,"mid":mid,"cmd":cmd,"type":msg_type,"data":data})
        .to_string()
        .into_bytes();
    Ok(payload)
}
