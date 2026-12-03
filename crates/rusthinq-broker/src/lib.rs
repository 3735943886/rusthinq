//! Sans-IO appliance sessions (L3 core): the session registry that ThinQ1 and ThinQ2
//! connections share, and the types they report with. No tokio, sockets, clock or files;
//! `rusthinq-server` is the tokio host. See `docs/sans-io-broker.md`.
use rusthinq_protocol::thinq1;

mod connection;
mod registry;
pub use connection::{
    Action, Bridge, Clock, Connection, NEW_PROVISIONING_DELAY, Receipt, Sample, Settings,
    encode_publish, mqtt_idle_timeout,
};
pub use registry::{Entry, Registry};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionId {
    pub device: String,
    pub generation: u64,
}
/// What a ThinQ1 appliance told about itself over HTTP, before its session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    pub device_id: String,
    pub model_name: String,
    pub device_type: String,
    pub model_id: String,
    pub sw_version: String,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Up(SessionId),
    Data(SessionId, Vec<u8>),
    /// Original application payload after a complete device-facing frame write.
    Sent(SessionId, Vec<u8>),
    Response(SessionId, serde_json::Value),
    Down(SessionId, Disconnect),
    Ready(SessionId, serde_json::Value),
    CloudBound(SessionId, Vec<u8>),
    BridgedCloudBound(SessionId, u64, Vec<u8>),
    /// A publish the session dropped: why, its topic and original payload, for trace logging.
    PublishIgnored(SessionId, rusthinq_protocol::thinq2::Error, String, Vec<u8>),
    BridgeChanged(SessionId, u64, bool),
    /// Raw MQTT Last Will observation; L6 owns publication and retained storage.
    Will {
        generation: u64,
        session: Option<SessionId>,
        message: rusthinq_protocol::mqtt::Will,
    },
}
/// MQTT connection diagnostics, on their own channel so the event stream stays exact.
/// 0.1 logged each client's CONNECT and close reason; an appliance failing before it is
/// identified is otherwise invisible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MqttDiagnostic {
    Connected {
        generation: u64,
        client: String,
    },
    Closed {
        generation: u64,
        client: Option<String>,
        session: Option<SessionId>,
        ready: bool,
        reason: Disconnect,
        rejected: Option<RejectedPublish>,
        bad_packet: Option<BadPacket>,
        ignored_publishes: u64,
    },
    /// What the device asked to receive. A write to an unmatched topic cannot reach it.
    Subscribed {
        generation: u64,
        client: Option<String>,
        filters: Vec<String>,
    },
    /// The first write of its kind on a connection that was refused before reaching the device.
    DownlinkRefused {
        generation: u64,
        client: Option<String>,
        session: Option<SessionId>,
        ready: bool,
        reason: DownlinkRefusal,
        cmd: Option<String>,
        payload_len: usize,
    },
    /// The first publish of its kind on a connection that the session dropped and kept going.
    PublishIgnored {
        generation: u64,
        client: Option<String>,
        session: Option<SessionId>,
        ready: bool,
        reason: rusthinq_protocol::thinq2::Error,
        publish: RejectedPublish,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownlinkRefusal {
    Protocol(rusthinq_protocol::thinq2::Error),
    NotSubscribed,
    EncodeFailed,
}
/// The publish behind a ThinQ2 protocol rejection. Device strings are bounded; payload values
/// stay out of diagnostics, and `keys` names only the top-level fields of a JSON object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RejectedPublish {
    pub topic: String,
    pub did: Option<String>,
    pub cmd: Option<String>,
    pub keys: Option<Vec<String>>,
    pub payload_len: usize,
}
/// What an undecodable packet looked like, for `MqttFailure::Malformed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BadPacket {
    /// Its first bytes in hex, at most [`BadPacket::HEAD`]. Past a framing error these can be
    /// bytes of a payload, so there are no more of them than the check needs.
    pub head: String,
    /// Its length, or `None` if the fixed header did not give a usable one.
    pub length: Option<usize>,
    /// Bytes received after it, or everything buffered if it has no length.
    pub buffered: usize,
    /// Packets decoded before it on the connection.
    pub decoded: u64,
    /// First byte (type and flags) and length of the packet before it.
    pub previous: Option<(u8, usize)>,
}
impl BadPacket {
    /// The longest MQTT fixed header.
    pub const HEAD: usize = 5;
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Disconnect {
    Eof,
    Closed,
    Io,
    WriteTimeout,
    Protocol(thinq1::Error),
    ThinQ2(rusthinq_protocol::thinq2::Error),
    Mqtt(MqttFailure),
    IdleTimeout,
    Panic,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MqttFailure {
    Malformed(rusthinq_protocol::mqtt::Error),
    Truncated,
    BeforeConnect,
    DuplicateConnect,
    TooManyFilters,
    PayloadExceeded,
    Qos2Conflict,
    Qos2Full,
    DeviceIdTooLong,
    DeviceIdChanged,
    UnsubscribedTopic,
    EncodeFailed,
    NotIdentified,
    UnexpectedAction,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Reject {
    WrongTransport,
    InvalidConfig,
    Busy,
    StaleSession,
    PayloadExceeded,
    InvalidJson,
    Stopped,
    GenerationExhausted,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    Failed,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    ThinQ1,
    ThinQ2,
}
