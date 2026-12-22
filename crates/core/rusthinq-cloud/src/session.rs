//! One cloud session per bridged appliance: ThinQ2 over MQTT 3.1.1, ThinQ1 over RTI frames.
//!
//! The host writes every [`Output::Write`] in order, reports each [`Output::Ready`], and stops at
//! an [`Output::Downlink`]: it delivers the payload to the appliance and calls `delivered`, which
//! returns what follows (the acknowledgement LG waits for, then the rest of what was read). The
//! session reads nothing and runs no timer while a delivery is outstanding, as the daemon always
//! did. A delivery that fails ends the session; the host says so.
//!
//! Timers are deadlines on the host's clock: call `tick` once `next_deadline` has passed.
use base64::{Engine, engine::general_purpose::STANDARD};
use rusthinq_protocol::{mqtt, thinq1};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{borrow::Cow, collections::VecDeque, fmt, time::Duration};

/// The largest application payload either way.
pub const MAX: usize = 1_000_000;
/// Handshake, provisioning, partial frame, PINGRESP and delivery deadline.
pub const DEADLINE: Duration = Duration::from_secs(15);
const PING: Duration = Duration::from_secs(30);
const ALIVE: Duration = Duration::from_secs(60);
const SEEN: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    InvalidData,
    TimedOut,
    ConnectionReset,
    UnexpectedEof,
    WouldBlock,
}
/// A message LG sent that ends the session. Named by its shape: values stay out of logs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    pub reason: &'static str,
    pub topic: String,
    pub qos: u8,
    pub payload_len: usize,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub kind: Kind,
    pub message: Cow<'static, str>,
    pub refused: Option<Refused>,
}
impl Error {
    fn new(kind: Kind, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind,
            message: message.into(),
            refused: None,
        }
    }
    fn invalid() -> Self {
        Self::new(Kind::InvalidData, "invalid cloud session input")
    }
    fn refused(reason: &'static str, topic: &str, qos: u8, payload_len: usize) -> Self {
        Self {
            refused: Some(Refused {
                reason,
                topic: short(topic),
                qos,
                payload_len,
            }),
            ..Self::invalid()
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}

/// What the host logs. Values stay out; commands and topics are cut to 128 characters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Trace {
    /// Debug: an appliance message went to LG, on the CLIP topic or its own.
    Relayed {
        cmd: Option<String>,
        topic: Option<String>,
        payload_len: usize,
    },
    /// Warning: an appliance message LG must not see; the uplink fails, the session stays.
    NotRelayed { cmd: String, payload_len: usize },
    /// Debug: LG sent a command.
    Received {
        cmd: String,
        payload_len: usize,
        ready: bool,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Write(Vec<u8>),
    Ready,
    /// Deliver to the appliance, then call `delivered`.
    Downlink(Vec<u8>),
    Trace(Trace),
}

#[derive(Clone, Debug)]
pub struct Identity {
    pub device: String,
    pub model: String,
}
impl Identity {
    fn validate(&self) -> Result<(), Error> {
        for value in [&self.device, &self.model] {
            if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
                return Err(Error::invalid());
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct MqttConfig {
    pub identity: Identity,
    pub publish: String,
    pub provisioning: String,
    pub subscribe: String,
    /// Actual local deploy data, not guessed firmware/protocol placeholders.
    pub deploy: Value,
}

fn short(text: &str) -> String {
    text.chars().take(128).collect()
}
fn string(body: &mut Vec<u8>, value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(Error::invalid());
    }
    body.extend_from_slice(&(value.len() as u16).to_be_bytes());
    body.extend_from_slice(value.as_bytes());
    Ok(())
}
fn packet(header: u8, body: &[u8]) -> Result<Vec<u8>, Error> {
    mqtt::frame(header, body, MAX + 4096).map_err(|_| Error::invalid())
}
fn publication(topic: &str, payload: &[u8], id: Option<u16>) -> Result<Vec<u8>, Error> {
    if topic.contains(['#', '+']) || payload.len() > MAX {
        return Err(Error::invalid());
    }
    let mut body = Vec::new();
    string(&mut body, topic)?;
    if let Some(id) = id {
        body.extend_from_slice(&id.to_be_bytes());
    }
    body.extend_from_slice(payload);
    packet(if id.is_some() { 0x32 } else { 0x30 }, &body)
}
fn relayable(cmd: &str) -> bool {
    !matches!(
        cmd,
        "undeploy" | "deploy" | "preDeploy" | "completeProvisioning" | "completeProvisioning_ack"
    ) && !cmd.is_empty()
}
fn json_payload(payload: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice(payload.strip_suffix(&[0]).unwrap_or(payload))
}
fn earliest(deadlines: impl IntoIterator<Item = Option<Duration>>) -> Duration {
    deadlines
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(Duration::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Connack,
    Suback,
    Running,
}
/// MQTT 3.1.1 clean session. QoS1 subscription and provisioning; transient ordered uplinks use
/// QoS0. Retained downlinks and duplicate command replay are refused. Provisioning, keepalive and
/// partial-frame deadlines are bounded. No retained output.
pub struct Thinq2 {
    config: MqttConfig,
    phase: Phase,
    handshake: Duration,
    buffer: Vec<u8>,
    partial: Option<Duration>,
    ping: Duration,
    pong: Option<Duration>,
    setup: Duration,
    provision_ack: bool,
    completed: bool,
    ready: bool,
    counter: u64,
    seen: VecDeque<(Option<u16>, [u8; 32])>,
    /// The PUBACK owed for a downlink the host is delivering.
    owed: Option<Option<u16>>,
}
impl Thinq2 {
    /// Checks the configuration; the host writes the returned CONNECT first.
    pub fn start(config: MqttConfig, now: Duration) -> Result<(Self, Vec<u8>), Error> {
        config.identity.validate()?;
        if !mqtt::valid_filter(&config.subscribe)
            || config.deploy.to_string().len() > MAX
            || !config.deploy["data"]["appInfo"].is_object()
            || !config.deploy["data"]["platformInfo"].is_object()
        {
            return Err(Error::invalid());
        }
        let mut connect = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60];
        string(&mut connect, &config.identity.device)?;
        let connect = packet(0x10, &connect)?;
        Ok((
            Self {
                config,
                phase: Phase::Connack,
                handshake: now + DEADLINE,
                buffer: Vec::new(),
                partial: None,
                ping: Duration::MAX,
                pong: None,
                setup: Duration::MAX,
                provision_ack: false,
                completed: false,
                ready: false,
                counter: 10000,
                seen: VecDeque::new(),
                owed: None,
            },
            connect,
        ))
    }
    /// Uplinks wait until LG has completed provisioning.
    pub fn ready(&self) -> bool {
        self.ready
    }
    pub fn next_deadline(&self) -> Duration {
        match self.phase {
            Phase::Connack | Phase::Suback => self.handshake,
            Phase::Running => earliest([
                (!self.ready).then_some(self.setup),
                self.partial,
                self.pong,
                Some(self.ping),
            ]),
        }
    }
    /// The connection closed.
    pub fn eof(&self) -> Error {
        match self.phase {
            Phase::Connack => Error::new(
                Kind::UnexpectedEof,
                "LG closed the MQTT connection before CONNACK",
            ),
            Phase::Suback => Error::new(
                Kind::UnexpectedEof,
                "LG closed the MQTT connection before SUBACK",
            ),
            Phase::Running => Error::new(Kind::ConnectionReset, "cloud MQTT closed"),
        }
    }
    pub fn tick(&mut self, now: Duration) -> Result<Vec<Output>, Error> {
        if self.phase != Phase::Running {
            if now >= self.handshake {
                return Err(Error::new(Kind::TimedOut, "cloud MQTT handshake timed out"));
            }
            return Ok(Vec::new());
        }
        if !self.ready && now >= self.setup {
            return Err(Error::new(Kind::TimedOut, "cloud provisioning timed out"));
        }
        if self.partial.is_some_and(|at| now >= at) {
            return Err(Error::new(Kind::TimedOut, "MQTT partial frame timed out"));
        }
        if self.pong.is_some_and(|at| now >= at) {
            return Err(Error::new(Kind::TimedOut, "cloud PINGRESP timed out"));
        }
        if now >= self.ping {
            self.ping = now + PING;
            self.pong = Some(now + DEADLINE);
            return Ok(vec![Output::Write(vec![0xc0, 0])]);
        }
        Ok(Vec::new())
    }
    pub fn feed(&mut self, bytes: &[u8], now: Duration) -> Result<Vec<Output>, Error> {
        let mut out = Vec::new();
        if self.phase == Phase::Running && self.buffer.is_empty() {
            self.partial = Some(now + DEADLINE);
        }
        self.buffer.extend_from_slice(bytes);
        if self.phase == Phase::Connack {
            if self.buffer.len() < 4 {
                return Ok(out);
            }
            if self.buffer.drain(..4).as_slice() != [0x20, 2, 0, 0] {
                return Err(Error::invalid());
            }
            let mut sub = vec![0, 1];
            string(&mut sub, &self.config.subscribe)?;
            sub.push(1);
            out.push(Output::Write(packet(0x82, &sub)?));
            self.phase = Phase::Suback;
        }
        if self.phase == Phase::Suback {
            if self.buffer.len() < 5 {
                return Ok(out);
            }
            if !matches!(self.buffer.drain(..5).as_slice(), [0x90, 3, 0, 1, 0 | 1]) {
                return Err(Error::invalid());
            }
            let mut pre = self.config.deploy.clone();
            pre["cmd"] = json!("preDeploy");
            pre["did"] = json!(self.config.identity.device);
            pre["kind"] = json!(self.config.identity.model);
            out.push(Output::Write(publication(
                &self.config.provisioning,
                pre.to_string().as_bytes(),
                Some(2),
            )?));
            self.phase = Phase::Running;
            self.setup = now + DEADLINE;
            self.ping = now + PING;
            self.partial = (!self.buffer.is_empty()).then_some(now + DEADLINE);
        }
        self.frames(now, &mut out)?;
        Ok(out)
    }
    /// The host delivered the last [`Output::Downlink`].
    pub fn delivered(&mut self, now: Duration) -> Result<Vec<Output>, Error> {
        let mut out = Vec::new();
        let Some(id) = self.owed.take() else {
            return Err(Error::invalid());
        };
        if let Some(id) = id {
            out.push(Output::Write(vec![0x40, 2, (id >> 8) as u8, id as u8]));
        }
        self.after_frame(now, &mut out);
        self.frames(now, &mut out)?;
        Ok(out)
    }
    fn after_frame(&mut self, now: Duration, out: &mut Vec<Output>) {
        if !self.ready && self.provision_ack && self.completed {
            out.push(Output::Ready);
            self.ready = true;
        }
        self.partial = (!self.buffer.is_empty()).then_some(now + DEADLINE);
    }
    fn frames(&mut self, now: Duration, out: &mut Vec<Output>) -> Result<(), Error> {
        while self.phase == Phase::Running && self.owed.is_none() {
            let Some(size) =
                mqtt::length(&self.buffer, MAX + 4096).map_err(|_| Error::invalid())?
            else {
                break;
            };
            if self.buffer.len() < size {
                break;
            }
            let bytes: Vec<_> = self.buffer.drain(..size).collect();
            match bytes[0] {
                0x40 if bytes == [0x40, 2, 0, 2] => self.provision_ack = true,
                0xd0 if bytes == [0xd0, 0] => {
                    if self.pong.take().is_none() {
                        return Err(Error::invalid());
                    }
                }
                header if header >> 4 == 3 => {
                    if self.publish(header, &bytes, out)? {
                        return Ok(());
                    }
                }
                _ => return Err(Error::invalid()),
            }
            self.after_frame(now, out);
        }
        Ok(())
    }
    /// True when a downlink now waits for the host.
    fn publish(&mut self, header: u8, bytes: &[u8], out: &mut Vec<Output>) -> Result<bool, Error> {
        let mqtt::Packet::Publish {
            topic,
            payload,
            id,
            qos,
            duplicate,
        } = mqtt::decode(bytes, MAX + 4096).map_err(|_| Error::invalid())?
        else {
            return Err(Error::invalid());
        };
        let refuse = |reason| Error::refused(reason, &topic, qos, payload.len());
        if header & 1 != 0 {
            return Err(refuse("retained"));
        }
        if qos > 1 {
            return Err(refuse("QoS above 1"));
        }
        if payload.len() > MAX {
            return Err(refuse("payload too large"));
        }
        if !mqtt::matches(&self.config.subscribe, &topic) {
            return Err(refuse("topic outside the subscription"));
        }
        let fingerprint: [u8; 32] = Sha256::digest(&payload).into();
        if duplicate && !self.seen.contains(&(id, fingerprint)) {
            return Err(refuse("duplicate of an unseen message"));
        }
        let mut downlink = false;
        if !duplicate {
            let value = json_payload(&payload).map_err(|_| refuse("not JSON"))?;
            if value["did"] != self.config.identity.device {
                return Err(refuse("did mismatch"));
            }
            let cmd = value["cmd"].as_str().ok_or_else(|| refuse("no cmd"))?;
            out.push(Output::Trace(Trace::Received {
                cmd: short(cmd),
                payload_len: payload.len(),
                ready: self.ready,
            }));
            match cmd {
                "completeProvisioning" => {
                    self.counter = self.counter.checked_add(1).ok_or_else(Error::invalid)?;
                    // Empirical compatibility values used continuously by rethink's bridge;
                    // rssi/fs are template values rather than measured device state.
                    // Introduced in anszom/rethink d984fd4521ea00eacd4d307755d96237013f3247;
                    // https://github.com/anszom/rethink/blob/0e570698713b038ea0a25da3cc36fd97aea84813/bridge/thinq2connection.ts#L48-L61
                    // Exact values are not proven mandatory. The reviewed upstream code/history
                    // contains no report of problems caused by them; this is not all-device validation.
                    let ack = json!({"mid":self.counter,"did":self.config.identity.device,"kind":self.config.identity.model,"cmd":"completeProvisioning_ack","rssi":-48,"fs":"idle","data":null,"type":1});
                    out.push(Output::Write(publication(
                        &self.config.publish,
                        ack.to_string().as_bytes(),
                        None,
                    )?));
                    self.completed = true;
                }
                cmd if relayable(cmd) && self.ready => downlink = true,
                cmd if !relayable(cmd) => {}
                _ => return Err(refuse("command before provisioning completed")),
            }
            self.seen.retain(|(prior, _)| *prior != id);
            if self.seen.len() == SEEN {
                self.seen.pop_front();
            }
            self.seen.push_back((id, fingerprint));
        }
        if downlink {
            out.push(Output::Downlink(payload));
            self.owed = Some(id);
            return Ok(true);
        }
        if let Some(id) = id {
            out.push(Output::Write(vec![0x40, 2, (id >> 8) as u8, id as u8]));
        }
        Ok(false)
    }
    /// One appliance message for LG. `topic` publishes it verbatim on that topic at QoS 0 (traffic
    /// that does not ride CLIP, such as the monitoring_express rule topic), trailing NUL included;
    /// otherwise it must be this appliance's relayable CLIP message, which gets LG's `mid` and
    /// `kind`. An error fails this uplink only.
    pub fn uplink(
        &mut self,
        payload: &[u8],
        topic: Option<&str>,
    ) -> (Result<Vec<u8>, Error>, Option<Trace>) {
        if !self.ready || payload.len() > MAX {
            return (Err(Error::invalid()), None);
        }
        if let Some(topic) = topic {
            let trace = Trace::Relayed {
                cmd: None,
                topic: Some(short(topic)),
                payload_len: payload.len(),
            };
            return (publication(topic, payload, None), Some(trace));
        }
        let Ok(mut value) = json_payload(payload) else {
            return (Err(Error::invalid()), None);
        };
        let cmd = value["cmd"].as_str().unwrap_or_default();
        if value["did"] != self.config.identity.device || !relayable(cmd) {
            let trace = Trace::NotRelayed {
                cmd: short(cmd),
                payload_len: payload.len(),
            };
            return (Err(Error::invalid()), Some(trace));
        }
        let trace = Trace::Relayed {
            cmd: Some(short(cmd)),
            topic: None,
            payload_len: payload.len(),
        };
        let Some(counter) = self.counter.checked_add(1) else {
            return (Err(Error::invalid()), Some(trace));
        };
        self.counter = counter;
        value["mid"] = json!(counter);
        value["kind"] = json!(self.config.identity.model);
        let bytes = publication(&self.config.publish, value.to_string().as_bytes(), None);
        (bytes, Some(trace))
    }
}

/// What became of a ThinQ1 status update.
#[derive(Debug, PartialEq, Eq)]
pub enum RtiUplink {
    /// LG is monitoring: write this frame.
    Write(Vec<u8>),
    /// LG is not monitoring; the status is kept and sent when monitoring starts.
    Saved,
    Rejected(Error),
}
/// The ThinQ1 RTI session: `Alive` every minute, monitoring started and stopped by LG, the
/// latest status kept for the next `Mon`/`Start`, and every LG request acknowledged with its
/// `CmdWId` as the appliance does (anszom/rethink#16).
pub struct Thinq1 {
    identity: Identity,
    buffer: Vec<u8>,
    partial: Option<Duration>,
    alive: Duration,
    counter: u64,
    active: bool,
    latest: Option<Vec<u8>>,
    /// The acknowledgement owed for a downlink the host is delivering.
    owed: Option<Option<Vec<u8>>>,
}
impl Thinq1 {
    /// Ready at once; the first `Alive` is due now.
    pub fn start(identity: Identity, now: Duration) -> Result<(Self, Vec<Output>), Error> {
        identity.validate()?;
        Ok((
            Self {
                identity,
                buffer: Vec::new(),
                partial: None,
                alive: now,
                counter: 0,
                active: false,
                latest: None,
                owed: None,
            },
            vec![Output::Ready],
        ))
    }
    pub fn next_deadline(&self) -> Duration {
        earliest([self.partial, Some(self.alive)])
    }
    pub fn eof(&self) -> Error {
        let kind = if self.buffer.is_empty() {
            Kind::ConnectionReset
        } else {
            Kind::UnexpectedEof
        };
        Error::new(kind, "RTI closed")
    }
    fn frame(&self, payload: &[u8]) -> Result<Vec<u8>, Error> {
        thinq1::encode(payload, MAX).map_err(|_| Error::invalid())
    }
    pub fn tick(&mut self, now: Duration) -> Result<Vec<Output>, Error> {
        if self.partial.is_some_and(|at| now >= at) {
            return Err(Error::new(Kind::TimedOut, "RTI partial frame timed out"));
        }
        if now < self.alive {
            return Ok(Vec::new());
        }
        self.alive = now + ALIVE;
        self.counter = self.counter.checked_add(1).ok_or_else(Error::invalid)?;
        let payload = json!({"Header":{"x-lgedm-deviceId":self.identity.device},"Body":{"CmdWId":format!("alive-{}", self.counter),"Cmd":"Alive"}}).to_string();
        Ok(vec![Output::Write(self.frame(payload.as_bytes())?)])
    }
    /// A status update: `{"Body":{"Format":"B64","Data":…}}`. An error ends the session.
    pub fn uplink(&mut self, payload: &[u8]) -> Result<RtiUplink, Error> {
        let status = (|| {
            if payload.len() > MAX {
                return Err(Error::invalid());
            }
            let value: Value = serde_json::from_slice(payload).map_err(|_| Error::invalid())?;
            let body = &value["Body"];
            if body["Format"] != "B64" {
                return Err(Error::invalid());
            }
            let data = STANDARD
                .decode(body["Data"].as_str().ok_or_else(Error::invalid)?)
                .map_err(|_| Error::invalid())?;
            Ok(json!({"Header":{"x-lgedm-deviceId":self.identity.device},"Body":{"CmdWId":format!("n-{}", self.identity.device),"ReturnCode":"0000","Format":"B64","Data":STANDARD.encode(data)}}).to_string().into_bytes())
        })();
        let status = match status {
            Ok(status) => status,
            Err(error) => return Ok(RtiUplink::Rejected(error)),
        };
        self.latest = Some(status.clone());
        if self.active {
            Ok(RtiUplink::Write(self.frame(&status)?))
        } else {
            Ok(RtiUplink::Saved)
        }
    }
    pub fn feed(&mut self, bytes: &[u8], now: Duration) -> Result<Vec<Output>, Error> {
        if self.buffer.is_empty() {
            self.partial = Some(now + DEADLINE);
        }
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        self.frames(now, &mut out)?;
        Ok(out)
    }
    /// The host delivered the last [`Output::Downlink`].
    pub fn delivered(&mut self, now: Duration) -> Result<Vec<Output>, Error> {
        let Some(ack) = self.owed.take() else {
            return Err(Error::invalid());
        };
        let mut out = Vec::new();
        if let Some(ack) = ack {
            out.push(Output::Write(ack));
        }
        self.partial = (!self.buffer.is_empty()).then_some(now + DEADLINE);
        self.frames(now, &mut out)?;
        Ok(out)
    }
    fn frames(&mut self, now: Duration, out: &mut Vec<Output>) -> Result<(), Error> {
        while self.owed.is_none()
            && let Some(&head) = self.buffer.first_chunk::<4>()
        {
            let size = i32::from_be_bytes(head);
            if size < 0 || size as usize > MAX {
                return Err(Error::invalid());
            }
            let size = size as usize + 4;
            if self.buffer.len() < size {
                break;
            }
            let payload = self.buffer[4..size].to_vec();
            self.buffer.drain(..size);
            let value: Value = serde_json::from_slice(&payload).map_err(|_| Error::invalid())?;
            if !value.is_object()
                || value
                    .get("Header")
                    .and_then(|h| h.get("x-lgedm-deviceId"))
                    .is_some_and(|id| id.as_str() != Some(self.identity.device.as_str()))
            {
                return Err(Error::invalid());
            }
            let body = &value["Body"];
            let ack = match (body.get("ReturnCode"), body.get("CmdWId")) {
                (None, Some(id)) => Some(self.frame(json!({"Header":{"x-lgedm-deviceId":self.identity.device},"Body":{"CmdWId":id,"ReturnCode":"0000"}}).to_string().as_bytes())?),
                _ => None,
            };
            match (body["Cmd"].as_str(), body["CmdOpt"].as_str()) {
                (Some("Mon"), Some("Start")) => {
                    out.extend(ack.map(Output::Write));
                    self.active = true;
                    if let Some(latest) = &self.latest {
                        out.push(Output::Write(self.frame(latest)?));
                    }
                }
                (Some("Mon"), Some("Stop")) => {
                    out.extend(ack.map(Output::Write));
                    self.active = false;
                }
                _ => {
                    out.push(Output::Downlink(payload));
                    self.owed = Some(ack);
                    return Ok(());
                }
            }
            self.partial = (!self.buffer.is_empty()).then_some(now + DEADLINE);
        }
        Ok(())
    }
}
