//! One appliance's ThinQ2 MQTT connection, without I/O.
//!
//! The host owns the socket, the clock and the command queues. It feeds received bytes and
//! the other inputs in, and executes the returned [`Action`]s in order. The rules:
//!
//! - Every entry point returns a batch of actions. A batch holds at most one
//!   [`Action::Write`], and it comes last. The host applies the other actions while it holds
//!   the registry lock it passed in, then releases the lock and performs the write.
//! - After a successful write, the host calls [`Connection::poll`] until it returns `None`,
//!   and only then waits for the next input. Work queued behind a write (publishing
//!   `Event::Sent`, telling the session a provisioning reply went out, the next packet's
//!   handling) happens only once that write has succeeded.
//! - If a write fails, the host resolves its receipt by the bytes written (none: `Failed`,
//!   some: `Unknown`), stops executing actions and calls [`Connection::finish`]. The same
//!   applies to [`Action::Close`], read errors, a stop and a close signal.
//!
//! `now` is the time since the connection started, on the host's monotonic clock.
use crate::{
    BadPacket, Delivery, Disconnect, DownlinkRefusal, Entry, Event, MqttDiagnostic, MqttFailure,
    Protocol, Registry, RejectedPublish, SessionId,
};
use base64::Engine as _;
use rusthinq_protocol::{
    mqtt::{self, Packet, Will},
    thinq2::{self, Input, Session},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

/// LG follows completeProvisioning of a preDeploy with `newProvisioning` about 4 s later.
/// Without it a freshly set-up appliance never finishes provisioning: minutes later it
/// sends undeploy and drops its Wi-Fi network (anszom/rethink#317). It is not gated on
/// completeProvisioning_ack, which some firmware never sends. The appliance answers with
/// a deploy on the same connection.
pub const NEW_PROVISIONING_DELAY: Duration = Duration::from_secs(4);
/// Appliance compatibility grace; independent of the declared MQTT keep-alive.
const APPLIANCE_IDLE_GRACE: Duration = Duration::from_secs(300);

/// The wall clock in ms since the Unix epoch, for completeProvisioning (`mid`) and
/// resp_timesync ([`Sample::calendar`]).
pub struct Sample {
    pub mid: u64,
}
impl Sample {
    /// UTC `[year % 100, month0, day, hour, minute, second, weekday from Sunday]`.
    pub fn calendar(&self) -> [u8; 7] {
        let secs = self.mid / 1000;
        let days = secs / 86_400;
        let rest = secs % 86_400;
        // Howard Hinnant's civil_from_days, for days since 1970-01-01.
        let z = days as i64 + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = yoe + era * 400 + i64::from(month <= 2);
        [
            year.rem_euclid(100) as u8,
            (month - 1) as u8,
            day as u8,
            (rest / 3600) as u8,
            (rest / 60 % 60) as u8,
            (rest % 60) as u8,
            // 1970-01-01 was a Thursday.
            ((days + 4) % 7) as u8,
        ]
    }
}
pub trait Clock: Send + Sync {
    fn sample(&self) -> std::io::Result<Sample>;
}

/// The bounds of one connection.
#[derive(Clone, Debug)]
pub struct Settings {
    pub max_payload: usize,
    /// Also bounds the QoS 2 messages awaiting PUBREL.
    pub outbound_capacity: usize,
    /// Before CONNECT; afterwards see [`mqtt_idle_timeout`].
    pub idle_timeout: Duration,
}
impl Settings {
    /// The largest frame read or written: a maximal payload plus headroom for headers.
    pub fn maximum(&self) -> usize {
        self.max_payload.saturating_add(4096)
    }
}

/// After CONNECT the idle deadline is the configured idle timeout, the 300 s appliance grace,
/// or 1.5 times the keep-alive, whichever is longest.
pub fn mqtt_idle_timeout(keep_alive: u16, configured: Duration) -> Duration {
    let floor = configured.max(APPLIANCE_IDLE_GRACE);
    floor.max(Duration::from_millis(u64::from(keep_alive) * 1500))
}

/// A PUBLISH frame to the appliance, bounded by `max_payload`.
pub fn encode_publish(
    topic: &str,
    payload: &[u8],
    settings: &Settings,
) -> Result<Vec<u8>, mqtt::Error> {
    if payload.len() > settings.max_payload {
        return Err(mqtt::Error::Exceeded);
    }
    mqtt::publish(topic, payload, settings.maximum())
}

/// The host's handle on a pending command result.
pub type Receipt = u64;

/// A bridge command: a cloud payload for the appliance (`payload`), or a change of the
/// bridge state (`payload` none, `active`).
pub struct Bridge<'a> {
    pub target: SessionId,
    pub generation: u64,
    pub payload: Option<&'a [u8]>,
    pub active: bool,
}

#[derive(Debug, PartialEq)]
pub enum Action<H> {
    /// Write the whole frame and flush it. If it fails and `receipt` is set, resolve the
    /// receipt by the bytes written.
    Write {
        frame: Vec<u8>,
        receipt: Option<Receipt>,
    },
    Resolve(Receipt, Delivery),
    Event(Event),
    Diagnostic(MqttDiagnostic),
    /// Another connection's entry this one replaced: signal its close, and report it Down
    /// when it was ready.
    Replaced(Entry<H>),
    /// This connection moved to a new generation (a second provisioning). Move its
    /// completion barrier and announce the generation budget change.
    GenerationChanged {
        from: u64,
        to: u64,
    },
    /// Fail the device commands still queued for the previous incarnation.
    FailQueued,
    /// End the connection with this reason: call [`Connection::finish`].
    Close(Disconnect),
}

enum Step {
    Reply(Vec<u8>),
    Thinq2(thinq2::Action),
    ProvisionWritten {
        operation: u64,
        pre_deploy: bool,
        did: String,
    },
    Publish(Event),
    Resolve(Receipt, Delivery),
    Bridge {
        target: SessionId,
        actions: VecDeque<thinq2::Action>,
        receipt: Receipt,
    },
}

/// Refused device writes on one connection, reported once per reason and command.
#[derive(Default)]
struct DownlinkRefusals(Vec<(DownlinkRefusal, Option<String>)>);
/// Dropped publishes on one connection. Only the first of each kind reaches the log, so a
/// device repeating one does not flood it; the count arrives with the close.
#[derive(Default)]
struct IgnoredPublishes {
    count: u64,
    seen: Vec<(thinq2::Error, String)>,
}
const DIAGNOSTIC_KINDS: usize = 16;

pub(crate) fn rejected_publish(topic: &str, payload: &[u8]) -> RejectedPublish {
    const LIMIT: usize = 128;
    const KEYS: usize = 16;
    let bounded = |text: &str| text.chars().take(LIMIT).collect::<String>();
    let value: Option<Value> =
        serde_json::from_slice(payload.strip_suffix(&[0]).unwrap_or(payload)).ok();
    let text = |field: &str| {
        value
            .as_ref()
            .and_then(|value| value.get(field))
            .and_then(Value::as_str)
            .map(bounded)
    };
    RejectedPublish {
        topic: bounded(topic),
        did: text("did"),
        cmd: text("cmd"),
        keys: value
            .as_ref()
            .and_then(Value::as_object)
            .map(|fields| fields.keys().take(KEYS).map(|key| bounded(key)).collect()),
        payload_len: payload.len(),
    }
}

pub struct Connection {
    settings: Settings,
    generation: u64,
    id: Option<SessionId>,
    model: Session,
    buffer: Vec<u8>,
    steps: VecDeque<Step>,
    connected: bool,
    client: Option<String>,
    ready: bool,
    will: Option<Will>,
    clean_disconnect: bool,
    rejected: Option<RejectedPublish>,
    bad_packet: Option<BadPacket>,
    decoded: u64,
    previous: Option<(u8, usize)>,
    ignored: IgnoredPublishes,
    refused: DownlinkRefusals,
    idle: Duration,
    deadline: Duration,
    filters: Vec<String>,
    qos2: HashMap<u16, (u64, String, Vec<u8>)>,
    /// When and to whom the follow-up to an answered preDeploy is due.
    new_provisioning: Option<(Duration, String)>,
    finished: bool,
}

impl Connection {
    /// A connection admitted at `generation` (see [`Registry::admit`]), starting at `now` 0.
    pub fn new(generation: u64, settings: Settings) -> Self {
        Self {
            model: Session::new(settings.max_payload, false, Duration::ZERO),
            idle: settings.idle_timeout,
            deadline: settings.idle_timeout,
            settings,
            generation,
            id: None,
            buffer: Vec::new(),
            steps: VecDeque::new(),
            connected: false,
            client: None,
            ready: false,
            will: None,
            clean_disconnect: false,
            rejected: None,
            bad_packet: None,
            decoded: 0,
            previous: None,
            ignored: IgnoredPublishes::default(),
            refused: DownlinkRefusals::default(),
            filters: Vec::new(),
            qos2: HashMap::new(),
            new_provisioning: None,
            finished: false,
        }
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn session(&self) -> Option<&SessionId> {
        self.id.as_ref()
    }
    /// Device and bridge commands are taken only after CONNECT.
    pub fn connected(&self) -> bool {
        self.connected
    }
    /// The next time [`Connection::tick`] has something to do.
    pub fn next_deadline(&self) -> Duration {
        self.new_provisioning
            .as_ref()
            .map_or(self.deadline, |(due, _)| (*due).min(self.deadline))
    }
    /// Bytes read from the appliance. Packets are handled by [`Connection::poll`].
    pub fn feed(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }
    /// The appliance closed its side (or the read failed): a clean end between packets,
    /// truncation inside one.
    pub fn eof(&self) -> Disconnect {
        if self.buffer.is_empty() {
            Disconnect::Eof
        } else {
            Disconnect::Mqtt(MqttFailure::Truncated)
        }
    }

    fn publish<H>(&self, registry: &Registry<H>, event: Event, out: &mut Vec<Action<H>>) -> bool {
        if self.id.as_ref().is_some_and(|id| registry.owns(id)) {
            out.push(Action::Event(event));
            true
        } else {
            false
        }
    }
    fn subscribed(&self, topic: &str) -> bool {
        self.filters
            .iter()
            .any(|filter| mqtt::matches(filter, topic))
    }
    fn refuse<H>(&mut self, reason: DownlinkRefusal, payload: &[u8], out: &mut Vec<Action<H>>) {
        let cmd = rejected_publish("", payload).cmd;
        let kind = (reason, cmd);
        if self.refused.0.len() >= DIAGNOSTIC_KINDS || self.refused.0.contains(&kind) {
            return;
        }
        self.refused.0.push(kind.clone());
        let (reason, cmd) = kind;
        out.push(Action::Diagnostic(MqttDiagnostic::DownlinkRefused {
            generation: self.generation,
            client: self.client.clone(),
            session: self.id.clone(),
            ready: self.ready,
            reason,
            cmd,
            payload_len: payload.len(),
        }));
    }
    fn ignore<H>(
        &mut self,
        registry: &Registry<H>,
        reason: thinq2::Error,
        topic: String,
        payload: Vec<u8>,
        out: &mut Vec<Action<H>>,
    ) {
        self.ignored.count = self.ignored.count.saturating_add(1);
        if self.ignored.seen.len() < DIAGNOSTIC_KINDS
            && !self
                .ignored
                .seen
                .iter()
                .any(|(e, t)| *e == reason && *t == topic)
        {
            self.ignored.seen.push((reason.clone(), topic.clone()));
            out.push(Action::Diagnostic(MqttDiagnostic::PublishIgnored {
                generation: self.generation,
                client: self.client.clone(),
                session: self.id.clone(),
                ready: self.ready,
                reason: reason.clone(),
                publish: rejected_publish(&topic, &payload),
            }));
        }
        if let Some(session) = self.id.clone() {
            self.publish(
                registry,
                Event::PublishIgnored(session, reason, topic, payload),
                out,
            );
        }
    }

    /// Keeps what the packet looked like for [`MqttDiagnostic::Closed`].
    fn malformed(
        &mut self,
        error: mqtt::Error,
        bytes: &[u8],
        length: Option<usize>,
        buffered: usize,
    ) -> Disconnect {
        self.bad_packet = Some(BadPacket {
            head: bytes
                .iter()
                .take(BadPacket::HEAD)
                .map(|byte| format!("{byte:02x}"))
                .collect(),
            length,
            buffered,
            decoded: self.decoded,
            previous: self.previous,
        });
        Disconnect::Mqtt(MqttFailure::Malformed(error))
    }

    /// The next batch: queued work first, then the next complete buffered packet. `None`
    /// when there is nothing to do until the next input.
    pub fn poll<H: Clone>(
        &mut self,
        registry: &mut Registry<H>,
        handle: &H,
        now: Duration,
        clock: &dyn Clock,
    ) -> Option<Vec<Action<H>>> {
        if self.finished {
            return None;
        }
        if let Some(step) = self.steps.pop_front() {
            return Some(self.step(step, registry, handle, now, clock));
        }
        let maximum = self.settings.maximum();
        let length = match mqtt::length(&self.buffer, maximum) {
            Ok(Some(length)) if length <= self.buffer.len() => length,
            Ok(_) => return None,
            Err(error) => {
                let buffer = std::mem::take(&mut self.buffer);
                let bad = self.malformed(error, &buffer, None, buffer.len());
                self.buffer = buffer;
                return Some(vec![Action::Close(bad)]);
            }
        };
        let frame: Vec<u8> = self.buffer.drain(..length).collect();
        let packet = match mqtt::decode(&frame, maximum) {
            Ok(packet) => packet,
            Err(error) => {
                let bad = self.malformed(error, &frame, Some(length), self.buffer.len());
                return Some(vec![Action::Close(bad)]);
            }
        };
        self.decoded = self.decoded.saturating_add(1);
        self.previous = Some((frame[0], length));
        Some(self.packet(packet, registry, now))
    }

    fn packet<H>(
        &mut self,
        packet: Packet,
        registry: &Registry<H>,
        now: Duration,
    ) -> Vec<Action<H>> {
        let close = |reason| vec![Action::Close(reason)];
        if !registry.is_current(self.id.as_ref()) {
            return close(Disconnect::Closed);
        }
        if now >= self.deadline {
            return close(Disconnect::IdleTimeout);
        }
        self.deadline = now + self.idle;
        let mut out = Vec::new();
        let mut replies = Vec::new();
        let mut actions = Vec::new();
        match packet {
            Packet::Connect {
                client,
                keep_alive,
                will,
            } if !self.connected => {
                out.push(Action::Diagnostic(MqttDiagnostic::Connected {
                    generation: self.generation,
                    client: client.clone(),
                }));
                self.client = Some(client);
                self.will = will;
                self.connected = true;
                // Preserve the appliance-tested grace floor from the 0.1 broker.
                self.idle = mqtt_idle_timeout(keep_alive, self.settings.idle_timeout);
                self.deadline = now + self.idle;
                replies.push(vec![0x20, 2, 0, 0]);
            }
            _ if !self.connected => return close(Disconnect::Mqtt(MqttFailure::BeforeConnect)),
            Packet::Connect { .. } => {
                return close(Disconnect::Mqtt(MqttFailure::DuplicateConnect));
            }
            Packet::Subscribe {
                id,
                filters: requested,
            } => {
                let mut next = self.filters.clone();
                for filter in &requested {
                    if !next.contains(filter) {
                        next.push(filter.clone());
                    }
                }
                if next.len() > 16 {
                    return close(Disconnect::Mqtt(MqttFailure::TooManyFilters));
                }
                self.filters = next;
                out.push(Action::Diagnostic(MqttDiagnostic::Subscribed {
                    generation: self.generation,
                    client: self.client.clone(),
                    filters: self
                        .filters
                        .iter()
                        .map(|filter| filter.chars().take(128).collect())
                        .collect(),
                }));
                let mut body = id.to_be_bytes().to_vec();
                body.resize(2 + requested.len(), 0); // grant QoS 0
                replies.push(
                    mqtt::frame(0x90, &body, self.settings.maximum()).expect("bounded SUBACK"),
                );
            }
            Packet::Unsubscribe {
                id,
                filters: removed,
            } => {
                self.filters.retain(|filter| !removed.contains(filter));
                replies.push(vec![0xb0, 2, (id >> 8) as u8, id as u8]);
            }
            Packet::Ping => replies.push(vec![0xd0, 0]),
            Packet::Disconnect => {
                self.clean_disconnect = true;
                return close(Disconnect::Eof);
            }
            Packet::Publish {
                topic,
                payload,
                id: Some(id),
                qos: 2,
                ..
            } => {
                if payload.len() > self.settings.max_payload {
                    return close(Disconnect::Mqtt(MqttFailure::PayloadExceeded));
                }
                if let Some((_, previous_topic, previous_payload)) = self.qos2.get(&id) {
                    if previous_topic != &topic || previous_payload != &payload {
                        return close(Disconnect::Mqtt(MqttFailure::Qos2Conflict));
                    }
                } else {
                    if self.qos2.len() >= self.settings.outbound_capacity {
                        return close(Disconnect::Mqtt(MqttFailure::Qos2Full));
                    }
                    self.qos2.insert(id, (self.generation, topic, payload));
                }
                replies.push(vec![0x50, 2, (id >> 8) as u8, id as u8]);
            }
            Packet::PubRel { id } => {
                // Unknown/repeated PUBREL still completes without replaying device input.
                if let Some((generation, topic, payload)) = self.qos2.remove(&id)
                    && generation == self.generation
                {
                    match self.device_input(registry, topic, payload, now, &mut out) {
                        Ok(produced) => actions = produced,
                        Err(reason) => {
                            out.push(Action::Close(reason));
                            return out;
                        }
                    }
                }
                replies.push(vec![0x70, 2, (id >> 8) as u8, id as u8]);
            }
            Packet::Publish {
                topic,
                payload,
                id,
                duplicate: _,
                qos: _,
            } => {
                // QoS1 is at-least-once. DUP can also be the first delivery seen here.
                // Packet identifiers are reusable after PUBACK, so do not infer
                // application-level duplication from an identifier or DUP alone.
                match self.device_input(registry, topic, payload, now, &mut out) {
                    Ok(produced) => actions = produced,
                    Err(reason) => {
                        out.push(Action::Close(reason));
                        return out;
                    }
                }
                if let Some(id) = id {
                    replies.push(vec![0x40, 2, (id >> 8) as u8, id as u8]);
                }
            }
        }
        self.steps.extend(replies.into_iter().map(Step::Reply));
        self.steps.extend(actions.into_iter().map(Step::Thinq2));
        out
    }

    fn device_input<H>(
        &mut self,
        registry: &Registry<H>,
        topic: String,
        payload: Vec<u8>,
        now: Duration,
        out: &mut Vec<Action<H>>,
    ) -> Result<Vec<thinq2::Action>, Disconnect> {
        let outcome = self.model.input(
            Input::Device {
                topic: &topic,
                payload: &payload,
            },
            now,
        );
        if let Some(error) = outcome.error {
            if outcome.closed || error == thinq2::Error::Busy {
                self.rejected = Some(rejected_publish(&topic, &payload));
                return Err(Disconnect::ThinQ2(error));
            }
            self.ignore(registry, error, topic, payload, out);
        }
        Ok(outcome.actions)
    }

    fn step<H: Clone>(
        &mut self,
        step: Step,
        registry: &mut Registry<H>,
        handle: &H,
        now: Duration,
        clock: &dyn Clock,
    ) -> Vec<Action<H>> {
        let mut out = Vec::new();
        match step {
            Step::Reply(frame) => out.push(Action::Write {
                frame,
                receipt: None,
            }),
            Step::Publish(event) => {
                self.publish(registry, event, &mut out);
            }
            Step::Resolve(receipt, delivery) => out.push(Action::Resolve(receipt, delivery)),
            Step::Thinq2(action) => {
                if !registry.is_current(self.id.as_ref()) {
                    out.push(Action::Close(Disconnect::Closed));
                } else if let Err(reason) =
                    self.thinq2_action(action, registry, handle, now, clock, &mut out)
                {
                    out.push(Action::Close(reason));
                }
            }
            Step::ProvisionWritten {
                operation,
                pre_deploy,
                did,
            } => {
                let outcome = self.model.input(
                    Input::ProvisionResult {
                        operation,
                        sent: true,
                    },
                    now,
                );
                if let Some(error) = outcome.error {
                    out.push(Action::Close(Disconnect::ThinQ2(error)));
                    return out;
                }
                if pre_deploy {
                    self.new_provisioning = Some((now + NEW_PROVISIONING_DELAY, did));
                }
                self.steps
                    .extend(outcome.actions.into_iter().map(Step::Thinq2));
            }
            Step::Bridge {
                target,
                mut actions,
                receipt,
            } => {
                while let Some(action) = actions.pop_front() {
                    match action {
                        thinq2::Action::BridgeChanged { generation, active } => {
                            self.publish(
                                registry,
                                Event::BridgeChanged(target.clone(), generation, active),
                                &mut out,
                            );
                        }
                        thinq2::Action::Send {
                            topic,
                            payload,
                            bridge_generation: Some(generation),
                        } => {
                            let refusal = if !self.model.accepts_bridge_generation(generation) {
                                Some(DownlinkRefusal::Protocol(thinq2::Error::StaleBridge))
                            } else if !self.subscribed(&topic) {
                                Some(DownlinkRefusal::NotSubscribed)
                            } else {
                                None
                            };
                            let frame = match refusal {
                                Some(reason) => Err(reason),
                                None => encode_publish(&topic, &payload, &self.settings)
                                    .map_err(|_| DownlinkRefusal::EncodeFailed),
                            };
                            match frame {
                                Err(reason) => {
                                    self.refuse(reason, &payload, &mut out);
                                    out.push(Action::Resolve(receipt, Delivery::Failed));
                                    return out;
                                }
                                Ok(frame) => {
                                    self.steps.push_front(Step::Bridge {
                                        target: target.clone(),
                                        actions,
                                        receipt,
                                    });
                                    self.steps
                                        .push_front(Step::Publish(Event::Sent(target, payload)));
                                    out.push(Action::Write {
                                        frame,
                                        receipt: Some(receipt),
                                    });
                                    return out;
                                }
                            }
                        }
                        _ => {
                            out.push(Action::Resolve(receipt, Delivery::Failed));
                            return out;
                        }
                    }
                }
                out.push(Action::Resolve(receipt, Delivery::Sent));
            }
        }
        out
    }

    fn thinq2_action<H: Clone>(
        &mut self,
        action: thinq2::Action,
        registry: &mut Registry<H>,
        handle: &H,
        now: Duration,
        clock: &dyn Clock,
        out: &mut Vec<Action<H>>,
    ) -> Result<(), Disconnect> {
        match action {
            thinq2::Action::Provision { operation, request } => {
                // A repeated preDeploy re-arms the follow-up; a deploy cancels it.
                self.new_provisioning = None;
                // A new local incarnation must not inherit old cloud ACK ownership.
                let detached_bridge = self.id.is_some()
                    && self
                        .model
                        .accepts_bridge_generation(self.model.bridge_generation());
                if detached_bridge {
                    let generation = self
                        .model
                        .bridge_generation()
                        .checked_add(1)
                        .ok_or(Disconnect::ThinQ2(thinq2::Error::CounterExhausted))?;
                    let _ = self.model.input(
                        Input::BridgeState {
                            generation,
                            active: false,
                        },
                        now,
                    );
                }
                let device = request["did"].as_str().expect("L1 deploy ID").to_owned();
                if device.len() > 256 {
                    return Err(Disconnect::Mqtt(MqttFailure::DeviceIdTooLong));
                }
                if let Some(previous) = self.id.clone() {
                    let (next, removed) = registry.reidentify(&previous, self.generation)?;
                    out.push(Action::GenerationChanged {
                        from: self.generation,
                        to: next,
                    });
                    self.generation = next;
                    if let Some(old) = removed
                        && old.ready
                    {
                        out.push(Action::Event(Event::Down(old.id, Disconnect::Closed)));
                    }
                    // All queued sends belong to the previous logical incarnation.
                    out.push(Action::FailQueued);
                }
                let id = SessionId {
                    device,
                    generation: self.generation,
                };
                if let Some(old) =
                    registry.identify(id.clone(), Protocol::ThinQ2, false, handle.clone())?
                {
                    out.push(Action::Replaced(old));
                }
                if detached_bridge {
                    out.push(Action::Event(Event::BridgeChanged(
                        id.clone(),
                        self.model.bridge_generation(),
                        false,
                    )));
                }
                self.id = Some(id);
                let sample = clock.sample().map_err(|_| Disconnect::Io)?;
                let did = request["did"].as_str().expect("L1 deploy ID");
                let response = json!({"did":did,"mid":sample.mid,"cmd":"completeProvisioning","type":0,"data":{"result":0,"host":"message","appInfo":{"host":"message","publication":{"message":format!("clip/message/devices/{did}"),"provisioning":format!("clip/provisioning/devices/{did}")}},"provisioningType":request["cmd"],"deployInterval":600}});
                let topic = format!("lime/devices/{did}");
                let frame = if self.subscribed(&topic) {
                    encode_publish(&topic, response.to_string().as_bytes(), &self.settings).ok()
                } else {
                    None
                };
                let Some(frame) = frame else {
                    let _ = self.model.input(
                        Input::ProvisionResult {
                            operation,
                            sent: false,
                        },
                        now,
                    );
                    return Err(Disconnect::ThinQ2(thinq2::Error::ProvisionFailed));
                };
                self.steps.push_front(Step::ProvisionWritten {
                    operation,
                    pre_deploy: request["cmd"] == "preDeploy",
                    did: did.to_owned(),
                });
                out.push(Action::Write {
                    frame,
                    receipt: None,
                });
            }
            thinq2::Action::Ready { device_id, deploy } => {
                let id = self.id.clone().expect("provisioned identity");
                if id.device != device_id {
                    return Err(Disconnect::Mqtt(MqttFailure::DeviceIdChanged));
                }
                if !registry.mark_ready(&id) {
                    return Err(Disconnect::Closed);
                }
                self.ready = true;
                out.push(Action::Event(Event::Up(id.clone())));
                out.push(Action::Event(Event::Ready(id, deploy)));
            }
            thinq2::Action::Send {
                topic,
                payload,
                bridge_generation: None,
            } => {
                if !self.subscribed(&topic) {
                    return Err(Disconnect::Mqtt(MqttFailure::UnsubscribedTopic));
                }
                let frame = encode_publish(&topic, &payload, &self.settings)
                    .map_err(|_| Disconnect::Mqtt(MqttFailure::EncodeFailed))?;
                if let Some(id) = self.id.clone() {
                    self.steps
                        .push_front(Step::Publish(Event::Sent(id, payload)));
                }
                out.push(Action::Write {
                    frame,
                    receipt: None,
                });
            }
            thinq2::Action::TimeSyncRequested => {
                let Some(did) = self.model.device_id() else {
                    return Err(Disconnect::Mqtt(MqttFailure::NotIdentified));
                };
                let sample = clock.sample().map_err(|_| Disconnect::Io)?;
                let payload = json!({"did":did,"mid":sample.mid,"cmd":"resp_timesync","type":1,"data":base64::engine::general_purpose::STANDARD.encode(sample.calendar())}).to_string();
                self.steps.push_back(Step::Thinq2(thinq2::Action::Send {
                    topic: format!("lime/devices/{did}"),
                    payload: payload.into_bytes(),
                    bridge_generation: None,
                }));
            }
            thinq2::Action::Data(payload) => {
                let id = self.id.clone().expect("L1 ready data");
                self.publish(registry, Event::Data(id, payload), out);
            }
            thinq2::Action::CloudBound {
                payload,
                bridge_generation: None,
            } => {
                let id = self.id.clone().expect("L1 ready relay");
                self.publish(registry, Event::CloudBound(id, payload), out);
            }
            thinq2::Action::CloudBound {
                payload,
                bridge_generation: Some(generation),
            } => {
                if self.model.accepts_bridge_generation(generation) {
                    let id = self.id.clone().expect("ready relay");
                    self.publish(
                        registry,
                        Event::BridgedCloudBound(id, generation, payload),
                        out,
                    );
                }
            }
            _ => return Err(Disconnect::Mqtt(MqttFailure::UnexpectedAction)),
        }
        Ok(())
    }

    /// A device command from `Handle::send`, already encoded as a PUBLISH frame.
    pub fn command<H>(
        &mut self,
        registry: &Registry<H>,
        frame: Vec<u8>,
        payload: Vec<u8>,
        receipt: Receipt,
    ) -> Vec<Action<H>> {
        let mut out = Vec::new();
        if !registry.is_current(self.id.as_ref()) {
            out.push(Action::Resolve(receipt, Delivery::Failed));
            out.push(Action::Close(Disconnect::Closed));
            return out;
        }
        let topic = format!(
            "lime/devices/{}",
            self.id.as_ref().expect("registered command").device
        );
        if !self.subscribed(&topic) {
            self.refuse(DownlinkRefusal::NotSubscribed, &payload, &mut out);
            out.push(Action::Resolve(receipt, Delivery::Failed));
            return out;
        }
        if let Some(id) = self.id.clone() {
            self.steps
                .push_front(Step::Resolve(receipt, Delivery::Sent));
            self.steps
                .push_front(Step::Publish(Event::Sent(id, payload)));
        }
        out.push(Action::Write {
            frame,
            receipt: Some(receipt),
        });
        out
    }

    /// A bridge command from `Handle::cloud` or `Handle::bridge_state`.
    pub fn bridge<H>(
        &mut self,
        registry: &Registry<H>,
        command: Bridge<'_>,
        receipt: Receipt,
        now: Duration,
    ) -> Vec<Action<H>> {
        let Bridge {
            target,
            generation,
            payload,
            active,
        } = command;
        let mut out = Vec::new();
        if self.id.as_ref() != Some(&target) || !registry.is_current(self.id.as_ref()) {
            out.push(Action::Resolve(receipt, Delivery::Failed));
            return out;
        }
        let input = match payload {
            Some(payload) => Input::Cloud {
                generation,
                payload,
            },
            None => Input::BridgeState { generation, active },
        };
        let outcome = self.model.input(input, now);
        if let Some(error) = outcome.error {
            if let Some(payload) = payload {
                self.refuse(DownlinkRefusal::Protocol(error), payload, &mut out);
            }
            out.push(Action::Resolve(receipt, Delivery::Failed));
            return out;
        }
        self.steps.push_front(Step::Bridge {
            target,
            actions: outcome.actions.into(),
            receipt,
        });
        out
    }

    /// A deadline from [`Connection::next_deadline`] passed.
    pub fn tick<H>(&mut self, now: Duration) -> Vec<Action<H>> {
        let mut out = Vec::new();
        if now >= self.deadline {
            out.push(Action::Close(Disconnect::IdleTimeout));
            return out;
        }
        let due = self
            .new_provisioning
            .as_ref()
            .is_some_and(|(due, _)| *due <= now);
        if !due {
            return out;
        }
        let (_, did) = self.new_provisioning.take().expect("armed follow-up");
        let topic = format!("lime/devices/{did}");
        if !self.subscribed(&topic) {
            return out;
        }
        let payload = json!({"did":did,"mid":0,"cmd":"newProvisioning","type":0,"data":null})
            .to_string()
            .into_bytes();
        let Ok(frame) = encode_publish(&topic, &payload, &self.settings) else {
            out.push(Action::Close(Disconnect::Mqtt(MqttFailure::EncodeFailed)));
            return out;
        };
        if let Some(id) = self.id.clone() {
            self.steps
                .push_front(Step::Publish(Event::Sent(id, payload)));
        }
        out.push(Action::Write {
            frame,
            receipt: None,
        });
        out
    }

    /// End the connection: the Will (unless the appliance disconnected cleanly or the host
    /// closed it), the `Closed` diagnostic, and the registry's release of this connection.
    /// The host then fails whatever commands are still queued.
    pub fn finish<H>(&mut self, registry: &mut Registry<H>, reason: Disconnect) -> Vec<Action<H>> {
        let mut out = Vec::new();
        if self.finished {
            return out;
        }
        self.finished = true;
        self.steps.clear();
        if !self.clean_disconnect
            && !matches!(reason, Disconnect::Closed)
            && let Some(message) = self.will.take()
            && registry.is_current(self.id.as_ref())
        {
            out.push(Action::Event(Event::Will {
                generation: self.generation,
                session: self.id.clone(),
                message,
            }));
        }
        out.push(Action::Diagnostic(MqttDiagnostic::Closed {
            generation: self.generation,
            client: self.client.take(),
            session: self.id.clone(),
            ready: self.ready,
            reason: reason.clone(),
            rejected: self.rejected.take(),
            bad_packet: self.bad_packet.take(),
            ignored_publishes: self.ignored.count,
        }));
        if let Some(down) = registry.finish(self.id.as_ref(), self.generation) {
            out.push(Action::Event(Event::Down(down, reason)));
        }
        out
    }
}
