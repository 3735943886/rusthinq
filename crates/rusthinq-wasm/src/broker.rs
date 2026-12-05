//! Appliance connections (ThinQ2 MQTT, and ThinQ1 with `conn_open {protocol: "thinq1"}`) for
//! a host that owns the sockets.
//!
//! The ops wrap `rusthinq_broker::Connection` (or `Thinq1Connection`) and its `Registry`. A connection id (`conn`)
//! is the registry's handle on a connection, so a `replaced` action names the connection
//! the host must close. Bytes travel as base64. The host follows the action rules of
//! `rusthinq_broker::Connection`: run actions in order, and after a successful `write`
//! call `conn_poll` until it returns no actions. When the core ends a connection, the
//! same response carries the close sequence and `ended: true`. The LG bridge (`lg.rs`)
//! commands sessions through here too: its work for a connection is handed out by the next
//! `conn_poll`, and its receipts never reach the host.
use crate::{Failure, failure, invalid, lg::RECEIPTS, string, unsigned};
use base64::Engine as _;
use rusthinq_broker::{
    Action, Bridge, Clock, Connection, Delivery, Disconnect, Event, Protocol, Registry, Reject,
    Sample, SessionId, Settings, Thinq1Connection, encode_publish,
};
use rusthinq_protocol::thinq1;
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

pub(crate) enum Conn {
    Thinq2(Box<Connection>),
    Thinq1(Box<Thinq1Connection>),
}
impl Conn {
    fn feed(&mut self, bytes: &[u8]) {
        match self {
            Self::Thinq2(conn) => conn.feed(bytes),
            Self::Thinq1(conn) => conn.feed(bytes),
        }
    }
    fn next_deadline(&self) -> Duration {
        match self {
            Self::Thinq2(conn) => conn.next_deadline(),
            Self::Thinq1(conn) => conn.next_deadline(),
        }
    }
    fn session(&self) -> Option<&SessionId> {
        match self {
            Self::Thinq2(conn) => conn.session(),
            Self::Thinq1(conn) => conn.session(),
        }
    }
    fn tick(&mut self, now: Duration) -> Vec<Action<u32>> {
        match self {
            Self::Thinq2(conn) => conn.tick(now),
            Self::Thinq1(conn) => conn.tick(now),
        }
    }
    fn eof(&mut self, now: Duration) -> Disconnect {
        match self {
            Self::Thinq2(conn) => conn.eof(),
            Self::Thinq1(conn) => conn.eof(now),
        }
    }
    fn finish(&mut self, registry: &mut Registry<u32>, why: Disconnect) -> Vec<Action<u32>> {
        match self {
            Self::Thinq2(conn) => conn.finish(registry, why),
            Self::Thinq1(conn) => conn.finish(registry, why),
        }
    }
}
/// A command's frame for this connection's protocol, as the daemon's hosts encode it.
pub(crate) fn frame(
    protocol: Protocol,
    device: &str,
    payload: &[u8],
    settings: &Settings,
) -> Result<Vec<u8>, Reject> {
    if payload.len() > settings.max_payload {
        return Err(Reject::PayloadExceeded);
    }
    let _: Value = serde_json::from_slice(payload).map_err(|_| Reject::InvalidJson)?;
    match protocol {
        Protocol::ThinQ2 => encode_publish(&format!("lime/devices/{device}"), payload, settings),
        Protocol::ThinQ1 => thinq1::encode(payload, settings.max_payload)
            .map_err(|_| rusthinq_protocol::mqtt::Error::Exceeded),
    }
    .map_err(|_| Reject::PayloadExceeded)
}

pub struct Broker {
    settings: Settings,
    max_connections: usize,
    generation_floor: u64,
    generation_ceiling: u64,
    registry: Option<Registry<u32>>,
    connections: HashMap<u32, Conn>,
    next: u32,
    /// What the runtime has not taken yet, when one is open.
    events: Option<Events>,
    /// The LG bridge's work for a connection, handed out by its next poll.
    deferred: HashMap<u32, Vec<Action<u32>>>,
    /// Each connection's clock, as its host last gave it.
    clocks: HashMap<u32, Duration>,
    /// How the bridge's commands went, for the bridge.
    pub(crate) bridged: VecDeque<(u64, Delivery)>,
}
/// Transport events for the runtime, bounded; what does not fit is counted.
struct Events {
    queue: VecDeque<Event>,
    capacity: usize,
    lost: u64,
}
impl Default for Broker {
    /// The daemon's defaults (`rusthinq_server::Config`).
    fn default() -> Self {
        Self {
            settings: Settings {
                max_payload: 1_000_000,
                outbound_capacity: 16,
                idle_timeout: Duration::from_secs(90),
            },
            max_connections: 256,
            generation_floor: 0,
            generation_ceiling: u64::MAX,
            registry: None,
            connections: HashMap::new(),
            next: 0,
            events: None,
            deferred: HashMap::new(),
            clocks: HashMap::new(),
            bridged: VecDeque::new(),
        }
    }
}
impl Broker {
    fn registry(&mut self) -> &mut Registry<u32> {
        let (floor, ceiling, max) = (
            self.generation_floor,
            self.generation_ceiling,
            self.max_connections,
        );
        self.registry
            .get_or_insert_with(|| Registry::new(floor, ceiling, max))
    }
    pub(crate) fn existing(&self) -> Option<&Registry<u32>> {
        self.registry.as_ref()
    }
    pub(crate) fn settings(&self) -> &Settings {
        &self.settings
    }
    /// Issue generations of this block only, and keep events for the runtime. False when
    /// connections were already admitted.
    pub(crate) fn start(&mut self, floor: u64, ceiling: u64, capacity: usize) -> bool {
        if self.registry.is_some() {
            return false;
        }
        (self.generation_floor, self.generation_ceiling) = (floor, ceiling);
        self.events = Some(Events {
            queue: VecDeque::new(),
            capacity,
            lost: 0,
        });
        self.registry();
        true
    }
    fn observe(&mut self, event: &Event) {
        if let Some(events) = &mut self.events {
            if events.queue.len() < events.capacity {
                events.queue.push_back(event.clone());
            } else {
                events.lost += 1;
            }
        }
    }
    pub(crate) fn take_lost(&mut self) -> u64 {
        self.events
            .as_mut()
            .map_or(0, |events| std::mem::take(&mut events.lost))
    }
    pub(crate) fn pending(&self) -> bool {
        !self.bridged.is_empty()
            || self
                .events
                .as_ref()
                .is_some_and(|events| !events.queue.is_empty() || events.lost > 0)
    }
    /// A bridge command (`payload`) or state change for this session, done by the connection's
    /// next poll; its connection, or `None` when it failed at once.
    pub(crate) fn bridge(
        &mut self,
        target: &SessionId,
        generation: u64,
        payload: Option<&[u8]>,
        active: bool,
        receipt: u64,
    ) -> Option<u32> {
        let Broker {
            registry,
            connections,
            deferred,
            clocks,
            bridged,
            ..
        } = self;
        let found = registry.as_ref().and_then(|registry| {
            let conn = registry.route(target).ok()?.handle;
            match connections.get_mut(&conn)? {
                Conn::Thinq2(connection) => Some((registry, conn, connection)),
                Conn::Thinq1(_) => None,
            }
        });
        let Some((registry, conn, connection)) = found else {
            bridged.push_back((receipt, Delivery::Failed));
            return None;
        };
        let now = clocks.get(&conn).copied().unwrap_or_default();
        let command = Bridge {
            target: target.clone(),
            generation,
            payload,
            active,
        };
        let actions = connection.bridge(registry, command, receipt, now);
        deferred.entry(conn).or_default().extend(actions);
        Some(conn)
    }
    /// An LG command for a ThinQ1 session, done by the connection's next poll.
    pub(crate) fn thinq1(
        &mut self,
        target: &SessionId,
        payload: &[u8],
        receipt: u64,
    ) -> Option<u32> {
        let Ok(encoded) = frame(Protocol::ThinQ1, &target.device, payload, &self.settings) else {
            self.bridged.push_back((receipt, Delivery::Failed));
            return None;
        };
        let Broker {
            registry,
            connections,
            deferred,
            bridged,
            ..
        } = self;
        let found = registry.as_ref().and_then(|registry| {
            let conn = registry.route(target).ok()?.handle;
            match connections.get_mut(&conn)? {
                Conn::Thinq1(connection) => Some((registry, conn, connection)),
                Conn::Thinq2(_) => None,
            }
        });
        let Some((registry, conn, connection)) = found else {
            bridged.push_back((receipt, Delivery::Failed));
            return None;
        };
        let actions = connection.command(registry, encoded, payload.to_vec(), receipt);
        deferred.entry(conn).or_default().extend(actions);
        Some(conn)
    }
    pub(crate) fn take_event(&mut self) -> Option<Event> {
        self.events.as_mut()?.queue.pop_front()
    }
    pub(crate) fn extend(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        self.registry().extend_generations(floor, ceiling)
    }
    /// Close exactly this session; its connection, which the host must destroy.
    pub(crate) fn close(&mut self, id: &SessionId) -> Option<u32> {
        let entry = self.registry().close(id).ok()?;
        self.observe(&Event::Down(id.clone(), Disconnect::Closed));
        Some(entry.handle)
    }
}

/// The time sample the host sends: `{mid, calendar}`, where `mid` is the wall clock in ms and
/// `calendar` is UTC `[year % 100, month0, day, hour, minute, second, weekday from Sunday]`.
struct HostClock(Option<Sample>);
impl Clock for HostClock {
    fn sample(&self) -> std::io::Result<Sample> {
        self.0
            .as_ref()
            .map(|sample| Sample {
                mid: sample.mid,
                calendar: sample.calendar,
            })
            .ok_or_else(|| std::io::Error::other("no clock sample"))
    }
}
fn clock(request: &Map<String, Value>) -> Result<HostClock, Failure> {
    let Some(clock) = request.get("clock") else {
        return Ok(HostClock(None));
    };
    let mid = clock["mid"]
        .as_u64()
        .ok_or_else(|| invalid("`clock.mid` must be a non-negative integer"))?;
    let calendar: Vec<u8> = clock["calendar"]
        .as_array()
        .filter(|parts| parts.len() == 7)
        .and_then(|parts| {
            parts
                .iter()
                .map(|part| part.as_u64().and_then(|part| u8::try_from(part).ok()))
                .collect()
        })
        .ok_or_else(|| invalid("`clock.calendar` is seven small integers"))?;
    Ok(HostClock(Some(Sample {
        mid,
        calendar: calendar.try_into().expect("seven"),
    })))
}
fn now(request: &Map<String, Value>) -> Result<Duration, Failure> {
    Ok(Duration::from_millis(unsigned(request, "now_ms")?))
}
fn conn(request: &Map<String, Value>) -> Result<u32, Failure> {
    u32::try_from(unsigned(request, "conn")?).map_err(|_| invalid("`conn` is out of range"))
}
fn session(id: &SessionId) -> Value {
    json!({ "device": id.device, "generation": id.generation })
}
fn reason(reason: &Disconnect) -> String {
    format!("{reason:?}")
}
fn event(event: &Event) -> Value {
    match event {
        Event::Up(id) => json!({ "type": "up", "session": session(id) }),
        Event::Data(id, data) => {
            json!({ "type": "data", "session": session(id), "b64": B64.encode(data) })
        }
        Event::Sent(id, data) => {
            json!({ "type": "sent", "session": session(id), "b64": B64.encode(data) })
        }
        Event::Response(id, body) => {
            json!({ "type": "response", "session": session(id), "body": body })
        }
        Event::Down(id, why) => {
            json!({ "type": "down", "session": session(id), "reason": reason(why) })
        }
        Event::Ready(id, deploy) => {
            json!({ "type": "ready", "session": session(id), "deploy": deploy })
        }
        Event::CloudBound(id, data) => {
            json!({ "type": "cloud_bound", "session": session(id), "b64": B64.encode(data) })
        }
        Event::BridgedCloudBound(id, generation, data) => json!({
            "type": "bridged_cloud_bound", "session": session(id),
            "bridge_generation": generation, "b64": B64.encode(data),
        }),
        Event::PublishIgnored(id, why, topic, data) => json!({
            "type": "publish_ignored", "session": session(id), "reason": format!("{why:?}"),
            "topic": topic, "b64": B64.encode(data),
        }),
        Event::BridgeChanged(id, generation, active) => json!({
            "type": "bridge_changed", "session": session(id),
            "bridge_generation": generation, "active": active,
        }),
        Event::Will {
            generation,
            session: id,
            message,
        } => json!({
            "type": "will", "generation": generation, "session": id.as_ref().map(session),
            "topic": message.topic, "b64": B64.encode(&message.payload),
            "qos": message.qos, "retain": message.retain,
        }),
    }
}
fn delivery(delivery: &Delivery) -> &'static str {
    match delivery {
        Delivery::Sent => "sent",
        Delivery::Failed => "failed",
        Delivery::Unknown => "unknown",
    }
}

/// Encode a batch. A `Close` ends the connection here: the close sequence follows in the
/// same list, and the connection is gone.
fn actions(broker: &mut Broker, id: u32, batch: Vec<Action<u32>>) -> (Vec<Value>, bool) {
    let mut out = Vec::new();
    for action in batch {
        match action {
            // A bridge command's write fails with its connection, which ends the bridge's
            // session: its receipt is not the host's.
            Action::Write { frame, receipt } => out.push(json!({
                "type": "write", "b64": B64.encode(frame),
                "receipt": receipt.filter(|receipt| *receipt < RECEIPTS),
            })),
            Action::Resolve(receipt, how) if receipt >= RECEIPTS => {
                broker.bridged.push_back((receipt - RECEIPTS, how));
                // Wakes the runtime, which hands it to the bridge.
                out.push(json!({ "type": "event", "event": { "type": "bridge_delivery" } }));
            }
            Action::Resolve(receipt, how) => out
                .push(json!({ "type": "resolve", "receipt": receipt, "delivery": delivery(&how) })),
            Action::Event(happened) => {
                broker.observe(&happened);
                out.push(json!({ "type": "event", "event": event(&happened) }))
            }
            Action::Diagnostic(diagnostic) => {
                out.push(json!({ "type": "diagnostic", "text": format!("{diagnostic:?}") }))
            }
            Action::Replaced(entry) => {
                out.push(json!({ "type": "replaced", "conn": entry.handle }));
                if entry.ready {
                    let down = Event::Down(entry.id, Disconnect::Closed);
                    broker.observe(&down);
                    out.push(json!({ "type": "event", "event": event(&down) }));
                }
            }
            Action::GenerationChanged { from, to } => {
                out.push(json!({ "type": "generation_changed", "from": from, "to": to }))
            }
            Action::FailQueued => out.push(json!({ "type": "fail_queued" })),
            Action::Close(why) => {
                let (finished, _) = finish(broker, id, why);
                out.extend(finished);
                return (out, true);
            }
        }
    }
    (out, false)
}
fn finish(broker: &mut Broker, id: u32, why: Disconnect) -> (Vec<Value>, bool) {
    broker.clocks.remove(&id);
    broker.deferred.remove(&id);
    let Some(mut connection) = broker.connections.remove(&id) else {
        return (Vec::new(), true);
    };
    let batch = connection.finish(broker.registry(), why.clone());
    let (mut out, _) = actions(broker, id, batch);
    out.push(json!({ "type": "closed", "reason": reason(&why) }));
    (out, true)
}
/// `actions` is null only when the core had nothing to do (`poll` returned `None`); an
/// empty list means it did work with no effect yet, and the host polls again.
fn reply(broker: &mut Broker, id: u32, batch: Option<Vec<Action<u32>>>) -> Value {
    let idle = batch.is_none();
    let (out, ended) = match batch {
        Some(batch) => actions(broker, id, batch),
        None => (Vec::new(), false),
    };
    let next_deadline = broker
        .connections
        .get(&id)
        .map(|connection| connection.next_deadline().as_millis() as u64);
    json!({
        "actions": if idle { Value::Null } else { Value::Array(out) },
        "ended": ended,
        "next_deadline_ms": next_deadline,
    })
}
fn reject(error: Reject) -> Failure {
    let kind = match error {
        Reject::WrongTransport => "wrong_transport",
        Reject::InvalidConfig => "invalid_config",
        Reject::Busy => "busy",
        Reject::StaleSession => "stale_session",
        Reject::PayloadExceeded => "payload_exceeded",
        Reject::InvalidJson => "invalid_json",
        Reject::Stopped => "stopped",
        Reject::GenerationExhausted => "generation_exhausted",
    };
    failure(kind, kind)
}
fn session_of(request: &Map<String, Value>) -> Result<SessionId, Failure> {
    Ok(SessionId {
        device: string(request, "device")?.to_owned(),
        generation: unsigned(request, "generation")?,
    })
}

/// The broker ops; `None` for an op that is not one of them.
pub(crate) fn dispatch(
    broker: &mut Broker,
    op: &str,
    request: &Map<String, Value>,
) -> Option<Result<Value, Failure>> {
    Some(match op {
        "broker_configure" => configure(broker, request),
        "conn_open" => (|| {
            let thinq1 = match request.get("protocol").and_then(Value::as_str) {
                None | Some("thinq2") => false,
                Some("thinq1") => true,
                Some(_) => return Err(invalid("`protocol` is thinq1 or thinq2")),
            };
            let generation = broker.registry().admit().map_err(reject)?;
            broker.next = broker.next.wrapping_add(1);
            let id = broker.next;
            let settings = broker.settings.clone();
            let conn = if thinq1 {
                Conn::Thinq1(Box::new(Thinq1Connection::new(generation, settings)))
            } else {
                Conn::Thinq2(Box::new(Connection::new(generation, settings)))
            };
            broker.connections.insert(id, conn);
            broker.clocks.insert(id, Duration::ZERO);
            Ok(
                json!({ "conn": id, "generation": generation, "next_deadline_ms": broker.settings.idle_timeout.as_millis() as u64 }),
            )
        })(),
        "conn_feed" => (|| {
            let id = conn(request)?;
            let data = B64
                .decode(string(request, "b64")?)
                .map_err(|_| invalid("`b64` is not base64"))?;
            connection(broker, id)?.feed(&data);
            Ok(json!({}))
        })(),
        "conn_poll" => (|| {
            let id = conn(request)?;
            let (now, clock) = (now(request)?, clock(request)?);
            connection(broker, id)?;
            broker.clocks.insert(id, now);
            if let Some(batch) = broker.deferred.remove(&id) {
                return Ok(reply(broker, id, Some(batch)));
            }
            let (registry, connection) = open(broker, id)?;
            let batch = match connection {
                Conn::Thinq2(conn) => conn.poll(registry, &id, now, &clock),
                Conn::Thinq1(conn) => conn.poll(registry, &id, now),
            };
            Ok(reply(broker, id, batch))
        })(),
        "conn_tick" => (|| {
            let id = conn(request)?;
            let now = now(request)?;
            let batch = connection(broker, id)?.tick(now);
            broker.clocks.insert(id, now);
            Ok(reply(broker, id, Some(batch)))
        })(),
        "conn_command" => (|| {
            let id = conn(request)?;
            let payload = string(request, "payload")?.as_bytes().to_vec();
            let receipt = unsigned(request, "receipt")?;
            let conn = connection(broker, id)?;
            let protocol = match conn {
                Conn::Thinq2(_) => Protocol::ThinQ2,
                Conn::Thinq1(_) => Protocol::ThinQ1,
            };
            let device = conn
                .session()
                .map(|session| session.device.clone())
                .ok_or_else(|| reject(Reject::StaleSession))?;
            // As the daemon's `send` validates before queueing.
            let frame = frame(protocol, &device, &payload, &broker.settings).map_err(reject)?;
            let (registry, connection) = open(broker, id)?;
            let batch = match connection {
                Conn::Thinq2(conn) => conn.command(registry, frame, payload, receipt),
                Conn::Thinq1(conn) => conn.command(registry, frame, payload, receipt),
            };
            Ok(reply(broker, id, Some(batch)))
        })(),
        "conn_eof" => (|| {
            let id = conn(request)?;
            let now = now(request).unwrap_or_default();
            let why = connection(broker, id)?.eof(now);
            let (out, _) = finish(broker, id, why);
            Ok(json!({ "actions": out, "ended": true, "next_deadline_ms": null }))
        })(),
        "conn_finish" => (|| {
            let id = conn(request)?;
            let why = match string(request, "reason")? {
                "closed" => Disconnect::Closed,
                "io" => Disconnect::Io,
                "write_timeout" => Disconnect::WriteTimeout,
                "idle_timeout" => Disconnect::IdleTimeout,
                _ => {
                    return Err(invalid(
                        "`reason` is closed, io, write_timeout or idle_timeout",
                    ));
                }
            };
            connection(broker, id)?;
            let (out, _) = finish(broker, id, why);
            Ok(json!({ "actions": out, "ended": true, "next_deadline_ms": null }))
        })(),
        "route" => (|| {
            let id = session_of(request)?;
            let registry = broker.registry();
            let entry = registry.route(&id).map_err(reject)?;
            Ok(json!({ "conn": entry.handle }))
        })(),
        "sessions" => Ok(json!({
            "sessions": broker.registry().snapshot().iter().map(session).collect::<Vec<_>>(),
        })),
        "session_close" => (|| {
            let id = session_of(request)?;
            let entry = broker.registry().close(&id).map_err(reject)?;
            let down = Event::Down(id, Disconnect::Closed);
            broker.observe(&down);
            Ok(json!({ "conn": entry.handle, "event": event(&down) }))
        })(),
        "broker_stop" => {
            broker.registry().stop();
            let mut open: Vec<u32> = broker.connections.keys().copied().collect();
            open.sort_unstable();
            Ok(json!({ "conns": open }))
        }
        _ => return None,
    })
}

/// An open connection with the registry it was admitted to.
fn open(broker: &mut Broker, id: u32) -> Result<(&mut Registry<u32>, &mut Conn), Failure> {
    let Broker {
        registry,
        connections,
        ..
    } = broker;
    let connection = connections
        .get_mut(&id)
        .ok_or_else(|| failure("unknown_connection", format!("connection {id} is not open")))?;
    let registry = registry
        .as_mut()
        .expect("connections are admitted by the registry");
    Ok((registry, connection))
}
fn connection(broker: &mut Broker, id: u32) -> Result<&mut Conn, Failure> {
    broker
        .connections
        .get_mut(&id)
        .ok_or_else(|| failure("unknown_connection", format!("connection {id} is not open")))
}

fn configure(broker: &mut Broker, request: &Map<String, Value>) -> Result<Value, Failure> {
    if broker.registry.is_some() {
        return Err(failure(
            "invalid_config",
            "configure the broker before the first connection",
        ));
    }
    let number = |name: &str| -> Result<Option<u64>, Failure> {
        request
            .get(name)
            .map(|value| {
                value
                    .as_u64()
                    .ok_or_else(|| invalid(format!("`{name}` must be a non-negative integer")))
            })
            .transpose()
    };
    let size = |value: u64| usize::try_from(value).map_err(|_| invalid("a size is out of range"));
    let mut next = Broker::default();
    if let Some(value) = number("max_payload")? {
        next.settings.max_payload = size(value)?;
    }
    if let Some(value) = number("outbound_capacity")? {
        next.settings.outbound_capacity = size(value)?;
    }
    if let Some(value) = number("idle_timeout_ms")? {
        next.settings.idle_timeout = Duration::from_millis(value);
    }
    if let Some(value) = number("max_connections")? {
        next.max_connections = size(value)?;
    }
    if let Some(value) = number("generation_floor")? {
        next.generation_floor = value;
    }
    if let Some(value) = number("generation_ceiling")? {
        next.generation_ceiling = value;
    }
    // The daemon's Config::validate, for the fields that apply here.
    if next.settings.max_payload == 0
        || next.settings.max_payload > i32::MAX as usize
        || next.settings.outbound_capacity == 0
        || next.max_connections == 0
        || next.settings.idle_timeout.is_zero()
        || next.generation_floor > next.generation_ceiling
    {
        return Err(failure("invalid_config", "invalid broker settings"));
    }
    *broker = next;
    Ok(json!({}))
}
