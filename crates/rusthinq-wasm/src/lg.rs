//! The LG bridge (`rusthinq_cloud::link::Bridge`) inside the open runtime: the account, the
//! pairings and one cloud session per enabled appliance, fed from what the runtime knows and
//! from the broker's events, its appliance commands sent through the broker here.
//!
//! The ops (`mono_ms` and `unix_ms` as the runtime's; each answers like `runtime_step`):
//!
//! - `lg_open {client_id, pairings_b64?, credentials?: {country, refresh}}`: after
//!   `runtime_open`, with what `lg_store` and `lg_credentials` last saved. `client_id` is 64
//!   random hex digits; a new one each start is fine, as the daemon does.
//! - `lg_command {request, command, ...}`: the account as the daemon's: `login {country}` →
//!   `{url}` (LG's sign-in page), `complete {url}` (the URL the sign-in ended on), `refresh`,
//!   `logout` (at once: what was asked before it is cancelled); the devices: `pair {device,
//!   alias, model?, device_type?, thinq2?}`, `adopt {device, archive}`, `enable {device,
//!   enabled}`, `unpair {device}`, the device's incarnation the runtime's unless given. A
//!   `reply` ends it.
//! - `lg_answer {id, answer}`: an `lg_effect`'s answer, as `cloud_resume`'s.
//! - `lg_stored {id, error?}`: after `lg_store`; `lg_credentials_stored {id, error?}` after
//!   `lg_credentials`.
//! - `lg_socket {conn, event: connected | data | closed, b64?, error?, rejected?}`.
//! - `lg_status` → `{account, devices}`.
//! - `lg_firmware_route {mono_ms, hello_b64}`: where a TLS connection on the HTTPS port goes,
//!   from the bytes read so far → `{incomplete: true}` (read more), `{refuse: true}` (not a
//!   ClientHello: close it), `{relay: host}` (a firmware download: pipe the bytes read and
//!   the rest, untouched, to `host`:443, resolved so it reaches LG's real server) or `{local:
//!   name | null}` (answer it here). `lg_firmware_handshake {mono_ms, name, ok}` once a local
//!   handshake for `name` ended: a failure lets the appliance's retry through. `lg_open`'s
//!   `local_names` are this host's own server names, never relayed. LG commands teach it the
//!   firmware hosts before they reach the appliance, as the daemon's relay
//!   (`rusthinq_cloud::firmware`).
//!
//! What the host does, in `out` among the runtime's items:
//!
//! - `{lg_effect: {id, send | random | key | sign | encrypt | verify}}`: as `cloud_flow`'s.
//! - `{lg_store: {id, b64}}`: replace the stored pairings atomically, then `lg_stored`.
//! - `{lg_credentials: {id, credentials: {country, refresh} | null}}`: replace (or delete) the
//!   stored account atomically, in the order asked, then `lg_credentials_stored`. A sign-in
//!   is used only once its credentials are stored.
//! - `{lg_connect: {conn, device, host, port, ca, certificate, key}}`: TCP and TLS 1.2+ to
//!   `host`, verified against `ca` (the system roots when null) for the name `host`,
//!   presenting `certificate` (a PEM chain) with `key` when given, within 10 s.
//! - `{lg_write: {conn, b64}}` and `{lg_close: conn}`.
//! - `{poll: conn}`: the broker has work for that appliance connection (`conn_poll`).
//! - events `lg_status {device}`, `lg_account`, `lg_inventory {devices}` and `lg_log {level,
//!   device, message, fields}`.
use crate::{Failure, broker::Broker, cloud, failure, invalid, string, unsigned};
use base64::Engine as _;
use rusthinq_broker::{Event, SessionId};
use rusthinq_cloud::{
    account::Credentials,
    bridge::Local,
    firmware::{Hosts, Route},
    link::{self, Appliance, Bridge, Command, Output, Pair, Socket, Uplink},
};
use rusthinq_protocol::client_hello::Hello;
use rusthinq_runtime::runtime::StepId;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// Broker receipts at and above this are the bridge's; they never reach the host.
pub(crate) const RECEIPTS: u64 = 1 << 62;
/// The runtime's deregistrations, as bridge requests.
const STEPS: u64 = 1 << 62;

pub(crate) struct Lg {
    pub(crate) bridge: Bridge,
    /// What each effect in flight is, to read its answer.
    kinds: HashMap<u64, cloud::Kind>,
    /// What the bridge was last told of each appliance.
    told: BTreeMap<String, Appliance>,
    steps: HashMap<u64, StepId>,
    next: u64,
    /// Which firmware downloads go to LG's real servers.
    firmware: Hosts,
}
/// Firmware hosts remembered, as the daemon's relay.
const FIRMWARE_HOSTS: usize = 256;
/// The longest ClientHello read, as the daemon's front door.
const MAX_HELLO: usize = 65536;
fn millis(now: link::Now) -> u64 {
    u64::try_from(now.mono.as_millis()).unwrap_or(u64::MAX)
}
fn failure_json(failure: &link::Failure) -> Value {
    json!({ "kind": failure.kind, "message": failure.message })
}
pub(crate) fn delivery(delivery: rusthinq_broker::Delivery) -> link::Delivery {
    match delivery {
        rusthinq_broker::Delivery::Sent => link::Delivery::Sent,
        rusthinq_broker::Delivery::Failed => link::Delivery::Failed,
        rusthinq_broker::Delivery::Unknown => link::Delivery::Unknown,
    }
}
fn local(id: &SessionId) -> Local {
    Local {
        device: id.device.clone(),
        generation: id.generation,
    }
}
fn optional<'a>(request: &'a Map<String, Value>, name: &str) -> Result<Option<&'a str>, Failure> {
    match request.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => string(request, name).map(Some),
    }
}

impl Lg {
    pub(crate) fn open(request: &Map<String, Value>, now: link::Now) -> Result<Self, Failure> {
        let pairings = optional(request, "pairings_b64")?
            .map(|text| {
                B64.decode(text)
                    .map_err(|_| invalid("`pairings_b64` is not base64"))
            })
            .transpose()?;
        let credentials = match request.get("credentials") {
            None | Some(Value::Null) => None,
            Some(Value::Object(stored)) => Some(Credentials {
                country: string(stored, "country")?.to_owned(),
                refresh: string(stored, "refresh")?.to_owned(),
            }),
            Some(_) => return Err(invalid("`credentials` is {country, refresh} or null")),
        };
        let mut bridge = Bridge::new(
            string(request, "client_id")?,
            pairings.as_deref(),
            credentials,
            now,
        )
        .map_err(|error| failure(error.kind, error.message))?;
        bridge.tick(now);
        let mut firmware =
            Hosts::new(FIRMWARE_HOSTS).map_err(|_| failure("invalid", "firmware hosts"))?;
        let names = match request.get("local_names") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(names)) => names
                .iter()
                .map(Value::as_str)
                .collect::<Option<_>>()
                .ok_or_else(|| invalid("`local_names` must be strings"))?,
            Some(_) => return Err(invalid("`local_names` must be an array")),
        };
        for name in names {
            firmware
                .confirm_local(name, millis(now))
                .map_err(|error| invalid(format!("local name {name}: {error:?}")))?;
        }
        Ok(Self {
            bridge,
            kinds: HashMap::new(),
            told: BTreeMap::new(),
            steps: HashMap::new(),
            next: STEPS,
            firmware,
        })
    }
    /// What the runtime knows of every appliance now.
    pub(crate) fn appliances(&mut self, facts: BTreeMap<String, Appliance>, now: link::Now) {
        let gone: Vec<String> = self
            .told
            .keys()
            .filter(|device| !facts.contains_key(*device))
            .cloned()
            .collect();
        for device in gone {
            self.told.remove(&device);
            self.bridge.appliance(&device, None, now);
        }
        for (device, appliance) in facts {
            if self.told.get(&device) != Some(&appliance) {
                self.told.insert(device.clone(), appliance.clone());
                self.bridge.appliance(&device, Some(appliance), now);
            }
        }
    }
    /// A broker event, before the runtime takes it.
    pub(crate) fn event(&mut self, event: &Event, now: link::Now) {
        let (id, uplink) = match event {
            Event::BridgedCloudBound(id, generation, data) => (
                id,
                Uplink::Bridged {
                    generation: *generation,
                    payload: data.clone(),
                },
            ),
            Event::PublishIgnored(
                id,
                rusthinq_protocol::thinq2::Error::OutsideClip,
                topic,
                data,
            ) => (
                id,
                Uplink::OutsideClip {
                    topic: topic.clone(),
                    payload: data.clone(),
                },
            ),
            Event::Data(id, data) => (id, Uplink::Data(data.clone())),
            Event::Down(id, _) => (id, Uplink::Down),
            _ => return,
        };
        self.bridge.uplink(&local(id), uplink, now);
    }
    /// An appliance is Ready: its own endpoints are answered here, never relayed.
    pub(crate) fn ready(
        &mut self,
        id: &SessionId,
        deploy: &Value,
        now: link::Now,
    ) -> Result<(), String> {
        self.bridge.ready(&local(id), deploy.clone(), now);
        self.firmware
            .protect_local_endpoints(deploy, millis(now))
            .map_err(|error| format!("local endpoint protection: {error:?}"))
    }
    pub(crate) fn firmware_route(
        &mut self,
        request: &Map<String, Value>,
    ) -> Result<Value, Failure> {
        let hello = B64
            .decode(string(request, "hello_b64")?)
            .map_err(|_| invalid("`hello_b64` is not base64"))?;
        let now = unsigned(request, "mono_ms")?;
        Ok(
            match rusthinq_protocol::client_hello::parse(&hello, MAX_HELLO) {
                Ok(Hello::Incomplete) => json!({ "incomplete": true }),
                Err(_) => json!({ "refuse": true }),
                Ok(Hello::Ready(name)) => match self.firmware.front_door(name.as_deref(), now) {
                    Route::Relay(host) => json!({ "relay": host }),
                    Route::Local(name) => json!({ "local": name }),
                },
            },
        )
    }
    pub(crate) fn firmware_handshake(
        &mut self,
        request: &Map<String, Value>,
    ) -> Result<Value, Failure> {
        let name = string(request, "name")?;
        let ok = request
            .get("ok")
            .and_then(Value::as_bool)
            .ok_or_else(|| invalid("`ok` must be a boolean"))?;
        let now = unsigned(request, "mono_ms")?;
        Ok(match self.firmware.handshake(name, ok, now) {
            Ok(()) => json!({}),
            Err(error) => json!({ "error": format!("{error:?}") }),
        })
    }
    /// The runtime's deregistration of a forgotten device.
    pub(crate) fn deregister(&mut self, step: StepId, now: link::Now) {
        self.next += 1;
        let request = self.next;
        let device = step.id.clone();
        self.steps.insert(request, step);
        self.bridge.deregister(request, &device, now);
    }
    /// Carry out what the bridge said: the host's part into `out`, appliance commands through
    /// the broker. The runtime steps that finished.
    pub(crate) fn flush(
        &mut self,
        broker: &mut Broker,
        out: &mut Vec<Value>,
        now: link::Now,
    ) -> Vec<(StepId, Result<(), String>)> {
        let mut steps = Vec::new();
        loop {
            let outputs = self.bridge.take();
            if outputs.is_empty() {
                return steps;
            }
            self.carry_out(outputs, broker, out, &mut steps, now);
        }
    }
    fn carry_out(
        &mut self,
        outputs: Vec<Output>,
        broker: &mut Broker,
        out: &mut Vec<Value>,
        steps: &mut Vec<(StepId, Result<(), String>)>,
        now: link::Now,
    ) {
        // LG commands the firmware relay refused: those deliveries failed.
        let mut refused = Vec::new();
        for output in outputs {
            match output {
                Output::Effect { id, effect } => {
                    let (kind, mut value) = cloud::effect_json(effect);
                    self.kinds.insert(id, kind);
                    value["id"] = json!(id);
                    out.push(json!({ "lg_effect": value }));
                }
                Output::Store { id, bytes } => {
                    out.push(json!({ "lg_store": { "id": id, "b64": B64.encode(bytes) } }))
                }
                Output::Credentials { id, credentials } => out.push(json!({ "lg_credentials": {
                    "id": id,
                    "credentials": credentials.map(|c| json!({ "country": c.country, "refresh": c.refresh })),
                }})),
                Output::AccountReply { request, result } => {
                    let (error, result) = match result {
                        Ok(value) => (Value::Null, value),
                        Err(error) => (failure_json(&link::Failure::account(&error)), Value::Null),
                    };
                    out.push(json!({ "reply": {
                        "request": request, "error": error, "result": result,
                    }}));
                }
                Output::Connect {
                    conn,
                    device,
                    host,
                    port,
                    tls,
                } => out.push(json!({ "lg_connect": {
                    "conn": conn, "device": device, "host": host, "port": port,
                    "ca": tls.ca, "certificate": tls.certificate, "key": tls.key,
                }})),
                Output::Write { conn, bytes } => {
                    out.push(json!({ "lg_write": { "conn": conn, "b64": B64.encode(bytes) } }))
                }
                Output::Close { conn } => out.push(json!({ "lg_close": conn })),
                Output::BridgeState {
                    local,
                    generation,
                    active,
                    receipt,
                } => {
                    let target = SessionId {
                        device: local.device,
                        generation: local.generation,
                    };
                    let receipt = RECEIPTS + receipt.unwrap_or(0);
                    if let Some(conn) = broker.bridge(&target, generation, None, active, receipt) {
                        out.push(json!({ "poll": conn }));
                    }
                }
                Output::Cloud {
                    local,
                    generation,
                    payload,
                    receipt,
                } => {
                    if let Err(error) = self.firmware.learn_payload(&payload, millis(now)) {
                        refused.push((receipt, local.device.clone(), error));
                        continue;
                    }
                    let target = SessionId {
                        device: local.device,
                        generation: local.generation,
                    };
                    let receipt = RECEIPTS + receipt;
                    if let Some(conn) =
                        broker.bridge(&target, generation, Some(&payload), true, receipt)
                    {
                        out.push(json!({ "poll": conn }));
                    }
                }
                Output::Send {
                    local,
                    payload,
                    receipt,
                } => {
                    if let Err(error) = self.firmware.learn_payload(&payload, millis(now)) {
                        refused.push((receipt, local.device.clone(), error));
                        continue;
                    }
                    let target = SessionId {
                        device: local.device,
                        generation: local.generation,
                    };
                    if let Some(conn) = broker.thinq1(&target, &payload, RECEIPTS + receipt) {
                        out.push(json!({ "poll": conn }));
                    }
                }
                Output::Reply { request, result } => match self.steps.remove(&request) {
                    Some(step) => steps.push((step, result.map(|_| ()).map_err(|e| e.message))),
                    None => {
                        let (error, result) = match result {
                            Ok(value) => (Value::Null, value),
                            Err(error) => (failure_json(&error), Value::Null),
                        };
                        out.push(json!({ "reply": {
                            "request": request, "error": error, "result": result,
                        }}));
                    }
                },
                Output::Status(device) => {
                    out.push(json!({ "event": { "type": "lg_status", "device": device } }))
                }
                Output::Account => out.push(json!({ "event": { "type": "lg_account" } })),
                Output::Inventory(devices) => out.push(
                    json!({ "event": { "type": "lg_inventory", "devices": devices } }),
                ),
                Output::Log(log) => out.push(json!({ "event": log_event(&log) })),
            }
        }
        for (receipt, device, error) in refused {
            let log = rusthinq_cloud::effects::Log {
                level: link::Level::Warn,
                device: Some(device),
                message: "LG command refused by the firmware relay".into(),
                fields: json!({ "error": format!("{error:?}") }),
            };
            out.push(json!({ "event": log_event(&log) }));
            self.bridge.delivered(receipt, link::Delivery::Failed, now);
        }
    }
    pub(crate) fn status(&self) -> Value {
        json!({ "account": self.bridge.account(), "devices": self.bridge.statuses() })
    }
    pub(crate) fn answer(
        &mut self,
        request: &Map<String, Value>,
        now: link::Now,
    ) -> Result<(), Failure> {
        let id = unsigned(request, "id")?;
        let answer = request
            .get("answer")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("`answer` must be an object"))?;
        let kind = self
            .kinds
            .remove(&id)
            .ok_or_else(|| failure("unknown_effect", format!("effect {id} is not waiting")))?;
        match cloud::parse_answer(kind, answer) {
            Ok(answer) => {
                self.bridge.answer(id, answer, now);
                Ok(())
            }
            Err(error) => {
                // Keep it: the host can answer again.
                self.kinds.insert(id, kind);
                Err(error)
            }
        }
    }
    pub(crate) fn stored(
        &mut self,
        request: &Map<String, Value>,
        now: link::Now,
    ) -> Result<(), Failure> {
        let id = unsigned(request, "id")?;
        let result = match optional(request, "error")? {
            None => Ok(()),
            Some(error) => Err(error.to_owned()),
        };
        self.bridge.stored(id, result, now);
        Ok(())
    }
    pub(crate) fn credentials_stored(
        &mut self,
        request: &Map<String, Value>,
        now: link::Now,
    ) -> Result<(), Failure> {
        let id = unsigned(request, "id")?;
        let result = match optional(request, "error")? {
            None => Ok(()),
            Some(error) => Err(error.to_owned()),
        };
        self.bridge.credentials_stored(id, result, now);
        Ok(())
    }
    pub(crate) fn socket(
        &mut self,
        request: &Map<String, Value>,
        now: link::Now,
    ) -> Result<(), Failure> {
        let conn = unsigned(request, "conn")?;
        let socket = match string(request, "event")? {
            "connected" => Socket::Connected,
            "data" => Socket::Data(
                B64.decode(string(request, "b64")?)
                    .map_err(|_| invalid("`b64` is not base64"))?,
            ),
            "closed" => Socket::Closed {
                error: optional(request, "error")?.map(str::to_owned),
                rejected: request
                    .get("rejected")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            },
            _ => return Err(invalid("`event` is connected, data or closed")),
        };
        self.bridge.socket(conn, socket, now);
        Ok(())
    }
    /// `command` with what the runtime knows filling the gaps.
    pub(crate) fn command(
        &mut self,
        request: &Map<String, Value>,
        now: link::Now,
    ) -> Result<(), Failure> {
        let id = unsigned(request, "request")?;
        if id >= STEPS {
            return Err(invalid("`request` is out of range"));
        }
        let device = || string(request, "device").map(str::to_owned);
        let known = |device: &str| self.told.get(device).cloned();
        let incarnation = |device: &str| -> Result<u64, Failure> {
            match request.get("incarnation") {
                Some(_) => unsigned(request, "incarnation"),
                None => known(device)
                    .map(|appliance| appliance.incarnation)
                    .ok_or_else(|| failure("unknown_device", "the device is not known")),
            }
        };
        let command = match string(request, "command")? {
            "login" => Command::Login {
                country: string(request, "country")?.to_owned(),
            },
            "complete" => Command::Complete {
                url: string(request, "url")?.to_owned(),
            },
            "refresh" => Command::Refresh,
            "logout" => Command::Logout,
            "pair" => {
                let device = device()?;
                let appliance = known(&device).unwrap_or_default();
                let text = |name: &str, fallback: Option<String>| -> Result<String, Failure> {
                    match optional(request, name)? {
                        Some(value) => Ok(value.to_owned()),
                        None => fallback.ok_or_else(|| {
                            failure("unknown_device", format!("`{name}` is not known yet"))
                        }),
                    }
                };
                Command::Pair(Pair {
                    incarnation: incarnation(&device)?,
                    alias: string(request, "alias")?.to_owned(),
                    model: text("model", appliance.model.clone())?,
                    device_type: text("device_type", appliance.device_type.clone())?,
                    thinq2: match request.get("thinq2") {
                        Some(value) => value
                            .as_bool()
                            .ok_or_else(|| invalid("`thinq2` must be a boolean"))?,
                        None => appliance.thinq2.ok_or_else(|| {
                            failure("unknown_device", "`thinq2` is not known yet")
                        })?,
                    },
                    device,
                })
            }
            "adopt" => {
                let device = device()?;
                Command::Adopt {
                    incarnation: incarnation(&device)?,
                    archive: request
                        .get("archive")
                        .cloned()
                        .ok_or_else(|| invalid("`archive` is required"))?,
                    device,
                }
            }
            "enable" => {
                let device = device()?;
                Command::Enable {
                    incarnation: incarnation(&device)?,
                    enabled: request
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .ok_or_else(|| invalid("`enabled` must be a boolean"))?,
                    device,
                }
            }
            "unpair" => {
                let device = device()?;
                Command::Unpair {
                    incarnation: incarnation(&device)?,
                    device,
                }
            }
            _ => {
                return Err(invalid(
                    "`command` is login, complete, refresh, logout, pair, adopt, enable or unpair",
                ));
            }
        };
        self.bridge.command(id, command, now);
        Ok(())
    }
}

/// An `lg_log` event: a log line of the bridge's, for the host to write.
pub(crate) fn log_event(log: &rusthinq_cloud::effects::Log) -> Value {
    let mut event = json!(log);
    event["type"] = json!("lg_log");
    event
}
