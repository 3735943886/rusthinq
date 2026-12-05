//! The app runtime over this module's broker and driver sources.
//!
//! Every op that runs the core takes `mono_ms` (since the host's own start, never backwards)
//! and `unix_ms`. Its response carries `out`, the things the host must do in order:
//!
//! - `{store: b64}`: replace the stored state atomically, then `runtime_stored`.
//! - `{send: {device, generation, payload, receipt}}`: deliver, then `runtime_delivered`.
//! - `{close: conn}`: destroy that connection's socket.
//! - `{publish: {device, generation, payload, retired}}`: a driver's publication.
//! - `{reply: {request, error, result}}`: the end of a request.
//! - `{event: {type, ...}}`: something happened; informational.
//!
//! and `more` (call `runtime_step` again soon), `next_deadline_ms` and `stopped`. One driver
//! job runs per `runtime_step`, so the host can serve its sockets in between. Broker events
//! are queued here as connections produce them and taken by the next step.
//!
//! The LG bridge, once `lg_open`ed, runs here too; its ops and `out` items are in `lg.rs`.
use crate::{
    Engine, Failure, boolean, broker::Broker, engine_error, failure, invalid, lg::Lg, string,
    unsigned,
};
use base64::Engine as _;
use rusthinq_broker::{Delivery, Metadata, Protocol, Reject, SessionId};
use rusthinq_cloud::link;
use rusthinq_lifecycle::{Action, Device, SessionKey};
use rusthinq_runtime::{
    Context, Event,
    runtime::{
        self as core, Change, Driver, Host, Input, Job, Now, Refused, Reply, Request, Revision,
        StepId, Token,
    },
    state::{GenerationBlock, Store, Write},
};
use rusthinq_scripting::{
    Compiled, Error, Host as Script, Outcome,
    drivers::{self, Memory, Settings},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    time::Duration,
};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// Queued work per script, as the daemon's worker.
const QUEUE: usize = 16;

pub(crate) struct Opening {
    store: Store,
    write: Write,
    block: GenerationBlock,
    config: core::Config,
    input_bytes: usize,
}
pub(crate) struct Open {
    core: core::Runtime,
    host: State,
}
#[derive(Default)]
pub(crate) enum Slot {
    #[default]
    None,
    /// The first generation block is being stored. Nothing is admitted until it is.
    Opening(Box<Opening>),
    Open(Box<Open>),
}
impl Slot {
    pub(crate) fn opening(&self) -> bool {
        matches!(self, Self::Opening(_))
    }
}
struct Bound {
    script: Script,
    shutdown: Option<String>,
    stopped: bool,
    queued: usize,
}
/// What the host of the core keeps between calls.
#[derive(Default)]
struct State {
    out: Vec<Value>,
    jobs: VecDeque<Job>,
    scripts: HashMap<u64, Bound>,
    /// Closed sessions whose connection has not ended.
    closing: Vec<(u64, StepId)>,
    devices: Vec<Device>,
    states: BTreeMap<String, (SessionKey, u64, bool)>,
    loaded: BTreeMap<String, (SessionKey, Revision)>,
    models: BTreeMap<String, (SessionKey, String, bool)>,
    /// The device type each appliance reported (ThinQ1 metadata).
    reported: BTreeMap<String, String>,
    /// The connection of each delivery in flight.
    deliveries: HashMap<Token, u32>,
    /// The host's request ids by token.
    requests: HashMap<Token, u64>,
    token: Token,
    /// As the daemon's worker: a larger input is refused before it is queued.
    input_bytes: usize,
    /// The LG bridge, once opened.
    lg: Option<Box<Lg>>,
    /// The host's clock as the current op gave it.
    clock: link::Now,
}
impl State {
    fn token(&mut self) -> Token {
        self.token += 1;
        self.token
    }
    fn event(&mut self, event: Value) {
        self.out.push(json!({ "event": event }));
    }
}
struct Access<'a> {
    state: &'a mut State,
    broker: &'a mut Broker,
}
fn delivery(name: &str) -> Result<Delivery, Failure> {
    match name {
        "sent" => Ok(Delivery::Sent),
        "failed" => Ok(Delivery::Failed),
        "unknown" => Ok(Delivery::Unknown),
        _ => Err(invalid("`delivery` is sent, failed or unknown")),
    }
}
impl Host for Access<'_> {
    fn sessions(&self) -> Vec<SessionId> {
        self.broker
            .existing()
            .map(|registry| registry.snapshot())
            .unwrap_or_default()
    }
    fn protocol(&self, id: &SessionId) -> Result<Protocol, Reject> {
        let registry = self.broker.existing().ok_or(Reject::StaleSession)?;
        Ok(registry.route(id)?.protocol)
    }
    fn send(&mut self, id: &SessionId, payload: &[u8]) -> Result<Token, Reject> {
        let settings = self.broker.settings();
        if payload.len() > settings.max_payload {
            return Err(Reject::PayloadExceeded);
        }
        let _: Value = serde_json::from_slice(payload).map_err(|_| Reject::InvalidJson)?;
        let capacity = settings.outbound_capacity;
        let registry = self.broker.existing().ok_or(Reject::StaleSession)?;
        let entry = registry.route(id)?;
        crate::broker::frame(entry.protocol, &id.device, payload, settings)?;
        let conn = entry.handle;
        let queued = self.state.deliveries.values().filter(|c| **c == conn);
        if queued.count() >= capacity {
            return Err(Reject::Busy);
        }
        let token = self.state.token();
        self.state.deliveries.insert(token, conn);
        self.state.out.push(json!({ "send": {
            "device": id.device, "generation": id.generation,
            "payload": String::from_utf8_lossy(payload), "receipt": token,
        }}));
        Ok(token)
    }
    fn close(&mut self, id: &SessionId) {
        if let Some(conn) = self.broker.close(id) {
            self.state.out.push(json!({ "close": conn }));
        }
    }
    fn generation_budget(&self) -> (u64, u64) {
        self.broker
            .existing()
            .map_or((0, u64::MAX), |registry| registry.generation_budget())
    }
    fn extend_generations(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        self.broker.extend(floor, ceiling)
    }
    fn publish(&mut self, ctx: &Context, payload: String, retired: bool) -> Result<(), String> {
        self.state.out.push(json!({ "publish": {
            "device": ctx.device, "generation": ctx.generation,
            "payload": payload, "retired": retired,
        }}));
        Ok(())
    }
    fn emit(&mut self, event: Event) {
        let value = match event {
            Event::Lifecycle(Action::Online { id, .. }) => {
                json!({ "type": "online", "device": id })
            }
            Event::Lifecycle(Action::Offline { id, .. }) => {
                json!({ "type": "offline", "device": id })
            }
            Event::Lifecycle(Action::Removed { id, .. }) => {
                json!({ "type": "removed", "device": id })
            }
            Event::Lifecycle(Action::ForgetFailed { id, reason, .. }) => {
                json!({ "type": "forget_failed", "device": id, "reason": reason })
            }
            Event::Lifecycle(Action::LedgerResult {
                result: Err(reason),
                ..
            }) => json!({ "type": "store_failed", "reason": reason }),
            Event::Rejected { device, reason } => {
                json!({ "type": "rejected", "device": device, "reason": reason })
            }
            Event::ScriptExecuted { context, error, .. } => json!({
                "type": "executed", "device": context.device,
                "generation": context.generation, "error": error,
            }),
            Event::ScriptStopped { context, error } => {
                json!({ "type": "script_stopped", "device": context.device, "error": error })
            }
            Event::Lost { transport_events } => {
                json!({ "type": "lost", "transport_events": transport_events })
            }
            Event::GenerationRefillFailed { reason } => {
                json!({ "type": "generation_refill_failed", "reason": reason })
            }
            _ => return,
        };
        self.state.event(value);
    }
    fn changed(&mut self, change: Change<'_>) {
        match change {
            Change::Devices(devices) => {
                if self.state.devices != devices {
                    self.state.devices = devices.to_vec();
                    self.state.event(json!({ "type": "devices" }));
                }
            }
            Change::Models(models) => self.state.models = models.clone(),
            Change::Scripts(states) => self.state.states = states.clone(),
            Change::Loaded {
                device,
                session,
                revision,
                ..
            } => {
                self.state
                    .loaded
                    .insert(device.into(), (session, revision.clone()));
            }
            Change::Metadata(metadata) => {
                self.state.reported = metadata
                    .iter()
                    .map(|(id, reported)| (id.clone(), reported.device_type.clone()))
                    .collect()
            }
            Change::Durable(_) | Change::Retired(_) | Change::RetirementFinished => {}
        }
    }
    fn start(&mut self, job: Job) -> Result<(), Refused> {
        match job {
            Job::Store(bytes) => self.state.out.push(json!({ "store": B64.encode(bytes) })),
            Job::CloseAndWait { session, step } => {
                self.close(&session);
                self.state.closing.push((session.generation, step));
            }
            Job::Deregister { step } => {
                let clock = self.state.clock;
                let lg = self
                    .state
                    .lg
                    .as_mut()
                    .ok_or_else(|| Refused::Other("the LG bridge is not open".into()))?;
                lg.deregister(step, clock);
            }
            Job::Attach {
                binding,
                compiled,
                shutdown,
                ..
            } => {
                self.state.scripts.insert(
                    binding,
                    Bound {
                        script: Script::new(*compiled),
                        shutdown,
                        stopped: false,
                        queued: 0,
                    },
                );
            }
            Job::Invoke { binding, .. } | Job::Reload { binding, .. } => {
                if let Job::Invoke {
                    function, input, ..
                } = &job
                    && (function.len() > 256 || input.len() > self.state.input_bytes)
                {
                    return Err(Refused::Script(Error::InputExceeded));
                }
                let bound = self
                    .state
                    .scripts
                    .get_mut(&binding)
                    .ok_or(Refused::Script(Error::Stale))?;
                if bound.stopped {
                    return Err(Refused::Script(Error::Stopped));
                }
                if bound.queued >= QUEUE {
                    return Err(Refused::Script(Error::Busy));
                }
                bound.queued += 1;
                self.state.jobs.push_back(job);
            }
            job => self.state.jobs.push_back(job),
        }
        Ok(())
    }
    fn request_stop(&mut self, binding: u64) {
        if let Some(bound) = self.state.scripts.get_mut(&binding) {
            bound.stopped = true;
        }
    }
    fn wanted(&self, request: Token) -> bool {
        self.state.requests.contains_key(&request)
    }
    fn resolve(&mut self, request: Token, reply: Reply) {
        let Some(request) = self.state.requests.remove(&request) else {
            return;
        };
        let (error, result) = match reply {
            Reply::Invoke(Ok(sequence)) => (Value::Null, json!(sequence)),
            Reply::Reload(Ok(generation)) => (Value::Null, json!(generation)),
            Reply::RetryPreparation(Ok(())) | Reply::Forget(Ok(())) | Reply::Attach(Ok(())) => {
                (Value::Null, Value::Null)
            }
            Reply::Invoke(Err(error))
            | Reply::Reload(Err(error))
            | Reply::RetryPreparation(Err(error))
            | Reply::Attach(Err(error)) => (engine_error(&error), Value::Null),
            Reply::Forget(Err(error)) => (
                json!({ "kind": "stale", "message": format!("{error:?}") }),
                Value::Null,
            ),
            // Not requested here.
            Reply::Send(_) | Reply::Inject(_) => return,
        };
        self.state
            .out
            .push(json!({ "reply": { "request": request, "error": error, "result": result } }));
    }
    fn quiesce(&mut self, id: &str, incarnation: Option<u64>) -> Result<bool, String> {
        match self.state.lg.as_mut() {
            Some(lg) => lg.bridge.quiesce(id, incarnation),
            None => Ok(false),
        }
    }
    fn ready(&mut self, id: &SessionId, deploy: &Value) -> Result<(), String> {
        let clock = self.state.clock;
        match self.state.lg.as_mut() {
            Some(lg) => lg.ready(id, deploy, clock),
            None => Ok(()),
        }
    }
}
fn prepare(
    sources: &Memory,
    settings: &Settings,
    driver: &Driver,
    unix_ms: u64,
) -> Result<Box<Compiled>, Error> {
    drivers::prepare(
        sources,
        settings,
        drivers::Request {
            id: &driver.device,
            model: &driver.model,
            thinq2: driver.thinq2,
            consumer: true,
            metadata: driver
                .metadata
                .as_ref()
                .map(|(name, version)| (name.as_str(), version.as_str())),
            message_seed: i64::try_from(unix_ms).unwrap_or(i64::MAX),
        },
    )
    .map(Box::new)
}
impl State {
    /// Run one queued job. What a stopped script has not begun is not run.
    fn run(
        &mut self,
        job: Job,
        sources: &Memory,
        settings: &Settings,
        unix_ms: u64,
    ) -> Option<Input> {
        Some(match job {
            Job::Prepare { session, driver } => Input::Prepared {
                result: prepare(sources, settings, &driver, unix_ms),
                device: driver.device,
                session,
                model: driver.model,
            },
            Job::PrepareReload { request, driver } => Input::ReloadPrepared {
                request,
                result: prepare(sources, settings, &driver, unix_ms),
            },
            Job::Invoke {
                sequence,
                binding,
                generation,
                function,
                input,
            } => {
                let refused = |error| Outcome {
                    generation,
                    outputs: Vec::new(),
                    error: Some(error),
                };
                let outcome = match self.scripts.get_mut(&binding) {
                    None => refused(Error::Stopped),
                    Some(bound) => {
                        bound.queued = bound.queued.saturating_sub(1);
                        if bound.stopped {
                            refused(Error::Stopped)
                        } else {
                            bound.script.invoke(generation, &function, &input)
                        }
                    }
                };
                Input::Invoked {
                    sequence,
                    result: Ok(outcome),
                }
            }
            Job::Reload {
                binding,
                generation,
                compiled,
            } => {
                let result = match self.scripts.get_mut(&binding) {
                    None => Err(Error::Stopped),
                    Some(bound) => {
                        bound.queued = bound.queued.saturating_sub(1);
                        if bound.stopped {
                            Err(Error::Stopped)
                        } else if bound.script.generation() != generation {
                            Err(Error::Stale)
                        } else {
                            bound.script.reload(*compiled)
                        }
                    }
                };
                Input::Reloaded { binding, result }
            }
            Job::Retire { binding } => Input::Retired {
                binding,
                result: Ok(self.scripts.remove(&binding).and_then(|mut bound| {
                    let function = bound.shutdown.take()?;
                    let generation = bound.script.generation();
                    Some(bound.script.invoke(generation, &function, ""))
                })),
            },
            Job::Store(_)
            | Job::CloseAndWait { .. }
            | Job::Deregister { .. }
            | Job::Attach { .. } => return None,
        })
    }
}
fn now(request: &Map<String, Value>) -> Result<(Now, u64), Failure> {
    let unix_ms = unsigned(request, "unix_ms")?;
    let mono = Duration::from_millis(unsigned(request, "mono_ms")?);
    Ok((
        Now {
            mono,
            unix_secs: unix_ms / 1000,
        },
        unix_ms,
    ))
}
fn not_open() -> Failure {
    failure("not_open", "no runtime is open")
}
fn number(request: &Map<String, Value>, name: &str, default: u64) -> Result<u64, Failure> {
    if request.contains_key(name) {
        unsigned(request, name)
    } else {
        Ok(default)
    }
}
/// The connection of this session's generation is gone.
fn ended(broker: &Broker, generation: u64) -> bool {
    broker
        .existing()
        .is_none_or(|registry| !registry.is_active(generation))
}
impl Open {
    fn input(&mut self, broker: &mut Broker, input: Input, now: Now) {
        let Open { core, host: state } = self;
        core.input(&mut Access { state, broker }, input, now);
    }
    fn reply(&mut self, broker: &mut Broker) -> Value {
        self.bridge(broker);
        // A session without a connection has ended already: nothing else will bring a step.
        let pending = broker.pending()
            || !self.host.jobs.is_empty()
            || self.host.closing.iter().any(|(id, _)| ended(broker, *id));
        let lg = self
            .host
            .lg
            .as_ref()
            .and_then(|lg| lg.bridge.next_deadline());
        let deadline = [self.core.next_deadline(), lg].into_iter().flatten().min();
        json!({
            "out": std::mem::take(&mut self.host.out),
            "more": pending,
            "next_deadline_ms": deadline.map(|at| at.as_millis() as u64),
            "stopped": self.core.stopped(),
        })
    }
    /// Tell the bridge what the runtime knows, carry out what it said, and give the runtime
    /// the deregistrations it finished, until nothing more comes of it.
    fn bridge(&mut self, broker: &mut Broker) {
        let clock = self.host.clock;
        let now = Now {
            mono: clock.mono,
            unix_secs: clock.unix_ms / 1000,
        };
        loop {
            let facts = self.facts();
            let Some(lg) = self.host.lg.as_mut() else {
                return;
            };
            lg.appliances(facts, clock);
            let steps = lg.flush(broker, &mut self.host.out, clock);
            if steps.is_empty() {
                return;
            }
            for (step, result) in steps {
                self.input(broker, Input::Step { step, result }, now);
            }
        }
    }
    /// What the bridge needs to know of each appliance.
    fn facts(&self) -> BTreeMap<String, link::Appliance> {
        let metadata = &self.core.state().metadata;
        self.host
            .devices
            .iter()
            .map(|device| {
                let id = &device.entry.id;
                let appliance = link::Appliance::from_known(link::Known {
                    incarnation: device.entry.incarnation,
                    online: device.online,
                    removing: device.removal.is_some(),
                    session: device.session.map(|session| session.generation),
                    chosen: self
                        .host
                        .models
                        .get(id)
                        .map(|(key, model, thinq2)| (key.generation, model.as_str(), *thinq2)),
                    driver: self.host.states.get(id).map(|(key, _, _)| key.generation),
                    stored: metadata.get(id).map(|stored| link::Stored {
                        incarnation: stored.incarnation,
                        model_name: &stored.model_name,
                        device_type: &stored.device_type,
                        thinq2: stored.thinq2,
                    }),
                    reported_type: self.host.reported.get(id).map(String::as_str),
                });
                (id.clone(), appliance)
            })
            .collect()
    }
    /// What became ready outside the core.
    fn gather(&mut self, broker: &mut Broker, now: Now) {
        let clock = self.host.clock;
        let lost = broker.take_lost();
        while let Some(event) = broker.take_event() {
            if let Some(lg) = self.host.lg.as_mut() {
                lg.event(&event, clock);
            }
            self.input(broker, Input::Transport(event), now);
        }
        if lost > 0 {
            if let Some(lg) = self.host.lg.as_mut() {
                lg.bridge.lost(clock);
            }
            self.input(broker, Input::Lost(lost), now);
        }
        while let Some((receipt, delivery)) = broker.bridged.pop_front() {
            if let Some(lg) = self.host.lg.as_mut() {
                lg.bridge
                    .delivered(receipt, crate::lg::delivery(delivery), clock);
            }
        }
        if let Some(lg) = self.host.lg.as_mut()
            && lg
                .bridge
                .next_deadline()
                .is_some_and(|deadline| deadline <= clock.mono)
        {
            lg.bridge.tick(clock);
        }
        let (done, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.host.closing)
            .into_iter()
            .partition(|(generation, _)| ended(broker, *generation));
        self.host.closing = waiting;
        for (_, step) in done {
            let result = Ok(());
            self.input(broker, Input::Step { step, result }, now);
        }
        if self
            .core
            .next_deadline()
            .is_some_and(|deadline| deadline <= now.mono)
        {
            self.input(broker, Input::Tick, now);
        }
    }
    fn request(&mut self, broker: &mut Broker, id: u64, request: Request, now: Now) {
        let token = self.host.token();
        self.host.requests.insert(token, id);
        self.input(broker, Input::Request(token, request), now);
    }
}

/// The runtime ops; `None` for an op that is not one of them.
pub(crate) fn dispatch(
    engine: &mut Engine,
    op: &str,
    request: &Map<String, Value>,
) -> Option<Result<Value, Failure>> {
    let Engine {
        settings,
        sources,
        broker,
        runtime,
        ..
    } = engine;
    Some(match op {
        "runtime_open" => open(runtime, settings, broker, request),
        "runtime_stored" => stored(runtime, broker, request),
        "runtime_step" => with(runtime, broker, request, |open, broker, (now, unix_ms)| {
            open.gather(broker, now);
            // Nothing but a reload's own job can finish it, so it goes first.
            let next = if open.core.reloading() {
                let found = open
                    .host
                    .jobs
                    .iter()
                    .position(|job| matches!(job, Job::Reload { .. }));
                found.and_then(|at| reload_turn(&open.host.jobs, at))
            } else {
                None
            }
            .unwrap_or(0);
            if let Some(job) = open.host.jobs.remove(next)
                && let Some(input) = open.host.run(job, sources, settings, unix_ms)
            {
                open.input(broker, input, now);
            }
            Ok(())
        }),
        "runtime_metadata" => with(runtime, broker, request, |open, broker, (now, _)| {
            let text = |name| string(request, name).map(str::to_owned);
            let metadata = Metadata {
                device_id: text("device_id")?,
                model_name: text("model_name")?,
                device_type: text("device_type")?,
                model_id: text("model_id")?,
                sw_version: text("sw_version")?,
            };
            open.input(broker, Input::Metadata(metadata), now);
            Ok(())
        }),
        "runtime_delivered" => with(runtime, broker, request, |open, broker, (now, _)| {
            let token = unsigned(request, "receipt")?;
            let delivery = delivery(string(request, "delivery")?)?;
            open.host.deliveries.remove(&token);
            open.input(broker, Input::Delivered { token, delivery }, now);
            Ok(())
        }),
        "runtime_command" => with(runtime, broker, request, |open, broker, (now, _)| {
            let (device, prop, value) = (
                string(request, "device")?,
                string(request, "prop")?,
                string(request, "value")?,
            );
            let id = unsigned(request, "request")?;
            let (session, generation, failed) =
                *open.host.states.get(device).ok_or_else(|| {
                    failure("unknown_device", "the device has no driver attached")
                })?;
            if failed {
                return Err(failure("faulted", "the device's driver has failed"));
            }
            let request = Request::Invoke {
                device: device.into(),
                session,
                generation,
                function: "__command".into(),
                input: json!({ "prop": prop, "value": value }).to_string(),
            };
            open.request(broker, id, request, now);
            Ok(())
        }),
        "runtime_reload" => with(runtime, broker, request, |open, broker, (now, _)| {
            let device = string(request, "device")?;
            let id = unsigned(request, "request")?;
            let request = if let Some((session, generation, _)) = open.host.states.get(device) {
                Request::PrepareReload {
                    device: device.into(),
                    session: *session,
                    generation: *generation,
                }
            } else {
                // No driver is attached: preparation may have failed for this session.
                let session = open
                    .host
                    .devices
                    .iter()
                    .find(|known| known.entry.id == device)
                    .and_then(|known| known.session)
                    .ok_or_else(|| failure("unknown_device", "the device is not connected"))?;
                Request::RetryPreparation {
                    device: device.into(),
                    session,
                }
            };
            open.request(broker, id, request, now);
            Ok(())
        }),
        "runtime_forget" => with(runtime, broker, request, |open, broker, (now, _)| {
            let device = string(request, "device")?;
            let id = unsigned(request, "request")?;
            let incarnation = open
                .host
                .devices
                .iter()
                .find(|known| known.entry.id == device)
                .map(|known| known.entry.incarnation)
                .ok_or_else(|| failure("unknown_device", "the device is not known"))?;
            let request = Request::Forget {
                id: device.into(),
                incarnation,
            };
            open.request(broker, id, request, now);
            Ok(())
        }),
        "runtime_stop" => with(runtime, broker, request, |open, broker, (now, _)| {
            open.gather(broker, now);
            open.input(broker, Input::Stop, now);
            Ok(())
        }),
        "runtime_devices" => match runtime {
            Slot::Open(open) => Ok(devices(open)),
            _ => Err(not_open()),
        },
        "lg_open" => with(runtime, broker, request, |open, _, _| {
            if open.host.lg.is_some() {
                return Err(failure("already_open", "the LG bridge is open"));
            }
            open.host.lg = Some(Box::new(Lg::open(request, open.host.clock)?));
            Ok(())
        }),
        "lg_command" => with_lg(runtime, broker, request, Lg::command),
        "lg_answer" => with_lg(runtime, broker, request, Lg::answer),
        "lg_stored" => with_lg(runtime, broker, request, Lg::stored),
        "lg_credentials_stored" => with_lg(runtime, broker, request, Lg::credentials_stored),
        "lg_socket" => with_lg(runtime, broker, request, Lg::socket),
        "lg_firmware_route" => with_lg_now(runtime, |lg| lg.firmware_route(request)),
        "lg_firmware_handshake" => with_lg_now(runtime, |lg| lg.firmware_handshake(request)),
        // The daemon's relay limits, for `js/firmware.mjs`'s front door.
        "lg_firmware_limits" => Ok(json!({
            "relays": rusthinq_cloud::firmware::RELAYS,
            "timeout_ms": rusthinq_cloud::firmware::CONNECT.as_millis() as u64,
        })),
        "lg_status" => match runtime {
            Slot::Open(open) => open
                .host
                .lg
                .as_ref()
                .map(|lg| lg.status())
                .ok_or_else(lg_not_open),
            _ => Err(not_open()),
        },
        _ => return None,
    })
}
/// The reload itself, or the first job of the same script queued before it.
fn reload_turn(jobs: &VecDeque<Job>, reload: usize) -> Option<usize> {
    let Job::Reload { binding, .. } = &jobs[reload] else {
        return None;
    };
    jobs.iter().take(reload + 1).position(|job| {
        matches!(
            job,
            Job::Invoke { binding: other, .. } | Job::Reload { binding: other, .. }
                if other == binding
        )
    })
}
fn with(
    runtime: &mut Slot,
    broker: &mut Broker,
    request: &Map<String, Value>,
    run: impl FnOnce(&mut Open, &mut Broker, (Now, u64)) -> Result<(), Failure>,
) -> Result<Value, Failure> {
    let Slot::Open(open) = runtime else {
        return Err(not_open());
    };
    let now = now(request)?;
    open.host.clock = link::Now {
        mono: now.0.mono,
        unix_ms: now.1,
    };
    run(open, broker, now)?;
    Ok(open.reply(broker))
}
/// An op of the open bridge that answers at once and starts nothing.
fn with_lg_now(
    runtime: &mut Slot,
    run: impl FnOnce(&mut Lg) -> Result<Value, Failure>,
) -> Result<Value, Failure> {
    let Slot::Open(open) = runtime else {
        return Err(not_open());
    };
    run(open.host.lg.as_mut().ok_or_else(lg_not_open)?)
}
fn lg_not_open() -> Failure {
    failure("not_open", "the LG bridge is not open")
}
/// An op of the open bridge; it answers like `runtime_step`.
fn with_lg(
    runtime: &mut Slot,
    broker: &mut Broker,
    request: &Map<String, Value>,
    run: impl FnOnce(&mut Lg, &Map<String, Value>, link::Now) -> Result<(), Failure>,
) -> Result<Value, Failure> {
    with(runtime, broker, request, |open, broker, (now, _)| {
        open.gather(broker, now);
        let clock = open.host.clock;
        let lg = open.host.lg.as_mut().ok_or_else(lg_not_open)?;
        run(lg, request, clock)
    })
}
/// Reserve a generation block first: numbers never repeat across restarts, so nothing is
/// admitted until the host confirmed the write (`runtime_stored`).
fn open(
    slot: &mut Slot,
    settings: &Settings,
    broker: &Broker,
    request: &Map<String, Value>,
) -> Result<Value, Failure> {
    if !matches!(slot, Slot::None) {
        return Err(failure("already_open", "a runtime is open"));
    }
    if broker.existing().is_some() {
        return Err(failure(
            "invalid_config",
            "open the runtime before the first connection",
        ));
    }
    let bytes = match request.get("state_b64") {
        None | Some(Value::Null) => None,
        Some(_) => Some(
            B64.decode(string(request, "state_b64")?)
                .map_err(|_| invalid("`state_b64` is not base64"))?,
        ),
    };
    let size = |value: u64| usize::try_from(value).map_err(|_| invalid("a size is out of range"));
    let capacity = size(number(request, "capacity", 256)?)?;
    let reservation = number(request, "reservation", 1_000_000)?;
    let low_water = number(request, "low_water", 1_000)?;
    let config = core::Config {
        grace: Duration::from_millis(number(request, "grace_ms", 10_000)?),
        event_capacity: size(number(request, "event_capacity", 1024)?)?,
        message_seed: unsigned(request, "unix_ms")?,
        refill: Some((reservation, low_water)),
        scripts: Some(capacity),
        drivers: boolean(request, "drivers", true)?.then(|| settings.bindings.clone()),
        consumer: true,
    };
    if config.event_capacity == 0 || low_water >= reservation {
        return Err(failure("invalid_config", "invalid runtime settings"));
    }
    let state = |error: std::io::Error| failure("state", error.to_string());
    let mut store = Store::open(bytes.as_deref(), capacity).map_err(state)?;
    let (block, write) = store.reserve_generations(reservation).map_err(state)?;
    let out = json!([{ "store": B64.encode(write.bytes()) }]);
    *slot = Slot::Opening(Box::new(Opening {
        store,
        write,
        block,
        config,
        input_bytes: settings.limits.input_bytes,
    }));
    Ok(json!({ "out": out, "more": false, "next_deadline_ms": null, "stopped": false }))
}
/// `error` is null once the bytes are durable. Anything else means it is unknown which bytes
/// are stored: a failed opening is closed again, and an open runtime writes nothing more.
fn stored(
    slot: &mut Slot,
    broker: &mut Broker,
    request: &Map<String, Value>,
) -> Result<Value, Failure> {
    let (now, unix_ms) = now(request)?;
    let result = match request.get("error") {
        None | Some(Value::Null) => Ok(()),
        Some(_) => Err(std::io::Error::other(string(request, "error")?.to_owned())),
    };
    let opening = match std::mem::take(slot) {
        Slot::Opening(opening) => opening,
        Slot::Open(mut open) => {
            open.host.clock = link::Now {
                mono: now.mono,
                unix_ms,
            };
            open.input(broker, Input::Stored(result), now);
            let reply = open.reply(broker);
            *slot = Slot::Open(open);
            return Ok(reply);
        }
        Slot::None => return Err(not_open()),
    };
    let Opening {
        mut store,
        write,
        block,
        config,
        input_bytes,
    } = *opening;
    let state = |error: std::io::Error| failure("state", error.to_string());
    store.finished(write, result).map_err(state)?;
    let capacity = config.event_capacity;
    let core = core::Runtime::new(config, store, now).map_err(state)?;
    if !broker.start(block.floor, block.ceiling, capacity) {
        return Err(failure(
            "invalid_config",
            "connections were already admitted",
        ));
    }
    let mut open = Open {
        core,
        host: State {
            input_bytes,
            clock: link::Now {
                mono: now.mono,
                unix_ms,
            },
            ..State::default()
        },
    };
    open.input(broker, Input::Start, now);
    let reply = open.reply(broker);
    *slot = Slot::Open(Box::new(open));
    Ok(reply)
}
fn devices(open: &Open) -> Value {
    let devices: Vec<_> = open
        .host
        .devices
        .iter()
        .map(|device| {
            let id = &device.entry.id;
            let script = open.host.states.get(id);
            let meta = open.core.state().metadata.get(id);
            let loaded = open
                .host
                .loaded
                .get(id)
                .filter(|(session, _)| device.session == Some(*session));
            json!({
                "id": id,
                "online": device.online,
                "generation": device.session.map(|session| session.generation),
                "incarnation": device.entry.incarnation,
                "removing": device.removal.is_some(),
                "model": open.host.models.get(id).map(|(_, model, _)| model),
                "model_name": meta.map(|meta| &meta.model_name),
                "sw_version": meta.map(|meta| &meta.sw_version),
                "device_type": meta.map(|meta| &meta.device_type),
                "last_seen_unix": meta.map(|meta| meta.last_seen_unix),
                "driver": script.map(|(_, generation, failed)| json!({
                    "generation": generation,
                    "failed": failed,
                    "identity": loaded
                        .and_then(|(_, revision)| revision.as_ref())
                        .and_then(|(_, identity)| identity.as_deref())
                        .map(crate::identity),
                })),
            })
        })
        .collect();
    json!({ "devices": devices })
}
