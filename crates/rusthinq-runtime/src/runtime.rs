//! The app runtime's decisions: one input at a time, against a live host. See
//! `docs/sans-io-runtime.md` for the contract and the semantics the tests pin.
use crate::{
    Context, Event, command_payload, deploy_field, deploy_sw_version,
    state::{DeviceMetadata, GenerationBlock, State, Store, Write},
};
use base64::Engine as _;
use rusthinq_broker::{Delivery, Event as TransportEvent, Metadata, Protocol, Reject, SessionId};
use rusthinq_lifecycle::{Action, Device, Input as Lifecycle, Ledger, Model, SessionKey, Step};
#[cfg(feature = "scripting")]
use rusthinq_scripting::{Compiled, Error, Outcome, Reloaded, drivers::Identity};
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    time::Duration,
};

#[cfg(feature = "scripting")]
mod scripting;
#[cfg(all(test, feature = "scripting"))]
mod tests;

/// A host's name for a request that waits for a reply, or for a delivery.
pub type Token = u64;
/// Transport payload held while a reload is in flight.
const HELD_BYTES: usize = 1_048_576;

#[derive(Clone, Copy, Debug, Default)]
pub struct Now {
    /// Since the host's own start; never goes backwards.
    pub mono: Duration,
    /// Wall clock, for `last_seen_unix` only.
    pub unix_secs: u64,
}
#[derive(Clone, Debug)]
pub struct Config {
    pub grace: Duration,
    pub event_capacity: usize,
    /// Seeds message ids of injected packets.
    pub message_seed: u64,
    /// `(count, low_water)` for a reserved generation budget.
    pub refill: Option<(u64, u64)>,
    /// How many scripts may exist at once; none without scripts.
    #[cfg(feature = "scripting")]
    pub scripts: Option<usize>,
    /// Model bindings by device, when drivers are prepared automatically.
    #[cfg(feature = "scripting")]
    pub drivers: Option<BTreeMap<String, String>>,
    /// Whether the host consumes publications.
    #[cfg(feature = "scripting")]
    pub consumer: bool,
}
/// One lifecycle removal step, to be returned with its result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepId {
    pub id: String,
    pub incarnation: u64,
    pub operation: u64,
    pub step: Step,
}
impl StepId {
    fn result(self, result: Result<(), String>) -> Lifecycle {
        Lifecycle::StepResult {
            id: self.id,
            incarnation: self.incarnation,
            operation: self.operation,
            step: self.step,
            result,
        }
    }
}
/// The model a driver is prepared for, and what the appliance said about itself.
#[cfg(feature = "scripting")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Driver {
    pub device: String,
    pub model: String,
    pub thinq2: bool,
    /// `(model_name, sw_version)`
    pub metadata: Option<(String, String)>,
}
/// Work that finishes later. Every started job returns exactly one input, except `Attach`,
/// whose acceptance is the result.
pub enum Job {
    /// Replace the stored bytes; returns `Stored`.
    Store(Vec<u8>),
    /// Close this session and wait for it to end; returns `Step`.
    CloseAndWait { session: SessionId, step: StepId },
    /// Returns `Step`.
    Deregister { step: StepId },
    /// Returns `Prepared`.
    #[cfg(feature = "scripting")]
    Prepare { session: SessionKey, driver: Driver },
    /// Returns `ReloadPrepared`.
    #[cfg(feature = "scripting")]
    PrepareReload { request: Token, driver: Driver },
    /// `request` is the management request it came from, if any.
    #[cfg(feature = "scripting")]
    Attach {
        binding: u64,
        device: String,
        compiled: Box<Compiled>,
        shutdown: Option<String>,
        request: Option<Token>,
    },
    /// Returns `Invoked`.
    #[cfg(feature = "scripting")]
    Invoke {
        sequence: u64,
        binding: u64,
        generation: u64,
        function: String,
        input: String,
    },
    /// Returns `Reloaded`.
    #[cfg(feature = "scripting")]
    Reload {
        binding: u64,
        generation: u64,
        compiled: Box<Compiled>,
    },
    /// Join a stopped script; returns `Retired`.
    #[cfg(feature = "scripting")]
    Retire { binding: u64 },
}
/// Why a job was not started.
#[derive(Debug)]
pub enum Refused {
    #[cfg(feature = "scripting")]
    Script(Error),
    Other(String),
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(feature = "scripting")]
            Self::Script(error) => write!(f, "{error:?}"),
            Self::Other(reason) => f.write_str(reason),
        }
    }
}
#[cfg(feature = "scripting")]
impl Refused {
    fn script(self) -> Error {
        match self {
            Self::Script(error) => error,
            Self::Other(reason) => Error::Worker(reason),
        }
    }
}
/// What other parts of the host may read, named before the events and publications that
/// depend on it.
pub enum Change<'a> {
    /// Session, presence or removal of any device.
    Devices(&'a [Device]),
    /// The state known to be durable.
    Durable(&'a State),
    /// The model each device's driver is chosen by, with its session and protocol.
    Models(&'a BTreeMap<String, (SessionKey, String, bool)>),
    /// What ThinQ1 appliances told over HTTP.
    Metadata(&'a BTreeMap<String, Metadata>),
    /// `(session, generation, failed)` by device.
    #[cfg(feature = "scripting")]
    Scripts(&'a BTreeMap<String, (SessionKey, u64, bool)>),
    /// Contexts whose `on_drop` output may be published.
    #[cfg(feature = "scripting")]
    Retired(&'a BTreeMap<String, Context>),
    /// A retired script was joined.
    #[cfg(feature = "scripting")]
    RetirementFinished,
    /// The driver bundle a script generation was built from; none for a plain script.
    #[cfg(feature = "scripting")]
    Loaded {
        device: &'a str,
        session: SessionKey,
        generation: u64,
        revision: &'a Revision,
    },
}
#[cfg(feature = "scripting")]
pub type Revision = Option<(u64, Option<std::sync::Arc<Identity>>)>;
/// A host's immediate calls. Each returns at once, does no waiting I/O and must not call the
/// runtime: what a call produces is fed as a later input.
pub trait Host {
    /// Current sessions, from the live registry.
    fn sessions(&self) -> Vec<SessionId>;
    fn protocol(&self, id: &SessionId) -> Result<Protocol, Reject>;
    /// Returns the token its `Delivered` will carry.
    fn send(&mut self, id: &SessionId, payload: &[u8]) -> Result<Token, Reject>;
    /// Removes exactly this session at once. Its `Down` is a later input.
    fn close(&mut self, id: &SessionId);
    fn generation_budget(&self) -> (u64, u64);
    fn extend_generations(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject>;

    /// `retired` output was held until its device was reported offline.
    fn publish(&mut self, ctx: &Context, payload: String, retired: bool) -> Result<(), String>;
    fn emit(&mut self, event: Event);
    fn changed(&mut self, change: Change<'_>);

    /// Queue a job, or refuse it.
    fn start(&mut self, job: Job) -> Result<(), Refused>;
    /// Run no more work of this script that has not begun.
    fn request_stop(&mut self, _binding: u64) {}
    /// Whether the host can run one more script.
    fn script_slot(&self) -> bool {
        true
    }

    /// Whether the caller still waits for its reply.
    fn wanted(&self, request: Token) -> bool;
    fn resolve(&mut self, request: Token, reply: Reply);

    /// Before a removal: stop the device's bridge. Whether a registration must be
    /// deregistered, or why the removal is refused.
    fn quiesce(&mut self, _id: &str, _incarnation: Option<u64>) -> Result<bool, String> {
        Ok(false)
    }
    /// A current session finished provisioning. An error is reported, not fatal.
    fn ready(&mut self, _id: &SessionId, _deploy: &Value) -> Result<(), String> {
        Ok(())
    }
}
/// A management request.
pub enum Request {
    Forget {
        id: String,
        incarnation: u64,
    },
    Send {
        id: String,
        session: SessionKey,
        payload: Vec<u8>,
        thinq2: bool,
    },
    Inject {
        id: String,
        session: SessionKey,
        data: Vec<u8>,
        to_device: bool,
    },
    #[cfg(feature = "scripting")]
    Attach {
        device: String,
        session: SessionKey,
        compiled: Box<Compiled>,
        callbacks: crate::Callbacks,
    },
    #[cfg(feature = "scripting")]
    Reload {
        device: String,
        session: SessionKey,
        generation: u64,
        compiled: Box<Compiled>,
        /// A driver, whose `__init` runs again.
        initialize: bool,
    },
    /// Prepare the device's driver again and reload it.
    #[cfg(feature = "scripting")]
    PrepareReload {
        device: String,
        session: SessionKey,
        generation: u64,
    },
    /// Prepare again a device whose preparation failed for `session`.
    #[cfg(feature = "scripting")]
    RetryPreparation {
        device: String,
        session: SessionKey,
    },
    #[cfg(feature = "scripting")]
    Invoke {
        device: String,
        session: SessionKey,
        generation: u64,
        function: String,
        input: String,
    },
}
#[derive(Debug, PartialEq)]
pub enum Reply {
    Forget(Result<(), Reject>),
    Send(Result<Token, Reject>),
    Inject(Result<Option<Token>, Reject>),
    #[cfg(feature = "scripting")]
    Attach(Result<(), Error>),
    #[cfg(feature = "scripting")]
    Reload(Result<u64, Error>),
    #[cfg(feature = "scripting")]
    RetryPreparation(Result<(), Error>),
    #[cfg(feature = "scripting")]
    Invoke(Result<u64, Error>),
}
#[derive(Clone, Copy)]
enum Refusal {
    Busy,
    Stopped,
}
impl Request {
    fn refused(&self, why: Refusal) -> Reply {
        let reject = match why {
            Refusal::Busy => Reject::Busy,
            Refusal::Stopped => Reject::Stopped,
        };
        #[cfg(feature = "scripting")]
        let error = match why {
            Refusal::Busy => Error::Busy,
            Refusal::Stopped => Error::Stopped,
        };
        match self {
            Self::Forget { .. } => Reply::Forget(Err(reject)),
            Self::Send { .. } => Reply::Send(Err(reject)),
            Self::Inject { .. } => Reply::Inject(Err(reject)),
            #[cfg(feature = "scripting")]
            Self::Attach { .. } => Reply::Attach(Err(error)),
            #[cfg(feature = "scripting")]
            Self::Reload { .. } | Self::PrepareReload { .. } => Reply::Reload(Err(error)),
            #[cfg(feature = "scripting")]
            Self::RetryPreparation { .. } => Reply::RetryPreparation(Err(error)),
            #[cfg(feature = "scripting")]
            Self::Invoke { .. } => Reply::Invoke(Err(error)),
        }
    }
}
pub enum Input {
    /// The first input: take the sessions that exist.
    Start,
    Transport(TransportEvent),
    /// The host dropped this many transport events.
    Lost(u64),
    Metadata(Metadata),
    Delivered {
        token: Token,
        delivery: Delivery,
    },
    /// A deadline passed.
    Tick,
    /// Generations were admitted; the budget may be low.
    Admitted,
    Request(Token, Request),
    /// Forget without a reply.
    Forget(String),
    Stored(io::Result<()>),
    Step {
        step: StepId,
        result: Result<(), String>,
    },
    /// A cloud notification for these script contexts.
    #[cfg(feature = "scripting")]
    Cloud {
        targets: Vec<Context>,
        input: String,
    },
    #[cfg(feature = "scripting")]
    Prepared {
        device: String,
        session: SessionKey,
        model: String,
        result: Result<Box<Compiled>, Error>,
    },
    #[cfg(feature = "scripting")]
    ReloadPrepared {
        request: Token,
        result: Result<Box<Compiled>, Error>,
    },
    #[cfg(feature = "scripting")]
    Invoked {
        sequence: u64,
        result: Result<Outcome, Error>,
    },
    #[cfg(feature = "scripting")]
    Reloaded {
        binding: u64,
        result: Result<Reloaded, Error>,
    },
    #[cfg(feature = "scripting")]
    Retired {
        binding: u64,
        result: Result<Option<Outcome>, Error>,
    },
    /// A script ended without being retired. Its jobs still return.
    #[cfg(feature = "scripting")]
    WorkerLost {
        binding: u64,
    },
    /// The host stopped admitting connections and wants to end.
    Stop,
}
enum Purpose {
    Ledger { revision: u64 },
    Removal(StepId),
    Metadata,
    Reservation(GenerationBlock),
}
/// Input that waits for a reload to finish.
#[derive(Default)]
struct Held {
    inputs: VecDeque<Input>,
    events: usize,
    requests: usize,
    bytes: usize,
    lost: u64,
}
pub struct Runtime {
    config: Config,
    now: Now,
    model: Model,
    store: Store,
    writing: Option<(Write, Purpose)>,
    /// A lifecycle write that waits for another kind of write.
    deferred: Option<Action>,
    /// Lifecycle results known at once, fed after the current one.
    results: VecDeque<Lifecycle>,
    /// Removal steps the host is running.
    steps: usize,
    deadline: Option<Duration>,
    metadata: BTreeMap<String, Metadata>,
    models: BTreeMap<String, (SessionKey, String, bool)>,
    pending_metadata: BTreeMap<String, DeviceMetadata>,
    deliveries: BTreeMap<Token, Context>,
    held: Held,
    stopping: bool,
    stopped: bool,
    #[cfg(feature = "scripting")]
    scripts: scripting::Scripts,
}
impl Runtime {
    pub fn new(config: Config, store: Store, now: Now) -> io::Result<Self> {
        let invalid = |reason| io::Error::new(io::ErrorKind::InvalidInput, reason);
        if config.event_capacity == 0 {
            return Err(invalid("zero app event capacity"));
        }
        if config
            .refill
            .is_some_and(|(count, low_water)| count == 0 || low_water >= count)
        {
            return Err(invalid("invalid reserved generation refill"));
        }
        let state = store.state();
        let model =
            Model::new(state.ledger.clone(), config.grace, now.mono).map_err(io::Error::other)?;
        let mut models = BTreeMap::new();
        let mut metadata = BTreeMap::new();
        for (id, meta) in &state.metadata {
            let Some(entry) = state.ledger.entries.iter().find(|entry| entry.id == *id) else {
                continue;
            };
            let selector = if meta.model_id.is_empty() {
                &meta.model_name
            } else {
                &meta.model_id
            };
            let session = SessionKey {
                incarnation: meta.incarnation,
                generation: entry.last_generation,
            };
            models.insert(id.clone(), (session, selector.clone(), meta.thinq2));
            if !meta.thinq2 {
                metadata.insert(
                    id.clone(),
                    Metadata {
                        device_id: id.clone(),
                        model_name: meta.model_name.clone(),
                        device_type: meta.device_type.clone(),
                        model_id: meta.model_id.clone(),
                        sw_version: meta.sw_version.clone(),
                    },
                );
            }
        }
        Ok(Self {
            #[cfg(feature = "scripting")]
            scripts: scripting::Scripts::new(&config, store.capacity())
                .map_err(|error| io::Error::other(format!("{error:?}")))?,
            config,
            now,
            model,
            store,
            writing: None,
            deferred: None,
            results: VecDeque::new(),
            steps: 0,
            deadline: None,
            metadata,
            models,
            pending_metadata: BTreeMap::new(),
            deliveries: BTreeMap::new(),
            held: Held::default(),
            stopping: false,
            stopped: false,
        })
    }
    /// When the next `Tick` has something to do.
    pub fn next_deadline(&self) -> Option<Duration> {
        let deadline = self.deadline;
        #[cfg(feature = "scripting")]
        let deadline = deadline
            .into_iter()
            .chain(self.scripts.schedule.next_deadline())
            .min();
        deadline
    }
    /// Everything started is finished after `Stop`. Metadata fed afterwards may start one
    /// more write.
    pub fn stopped(&self) -> bool {
        self.stopped
    }
    pub fn devices(&self) -> Vec<Device> {
        self.model.devices()
    }
    /// The last state known to be durable.
    pub fn state(&self) -> &State {
        self.store.state()
    }
    /// The model each device's driver is chosen by.
    pub fn models(&self) -> &BTreeMap<String, (SessionKey, String, bool)> {
        &self.models
    }
    pub fn input(&mut self, host: &mut dyn Host, input: Input, now: Now) {
        self.now = now;
        if self.reloading() {
            if let Some(input) = self.hold(host, input) {
                self.handle(host, input);
            }
        } else {
            self.handle(host, input);
        }
        self.settle(host);
        // A reload ended: what waited for it follows, until the next one.
        while !self.reloading() {
            if self.held.lost > 0 {
                let lost = std::mem::take(&mut self.held.lost);
                self.handle(host, Input::Lost(lost));
            } else if let Some(input) = self.held.inputs.pop_front() {
                match &input {
                    Input::Transport(event) => {
                        self.held.events = self.held.events.saturating_sub(1);
                        self.held.bytes = self.held.bytes.saturating_sub(size(event));
                    }
                    Input::Request(..) => {
                        self.held.requests = self.held.requests.saturating_sub(1);
                    }
                    #[cfg(feature = "scripting")]
                    Input::Cloud { .. } => {
                        self.held.requests = self.held.requests.saturating_sub(1);
                    }
                    _ => {}
                }
                self.handle(host, input);
            } else {
                self.held = Held::default();
                break;
            }
            self.settle(host);
        }
    }
    /// A script request waits for a retirement; a host may stop taking more.
    pub fn waiting(&self) -> bool {
        #[cfg(feature = "scripting")]
        return self.scripts.waiting();
        #[cfg(not(feature = "scripting"))]
        false
    }
    /// While true, every input but the reload's result and `Stop` is held back.
    pub fn reloading(&self) -> bool {
        #[cfg(feature = "scripting")]
        return self.scripts.reloading.is_some();
        #[cfg(not(feature = "scripting"))]
        false
    }
    /// Keep input for after the reload; what may not wait comes back.
    fn hold(&mut self, host: &mut dyn Host, input: Input) -> Option<Input> {
        match input {
            #[cfg(feature = "scripting")]
            Input::Reloaded { .. } => return Some(input),
            Input::Stop => {
                // Reconciled when the reload ends, which it then resolves as stopped.
                self.stopping = true;
                self.held.inputs.push_back(Input::Stop);
            }
            // The deadline is still due afterwards.
            Input::Tick => {}
            Input::Transport(event) => {
                let bytes = size(&event);
                if self.held.lost > 0
                    || self.held.events >= self.config.event_capacity
                    || self.held.bytes.saturating_add(bytes) > HELD_BYTES
                {
                    let before = self.held.inputs.len();
                    self.held
                        .inputs
                        .retain(|input| !matches!(input, Input::Transport(_)));
                    self.held.lost += (before - self.held.inputs.len()) as u64 + 1;
                    (self.held.events, self.held.bytes) = (0, 0);
                } else {
                    self.held.events += 1;
                    self.held.bytes += bytes;
                    self.held.inputs.push_back(Input::Transport(event));
                }
            }
            Input::Lost(count) => {
                self.held.lost = self.held.lost.saturating_add(count);
            }
            Input::Request(token, request) => {
                if self.held.requests >= self.config.event_capacity {
                    host.resolve(token, request.refused(Refusal::Busy));
                } else {
                    self.held.requests += 1;
                    self.held.inputs.push_back(Input::Request(token, request));
                }
            }
            #[cfg(feature = "scripting")]
            Input::Cloud { .. } if self.held.requests >= self.config.event_capacity => {}
            #[cfg(feature = "scripting")]
            Input::Cloud { .. } => {
                self.held.requests += 1;
                self.held.inputs.push_back(input);
            }
            input => self.held.inputs.push_back(input),
        }
        None
    }
    fn handle(&mut self, host: &mut dyn Host, input: Input) {
        match input {
            Input::Start => {
                host.changed(Change::Durable(self.store.state()));
                host.changed(Change::Metadata(&self.metadata));
                host.changed(Change::Devices(&self.model.devices()));
                self.reconcile(host);
            }
            Input::Transport(event) => {
                if !self.stopping {
                    self.transport(host, event);
                }
            }
            Input::Lost(count) => {
                if !self.stopping {
                    host.emit(Event::Lost {
                        transport_events: count,
                    });
                    self.reconcile(host);
                }
            }
            Input::Metadata(metadata) => self.observe_metadata(host, metadata),
            Input::Delivered { token, delivery } => {
                if let Some(context) = self.deliveries.remove(&token) {
                    host.emit(Event::ScriptDelivery { context, delivery });
                }
            }
            Input::Tick => {
                if !self.stopping {
                    self.lifecycle(host, Lifecycle::Tick);
                    #[cfg(feature = "scripting")]
                    self.fire_timers(host);
                }
            }
            // The budget is checked after every input.
            Input::Admitted => {}
            Input::Request(token, request) => {
                if self.stopping {
                    host.resolve(token, request.refused(Refusal::Stopped));
                } else if host.wanted(token) {
                    self.request(host, token, request);
                }
            }
            Input::Forget(id) => {
                if !self.stopping {
                    self.reconcile(host);
                    self.forget(host, id);
                }
            }
            Input::Stored(result) => self.stored(host, result),
            Input::Step { step, result } => {
                self.steps = self.steps.saturating_sub(1);
                self.lifecycle(host, step.result(result));
            }
            Input::Stop => {
                self.stopping = true;
                self.reconcile(host);
            }
            #[cfg(feature = "scripting")]
            input => self.script_input(host, input),
        }
    }
    /// Work that follows every input.
    fn settle(&mut self, host: &mut dyn Host) {
        self.drain_results(host);
        self.write_metadata(host);
        #[cfg(feature = "scripting")]
        self.scripts_turn(host);
        self.drain_results(host);
        self.refill(host);
        self.advance_stop(host);
    }
    fn drain_results(&mut self, host: &mut dyn Host) {
        while let Some(input) = self.results.pop_front() {
            self.lifecycle(host, input);
        }
    }
    fn refill(&mut self, host: &mut dyn Host) {
        let Some((count, low_water)) = self.config.refill else {
            return;
        };
        if self.stopping || self.writing.is_some() {
            return;
        }
        let (generation, ceiling) = host.generation_budget();
        if ceiling.saturating_sub(generation) > low_water {
            return;
        }
        match self.store.reserve_generations(count) {
            Ok((block, write)) => self.write(host, write, Purpose::Reservation(block)),
            Err(error) => {
                self.refill_failed(host, error.to_string());
            }
        }
    }
    fn refill_failed(&mut self, host: &mut dyn Host, reason: String) {
        self.config.refill = None;
        host.emit(Event::GenerationRefillFailed { reason });
    }
    fn advance_stop(&mut self, #[allow(unused_variables)] host: &mut dyn Host) {
        self.stopped = false;
        if !self.stopping || self.reloading() || self.writing.is_some() || self.steps > 0 {
            return;
        }
        #[cfg(feature = "scripting")]
        if !self.stop_scripts(host) {
            return;
        }
        if !self.deliveries.is_empty() {
            return;
        }
        // Metadata with nothing durable to belong to was dropped by `write_metadata`.
        self.stopped = self.pending_metadata.is_empty() && self.held.inputs.is_empty();
    }

    // ---- lifecycle -----------------------------------------------------------------------

    fn rejected(&self, host: &mut dyn Host, device: &str, reason: impl Into<String>) {
        host.emit(Event::Rejected {
            device: device.into(),
            reason: reason.into(),
        });
    }
    fn device(&self, id: &str) -> Option<Device> {
        self.model
            .devices()
            .into_iter()
            .find(|device| device.entry.id == id)
    }
    /// The device is online in exactly this session and not being removed.
    fn online(&self, id: &str, session: SessionKey) -> bool {
        self.device(id).is_some_and(|device| {
            device.session == Some(session) && device.online && device.removal.is_none()
        })
    }
    fn lifecycle(&mut self, host: &mut dyn Host, input: Lifecycle) {
        let outcome = self.model.input(input, self.now.mono);
        self.deadline = outcome.next_deadline;
        let devices = self.model.devices();
        #[cfg(feature = "scripting")]
        self.reconcile_scripts(host, &devices);
        let before = self.models.len();
        self.models
            .retain(|id, _| devices.iter().any(|device| device.entry.id == *id));
        if self.models.len() != before {
            host.changed(Change::Models(&self.models));
        }
        host.changed(Change::Devices(&devices));
        if let Some(error) = outcome.error {
            self.rejected(host, "", error.to_string());
        }
        for action in outcome.actions {
            host.emit(Event::Lifecycle(action.clone()));
            match action {
                #[cfg(feature = "scripting")]
                Action::Offline { id, incarnation } => self.device_offline(host, &id, incarnation),
                Action::Removed { id, .. } => {
                    if self.metadata.remove(&id).is_some() {
                        host.changed(Change::Metadata(&self.metadata));
                    }
                }
                Action::PersistLedger(_)
                | Action::ForgetStep {
                    step: Step::PersistRemoval,
                    ..
                } => self.write_action(host, action),
                Action::CloseSuperseded { id, session } => host.close(&SessionId {
                    device: id,
                    generation: session.generation,
                }),
                Action::ForgetStep {
                    id,
                    incarnation,
                    operation,
                    step: step @ (Step::Close | Step::Deregister),
                    session,
                    ..
                } => {
                    let step = StepId {
                        id,
                        incarnation,
                        operation,
                        step,
                    };
                    let job = if step.step == Step::Deregister {
                        Job::Deregister { step: step.clone() }
                    } else {
                        let generation = session
                            .map(|session| session.generation)
                            .or_else(|| self.device(&step.id).map(|d| d.entry.last_generation));
                        let Some(generation) = generation else {
                            self.results.push_back(step.result(Ok(())));
                            continue;
                        };
                        Job::CloseAndWait {
                            session: SessionId {
                                device: step.id.clone(),
                                generation,
                            },
                            step: step.clone(),
                        }
                    };
                    match host.start(job) {
                        Ok(()) => self.steps += 1,
                        Err(why) => self.results.push_back(step.result(Err(why.to_string()))),
                    }
                }
                _ => {}
            }
        }
    }
    fn close(&self, host: &mut dyn Host, id: &SessionId, reason: &str) {
        host.close(id);
        self.rejected(host, &id.device, reason);
    }
    fn up(&mut self, host: &mut dyn Host, id: SessionId) {
        let devices = self.model.devices();
        if let Some(device) = devices.iter().find(|d| d.entry.id == id.device) {
            if device.removal.is_some() {
                return self.close(host, &id, "device removal in progress; retry after removal");
            }
            if device
                .session
                .is_some_and(|session| session.generation == id.generation)
            {
                return;
            }
            if id.generation <= device.entry.last_generation {
                return self.close(
                    host,
                    &id,
                    "stale generation; configure saved generation floor",
                );
            }
        } else if devices.len() >= self.store.capacity() {
            return self.close(host, &id, "known device capacity exceeded");
        }
        self.lifecycle(
            host,
            Lifecycle::SessionUp {
                id: id.device.clone(),
                generation: id.generation,
            },
        );
        if self.metadata.contains_key(&id.device) && host.protocol(&id) == Ok(Protocol::ThinQ1) {
            self.select_thinq1(host, &id.device);
        }
        self.prepare_driver(host, &id.device);
    }
    fn down(&mut self, host: &mut dyn Host, id: SessionId) {
        if let Some(device) = self.device(&id.device) {
            self.lifecycle(
                host,
                Lifecycle::SessionDown {
                    id: id.device,
                    session: SessionKey {
                        incarnation: device.entry.incarnation,
                        generation: id.generation,
                    },
                },
            );
        }
    }
    /// The live registry may be ahead of its events.
    fn reconcile(&mut self, host: &mut dyn Host) {
        let current = host.sessions();
        for device in self.model.devices() {
            if let Some(session) = device.session {
                let id = SessionId {
                    device: device.entry.id,
                    generation: session.generation,
                };
                if !current.contains(&id) {
                    self.down(host, id);
                }
            }
        }
        for id in current {
            self.up(host, id);
        }
    }
    fn transport(&mut self, host: &mut dyn Host, event: TransportEvent) {
        match event {
            TransportEvent::Up(id) => return self.up(host, id),
            TransportEvent::Down(id, _) => return self.down(host, id),
            _ => {}
        }
        let session = match &event {
            TransportEvent::Data(id, _)
            | TransportEvent::Sent(id, _)
            | TransportEvent::Response(id, _)
            | TransportEvent::Ready(id, _)
            | TransportEvent::CloudBound(id, _)
            | TransportEvent::BridgedCloudBound(id, _, _)
            | TransportEvent::BridgeChanged(id, _, _) => Some(id),
            TransportEvent::Will { session, .. } => session.as_ref(),
            _ => None,
        };
        if session.is_some_and(|id| {
            !self.device(&id.device).is_some_and(|device| {
                device
                    .session
                    .is_some_and(|session| session.generation == id.generation)
            })
        }) {
            return;
        }
        if let TransportEvent::Ready(id, deploy) = &event
            && host.sessions().contains(id)
            && let Err(reason) = host.ready(id, deploy)
        {
            self.rejected(host, &id.device, reason);
        }
        #[cfg(feature = "scripting")]
        self.script_transport(host, &event);
        if let TransportEvent::Ready(id, deploy) = &event {
            self.select_thinq2(host, id, deploy);
        }
        #[cfg(feature = "scripting")]
        if let TransportEvent::Data(id, data) = &event {
            self.buffer_driver(host, id, data);
        }
        host.emit(Event::Transport(event));
    }

    // ---- models and metadata -------------------------------------------------------------

    fn select_thinq2(&mut self, host: &mut dyn Host, id: &SessionId, deploy: &Value) {
        let Some(session) = self.device(&id.device).and_then(|d| d.session) else {
            return;
        };
        let Some(model) = deploy["kind"].as_str() else {
            return;
        };
        self.stage_model(&id.device, session, model, true);
        if let Some(record) = self.pending_metadata.get_mut(&id.device) {
            for (value, destination) in [
                (
                    deploy_field(deploy, "modelName", 256),
                    &mut record.model_name,
                ),
                (deploy_sw_version(deploy), &mut record.sw_version),
                (
                    deploy_field(deploy, "DeviceType", 128),
                    &mut record.device_type,
                ),
            ] {
                if let Some(value) = value {
                    *destination = value.into();
                }
            }
        }
        self.models
            .insert(id.device.clone(), (session, model.into(), true));
        host.changed(Change::Models(&self.models));
        self.prepare_driver(host, &id.device);
    }
    fn select_thinq1(&mut self, host: &mut dyn Host, id: &str) {
        let Some(session) = self.device(id).and_then(|device| device.session) else {
            return;
        };
        let Some(metadata) = self.metadata.get(id) else {
            return;
        };
        let selector = if metadata.model_id.is_empty() {
            metadata.model_name.clone()
        } else {
            metadata.model_id.clone()
        };
        self.stage_model(id, session, &selector, false);
        self.models.insert(id.into(), (session, selector, false));
        host.changed(Change::Models(&self.models));
    }
    fn stage_model(&mut self, id: &str, session: SessionKey, model: &str, thinq2: bool) {
        let Some(device) = self
            .device(id)
            .filter(|device| device.session == Some(session) && device.removal.is_none())
        else {
            return;
        };
        let persisted = self.store.state().metadata.get(id);
        let prior = self
            .pending_metadata
            .get(id)
            .or(persisted)
            .filter(|meta| meta.incarnation == device.entry.incarnation);
        let observed = self.metadata.get(id);
        // What the appliance said, else what was known, else `fallback`.
        let pick = |observed: Option<&String>, prior: Option<&String>, fallback: &str| {
            observed
                .filter(|value| !value.is_empty())
                .or(prior)
                .cloned()
                .unwrap_or_else(|| fallback.into())
        };
        let record = DeviceMetadata {
            incarnation: device.entry.incarnation,
            model_name: observed
                .map(|meta| &meta.model_name)
                .or(prior.map(|meta| &meta.model_name))
                .filter(|value| !value.is_empty())
                .cloned()
                .unwrap_or_else(|| model.into()),
            model_id: pick(observed.map(|meta| &meta.model_id), None, model),
            device_type: pick(
                observed.map(|meta| &meta.device_type),
                prior.map(|meta| &meta.device_type),
                "",
            ),
            sw_version: pick(
                observed.map(|meta| &meta.sw_version),
                prior.map(|meta| &meta.sw_version),
                "",
            ),
            thinq2,
            last_seen_unix: self.now.unix_secs,
        };
        if persisted != Some(&record) {
            self.pending_metadata.insert(id.into(), record);
        }
    }
    fn observe_metadata(&mut self, host: &mut dyn Host, metadata: Metadata) {
        let id = metadata.device_id.clone();
        if !self.metadata.contains_key(&id) && self.metadata.len() >= self.store.capacity() {
            return self.rejected(host, &id, "metadata inventory capacity exceeded");
        }
        self.metadata.insert(id.clone(), metadata.clone());
        host.changed(Change::Metadata(&self.metadata));
        if let Some(session) = self.device(&id).and_then(|device| device.session)
            && host.protocol(&SessionId {
                device: id.clone(),
                generation: session.generation,
            }) == Ok(Protocol::ThinQ1)
        {
            self.select_thinq1(host, &id);
        }
        host.emit(Event::Metadata(metadata));
        self.prepare_driver(host, &id);
    }
    #[cfg(not(feature = "scripting"))]
    fn prepare_driver(&mut self, _host: &mut dyn Host, _id: &str) {}

    // ---- storage -------------------------------------------------------------------------

    fn write(&mut self, host: &mut dyn Host, write: Write, purpose: Purpose) {
        let bytes = write.bytes().to_vec();
        self.writing = Some((write, purpose));
        if let Err(refused) = host.start(Job::Store(bytes)) {
            let reason = refused.to_string();
            self.stored(host, Err(io::Error::other(reason)));
        }
    }
    fn write_action(&mut self, host: &mut dyn Host, action: Action) {
        if self.writing.is_some() {
            // L2 permits exactly one storage effect in flight and coalesces updates.
            self.deferred = Some(action);
            return;
        }
        let (ledger, purpose): (Option<Ledger>, _) = match action {
            Action::PersistLedger(ledger) => {
                let revision = ledger.revision;
                (Some(ledger), Purpose::Ledger { revision })
            }
            Action::ForgetStep {
                id,
                incarnation,
                operation,
                step,
                ledger,
                ..
            } => (
                ledger,
                Purpose::Removal(StepId {
                    id,
                    incarnation,
                    operation,
                    step,
                }),
            ),
            _ => return,
        };
        let write = ledger
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "removal ledger missing"))
            .and_then(|ledger| self.store.save(&ledger));
        match write {
            Ok(write) => self.write(host, write, purpose),
            Err(error) => self
                .results
                .extend(purpose.lifecycle(Err(error.to_string()))),
        }
    }
    fn stored(&mut self, host: &mut dyn Host, result: io::Result<()>) {
        let Some((write, purpose)) = self.writing.take() else {
            return;
        };
        let result = self
            .store
            .finished(write, result)
            .map_err(|error| error.to_string());
        host.changed(Change::Durable(self.store.state()));
        match purpose {
            purpose @ (Purpose::Ledger { .. } | Purpose::Removal(_)) => {
                // Fed after the current input, which may be what started a refused write.
                self.results.extend(purpose.lifecycle(result));
            }
            Purpose::Metadata => match result {
                Ok(()) => host.emit(Event::MetadataStored),
                Err(reason) => {
                    self.rejected(host, "", format!("model metadata persistence: {reason}"))
                }
            },
            Purpose::Reservation(block) => {
                let extended = result.and_then(|()| {
                    host.extend_generations(block.floor, block.ceiling)
                        .map_err(|error| format!("generation extension: {error:?}"))
                });
                match extended {
                    Ok(()) => host.emit(Event::GenerationExtended {
                        ceiling: block.ceiling,
                    }),
                    Err(reason) => self.refill_failed(host, reason),
                }
            }
        }
        if let Some(action) = self.deferred.take() {
            self.write_action(host, action);
        }
    }
    fn write_metadata(&mut self, host: &mut dyn Host) {
        if self.writing.is_some() {
            return;
        }
        let devices = self.model.devices();
        self.pending_metadata.retain(|id, meta| {
            devices.iter().any(|device| {
                device.entry.id == *id
                    && device.entry.incarnation == meta.incarnation
                    && device.removal.is_none()
            })
        });
        if self.pending_metadata.is_empty() {
            return;
        }
        let entries = &self.store.state().ledger.entries;
        let (batch, rest): (BTreeMap<_, _>, BTreeMap<_, _>) =
            std::mem::take(&mut self.pending_metadata)
                .into_iter()
                .partition(|(id, meta)| {
                    entries
                        .iter()
                        .any(|entry| entry.id == *id && entry.incarnation == meta.incarnation)
                });
        if batch.is_empty() {
            return self.rejected(host, "", "model metadata requires durable device ownership");
        }
        self.pending_metadata = rest;
        match self.store.save_metadata(&batch) {
            Ok(write) => self.write(host, write, Purpose::Metadata),
            Err(error) => self.rejected(host, "", format!("model metadata persistence: {error}")),
        }
    }

    // ---- management ----------------------------------------------------------------------

    fn forget(&mut self, host: &mut dyn Host, id: String) {
        let incarnation = self.device(&id).map(|device| device.entry.incarnation);
        match host.quiesce(&id, incarnation) {
            Ok(bridge_active) => self.lifecycle(host, Lifecycle::Forget { id, bridge_active }),
            Err(reason) => self.rejected(host, &id, reason),
        }
    }
    fn request(&mut self, host: &mut dyn Host, token: Token, request: Request) {
        match request {
            Request::Forget { id, incarnation } => {
                self.reconcile(host);
                let known = self
                    .device(&id)
                    .is_some_and(|device| device.entry.incarnation == incarnation);
                if known {
                    self.forget(host, id);
                }
                let result = if known {
                    Ok(())
                } else {
                    Err(Reject::StaleSession)
                };
                host.resolve(token, Reply::Forget(result));
            }
            Request::Send {
                id,
                session,
                payload,
                thinq2,
            } => {
                self.reconcile(host);
                let target = SessionId {
                    device: id.clone(),
                    generation: session.generation,
                };
                let sent = if !self.online(&id, session) {
                    Err(Reject::StaleSession)
                } else if thinq2 {
                    match host.protocol(&target) {
                        Ok(Protocol::ThinQ2) => host.send(&target, &payload),
                        Ok(Protocol::ThinQ1) => Err(Reject::WrongTransport),
                        Err(error) => Err(error),
                    }
                } else {
                    host.send(&target, &payload)
                };
                host.resolve(token, Reply::Send(sent));
            }
            Request::Inject {
                id,
                session,
                data,
                to_device,
            } => {
                self.reconcile(host);
                let result = self.inject(host, id, session, data, to_device);
                host.resolve(token, Reply::Inject(result));
            }
            #[cfg(feature = "scripting")]
            request => self.script_request(token, request),
        }
    }
    fn inject(
        &mut self,
        host: &mut dyn Host,
        id: String,
        session: SessionKey,
        data: Vec<u8>,
        to_device: bool,
    ) -> Result<Option<Token>, Reject> {
        let target = SessionId {
            device: id.clone(),
            generation: session.generation,
        };
        if !self.online(&id, session) || !host.sessions().contains(&target) {
            return Err(Reject::StaleSession);
        }
        let protocol = host.protocol(&target)?;
        let token = if to_device {
            let payload = if protocol == Protocol::ThinQ2 {
                command_payload(
                    self.config.message_seed,
                    &id,
                    "packet",
                    1,
                    rusthinq_protocol::hex::encode_upper(&data).into(),
                )?
            } else {
                data.clone()
            };
            Some(host.send(&target, &payload)?)
        } else {
            let input = if protocol == Protocol::ThinQ1 {
                serde_json::json!({
                    "Header": {"x-lgedm-deviceId": id},
                    "Body": {
                        "Cmd": "Mon",
                        "Format": "B64",
                        "Data": base64::engine::general_purpose::STANDARD.encode(&data),
                    },
                })
                .to_string()
                .into_bytes()
            } else {
                data.clone()
            };
            #[cfg(feature = "scripting")]
            self.script_transport(host, &TransportEvent::Data(target.clone(), input));
            #[cfg(not(feature = "scripting"))]
            let _ = input;
            None
        };
        host.emit(Event::Injected {
            session: target,
            data,
            to_device,
        });
        Ok(token)
    }
}
impl Purpose {
    fn lifecycle(self, result: Result<(), String>) -> Option<Lifecycle> {
        match self {
            Self::Ledger { revision } => Some(Lifecycle::LedgerResult { revision, result }),
            Self::Removal(step) => Some(step.result(result)),
            Self::Metadata | Self::Reservation(_) => None,
        }
    }
}
fn size(event: &TransportEvent) -> usize {
    match event {
        TransportEvent::Data(_, data)
        | TransportEvent::Sent(_, data)
        | TransportEvent::CloudBound(_, data)
        | TransportEvent::BridgedCloudBound(_, _, data)
        | TransportEvent::PublishIgnored(_, _, _, data) => data.len(),
        TransportEvent::Response(_, body) | TransportEvent::Ready(_, body) => {
            body.to_string().len()
        }
        TransportEvent::Will { message, .. } => message.payload.len(),
        TransportEvent::Up(_) | TransportEvent::Down(..) | TransportEvent::BridgeChanged(..) => 0,
    }
}
