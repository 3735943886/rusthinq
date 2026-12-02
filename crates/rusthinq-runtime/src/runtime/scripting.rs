//! Drivers and scripts: preparation, admission, ordered results, timers and retirement.
use super::*;
use crate::{
    Callbacks, DataEncoding,
    bindings::{Bindings, Ticket},
};
use rusthinq_scripting::{Output, preparation::Preparation, scheduling::Scheduler};

type Completion = Result<(Ticket, Outcome), Error>;

/// A retired session's `on_drop` publications. Grace delays only the offline report, so
/// they wait for it: a successor within grace discards them unpublished.
struct Dropped {
    context: Context,
    payloads: Vec<String>,
    /// L2 reported the device offline (or it already was when the hook finished).
    due: bool,
}
/// The ended session is still the device's last one, with no successor or removal.
fn ended(context: &Context, devices: &[Device]) -> bool {
    devices.iter().any(|device| {
        device.entry.id == context.device
            && device.entry.incarnation == context.session.incarnation
            && device.entry.last_generation == context.session.generation
            && device.session.is_none()
            && device.removal.is_none()
    })
}
fn revision(compiled: &Compiled) -> Revision {
    compiled
        .driver_revision()
        .map(|revision| (revision, compiled.driver_identity()))
}
fn driver_callbacks() -> Callbacks {
    Callbacks {
        cloud: Some("__cloud".into()),
        response: Some("__response".into()),
        data: Some("__data".into()),
        ready: None,
        timer: Some("__timer".into()),
        shutdown: Some("__drop".into()),
        data_encoding: DataEncoding::Hex,
    }
}
pub(super) struct Reloading {
    binding: u64,
    request: Token,
    device: String,
    session: SessionKey,
    initialize: bool,
    revision: Revision,
}
struct PendingReload {
    device: String,
    session: SessionKey,
    generation: u64,
    model: String,
}
struct Prepared {
    device: String,
    session: SessionKey,
    model: String,
    result: Result<Box<Compiled>, Error>,
}
pub(super) struct Scripts {
    bindings: Option<Bindings>,
    pub(super) schedule: Scheduler<Context, Completion, Duration>,
    preparation: Preparation<SessionKey>,
    /// Preparations the host runs, and finished ones waiting for a retirement.
    preparing: usize,
    prepared: VecDeque<Prepared>,
    reload_preparing: BTreeMap<Token, PendingReload>,
    pub(super) reloading: Option<Reloading>,
    callbacks: BTreeMap<String, Callbacks>,
    /// Calls the host runs.
    calls: BTreeMap<u64, (String, Ticket)>,
    /// Stopped scripts whose join is still to be started.
    to_retire: Vec<u64>,
    retiring: BTreeMap<u64, Context>,
    /// Script requests in order. An attachment waits for a pending retirement, and the
    /// requests behind it wait with it.
    requests: VecDeque<(Token, Request)>,
    states: BTreeMap<String, (SessionKey, u64, bool)>,
    retired: BTreeMap<String, Context>,
    dropped: BTreeMap<String, Dropped>,
}
impl Scripts {
    pub(super) fn new(config: &Config, capacity: usize) -> Result<Self, Error> {
        Ok(Self {
            bindings: config.scripts.map(Bindings::new).transpose()?,
            schedule: Scheduler::new(config.event_capacity)?,
            preparation: Preparation::new(capacity),
            preparing: 0,
            prepared: VecDeque::new(),
            reload_preparing: BTreeMap::new(),
            reloading: None,
            callbacks: BTreeMap::new(),
            calls: BTreeMap::new(),
            to_retire: Vec::new(),
            retiring: BTreeMap::new(),
            requests: VecDeque::new(),
            states: BTreeMap::new(),
            retired: BTreeMap::new(),
            dropped: BTreeMap::new(),
        })
    }
    pub(super) fn generation(&self, device: &str) -> Option<u64> {
        self.bindings.as_ref()?.generation(device)
    }
    pub(super) fn waiting(&self) -> bool {
        !self.requests.is_empty()
    }
    fn retirement_pending(&self) -> bool {
        self.bindings
            .as_ref()
            .is_some_and(Bindings::retirement_pending)
    }
    fn has_slot(&self) -> bool {
        self.bindings.as_ref().is_some_and(Bindings::has_slot)
    }
    fn preparations(&self) -> usize {
        self.preparing + self.prepared.len() + self.reload_preparing.len()
    }
}
impl Runtime {
    fn script_rejected(&self, host: &mut dyn Host, device: &str, reason: impl std::fmt::Debug) {
        self.rejected(host, device, format!("script: {reason:?}"));
    }
    /// Let the bindings decide, and stop what they retired in the same turn.
    fn decide<T>(
        &mut self,
        host: &mut dyn Host,
        decide: impl FnOnce(&mut Bindings) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let Some(bindings) = self.scripts.bindings.as_mut() else {
            return Err(Error::InvalidConfig);
        };
        let decision = decide(bindings);
        for retirement in bindings.take_retirements() {
            host.request_stop(retirement.binding);
            self.scripts.to_retire.push(retirement.binding);
            self.scripts
                .retiring
                .insert(retirement.binding, retirement.context);
        }
        decision
    }
    fn set_state(&mut self, host: &mut dyn Host, device: &str, state: (SessionKey, u64, bool)) {
        if self.scripts.states.insert(device.into(), state) != Some(state) {
            host.changed(Change::Scripts(&self.scripts.states));
        }
    }
    pub(super) fn reconcile_scripts(&mut self, host: &mut dyn Host, devices: &[Device]) {
        let _ = self.decide(host, |bindings| {
            bindings.reconcile(devices);
            Ok(())
        });
        let scripts = &mut self.scripts;
        let bound = |id: &str, session: &SessionKey| {
            devices.iter().any(|device| {
                device.entry.id == id
                    && device.session == Some(*session)
                    && device.removal.is_none()
            })
        };
        // A successor session, forget or re-pairing discards held output unpublished.
        scripts
            .dropped
            .retain(|_, held| ended(&held.context, devices));
        let before = scripts.retired.len();
        scripts.retired.retain(|_, context| ended(context, devices));
        if scripts.retired.len() != before {
            host.changed(Change::Retired(&scripts.retired));
        }
        scripts.schedule.retain_timers(|_, context| {
            devices.iter().any(|device| {
                device.entry.id == context.device
                    && device.session == Some(context.session)
                    && device.online
                    && device.removal.is_none()
            })
        });
        scripts.preparation.retain(bound);
        let before = scripts.states.len();
        scripts
            .states
            .retain(|id, (session, _, _)| bound(id, session));
        if scripts.states.len() != before {
            host.changed(Change::Scripts(&scripts.states));
        }
        scripts.callbacks.retain(|id, _| {
            devices.iter().any(|device| {
                device.entry.id == *id && device.session.is_some() && device.removal.is_none()
            })
        });
    }

    // ---- calls ---------------------------------------------------------------------------

    fn invoke(
        &mut self,
        host: &mut dyn Host,
        device: &str,
        generation: u64,
        function: String,
        input: String,
    ) -> Result<u64, Error> {
        if self.scripts.bindings.is_none() {
            return Err(Error::InvalidConfig);
        }
        let sequence = self.scripts.schedule.next_sequence()?;
        let devices = self.model.devices();
        let ticket = self.decide(host, |bindings| {
            bindings.invoke(&devices, device, generation)
        })?;
        host.start(Job::Invoke {
            sequence,
            binding: ticket.binding(),
            generation,
            function,
            input,
        })
        .map_err(|refused| refused.script())?;
        // Nothing ran between reserving the sequence and here.
        self.scripts.schedule.admitted(device.into(), sequence)?;
        self.scripts.calls.insert(sequence, (device.into(), ticket));
        Ok(sequence)
    }
    pub(super) fn script_transport(&mut self, host: &mut dyn Host, event: &TransportEvent) {
        let id = match event {
            TransportEvent::Response(id, _)
            | TransportEvent::Ready(id, _)
            | TransportEvent::Data(id, _) => id,
            _ => return,
        };
        let Some(callbacks) = self.scripts.callbacks.get(&id.device) else {
            return;
        };
        let (function, input) = match event {
            TransportEvent::Response(_, body) => (callbacks.response.clone(), Ok(body.to_string())),
            TransportEvent::Ready(_, body) => (callbacks.ready.clone(), Ok(body.to_string())),
            TransportEvent::Data(_, data) => {
                (callbacks.data.clone(), callbacks.data_encoding.encode(data))
            }
            _ => return,
        };
        let (Some(function), Some(generation)) = (function, self.scripts.generation(&id.device))
        else {
            return;
        };
        let result = match input {
            Ok(input) => self.invoke(host, &id.device, generation, function, input),
            Err(error) => return self.script_rejected(host, &id.device, error),
        };
        if let Err(error) = result {
            self.script_rejected(host, &id.device, error);
        }
    }
    pub(super) fn fire_timers(&mut self, host: &mut dyn Host) {
        for (device, name, context) in self.scripts.schedule.due_timers(self.now.mono) {
            if !self.online(&device, context.session)
                || self.scripts.generation(&device) != Some(context.generation)
            {
                continue;
            }
            if let Some(function) = self
                .scripts
                .callbacks
                .get(&device)
                .and_then(|callbacks| callbacks.timer.clone())
                && let Err(error) = self.invoke(host, &device, context.generation, function, name)
            {
                self.script_rejected(host, &device, error);
            }
        }
    }
    fn invoked(&mut self, host: &mut dyn Host, sequence: u64, result: Result<Outcome, Error>) {
        let Some((device, ticket)) = self.scripts.calls.remove(&sequence) else {
            return;
        };
        let completion = result.map(|outcome| (ticket, outcome));
        match self
            .scripts
            .schedule
            .complete(sequence, &device, completion)
        {
            Ok(ready) => {
                for (sequence, device, completion) in ready {
                    if self.stopping {
                        self.script_rejected(host, &device, Error::Stopped);
                    } else {
                        self.complete(host, sequence, &device, completion);
                    }
                }
            }
            Err(error) => self.script_rejected(host, &device, error),
        }
    }
    fn complete(
        &mut self,
        host: &mut dyn Host,
        sequence: u64,
        device: &str,
        completion: Completion,
    ) {
        // L3 may already have closed/replaced a session before its event arrived.
        self.reconcile(host);
        let (ticket, outcome) = match completion {
            Ok(completion) => completion,
            Err(error) => return self.script_rejected(host, device, error),
        };
        let devices = self.model.devices();
        if let Err(error) = self.decide(host, |bindings| {
            bindings.accept(&devices, &ticket, &outcome)
        }) {
            return self.script_rejected(host, device, error);
        }
        let context = ticket.context().clone();
        host.emit(Event::ScriptExecuted {
            sequence,
            context: context.clone(),
            error: outcome.error.as_ref().map(|error| format!("{error:?}")),
        });
        self.set_state(
            host,
            device,
            (context.session, context.generation, outcome.error.is_some()),
        );
        for output in outcome.outputs {
            if let Err(reason) = self.output(host, &context, output) {
                self.script_rejected(host, device, reason);
                break;
            }
        }
        if let Some(error) = outcome.error {
            self.script_rejected(host, device, error);
        }
    }
    fn output(
        &mut self,
        host: &mut dyn Host,
        context: &Context,
        output: Output,
    ) -> Result<(), String> {
        match output {
            Output::Publish(payload) => host.publish(context, payload, false),
            Output::Send(payload) => {
                if !self
                    .scripts
                    .schedule
                    .delivery_available(self.deliveries.len())
                {
                    return Err("delivery capacity exceeded".into());
                }
                let target = SessionId {
                    device: context.device.clone(),
                    generation: context.session.generation,
                };
                let token = host
                    .send(&target, payload.as_bytes())
                    .map_err(|error| format!("send: {error:?}"))?;
                self.deliveries.insert(token, context.clone());
                Ok(())
            }
            Output::Timer { name, after_ms } => {
                let enabled = self
                    .scripts
                    .callbacks
                    .get(&context.device)
                    .is_some_and(|callbacks| callbacks.timer.is_some());
                self.scripts.schedule.set_timer(
                    context.device.clone(),
                    name,
                    context.clone(),
                    after_ms,
                    enabled,
                    self.now.mono,
                )
            }
        }
    }

    // ---- preparation and attachment ------------------------------------------------------

    fn driver(&self, device: &str, model: String, thinq2: bool) -> Driver {
        let metadata = self
            .pending_metadata
            .get(device)
            .or_else(|| self.store.state().metadata.get(device));
        Driver {
            device: device.into(),
            model,
            thinq2,
            metadata: metadata.map(|meta| (meta.model_name.clone(), meta.sw_version.clone())),
        }
    }
    /// True when a preparation job was started.
    pub(super) fn prepare_driver(&mut self, host: &mut dyn Host, id: &str) -> bool {
        let Some(bindings) = &self.config.drivers else {
            return false;
        };
        if self.stopping
            || !Preparation::<SessionKey>::can_start(
                self.scripts.preparations(),
                self.scripts.generation(id).is_some(),
            )
        {
            return false;
        }
        let Some(session) = self
            .device(id)
            .filter(|device| device.online && device.removal.is_none())
            .and_then(|device| device.session)
        else {
            return false;
        };
        let known = self
            .models
            .get(id)
            .filter(|(current, _, _)| *current == session);
        let (model, thinq2) = if let Some((_, model, thinq2)) = known {
            (model.clone(), *thinq2)
        } else if let Some(model) = bindings.get(id) {
            let thinq2 = host.protocol(&SessionId {
                device: id.into(),
                generation: session.generation,
            }) == Ok(Protocol::ThinQ2);
            (model.clone(), thinq2)
        } else {
            return false;
        };
        if !self.scripts.preparation.begin(id, session, &model) {
            return false;
        }
        self.models
            .insert(id.into(), (session, model.clone(), thinq2));
        host.changed(Change::Models(&self.models));
        let driver = self.driver(id, model, thinq2);
        match host.start(Job::Prepare { session, driver }) {
            Ok(()) => self.scripts.preparing += 1,
            Err(refused) => {
                self.scripts.preparation.fail(id, &session);
                self.script_rejected(host, id, refused.script());
            }
        }
        true
    }
    pub(super) fn buffer_driver(&mut self, host: &mut dyn Host, id: &SessionId, data: &[u8]) {
        if self.config.drivers.is_none() || self.scripts.generation(&id.device).is_some() {
            return;
        }
        let Some(session) = self.device(&id.device).and_then(|device| device.session) else {
            return;
        };
        if let Err(error) = self.scripts.preparation.buffer(&id.device, session, data) {
            self.script_rejected(host, &id.device, error);
        }
    }
    /// Bind a script and give it to the host.
    fn bind(
        &mut self,
        host: &mut dyn Host,
        device: &str,
        session: SessionKey,
        mut compiled: Box<Compiled>,
        callbacks: Callbacks,
        request: Option<Token>,
    ) -> Result<(), Error> {
        compiled.set_consumer_enabled(self.config.consumer);
        let revision = revision(&compiled);
        let devices = self.model.devices();
        let slot = host.script_slot();
        let attachment = self.decide(host, |bindings| {
            bindings.attach(
                &devices,
                device.into(),
                session,
                compiled.context_device(),
                slot,
            )
        })?;
        host.start(Job::Attach {
            binding: attachment.binding(),
            device: device.into(),
            compiled,
            shutdown: callbacks.shutdown.clone(),
            request,
        })
        .map_err(|refused| refused.script())?;
        if let Some(bindings) = self.scripts.bindings.as_mut() {
            bindings.attached(attachment);
        }
        host.changed(Change::Loaded {
            device,
            session,
            generation: 1,
            revision: &revision,
        });
        self.scripts.callbacks.insert(device.into(), callbacks);
        self.set_state(host, device, (session, 1, false));
        Ok(())
    }
    fn prepared(&mut self, host: &mut dyn Host, prepared: Prepared) {
        let Prepared {
            device,
            session,
            model,
            result,
        } = prepared;
        self.reconcile(host);
        if self.online(&device, session)
            && self
                .scripts
                .preparation
                .is_current(&device, &session, &model)
        {
            let bound = match result {
                Err(error) => Err(error),
                // Reconciling may just have retired the predecessor.
                Ok(compiled)
                    if self.scripts.retirement_pending()
                        && (!self.scripts.has_slot() || !host.script_slot()) =>
                {
                    self.scripts.prepared.push_back(Prepared {
                        device,
                        session,
                        model,
                        result: Ok(compiled),
                    });
                    return;
                }
                Ok(compiled) => {
                    self.bind(host, &device, session, compiled, driver_callbacks(), None)
                }
            };
            match bound {
                Err(error) => {
                    self.scripts.preparation.fail(&device, &session);
                    self.script_rejected(host, &device, error);
                }
                Ok(()) => self.initialize(host, &device, session),
            }
        }
        for device in self.model.devices() {
            self.prepare_driver(host, &device.entry.id);
        }
    }
    /// `__init` first, then what arrived while the driver was prepared, in order.
    fn initialize(&mut self, host: &mut dyn Host, device: &str, session: SessionKey) {
        if let Err(error) = self.invoke(host, device, 1, "__init".into(), String::new()) {
            self.script_rejected(host, device, error);
        }
        for data in self.scripts.preparation.take_buffer(device, &session) {
            let input = rusthinq_protocol::hex::encode(data);
            if let Err(error) = self.invoke(host, device, 1, "__data".into(), input) {
                self.script_rejected(host, device, error);
                break;
            }
        }
    }
    fn attach(
        &mut self,
        host: &mut dyn Host,
        request: Token,
        device: String,
        session: SessionKey,
        compiled: Box<Compiled>,
        callbacks: Callbacks,
    ) {
        let result = if self.stopping {
            Err(Error::Stopped)
        } else {
            self.bind(host, &device, session, compiled, callbacks, Some(request))
        };
        if result.is_ok() {
            self.scripts
                .schedule
                .retain_timers(|id, _| id != device.as_str());
        }
        host.resolve(request, Reply::Attach(result));
    }

    // ---- reload --------------------------------------------------------------------------

    fn attached_to(&self, device: &str, session: SessionKey) -> bool {
        self.device(device)
            .is_some_and(|d| d.session == Some(session) && d.removal.is_none())
    }
    fn reload(
        &mut self,
        host: &mut dyn Host,
        request: Token,
        pending: PendingReload,
        mut compiled: Box<Compiled>,
        initialize: bool,
    ) {
        if !host.wanted(request) {
            return;
        }
        if self.stopping {
            return host.resolve(request, Reply::Reload(Err(Error::Stopped)));
        }
        self.reconcile(host);
        compiled.set_consumer_enabled(self.config.consumer);
        let PendingReload {
            device,
            session,
            generation,
            ..
        } = pending;
        let revision = revision(&compiled);
        let devices = self.model.devices();
        let started = if !self.attached_to(&device, session) {
            Err(Error::Stale)
        } else if initialize && let Err(error) = self.scripts.schedule.next_sequence() {
            Err(error)
        } else {
            self.decide(host, |bindings| {
                bindings.reload(&devices, &device, compiled.context_device())
            })
            .and_then(|binding| {
                host.start(Job::Reload {
                    binding,
                    generation,
                    compiled,
                })
                .map(|()| binding)
                .map_err(|refused| refused.script())
            })
        };
        match started {
            Ok(binding) => {
                self.scripts.reloading = Some(Reloading {
                    binding,
                    request,
                    device,
                    session,
                    initialize,
                    revision,
                });
            }
            Err(error) => host.resolve(request, Reply::Reload(Err(error))),
        }
    }
    fn reloaded(&mut self, host: &mut dyn Host, binding: u64, result: Result<Reloaded, Error>) {
        let Some(reloading) = self
            .scripts
            .reloading
            .take_if(|reloading| reloading.binding == binding)
        else {
            return;
        };
        let Reloading {
            request,
            device,
            session,
            initialize,
            revision,
            ..
        } = reloading;
        if let (Ok(reloaded), Some(bindings)) = (&result, self.scripts.bindings.as_mut()) {
            bindings.observed(&device, binding, reloaded.generation, false);
        }
        self.reconcile(host);
        let result = if self.stopping {
            Err(Error::Stopped)
        } else if !self.attached_to(&device, session) {
            Err(Error::Stale)
        } else {
            result
        };
        let result = result.and_then(
            |Reloaded {
                 generation,
                 state_kept,
             }| {
                host.changed(Change::Loaded {
                    device: &device,
                    session,
                    generation,
                    revision: &revision,
                });
                self.set_state(host, &device, (session, generation, false));
                if state_kept {
                    self.scripts
                        .schedule
                        .rebind_timers(&device, |context| context.generation = generation);
                } else {
                    self.scripts
                        .schedule
                        .retain_timers(|id, _| id != device.as_str());
                }
                if initialize {
                    // Before anything that waited for the reload.
                    self.invoke(host, &device, generation, "__init".into(), String::new())?;
                }
                Ok(generation)
            },
        );
        host.resolve(request, Reply::Reload(result));
    }
    fn prepare_reload(
        &mut self,
        host: &mut dyn Host,
        request: Token,
        device: String,
        session: SessionKey,
        generation: u64,
    ) {
        self.reconcile(host);
        let found = (|| {
            if self.config.drivers.is_none() {
                return Err(Error::InvalidConfig);
            }
            if !self.online(&device, session)
                || self.scripts.generation(&device) != Some(generation)
            {
                return Err(Error::Stale);
            }
            let (current, model, thinq2) = self.models.get(&device).ok_or(Error::InvalidConfig)?;
            if *current != session {
                return Err(Error::Stale);
            }
            if !Preparation::<SessionKey>::can_prepare(self.scripts.preparations()) {
                return Err(Error::Busy);
            }
            Ok((model.clone(), *thinq2))
        })();
        let started = found.and_then(|(model, thinq2)| {
            let driver = self.driver(&device, model.clone(), thinq2);
            host.start(Job::PrepareReload { request, driver })
                .map_err(|refused| refused.script())?;
            Ok(model)
        });
        match started {
            Ok(model) => {
                self.scripts.reload_preparing.insert(
                    request,
                    PendingReload {
                        device,
                        session,
                        generation,
                        model,
                    },
                );
            }
            Err(error) => host.resolve(request, Reply::Reload(Err(error))),
        }
    }
    fn reload_prepared(
        &mut self,
        host: &mut dyn Host,
        request: Token,
        result: Result<Box<Compiled>, Error>,
    ) {
        let Some(pending) = self.scripts.reload_preparing.remove(&request) else {
            return;
        };
        if self.stopping {
            return host.resolve(request, Reply::Reload(Err(Error::Stopped)));
        }
        let current = self
            .models
            .get(&pending.device)
            .is_some_and(|(session, model, _)| {
                *session == pending.session && *model == pending.model
            });
        match result {
            _ if !current => host.resolve(request, Reply::Reload(Err(Error::Stale))),
            Err(error) => {
                self.script_rejected(
                    host,
                    &pending.device,
                    format!("driver reload preparation: {error:?}"),
                );
                host.resolve(request, Reply::Reload(Err(error)));
            }
            Ok(compiled) => self.reload(host, request, pending, compiled, true),
        }
    }
    fn retry_preparation(
        &mut self,
        host: &mut dyn Host,
        device: &str,
        session: SessionKey,
    ) -> Result<(), Error> {
        self.reconcile(host);
        if self.scripts.generation(device).is_some() {
            return Ok(());
        }
        if !Preparation::<SessionKey>::can_prepare(self.scripts.preparations()) {
            return Err(Error::Busy);
        }
        if self.scripts.preparation.retry(device, &session) && !self.prepare_driver(host, device) {
            // Not started (offline, or the attempt table is full): mark it failed again so
            // its input is still dropped. Its attempt record is gone, so the sweep after the
            // next completed preparation may start it.
            self.scripts.preparation.fail(device, &session);
        }
        Ok(())
    }

    // ---- retirement ----------------------------------------------------------------------

    fn retired(
        &mut self,
        host: &mut dyn Host,
        binding: u64,
        result: Result<Option<Outcome>, Error>,
    ) {
        let Some(mut context) = self.scripts.retiring.remove(&binding) else {
            return;
        };
        if let Some(bindings) = self.scripts.bindings.as_mut() {
            bindings.retired(binding);
        }
        host.changed(Change::RetirementFinished);
        match result {
            Ok(Some(outcome)) => {
                context.generation = outcome.generation;
                self.retirement_output(host, context, outcome);
            }
            Ok(None) => {}
            Err(error) => self.script_rejected(host, "", error),
        }
    }
    fn retirement_output(&mut self, host: &mut dyn Host, context: Context, outcome: Outcome) {
        self.reconcile(host);
        host.emit(Event::ScriptStopped {
            context: context.clone(),
            error: outcome.error.as_ref().map(|error| format!("{error:?}")),
        });
        if ended(&context, &self.model.devices()) {
            self.scripts
                .retired
                .insert(context.device.clone(), context.clone());
            host.changed(Change::Retired(&self.scripts.retired));
            let mut payloads = Vec::new();
            for output in outcome.outputs {
                let refused = match output {
                    Output::Publish(payload) => {
                        payloads.push(payload);
                        continue;
                    }
                    // Retirement already dropped this session's timers.
                    Output::Timer { after_ms: None, .. } => continue,
                    Output::Send(_) => "shutdown callback cannot send to device",
                    Output::Timer { .. } => "shutdown callback cannot schedule timers",
                };
                self.script_rejected(host, &context.device, refused);
                break;
            }
            let device = context.device.clone();
            if !payloads.is_empty() {
                let due = !self.device(&device).is_some_and(|device| device.online);
                self.scripts.dropped.insert(
                    device.clone(),
                    Dropped {
                        context,
                        payloads,
                        due,
                    },
                );
            }
            if let Some(error) = outcome.error {
                self.script_rejected(host, &device, error);
            }
        }
        self.release_dropped(host);
    }
    /// L2 reported the device offline after grace for this incarnation.
    pub(super) fn device_offline(&mut self, host: &mut dyn Host, id: &str, incarnation: u64) {
        match self.scripts.dropped.get_mut(id) {
            Some(held) if held.context.session.incarnation == incarnation => held.due = true,
            Some(_) => {
                self.scripts.dropped.remove(id);
            }
            None => {}
        }
        self.release_dropped(host);
    }
    /// Publish due `on_drop` output through the disconnected-session fence, once.
    fn release_dropped(&mut self, host: &mut dyn Host) {
        let devices = self.model.devices();
        let (due, held) = std::mem::take(&mut self.scripts.dropped)
            .into_iter()
            .partition(|(_, held)| held.due);
        self.scripts.dropped = held;
        let due: BTreeMap<String, Dropped> = due;
        for (id, held) in due {
            if !ended(&held.context, &devices) {
                continue;
            }
            for payload in held.payloads {
                if let Err(reason) = host.publish(&held.context, payload, true) {
                    self.script_rejected(host, &id, reason);
                    break;
                }
            }
        }
    }

    // ---- turns ---------------------------------------------------------------------------

    pub(super) fn script_input(&mut self, host: &mut dyn Host, input: Input) {
        match input {
            Input::Cloud { targets, input } => {
                if self.stopping {
                    return;
                }
                self.reconcile(host);
                for target in targets {
                    if !self.online(&target.device, target.session)
                        || self.scripts.generation(&target.device) != Some(target.generation)
                    {
                        continue;
                    }
                    if let Some(function) = self
                        .scripts
                        .callbacks
                        .get(&target.device)
                        .and_then(|callbacks| callbacks.cloud.clone())
                        && let Err(error) = self.invoke(
                            host,
                            &target.device,
                            target.generation,
                            function,
                            input.clone(),
                        )
                    {
                        self.script_rejected(host, &target.device, error);
                    }
                }
            }
            Input::Prepared {
                device,
                session,
                model,
                result,
            } => {
                self.scripts.preparing = self.scripts.preparing.saturating_sub(1);
                // Taken in `scripts_turn`, once no retirement is pending.
                self.scripts.prepared.push_back(Prepared {
                    device,
                    session,
                    model,
                    result,
                });
            }
            Input::ReloadPrepared { request, result } => {
                self.reload_prepared(host, request, result);
            }
            Input::Invoked { sequence, result } => self.invoked(host, sequence, result),
            Input::Reloaded { binding, result } => self.reloaded(host, binding, result),
            Input::Retired { binding, result } => self.retired(host, binding, result),
            Input::WorkerLost { binding } => {
                let device = self.model.devices().into_iter().find(|device| {
                    self.scripts
                        .bindings
                        .as_ref()
                        .is_some_and(|b| b.binding(&device.entry.id) == Some(binding))
                });
                if let (Some(device), Some(bindings)) = (device, self.scripts.bindings.as_mut())
                    && let Some(generation) = bindings.generation(&device.entry.id)
                {
                    bindings.observed(&device.entry.id, binding, generation, true);
                }
            }
            // Handled by the caller.
            _ => {}
        }
    }
    pub(super) fn script_request(&mut self, token: Token, request: Request) {
        self.scripts.requests.push_back((token, request));
    }
    fn run_request(&mut self, host: &mut dyn Host, token: Token, request: Request) {
        match request {
            Request::Attach {
                device,
                session,
                compiled,
                callbacks,
            } => self.attach(host, token, device, session, compiled, callbacks),
            Request::Reload {
                device,
                session,
                generation,
                compiled,
                initialize,
            } => {
                let pending = PendingReload {
                    device,
                    session,
                    generation,
                    model: String::new(),
                };
                self.reload(host, token, pending, compiled, initialize);
            }
            Request::PrepareReload {
                device,
                session,
                generation,
            } => self.prepare_reload(host, token, device, session, generation),
            Request::RetryPreparation { device, session } => {
                let result = self.retry_preparation(host, &device, session);
                host.resolve(token, Reply::RetryPreparation(result));
            }
            Request::Invoke {
                device,
                session,
                generation,
                function,
                input,
            } => {
                self.reconcile(host);
                let result = if self.online(&device, session) {
                    self.invoke(host, &device, generation, function, input)
                } else {
                    Err(Error::Stale)
                };
                host.resolve(token, Reply::Invoke(result));
            }
            // Handled by the caller.
            _ => {}
        }
    }
    fn start_retirements(&mut self, host: &mut dyn Host) {
        for binding in std::mem::take(&mut self.scripts.to_retire) {
            if let Err(refused) = host.start(Job::Retire { binding }) {
                self.retired(host, binding, Err(refused.script()));
            }
        }
    }
    pub(super) fn scripts_turn(&mut self, host: &mut dyn Host) {
        loop {
            self.start_retirements(host);
            if self.reloading() {
                return;
            }
            if self.stopping {
                for (token, request) in std::mem::take(&mut self.scripts.requests) {
                    host.resolve(token, request.refused(Refusal::Stopped));
                }
                self.scripts.prepared.clear();
                return;
            }
            if matches!(
                self.scripts.requests.front(),
                Some((_, Request::Attach { .. }))
            ) {
                self.reconcile(host);
                self.start_retirements(host);
            }
            let pending = self.scripts.retirement_pending();
            if let Some((token, request)) = self
                .scripts
                .requests
                .pop_front_if(|(_, request)| !pending || !matches!(request, Request::Attach { .. }))
            {
                if host.wanted(token) {
                    self.run_request(host, token, request);
                }
            } else if pending {
                return;
            } else if let Some(prepared) = self.scripts.prepared.pop_front() {
                self.prepared(host, prepared);
            } else if self.scripts.to_retire.is_empty() {
                return;
            }
        }
    }
    /// True once every script is joined, its output released and every call drained.
    pub(super) fn stop_scripts(&mut self, host: &mut dyn Host) -> bool {
        if self.scripts.preparing > 0 || !self.scripts.reload_preparing.is_empty() {
            return false;
        }
        let _ = self.decide(host, |bindings| {
            bindings.stop();
            Ok(())
        });
        self.start_retirements(host);
        if self.scripts.retirement_pending() {
            return false;
        }
        // L3 is already down: no session can return within grace, so publish now.
        for held in self.scripts.dropped.values_mut() {
            held.due = true;
        }
        self.release_dropped(host);
        self.scripts.calls.is_empty()
    }
}
