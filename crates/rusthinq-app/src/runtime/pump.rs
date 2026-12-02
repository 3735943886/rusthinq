//! The daemon as a host of `rusthinq_runtime::runtime::Runtime`: channels, tasks, worker
//! threads and the checkpoint file. It decides nothing.
use super::*;
use rusthinq_runtime::{
    Context,
    runtime::{self as core, Change, Host, Job, Now, Refused, Reply, Request, StepId, Token},
    state::Store,
};

/// Tells a test that a storage job began, and holds it.
#[cfg(test)]
pub(super) type Gate = (oneshot::Sender<()>, std::sync::mpsc::Receiver<()>);
type Stored = rusthinq_task::Completion<(crate::checkpoint::Checkpoint, io::Result<()>)>;
enum Waiting {
    Forget(oneshot::Sender<Result<(), rusthinq_server::Reject>>),
    Send(oneshot::Sender<Result<rusthinq_server::Receipt, rusthinq_server::Reject>>),
    Inject(oneshot::Sender<Result<Option<rusthinq_server::Receipt>, rusthinq_server::Reject>>),
    #[cfg(feature = "scripting")]
    Attach(
        rusthinq_scripting::worker::Config,
        oneshot::Sender<Result<(), rusthinq_scripting::Error>>,
    ),
    #[cfg(feature = "scripting")]
    Reload(oneshot::Sender<Result<u64, rusthinq_scripting::Error>>),
    #[cfg(feature = "scripting")]
    Retry(oneshot::Sender<Result<(), rusthinq_scripting::Error>>),
    #[cfg(feature = "scripting")]
    Invoke(oneshot::Sender<Result<u64, rusthinq_scripting::Error>>),
}
impl Waiting {
    fn closed(&self) -> bool {
        match self {
            Self::Forget(result) => result.is_closed(),
            Self::Send(result) => result.is_closed(),
            Self::Inject(result) => result.is_closed(),
            #[cfg(feature = "scripting")]
            Self::Attach(_, result) => result.is_closed(),
            #[cfg(feature = "scripting")]
            Self::Reload(result) => result.is_closed(),
            #[cfg(feature = "scripting")]
            Self::Retry(result) => result.is_closed(),
            #[cfg(feature = "scripting")]
            Self::Invoke(result) => result.is_closed(),
        }
    }
}
#[cfg(feature = "scripting")]
struct Scripts {
    tasks: rusthinq_task::Supervisor,
    drivers: Option<crate::drivers::Config>,
    sink: Option<Arc<dyn crate::scripts::PublishSink>>,
    workers: BTreeMap<u64, rusthinq_scripting::worker::Worker>,
    preparing: JoinSet<core::Input>,
    reload_preparing: JoinSet<core::Input>,
    calls: JoinSet<core::Input>,
    reloads: JoinSet<core::Input>,
    retiring: JoinSet<core::Input>,
}
struct Daemon {
    shared: Arc<Shared>,
    server: TransportHandle,
    cleanup_state: watch::Sender<(Vec<Device>, bool)>,
    file: Option<crate::checkpoint::Checkpoint>,
    storage_tasks: rusthinq_task::Supervisor,
    store: Option<Stored>,
    #[cfg(test)]
    gate: Option<Gate>,
    steps: JoinSet<core::Input>,
    deliveries: JoinSet<core::Input>,
    receipts: BTreeMap<Token, rusthinq_server::Receipt>,
    waiting: BTreeMap<Token, Waiting>,
    token: Token,
    #[cfg(feature = "bridge")]
    bridge: Option<Bridge>,
    #[cfg(feature = "bridge")]
    firmware: Option<rusthinq_bridge::passthrough::Relay>,
    #[cfg(feature = "bridge")]
    registrations: BTreeMap<String, Registration>,
    #[cfg(feature = "scripting")]
    scripts: Scripts,
}
fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}
impl Daemon {
    fn token(&mut self) -> Token {
        self.token += 1;
        self.token
    }
    /// Receipts nobody was handed are the runtime's own deliveries.
    fn watch_deliveries(&mut self) {
        for (token, receipt) in std::mem::take(&mut self.receipts) {
            self.deliveries.spawn(async move {
                core::Input::Delivered {
                    token,
                    delivery: receipt.wait().await,
                }
            });
        }
    }
    fn set_devices(&self, devices: &[Device]) {
        let next: BTreeMap<_, _> = devices
            .iter()
            .map(|device| (device.entry.id.clone(), device.clone()))
            .collect();
        #[cfg(feature = "scripting")]
        locked(&self.shared.driver_revisions).retain(|id, loaded| {
            next.get(id).is_some_and(|device| {
                device.session == Some(loaded.session) && device.removal.is_none()
            })
        });
        let changed = {
            let mut snapshot = locked(&self.shared.devices);
            let changed = *snapshot != next;
            *snapshot = next;
            changed
        };
        if changed {
            self.shared.state_changed.send_replace(());
        }
        self.cleanup_state.send_replace((devices.to_vec(), false));
    }
}
impl Host for Daemon {
    fn sessions(&self) -> Vec<SessionId> {
        self.server.snapshot()
    }
    fn protocol(
        &self,
        id: &SessionId,
    ) -> Result<rusthinq_server::Protocol, rusthinq_server::Reject> {
        self.server.protocol(id)
    }
    fn send(&mut self, id: &SessionId, payload: &[u8]) -> Result<Token, rusthinq_server::Reject> {
        let receipt = self.server.send(id, payload)?;
        let token = self.token();
        self.receipts.insert(token, receipt);
        Ok(token)
    }
    fn close(&mut self, id: &SessionId) {
        // Generation-targeted; a stale target is already superseded.
        let _ = self.server.close(id);
    }
    fn generation_budget(&self) -> (u64, u64) {
        self.server.generation_budget()
    }
    fn extend_generations(
        &mut self,
        floor: u64,
        ceiling: u64,
    ) -> Result<(), rusthinq_server::Reject> {
        self.server.extend_generations(floor, ceiling)
    }
    #[cfg(feature = "scripting")]
    fn publish(&mut self, ctx: &Context, payload: String, retired: bool) -> Result<(), String> {
        if !retired {
            self.shared
                .observations
                .publish(&ctx.device, ctx.session, ctx.generation, &payload);
        }
        let sink = self
            .scripts
            .sink
            .as_ref()
            .ok_or_else(|| "publication sink disabled".to_string())?;
        if retired {
            sink.try_publish_retired(ctx, payload)
        } else {
            sink.try_publish(ctx, payload)
        }
    }
    #[cfg(not(feature = "scripting"))]
    fn publish(&mut self, _: &Context, _: String, _: bool) -> Result<(), String> {
        Err("publication sink disabled".into())
    }
    fn emit(&mut self, event: Event) {
        #[cfg(feature = "bridge")]
        match &event {
            Event::Lifecycle(Action::Removed { id, .. }) => {
                self.registrations.remove(id);
                locked(&self.shared.cloud_deploy).remove(id);
            }
            Event::Transport(TransportEvent::Ready(id, deploy)) => {
                locked(&self.shared.cloud_deploy)
                    .insert(id.device.clone(), (id.generation, deploy.clone()));
            }
            _ => {}
        }
        self.shared.observations.observe(&event);
        let _ = self.shared.events.send(event);
    }
    fn changed(&mut self, change: Change<'_>) {
        match change {
            Change::Devices(devices) => self.set_devices(devices),
            Change::Durable(state) => {
                *locked(&self.shared.durable_devices) = state.ledger.entries.clone();
                *locked(&self.shared.persisted_models) = state.metadata.clone();
                self.shared.state_changed.send_replace(());
            }
            Change::Models(models) => *locked(&self.shared.driver_models) = models.clone(),
            Change::Metadata(metadata) => *locked(&self.shared.metadata) = metadata.clone(),
            #[cfg(feature = "scripting")]
            Change::Scripts(states) => {
                *locked(&self.shared.script_states) = states.clone();
                self.shared.state_changed.send_replace(());
            }
            #[cfg(feature = "scripting")]
            Change::Retired(retired) => {
                *locked(&self.shared.retired_scripts) = retired.clone();
                self.shared.state_changed.send_replace(());
            }
            #[cfg(feature = "scripting")]
            Change::RetirementFinished => {
                self.shared.state_changed.send_replace(());
            }
            #[cfg(feature = "scripting")]
            Change::Loaded {
                device,
                session,
                generation,
                revision,
            } => self
                .shared
                .driver_revision(device, session, generation, revision.clone()),
        }
    }
    fn start(&mut self, job: Job) -> Result<(), Refused> {
        match job {
            Job::Store(bytes) => {
                let mut file = self
                    .file
                    .take()
                    .ok_or_else(|| Refused::Other("lifecycle checkpoint in use".into()))?;
                #[cfg(test)]
                let gate = self.gate.take();
                self.store = Some(self.storage_tasks.spawn_blocking(move || {
                    #[cfg(test)]
                    if let Some((started, released)) = gate {
                        let _ = started.send(());
                        let _ = released.recv_timeout(Duration::from_secs(5));
                    }
                    let result = file.replace(
                        &bytes,
                        ".lifecycle-",
                        "lifecycle checkpoint uncertain; reopen before retry",
                    );
                    (file, result)
                }));
            }
            Job::CloseAndWait { session, step } => {
                let server = self.server.clone();
                self.steps.spawn(async move {
                    let result = server
                        .close_and_wait(&session)
                        .await
                        .map_err(|error| format!("close completion: {error:?}"));
                    core::Input::Step { step, result }
                });
            }
            Job::Deregister { step } => self.deregister(step)?,
            #[cfg(feature = "scripting")]
            job => self.start_script(job)?,
        }
        Ok(())
    }
    #[cfg(feature = "scripting")]
    fn request_stop(&mut self, binding: u64) {
        if let Some(worker) = self.scripts.workers.get(&binding) {
            worker.handle().request_stop();
        }
    }
    #[cfg(feature = "scripting")]
    fn script_slot(&self) -> bool {
        self.scripts.tasks.available() > 0
    }
    fn wanted(&self, request: Token) -> bool {
        self.waiting
            .get(&request)
            .is_some_and(|waiting| !waiting.closed())
    }
    fn resolve(&mut self, request: Token, reply: Reply) {
        let Some(waiting) = self.waiting.remove(&request) else {
            return;
        };
        match (waiting, reply) {
            (Waiting::Forget(result), Reply::Forget(reply)) => {
                let _ = result.send(reply);
            }
            (Waiting::Send(result), Reply::Send(reply)) => {
                let reply = reply.and_then(|token| {
                    self.receipts
                        .remove(&token)
                        .ok_or(rusthinq_server::Reject::StaleSession)
                });
                let _ = result.send(reply);
            }
            (Waiting::Inject(result), Reply::Inject(reply)) => {
                let reply = reply.map(|token| token.and_then(|t| self.receipts.remove(&t)));
                let _ = result.send(reply);
            }
            #[cfg(feature = "scripting")]
            (Waiting::Attach(_, result), Reply::Attach(reply)) => {
                let _ = result.send(reply);
            }
            #[cfg(feature = "scripting")]
            (Waiting::Reload(result), Reply::Reload(reply)) => {
                let _ = result.send(reply);
            }
            #[cfg(feature = "scripting")]
            (Waiting::Retry(result), Reply::RetryPreparation(reply)) => {
                let _ = result.send(reply);
            }
            #[cfg(feature = "scripting")]
            (Waiting::Invoke(result), Reply::Invoke(reply)) => {
                let _ = result.send(reply);
            }
            // The caller sees its channel close.
            _ => {}
        }
    }
    #[cfg(feature = "bridge")]
    fn quiesce(&mut self, id: &str, incarnation: Option<u64>) -> Result<bool, String> {
        let cloud = locked(&self.shared.cloud_devices).clone();
        if cloud.is_some_and(|handle| {
            handle
                .snapshot()
                .iter()
                .any(|status| status.device == id && !status.paired)
        }) {
            return Err("pending pairing outcome; unpair before forget".into());
        }
        if let Some(bridge) = &self.bridge
            && let Some(status) = bridge
                .handle
                .snapshot()
                .into_iter()
                .find(|status| status.registration.device == id)
        {
            if incarnation != Some(status.registration.incarnation) {
                return Err("bridge incarnation conflicts with lifecycle".into());
            }
            if self
                .registrations
                .get(id)
                .is_some_and(|captured| *captured != status.registration)
            {
                return Err("bridge registration changed during removal".into());
            }
            // Disabled registrations still require remote deregistration.
            bridge
                .handle
                .disable(&status.registration)
                .map_err(|error| format!("bridge quiesce: {error:?}"))?;
            self.registrations
                .entry(id.into())
                .or_insert(status.registration);
        }
        Ok(self.registrations.contains_key(id))
    }
    #[cfg(feature = "bridge")]
    fn ready(&mut self, _: &SessionId, deploy: &serde_json::Value) -> Result<(), String> {
        match &self.firmware {
            Some(firmware) => firmware
                .protect_local_endpoints(deploy)
                .map_err(|error| format!("local endpoint protection: {error}")),
            None => Ok(()),
        }
    }
}
impl Daemon {
    #[cfg(not(feature = "bridge"))]
    fn deregister(&mut self, _: StepId) -> Result<(), Refused> {
        Err(Refused::Other("bridge feature is disabled".into()))
    }
    #[cfg(feature = "bridge")]
    fn deregister(&mut self, step: StepId) -> Result<(), Refused> {
        let (Some(bridge), Some(registration)) =
            (&self.bridge, self.registrations.get(&step.id).cloned())
        else {
            return Err(Refused::Other("no captured bridge registration".into()));
        };
        let handle = bridge.handle.clone();
        let adapter = bridge.deregistration.clone();
        let deadline = bridge.deadline;
        self.steps.spawn(async move {
            let result = match tokio::time::timeout(
                deadline,
                adapter.deregister(registration.clone()),
            )
            .await
            {
                Ok(Ok(())) => handle
                    .deregistered(&registration)
                    .map_err(|error| format!("deregistration confirmation: {error:?}")),
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => Err("deregistration timed out; remote outcome unknown".into()),
            };
            core::Input::Step { step, result }
        });
        Ok(())
    }
}
#[cfg(feature = "scripting")]
impl Daemon {
    fn prepare(
        &self,
        driver: core::Driver,
    ) -> Result<
        impl FnOnce() -> Result<Box<rusthinq_scripting::Compiled>, rusthinq_scripting::Error> + use<>,
        Refused,
    > {
        let config = self
            .scripts
            .drivers
            .clone()
            .ok_or(Refused::Script(rusthinq_scripting::Error::InvalidConfig))?;
        Ok(move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                config.prepare_with_metadata(
                    &driver.device,
                    &driver.model,
                    driver.thinq2,
                    true,
                    driver
                        .metadata
                        .as_ref()
                        .map(|(name, version)| (name.as_str(), version.as_str())),
                )
            }))
            .unwrap_or_else(|_| {
                Err(rusthinq_scripting::Error::Compile(
                    "driver preparation panic".into(),
                ))
            })
            .map(Box::new)
        })
    }
    fn worker(&self, binding: u64) -> Result<rusthinq_scripting::worker::Handle, Refused> {
        self.scripts
            .workers
            .get(&binding)
            .map(|worker| worker.handle())
            .ok_or(Refused::Script(rusthinq_scripting::Error::Stale))
    }
    fn start_script(&mut self, job: Job) -> Result<(), Refused> {
        match job {
            Job::Prepare { session, driver } => {
                let (device, model) = (driver.device.clone(), driver.model.clone());
                let prepare = self.prepare(driver)?;
                self.scripts
                    .preparing
                    .spawn_blocking(move || core::Input::Prepared {
                        device,
                        session,
                        model,
                        result: prepare(),
                    });
            }
            Job::PrepareReload { request, driver } => {
                let prepare = self.prepare(driver)?;
                self.scripts
                    .reload_preparing
                    .spawn_blocking(move || core::Input::ReloadPrepared {
                        request,
                        result: prepare(),
                    });
            }
            Job::Attach {
                binding,
                compiled,
                shutdown,
                request,
                ..
            } => {
                let config = match request.and_then(|request| self.waiting.get(&request)) {
                    Some(Waiting::Attach(config, _)) => config.clone(),
                    _ => self
                        .scripts
                        .drivers
                        .as_ref()
                        .ok_or(Refused::Script(rusthinq_scripting::Error::InvalidConfig))?
                        .engine_config()
                        .worker_config(),
                };
                let worker = rusthinq_scripting::worker::Worker::spawn_in(
                    *compiled,
                    config,
                    &self.scripts.tasks,
                )
                .map_err(Refused::Script)?;
                let _ = worker.handle().set_shutdown_callback(shutdown);
                self.scripts.workers.insert(binding, worker);
            }
            Job::Invoke {
                sequence,
                binding,
                generation,
                function,
                input,
            } => {
                let call = self
                    .worker(binding)?
                    .invoke(generation, function, input)
                    .map_err(Refused::Script)?;
                self.scripts.calls.spawn(async move {
                    core::Input::Invoked {
                        sequence,
                        result: call.wait().await,
                    }
                });
            }
            Job::Reload {
                binding,
                generation,
                compiled,
            } => {
                let reload = self
                    .worker(binding)?
                    .reload(generation, *compiled)
                    .map_err(Refused::Script)?;
                self.scripts.reloads.spawn(async move {
                    core::Input::Reloaded {
                        binding,
                        result: reload.wait().await,
                    }
                });
            }
            Job::Retire { binding } => {
                let worker = self
                    .scripts
                    .workers
                    .remove(&binding)
                    .ok_or(Refused::Script(rusthinq_scripting::Error::Stale))?;
                self.scripts.retiring.spawn(async move {
                    core::Input::Retired {
                        binding,
                        result: worker.shutdown_with_output().await,
                    }
                });
            }
            Job::Store(_) | Job::CloseAndWait { .. } | Job::Deregister { .. } => {}
        }
        Ok(())
    }
}
/// The next finished job, in order of preference; pending while there is none.
async fn job(daemon: &mut Daemon) -> io::Result<core::Input> {
    async fn next(jobs: &mut JoinSet<core::Input>) -> io::Result<core::Input> {
        match jobs.join_next().await {
            Some(result) => result.map_err(io::Error::other),
            None => std::future::pending().await,
        }
    }
    #[cfg(feature = "scripting")]
    {
        let Daemon {
            deliveries,
            steps,
            store,
            file,
            scripts,
            ..
        } = daemon;
        tokio::select! { biased;
            input = next(&mut scripts.retiring) => input,
            input = next(&mut scripts.reload_preparing) => input,
            input = next(&mut scripts.preparing) => input,
            input = next(deliveries) => input,
            input = next(&mut scripts.calls) => input,
            input = next(&mut scripts.reloads) => input,
            input = finish_store(store, file) => input,
            input = next(steps) => input,
        }
    }
    #[cfg(not(feature = "scripting"))]
    {
        let Daemon {
            deliveries,
            steps,
            store,
            file,
            ..
        } = daemon;
        tokio::select! { biased;
            input = next(deliveries) => input,
            input = finish_store(store, file) => input,
            input = next(steps) => input,
        }
    }
}
async fn finish_store(
    store: &mut Option<Stored>,
    file: &mut Option<crate::checkpoint::Checkpoint>,
) -> io::Result<core::Input> {
    let Some(job) = store else {
        return std::future::pending().await;
    };
    let (checkpoint, result) = job.await?;
    *store = None;
    *file = Some(checkpoint);
    Ok(core::Input::Stored(result))
}
/// What the loop reads besides finished jobs.
struct Pump {
    core: core::Runtime,
    daemon: Daemon,
    epoch: Instant,
    stop: watch::Receiver<bool>,
    stopping: bool,
}
impl Pump {
    fn stop_requested(&self) -> bool {
        *self.stop.borrow() || self.stop.has_changed().is_err()
    }
    fn raw(&mut self, input: core::Input) {
        let now = Now {
            mono: self.epoch.elapsed(),
            unix_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs()),
        };
        self.core.input(&mut self.daemon, input, now);
        self.daemon.watch_deliveries();
    }
    fn stop(&mut self) {
        if !self.stopping {
            self.stopping = true;
            self.raw(core::Input::Stop);
        }
    }
    /// A stop that is already requested comes before whatever else became ready.
    fn feed(&mut self, input: core::Input) {
        if self.stop_requested() {
            self.stop();
        }
        self.raw(input);
    }
    fn request(&mut self, waiting: Waiting, request: Request) {
        let token = self.daemon.token();
        self.daemon.waiting.insert(token, waiting);
        self.feed(core::Input::Request(token, request));
        // An abandoned request is never resolved.
        if self.daemon.waiting.get(&token).is_some_and(Waiting::closed) {
            self.daemon.waiting.remove(&token);
        }
    }
    fn management(&mut self, command: ManagementCommand) {
        match command {
            ManagementCommand::Forget(id) => self.feed(core::Input::Forget(id)),
            ManagementCommand::ForgetScoped {
                id,
                incarnation,
                result,
            } => self.request(Waiting::Forget(result), Request::Forget { id, incarnation }),
            ManagementCommand::Send {
                id,
                session,
                payload,
                thinq2,
                result,
            } => self.request(
                Waiting::Send(result),
                Request::Send {
                    id,
                    session,
                    payload,
                    thinq2,
                },
            ),
            ManagementCommand::Inject {
                id,
                session,
                data,
                to_device,
                result,
            } => self.request(
                Waiting::Inject(result),
                Request::Inject {
                    id,
                    session,
                    data,
                    to_device,
                },
            ),
        }
    }
    #[cfg(feature = "scripting")]
    fn script_command(&mut self, command: ScriptCommand) {
        match command {
            ScriptCommand::Attach(request) => {
                let AttachScript {
                    device,
                    session,
                    compiled,
                    config,
                    callbacks,
                    result,
                } = *request;
                self.request(
                    Waiting::Attach(config, result),
                    Request::Attach {
                        device,
                        session,
                        compiled: Box::new(compiled),
                        callbacks,
                    },
                );
            }
            ScriptCommand::Reload(request) => {
                let ReloadScript {
                    device,
                    session,
                    generation,
                    compiled,
                    result,
                    initialize,
                } = *request;
                self.request(
                    Waiting::Reload(result),
                    Request::Reload {
                        device,
                        session,
                        generation,
                        compiled: Box::new(compiled),
                        initialize,
                    },
                );
            }
            ScriptCommand::PrepareReload(PrepareReload {
                device,
                session,
                generation,
                result,
            }) => self.request(
                Waiting::Reload(result),
                Request::PrepareReload {
                    device,
                    session,
                    generation,
                },
            ),
            ScriptCommand::RetryPreparation {
                device,
                session,
                result,
            } => self.request(
                Waiting::Retry(result),
                Request::RetryPreparation { device, session },
            ),
            ScriptCommand::Invoke {
                device,
                session,
                generation,
                function,
                input,
                result,
            } => self.request(
                Waiting::Invoke(result),
                Request::Invoke {
                    device,
                    session,
                    generation,
                    function,
                    input,
                },
            ),
        }
    }
}
fn cleanup_finished(shared: &Shared, result: Result<io::Result<()>, impl std::fmt::Display>) {
    let error = match result {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error.to_string()),
        Err(error) => Some(error.to_string()),
    };
    if let Some(reason) = error {
        shared
            .cleanup_status
            .send_replace(CleanupStatus::Failed(reason.clone()));
        let event = Event::CleanupFailed { reason };
        shared.observations.observe(&event);
        let _ = shared.events.send(event);
    } else {
        shared.cleanup_status.send_replace(CleanupStatus::Disabled);
    }
}
impl Runtime {
    pub(super) async fn run_core(mut self, stop: watch::Receiver<bool>) -> io::Result<()> {
        let (file, store): (_, Store) = self.storage.into_parts();
        let config = core::Config {
            grace: self.grace,
            event_capacity: self.event_capacity,
            message_seed: self.shared.message_seed,
            refill: self.refill,
            #[cfg(feature = "scripting")]
            scripts: self.scripts.as_ref().map(crate::scripts::Owner::capacity),
            #[cfg(feature = "scripting")]
            drivers: self
                .drivers
                .as_ref()
                .map(|drivers| drivers.bindings.clone()),
            #[cfg(feature = "scripting")]
            consumer: self.script_sink.is_some(),
        };
        let daemon = Daemon {
            shared: self.shared.clone(),
            server: self.server.clone(),
            cleanup_state: self.cleanup_state.clone(),
            file: Some(file),
            storage_tasks: self.storage_tasks.clone(),
            store: None,
            #[cfg(test)]
            gate: self.store_gate.take(),
            steps: JoinSet::new(),
            deliveries: JoinSet::new(),
            receipts: BTreeMap::new(),
            waiting: BTreeMap::new(),
            token: 0,
            #[cfg(feature = "bridge")]
            bridge: self.bridge.take(),
            #[cfg(feature = "bridge")]
            firmware: self.firmware.take(),
            #[cfg(feature = "bridge")]
            registrations: BTreeMap::new(),
            #[cfg(feature = "scripting")]
            scripts: Scripts {
                tasks: self.scripts.take().map_or_else(
                    || rusthinq_task::Supervisor::new(1),
                    |o| o.background_tasks(),
                ),
                drivers: self.drivers.take(),
                sink: self.script_sink.take(),
                workers: BTreeMap::new(),
                preparing: JoinSet::new(),
                reload_preparing: JoinSet::new(),
                calls: JoinSet::new(),
                reloads: JoinSet::new(),
                retiring: JoinSet::new(),
            },
        };
        let mut pump = Pump {
            core: core::Runtime::new(config, store, Now::default())?,
            daemon,
            epoch: self.epoch,
            stop,
            stopping: false,
        };
        let mut admissions = self.server.generation_changes();
        pump.raw(core::Input::Start);
        loop {
            if pump.stop_requested() {
                pump.stop();
            }
            if pump.core.stopped() {
                self.commands.close();
                while let Ok(command) = self.commands.try_recv() {
                    command.cancel();
                }
                #[cfg(feature = "scripting")]
                {
                    self.script_commands.close();
                    while let Ok(command) = self.script_commands.try_recv() {
                        command.cancel();
                    }
                }
                if let Some(mut receiver) = self.metadata.take() {
                    while let Ok(metadata) = receiver.try_recv() {
                        pump.feed(core::Input::Metadata(metadata));
                    }
                    continue;
                }
                pump.daemon
                    .cleanup_state
                    .send_replace((pump.core.devices(), true));
                let Some(cleanup) = self.cleanup.take() else {
                    return Ok(());
                };
                cleanup_finished(&self.shared, cleanup.await);
                continue;
            }
            // Nothing else is read while a reload is in flight.
            if pump.core.reloading() {
                let input = job(&mut pump.daemon).await?;
                pump.feed(input);
                continue;
            }
            let deadline = pump
                .core
                .next_deadline()
                .map(|deadline| pump.epoch + deadline);
            let open = !pump.stopping;
            #[cfg(feature = "scripting")]
            let scripts_open = open && !pump.core.waiting();
            #[cfg(feature = "scripting")]
            let (cloud, commands) = (&mut self.cloud_scripts, &mut self.script_commands);
            #[cfg(feature = "scripting")]
            let scripts = async {
                tokio::select! { biased;
                    Some(notification) = cloud.recv(), if open => Err(notification),
                    Some(command) = commands.recv(), if scripts_open => Ok(command),
                    else => std::future::pending().await,
                }
            };
            #[cfg(not(feature = "scripting"))]
            let scripts = std::future::pending::<()>();
            tokio::select! { biased;
                input = job(&mut pump.daemon) => { let input = input?; pump.feed(input); }
                command = scripts => {
                    #[cfg(feature = "scripting")]
                    match command {
                        Ok(command) => pump.script_command(command),
                        Err(CloudNotification { targets, input }) => {
                            pump.feed(core::Input::Cloud { targets, input });
                        }
                    }
                    #[cfg(not(feature = "scripting"))]
                    let () = command;
                }
                result = async {
                    match self.cleanup.as_mut() {
                        Some(cleanup) => cleanup.await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.cleanup = None;
                    cleanup_finished(&self.shared, result);
                }
                _ = pump.stop.changed(), if open => {}
                Some(attachment) = self.attach.recv(), if open => {
                    if self.cleanup.is_some() {
                        let _ = attachment.result.send(Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            "cleanup worker already running",
                        )));
                    } else if !attachment.result.is_closed() {
                        self.cleanup =
                            Some((attachment.start)(pump.daemon.cleanup_state.subscribe()));
                        self.shared.cleanup_status.send_replace(CleanupStatus::Running);
                        let _ = attachment.result.send(Ok(()));
                    }
                }
                Some(command) = self.commands.recv(), if open => pump.management(command),
                metadata = async {
                    match self.metadata.as_mut() {
                        Some(metadata) => metadata.recv().await,
                        None => std::future::pending().await,
                    }
                }, if open => match metadata {
                    Some(metadata) => pump.feed(core::Input::Metadata(metadata)),
                    None => self.metadata = None,
                },
                _ = admissions.changed(), if open && self.refill.is_some() => {
                    pump.feed(core::Input::Admitted);
                }
                event = self.transport.recv(), if open => match event {
                    Ok(event) => pump.feed(core::Input::Transport(event)),
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        pump.feed(core::Input::Lost(count));
                    }
                    Err(broadcast::error::RecvError::Closed) => pump.stop(),
                },
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                }, if open => pump.feed(core::Input::Tick),
            }
        }
    }
}
