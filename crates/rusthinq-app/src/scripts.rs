//! L6 ownership and fencing for device script workers. No output sink is implicit.
pub use crate::script_types::{Context, PublishSink};
use rusthinq_lifecycle::{Device, SessionKey};
use rusthinq_runtime::bindings::{Bindings, Ticket};
use rusthinq_scripting::{
    Compiled, Error, Outcome,
    worker::{Config, Handle, Invocation, Status, Worker},
};
use std::collections::{BTreeMap, HashMap};

pub struct Call {
    ticket: Ticket,
    invocation: Invocation,
}
pub struct Completion {
    ticket: Ticket,
    outcome: Outcome,
}
impl Completion {
    pub fn context(&self) -> Context {
        self.ticket.context().clone()
    }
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
    pub(crate) fn encode(&self, data: &[u8]) -> Result<String, String> {
        match self {
            Self::Utf8 => String::from_utf8(data.to_vec()).map_err(|error| error.to_string()),
            Self::Hex => Ok(rusthinq_protocol::hex::encode(data)),
        }
    }
}
impl Call {
    pub async fn wait(self) -> Result<Completion, Error> {
        Ok(Completion {
            ticket: self.ticket,
            outcome: self.invocation.wait().await?,
        })
    }
}
type Reaped = Result<(Context, Option<Outcome>), Error>;
/// A finite worker budget for one runtime. Retired workers occupy a slot until joined.
/// `Bindings` decides; this runs the workers.
pub struct Owner {
    bindings: Bindings,
    tasks: rusthinq_task::Supervisor,
    workers: BTreeMap<String, (u64, Worker)>,
    retiring: Vec<(u64, Context, Worker)>,
    reaping: tokio::task::JoinSet<Reaped>,
    /// The binding each reaping task joins, also when the task itself fails.
    joining: HashMap<tokio::task::Id, u64>,
}
fn seen(handle: &Handle) -> (u64, bool) {
    match *handle.status().borrow() {
        Status::Running { generation } | Status::Faulted { generation, .. } => (generation, false),
        Status::Stopped { generation } => (generation, true),
    }
}
impl Owner {
    pub fn set_shutdown_callback(&self, id: &str, function: Option<String>) -> Result<(), Error> {
        self.workers
            .get(id)
            .ok_or(Error::Stale)?
            .1
            .handle()
            .set_shutdown_callback(function)
    }
    /// Show the workers' live status to the bindings before they decide.
    fn observe(&mut self) {
        for (id, (binding, worker)) in &self.workers {
            let (generation, lost) = seen(&worker.handle());
            self.bindings.observed(id, *binding, generation, lost);
        }
    }
    /// Stop what the bindings retired, in the same turn.
    fn stop_retired(&mut self) {
        for retirement in self.bindings.take_retirements() {
            match self.workers.remove(&retirement.context.device) {
                Some((binding, worker)) => {
                    worker.handle().request_stop();
                    self.retiring.push((binding, retirement.context, worker));
                }
                None => self.bindings.retired(retirement.binding),
            }
        }
    }
    fn decide<T>(&mut self, decide: impl FnOnce(&mut Bindings) -> T) -> T {
        self.observe();
        let decision = decide(&mut self.bindings);
        self.stop_retired();
        decision
    }
    pub fn generation(&self, id: &str) -> Option<u64> {
        let (_, worker) = self.workers.get(id)?;
        let (generation, lost) = seen(&worker.handle());
        (!lost).then_some(generation)
    }
    pub fn new(capacity: usize) -> Result<Self, Error> {
        if capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            bindings: Bindings::new(capacity)?,
            tasks: rusthinq_task::Supervisor::new(capacity),
            workers: BTreeMap::new(),
            retiring: Vec::new(),
            reaping: tokio::task::JoinSet::new(),
            joining: HashMap::new(),
        })
    }
    /// Caller supplies the current L2 snapshot; no offline/quiesced attachment.
    pub fn attach(
        &mut self,
        devices: &[Device],
        id: String,
        session: SessionKey,
        compiled: Compiled,
        config: Config,
    ) -> Result<(), Error> {
        let slot = self.tasks.available() > 0;
        let attachment = self.decide(|bindings| {
            bindings.attach(
                devices,
                id.clone(),
                session,
                compiled.context_device(),
                slot,
            )
        })?;
        let worker = Worker::spawn_in(compiled, config, &self.tasks)?;
        self.workers.insert(id, (attachment.binding(), worker));
        self.bindings.attached(attachment);
        Ok(())
    }
    /// Invalidate before waiting for workers; accepted calls can finish but cannot dispatch.
    pub fn reconcile(&mut self, devices: &[Device]) {
        self.decide(|bindings| bindings.reconcile(devices));
    }
    pub fn invoke(
        &mut self,
        devices: &[Device],
        id: &str,
        generation: u64,
        function: String,
        input: String,
    ) -> Result<Call, Error> {
        let ticket = self.decide(|bindings| bindings.invoke(devices, id, generation))?;
        let (_, worker) = self.workers.get(id).ok_or(Error::Stale)?;
        let invocation = worker.handle().invoke(generation, function, input)?;
        Ok(Call { ticket, invocation })
    }
    pub fn reload(
        &mut self,
        devices: &[Device],
        id: &str,
        generation: u64,
        compiled: Compiled,
    ) -> Result<rusthinq_scripting::worker::Reload, Error> {
        self.decide(|bindings| bindings.reload(devices, id, compiled.context_device()))?;
        let (_, worker) = self.workers.get(id).ok_or(Error::Stale)?;
        worker.handle().reload(generation, compiled)
    }
    /// Check immediately before effects in the same L6 actor turn. The caller owns delivery.
    /// Opaque strings are neither parsed nor published to MQTT by this owner.
    pub fn accept(&mut self, devices: &[Device], completion: Completion) -> Result<Outcome, Error> {
        self.decide(|bindings| bindings.accept(devices, &completion.ticket, &completion.outcome))?;
        Ok(completion.outcome)
    }
    /// Join retired workers before making their budget available to successors.
    pub async fn reap(&mut self) -> Result<(), Error> {
        self.reap_with_outputs().await.map(|_| ())
    }
    pub fn background_tasks(&self) -> rusthinq_task::Supervisor {
        self.tasks.clone()
    }
    pub fn can_attach(&self) -> bool {
        self.bindings.has_slot() && self.tasks.available() > 0
    }
    pub fn retirement_pending(&self) -> bool {
        self.bindings.retirement_pending()
    }
    pub fn has_reaping(&self) -> bool {
        !self.reaping.is_empty()
    }
    pub fn start_reaping(&mut self) {
        for (binding, mut context, worker) in std::mem::take(&mut self.retiring) {
            let task = self.reaping.spawn(async move {
                let output = worker.shutdown_with_output().await?;
                if let Some(outcome) = &output {
                    context.generation = outcome.generation;
                }
                Ok((context, output))
            });
            self.joining.insert(task.id(), binding);
        }
    }
    fn reaped(
        &mut self,
        joined: Result<(tokio::task::Id, Reaped), tokio::task::JoinError>,
    ) -> Reaped {
        let (task, result) = match joined {
            Ok(joined) => joined,
            Err(error) => (error.id(), Err(Error::Worker(error.to_string()))),
        };
        if let Some(binding) = self.joining.remove(&task) {
            self.bindings.retired(binding);
        }
        result
    }
    pub fn try_reap_next(&mut self) -> Option<Reaped> {
        let joined = self.reaping.try_join_next_with_id()?;
        Some(self.reaped(joined))
    }
    pub async fn reap_next(&mut self) -> Option<Reaped> {
        let joined = self.reaping.join_next_with_id().await?;
        Some(self.reaped(joined))
    }
    pub async fn reap_with_outputs(&mut self) -> Result<Vec<(Context, Outcome)>, Error> {
        self.start_reaping();
        let mut outputs = Vec::new();
        let mut failure = None;
        while let Some(result) = self.reap_next().await {
            match result {
                Ok((context, Some(outcome))) => outputs.push((context, outcome)),
                Ok((_, None)) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(outputs), Err)
    }
    pub async fn shutdown(self) -> Result<(), Error> {
        self.shutdown_with_outputs().await.map(|_| ())
    }
    pub async fn shutdown_with_outputs(mut self) -> Result<Vec<(Context, Outcome)>, Error> {
        self.decide(Bindings::stop);
        let outputs = self.reap_with_outputs().await;
        let drained = self
            .tasks
            .shutdown()
            .await
            .map_err(|error| Error::Worker(error.to_string()));
        match outputs {
            Ok(outputs) => drained.map(|()| outputs),
            Err(error) => Err(error),
        }
    }
}
