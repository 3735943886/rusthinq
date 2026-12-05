//! L6: assembles the runtime core's host and its public handles. `pump` runs it.
use crate::lifecycle_storage::Storage;
#[cfg(feature = "bridge")]
use rusthinq_lifecycle::Action;
use rusthinq_lifecycle::{Device, Model, SessionKey};
use rusthinq_runtime::command_payload;
use rusthinq_server::{Event as TransportEvent, ServerHandle, SessionId};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    task::JoinSet,
    time::Instant,
};

pub use rusthinq_runtime::Event;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CleanupStatus {
    Disabled,
    Running,
    Failed(String),
}
type CleanupState = watch::Receiver<(Vec<Device>, bool)>;
type CleanupStart = Box<dyn FnOnce(CleanupState) -> crate::task::OwnedTask<io::Result<()>> + Send>;
#[cfg(feature = "scripting")]
struct ApplicationSink(
    broadcast::Sender<Event>,
    Option<crate::external_mqtt::Handle>,
);
#[cfg(feature = "scripting")]
impl crate::scripts::PublishSink for ApplicationSink {
    fn try_publish_retired(
        &self,
        context: &crate::scripts::Context,
        payload: String,
    ) -> Result<(), String> {
        if let Some(external) = &self.1 {
            external.try_publish_retired(context, payload.clone())?;
        }
        let _ = self.0.send(Event::ScriptOutput {
            context: context.clone(),
            payload,
        });
        Ok(())
    }
    fn try_publish(
        &self,
        context: &crate::scripts::Context,
        payload: String,
    ) -> Result<(), String> {
        if let Some(external) = &self.1 {
            external.try_publish(context, payload.clone())?;
        }
        let _ = self.0.send(Event::ScriptOutput {
            context: context.clone(),
            payload,
        });
        Ok(())
    }
}
struct AttachCleanup {
    start: CleanupStart,
    result: oneshot::Sender<io::Result<()>>,
}
struct Shared {
    observations: crate::observability::Observability,
    driver_reload_configured: std::sync::atomic::AtomicBool,
    driver_watch: std::sync::atomic::AtomicBool,
    /// Read by packet analysis, which asks the model's driver to describe a frame.
    driver_config: Mutex<Option<crate::drivers::Config>>,
    cloud: Mutex<Option<crate::cloud_account::Handle>>,
    #[cfg(feature = "bridge")]
    cloud_devices: Mutex<Option<crate::cloud_devices::Handle>>,
    #[cfg(feature = "bridge")]
    cloud_deploy: Mutex<BTreeMap<String, (u64, serde_json::Value)>>,
    retired_scripts: Mutex<BTreeMap<String, crate::scripts::Context>>,
    external_mqtt: Mutex<Option<crate::external_mqtt::Handle>>,
    persisted_models: Mutex<BTreeMap<String, crate::lifecycle_storage::DeviceMetadata>>,
    durable_devices: Mutex<Vec<rusthinq_lifecycle::Entry>>,
    message_seed: u64,
    driver_models: Mutex<BTreeMap<String, (SessionKey, String, bool)>>,
    #[cfg(feature = "scripting")]
    driver_revisions: Mutex<BTreeMap<String, LoadedDriver>>,
    script_states: Mutex<BTreeMap<String, (SessionKey, u64, bool)>>,
    #[cfg(feature = "scripting")]
    scripts: mpsc::Sender<ScriptCommand>,
    #[cfg(feature = "scripting")]
    cloud_scripts: mpsc::Sender<CloudNotification>,
    metadata: Mutex<BTreeMap<String, rusthinq_server::thinq1_http::Metadata>>,
    devices: Mutex<BTreeMap<String, Device>>,
    state_changed: watch::Sender<()>,
    events: broadcast::Sender<Event>,
    commands: mpsc::Sender<ManagementCommand>,
    attach: mpsc::Sender<AttachCleanup>,
    cleanup_status: watch::Sender<CleanupStatus>,
}
/// The driver bundle a device's current script generation was built from.
#[cfg(feature = "scripting")]
#[derive(Clone)]
pub struct LoadedDriver {
    pub session: SessionKey,
    pub generation: u64,
    pub revision: u64,
    pub identity: Option<Arc<rusthinq_scripting::drivers::Identity>>,
    pub loaded_unix: u64,
}
/// What `Shared::driver_revision` records from a compiled driver before it is moved.
#[cfg(feature = "scripting")]
type Revision = rusthinq_runtime::runtime::Revision;
impl Shared {
    #[cfg(feature = "scripting")]
    fn driver_revision(&self, id: &str, session: SessionKey, generation: u64, revision: Revision) {
        let mut revisions = self
            .driver_revisions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((revision, identity)) = revision {
            let loaded_unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs());
            revisions.insert(
                id.to_owned(),
                LoadedDriver {
                    session,
                    generation,
                    revision,
                    identity,
                    loaded_unix,
                },
            );
        } else {
            revisions.remove(id);
        }
    }
}
#[derive(Clone)]
pub struct Handle(Arc<Shared>);
mod handle;

enum ManagementCommand {
    Inject {
        id: String,
        session: SessionKey,
        data: Vec<u8>,
        to_device: bool,
        result: oneshot::Sender<Result<Option<rusthinq_server::Receipt>, rusthinq_server::Reject>>,
    },
    Forget(String),
    ForgetScoped {
        id: String,
        incarnation: u64,
        result: oneshot::Sender<Result<(), rusthinq_server::Reject>>,
    },
    Send {
        id: String,
        session: SessionKey,
        payload: Vec<u8>,
        thinq2: bool,
        result: oneshot::Sender<Result<rusthinq_server::Receipt, rusthinq_server::Reject>>,
    },
}
impl ManagementCommand {
    fn cancel(self) {
        match self {
            Self::Forget(_) => {}
            Self::ForgetScoped { result, .. } => {
                let _ = result.send(Err(rusthinq_server::Reject::Stopped));
            }
            Self::Send { result, .. } => {
                let _ = result.send(Err(rusthinq_server::Reject::Stopped));
            }
            Self::Inject { result, .. } => {
                let _ = result.send(Err(rusthinq_server::Reject::Stopped));
            }
        }
    }
}
#[cfg(feature = "scripting")]
struct AttachScript {
    device: String,
    session: SessionKey,
    compiled: rusthinq_scripting::Compiled,
    config: rusthinq_scripting::worker::Config,
    callbacks: crate::scripts::Callbacks,
    result: oneshot::Sender<Result<(), rusthinq_scripting::Error>>,
}
#[cfg(feature = "scripting")]
struct ReloadScript {
    initialize: bool,
    device: String,
    session: SessionKey,
    generation: u64,
    compiled: rusthinq_scripting::Compiled,
    result: oneshot::Sender<Result<u64, rusthinq_scripting::Error>>,
}
#[cfg(feature = "scripting")]
struct PrepareReload {
    device: String,
    session: SessionKey,
    generation: u64,
    result: oneshot::Sender<Result<u64, rusthinq_scripting::Error>>,
}
#[cfg(feature = "scripting")]
struct CloudNotification {
    targets: Vec<crate::scripts::Context>,
    input: String,
}
#[cfg(feature = "scripting")]
enum ScriptCommand {
    Attach(Box<AttachScript>),
    Reload(Box<ReloadScript>),
    PrepareReload(PrepareReload),
    /// Prepare again a device whose preparation failed for `session`.
    RetryPreparation {
        device: String,
        session: SessionKey,
        result: oneshot::Sender<Result<(), rusthinq_scripting::Error>>,
    },
    Invoke {
        device: String,
        session: SessionKey,
        generation: u64,
        function: String,
        input: String,
        result: oneshot::Sender<Result<u64, rusthinq_scripting::Error>>,
    },
}
#[cfg(feature = "scripting")]
impl ScriptCommand {
    fn cancel(self) {
        match self {
            Self::Attach(request) => {
                let _ = request.result.send(Err(rusthinq_scripting::Error::Stopped));
            }
            Self::Reload(request) => {
                let _ = request.result.send(Err(rusthinq_scripting::Error::Stopped));
            }
            Self::PrepareReload(request) => {
                let _ = request.result.send(Err(rusthinq_scripting::Error::Stopped));
            }
            Self::RetryPreparation { result, .. } => {
                let _ = result.send(Err(rusthinq_scripting::Error::Stopped));
            }
            Self::Invoke { result, .. } => {
                let _ = result.send(Err(rusthinq_scripting::Error::Stopped));
            }
        }
    }
}
mod pump;
mod transport;
use transport::TransportHandle;

/// Keep this receipt before starting a runtime if cancellation must be followed by
/// an explicit drain. Stop/drop the runtime before waiting; the receipt itself
/// never blocks in Drop and does not publish cancelled script outputs.
#[derive(Clone)]
pub struct BackgroundTasks(Vec<rusthinq_task::Supervisor>);
impl BackgroundTasks {
    pub async fn shutdown(&self) -> io::Result<()> {
        let mut failure = None;
        for tasks in &self.0 {
            if let Err(error) = tasks.shutdown().await {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

pub struct Runtime {
    #[cfg(feature = "scripting")]
    drivers: Option<crate::drivers::Config>,
    #[cfg(feature = "scripting")]
    script_commands: mpsc::Receiver<ScriptCommand>,
    #[cfg(feature = "scripting")]
    cloud_scripts: mpsc::Receiver<CloudNotification>,
    #[cfg(feature = "scripting")]
    script_sink: Option<Arc<dyn crate::scripts::PublishSink>>,
    #[cfg(feature = "scripting")]
    scripts: Option<crate::scripts::Owner>,
    storage: Storage,
    storage_tasks: rusthinq_task::Supervisor,
    server: TransportHandle,
    transport: broadcast::Receiver<TransportEvent>,
    shared: Arc<Shared>,
    grace: Duration,
    event_capacity: usize,
    epoch: Instant,
    commands: mpsc::Receiver<ManagementCommand>,
    cleanup: Option<crate::task::OwnedTask<io::Result<()>>>,
    cleanup_state: watch::Sender<(Vec<Device>, bool)>,
    attach: mpsc::Receiver<AttachCleanup>,
    #[cfg(feature = "bridge")]
    bridge: Option<Bridge>,
    #[cfg(feature = "bridge")]
    firmware: Option<rusthinq_bridge::passthrough::Relay>,
    refill: Option<(u64, u64)>,
    metadata: Option<mpsc::Receiver<rusthinq_server::thinq1_http::Metadata>>,
    /// Holds the next storage job until released.
    #[cfg(test)]
    store_gate: Option<pump::Gate>,
}
/// What forgetting a device asks of the LG bridge: stop it, then tell LG it is gone.
#[cfg(feature = "bridge")]
pub trait CloudRemoval: Send + Sync {
    /// Stop the device's bridge before it is forgotten: whether LG must be told, or why the
    /// removal is refused now.
    fn quiesce(&self, device: &str, incarnation: Option<u64>) -> Result<bool, String>;
    /// Tell LG the quiesced device is gone. Success means LG confirmed it; dropping the
    /// future cancels it.
    fn deregister(
        &self,
        device: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;
}
#[cfg(feature = "bridge")]
struct Bridge {
    removal: Arc<dyn CloudRemoval>,
    deadline: Duration,
}
impl Runtime {
    /// Both handles must share the exact L3 registry; outbound codec follows captured session.
    pub fn new_mixed(
        storage: Storage,
        server: ServerHandle,
        broker: rusthinq_server::mqtt::Handle,
        grace: Duration,
        event_capacity: usize,
    ) -> io::Result<Self> {
        if !broker.shares_registry(&server) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mixed transports must share one registry",
            ));
        }
        Self::from_transport(
            storage,
            TransportHandle::Mixed { server, broker },
            grace,
            event_capacity,
        )
    }
    /// Build L3 using the saved generation floor, or a durably reserved block's
    /// floor and ceiling, before constructing this owner.
    pub fn new(
        storage: Storage,
        server: ServerHandle,
        grace: Duration,
        event_capacity: usize,
    ) -> io::Result<Self> {
        Self::from_transport(
            storage,
            TransportHandle::ThinQ1(server),
            grace,
            event_capacity,
        )
    }
    /// Local MQTT transport tasks remain owned and joined by the caller/front door.
    pub fn new_mqtt(
        storage: Storage,
        broker: rusthinq_server::mqtt::Handle,
        grace: Duration,
        event_capacity: usize,
    ) -> io::Result<Self> {
        Self::from_transport(
            storage,
            TransportHandle::ThinQ2(broker),
            grace,
            event_capacity,
        )
    }
    fn from_transport(
        storage: Storage,
        server: TransportHandle,
        grace: Duration,
        event_capacity: usize,
    ) -> io::Result<Self> {
        if event_capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero app event capacity",
            ));
        }
        let model = Model::new(storage.state().ledger.clone(), grace, Duration::ZERO)
            .map_err(io::Error::other)?;
        let transport = server.subscribe();
        let (events, _) = broadcast::channel(event_capacity);
        let (commands, receiver) = mpsc::channel(event_capacity);
        #[cfg(feature = "scripting")]
        let (script_sender, script_commands) = mpsc::channel(1);
        #[cfg(feature = "scripting")]
        let (cloud_script_sender, cloud_scripts) = mpsc::channel(64);
        let (cleanup_state, _) = watch::channel((model.devices(), false));
        let (attach, attachments) = mpsc::channel(1);
        let (cleanup_status, _) = watch::channel(CleanupStatus::Disabled);
        let shared = Arc::new(Shared {
            observations: Default::default(),
            driver_reload_configured: std::sync::atomic::AtomicBool::new(false),
            driver_watch: std::sync::atomic::AtomicBool::new(false),
            driver_config: Mutex::new(None),
            cloud: Mutex::new(None),
            #[cfg(feature = "bridge")]
            cloud_devices: Mutex::new(None),
            #[cfg(feature = "bridge")]
            cloud_deploy: Mutex::new(BTreeMap::new()),
            persisted_models: Mutex::new(storage.state().metadata.clone()),
            durable_devices: Mutex::new(storage.state().ledger.entries.clone()),
            message_seed: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_millis()
                .try_into()
                .map_err(io::Error::other)?,
            driver_models: Mutex::new(
                storage
                    .state()
                    .metadata
                    .iter()
                    .map(|(id, meta)| {
                        let generation = storage
                            .state()
                            .ledger
                            .entries
                            .iter()
                            .find(|entry| entry.id == *id)
                            .expect("validated model owner")
                            .last_generation;
                        (
                            id.clone(),
                            (
                                SessionKey {
                                    incarnation: meta.incarnation,
                                    generation,
                                },
                                if meta.model_id.is_empty() {
                                    meta.model_name.clone()
                                } else {
                                    meta.model_id.clone()
                                },
                                meta.thinq2,
                            ),
                        )
                    })
                    .collect(),
            ),
            retired_scripts: Mutex::new(BTreeMap::new()),
            external_mqtt: Mutex::new(None),
            #[cfg(feature = "scripting")]
            driver_revisions: Mutex::new(BTreeMap::new()),
            script_states: Mutex::new(BTreeMap::new()),
            #[cfg(feature = "scripting")]
            scripts: script_sender,
            #[cfg(feature = "scripting")]
            cloud_scripts: cloud_script_sender,
            metadata: Mutex::new(
                storage
                    .state()
                    .metadata
                    .iter()
                    .filter(|(_, meta)| !meta.thinq2)
                    .map(|(id, meta)| {
                        (
                            id.clone(),
                            rusthinq_server::thinq1_http::Metadata {
                                device_id: id.clone(),
                                model_name: meta.model_name.clone(),
                                device_type: meta.device_type.clone(),
                                model_id: meta.model_id.clone(),
                                sw_version: meta.sw_version.clone(),
                            },
                        )
                    })
                    .collect(),
            ),
            devices: Mutex::new(
                model
                    .devices()
                    .into_iter()
                    .map(|d| (d.entry.id.clone(), d))
                    .collect(),
            ),
            state_changed: watch::channel(()).0,
            events,
            commands,
            attach,
            cleanup_status,
        });
        Ok(Self {
            #[cfg(feature = "scripting")]
            drivers: None,
            #[cfg(feature = "scripting")]
            script_commands,
            #[cfg(feature = "scripting")]
            cloud_scripts,
            #[cfg(feature = "scripting")]
            script_sink: None,
            #[cfg(feature = "scripting")]
            scripts: None,
            storage,
            storage_tasks: rusthinq_task::Supervisor::new(1),
            server,
            transport,
            shared,
            grace,
            event_capacity,
            epoch: Instant::now(),
            commands: receiver,
            cleanup: None,
            cleanup_state,
            attach: attachments,
            #[cfg(feature = "bridge")]
            bridge: None,
            #[cfg(feature = "bridge")]
            firmware: None,
            refill: None,
            metadata: None,
            #[cfg(test)]
            store_gate: None,
        })
    }
    pub fn background_tasks(&self) -> BackgroundTasks {
        let tasks = vec![self.storage_tasks.clone()];
        #[cfg(feature = "scripting")]
        let tasks = {
            let mut tasks = tasks;
            if let Some(owner) = &self.scripts {
                tasks.push(owner.background_tasks());
            }
            tasks
        };
        BackgroundTasks(tasks)
    }
    pub fn handle(&self) -> Handle {
        Handle(self.shared.clone())
    }
    /// Own preconfigured workers; lifecycle changes invalidate their session bindings.
    /// Automatic driver selection and transport callback dispatch remain separate.
    #[cfg(feature = "scripting")]
    pub fn with_scripts(mut self, owner: crate::scripts::Owner) -> Self {
        assert!(self.scripts.is_none(), "one script worker owner");
        self.scripts = Some(owner);
        self
    }
    #[cfg(feature = "scripting")]
    pub fn with_script_sink(mut self, sink: Arc<dyn crate::scripts::PublishSink>) -> Self {
        assert!(self.script_sink.is_none(), "one script publication sink");
        self.script_sink = Some(sink);
        self
    }
    pub fn with_external_mqtt(self, handle: crate::external_mqtt::Handle) -> Self {
        *self
            .shared
            .external_mqtt
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(handle.clone());
        #[cfg(feature = "scripting")]
        {
            let mut runtime = self;
            runtime.script_sink = Some(Arc::new(ApplicationSink(
                runtime.shared.events.clone(),
                Some(handle),
            )));
            runtime
        }
        #[cfg(not(feature = "scripting"))]
        self
    }
    #[cfg(feature = "scripting")]
    pub fn with_drivers(mut self, config: crate::drivers::Config) -> io::Result<Self> {
        if self.scripts.is_none() {
            self.scripts = Some(
                crate::scripts::Owner::new(self.storage.capacity())
                    .map_err(|e| io::Error::other(format!("{e:?}")))?,
            );
        }
        if self.script_sink.is_none() {
            self.script_sink = Some(Arc::new(ApplicationSink(self.shared.events.clone(), None)));
        }
        self.shared
            .driver_watch
            .store(config.watch, std::sync::atomic::Ordering::Relaxed);
        *self
            .shared
            .driver_config
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(config.clone());
        self.drivers = Some(config);
        self.shared
            .driver_reload_configured
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(self)
    }
    /// Share the exact relay used by the TLS front door. Only completed current
    /// provisioning contributes local proof; pending device packets never do.
    #[cfg(feature = "bridge")]
    pub fn with_firmware(mut self, relay: rusthinq_bridge::passthrough::Relay) -> Self {
        self.firmware = Some(relay);
        self
    }
    pub fn with_metadata(
        mut self,
        receiver: mpsc::Receiver<rusthinq_server::thinq1_http::Metadata>,
    ) -> Self {
        assert!(self.metadata.is_none(), "one metadata source");
        self.metadata = Some(receiver);
        self
    }
    /// Refill a reserved ThinQ1 generation budget on the serialized storage worker.
    pub fn with_generation_refill(mut self, count: u64, low_water: u64) -> io::Result<Self> {
        let (_, ceiling) = self.server.generation_budget();
        if count == 0 || low_water >= count || ceiling != self.storage.state().generation_floor {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid reserved generation refill",
            ));
        }
        self.refill = Some((count, low_water));
        Ok(self)
    }
    /// The LG bridge that forgetting a device stops and deregisters, within `deadline`.
    #[cfg(feature = "bridge")]
    pub fn with_bridge(
        mut self,
        removal: Arc<dyn CloudRemoval>,
        deadline: Duration,
    ) -> io::Result<Self> {
        if deadline.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero deregistration deadline",
            ));
        }
        self.bridge = Some(Bridge { removal, deadline });
        Ok(self)
    }
    /// Attach an exclusive connected MQTT session and its durable inventory before run.
    /// Startup recovers orphan device owners; failures require explicit reconnect/reopen.
    pub fn with_retained_cleanup<S>(
        mut self,
        session: crate::cleanup_mqtt::Session<S>,
        ledger: crate::retained_cleanup::Ledger,
    ) -> Self
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        assert!(self.cleanup.is_none(), "one retained inventory owner");
        self.cleanup = Some(cleanup_start(session, ledger)(
            self.cleanup_state.subscribe(),
        ));
        self.shared
            .cleanup_status
            .send_replace(CleanupStatus::Running);
        self
    }
    /// Shutdown L3 first, then signal this loop; it reconciles final session state
    /// and drains/join all started storage work, including coalesced final updates.
    pub async fn run(self, stop: watch::Receiver<bool>) -> io::Result<()> {
        let background = self.background_tasks();
        let result = self.run_core(stop).await;
        let drained = background.shutdown().await;
        result.and(drained)
    }
}

fn cleanup_start<S>(
    session: crate::cleanup_mqtt::Session<S>,
    ledger: crate::retained_cleanup::Ledger,
) -> CleanupStart
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    Box::new(move |state| {
        crate::task::OwnedTask::spawn(crate::lifecycle_cleanup::run(session, ledger, state))
    })
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;

    #[cfg(feature = "bridge")]
    #[tokio::test]
    async fn forgetting_device_releases_only_its_cloud_deploy_cache() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let directory = tempfile::tempdir().unwrap();
        let storage = Storage::open(&directory.path().join("devices.json"), 4).unwrap();
        let mut server = rusthinq_server::Server::new(Default::default()).unwrap();
        let runtime = Runtime::new(storage, server.handle(), Duration::ZERO, 128).unwrap();
        let shared = runtime.shared.clone();
        let handle = runtime.handle();
        let mut events = handle.subscribe();
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(runtime.run(stopped));
        let (stream, mut peer) = tokio::io::duplex(8192);
        server.admit(stream).unwrap();
        let payload =
            serde_json::json!({"Header":{"x-lgedm-deviceId":"d"},"Body":{"Cmd":"Mon"}}).to_string();
        peer.write_all(&rusthinq_protocol::thinq1::encode(payload.as_bytes(), 8192).unwrap())
            .await
            .unwrap();
        let size = peer.read_u32().await.unwrap();
        peer.read_exact(&mut vec![0; size as usize]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !matches!(
                events.recv().await.unwrap(),
                Event::Lifecycle(Action::LedgerResult { result: Ok(()), .. })
            ) {}
        })
        .await
        .unwrap();
        {
            let mut cache = shared.cloud_deploy.lock().unwrap();
            cache.insert("d".into(), (1, serde_json::json!({"kind":"deleted"})));
            cache.insert("other".into(), (2, serde_json::json!({"kind":"retained"})));
        }
        handle.forget("d".into()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !matches!(events.recv().await.unwrap(), Event::Lifecycle(Action::Removed { id, .. }) if id == "d") {}
        }).await.unwrap();
        stop.send_replace(true);
        task.await.unwrap().unwrap();
        server.shutdown().await;
        let cache = shared.cloud_deploy.lock().unwrap();
        assert!(!cache.contains_key("d"));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache["other"].1, serde_json::json!({"kind":"retained"}));
    }

    #[tokio::test]
    async fn cancelled_runtime_keeps_storage_locked_until_async_drain() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("devices.json");
        // No generation budget is left, so the runtime reserves one at once.
        let server = rusthinq_server::Server::new(rusthinq_server::Config {
            generation_ceiling: 0,
            ..Default::default()
        })
        .unwrap();
        let storage = Storage::open(&path, 4).unwrap();
        let mut runtime = Runtime::new(storage, server.handle(), Duration::ZERO, 4)
            .unwrap()
            .with_generation_refill(7, 2)
            .unwrap();
        let background = runtime.background_tasks();
        let (started, mut ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        runtime.store_gate = Some((started, wait));
        let (_stop, stopped) = watch::channel(false);
        let mut run = Box::pin(runtime.run(stopped));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(run.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::timeout(Duration::from_secs(3), &mut ready)
            .await
            .unwrap()
            .unwrap();
        drop(run);
        assert!(
            Storage::open(&path, 4).is_err(),
            "in-flight storage retains its checkpoint lock"
        );
        // This would deadlock with the former synchronous Drop on a single-thread runtime.
        tokio::task::yield_now().await;
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), background.shutdown())
            .await
            .unwrap()
            .unwrap();
        let reopened = Storage::open(&path, 4).unwrap();
        assert_eq!(reopened.state().generation_floor, 7);
        server.shutdown().await;
    }
}
