//! The daemon's host of `rusthinq_cloud::link::Bridge`, the whole LG bridge as one state
//! machine: reqwest and OpenSSL answer its effects, OpenSSL TLS carries its LG connections,
//! the account's [`CredentialStore`](crate::account::CredentialStore) and the appliance side's
//! pairing file store what it asks, and the appliance side ([`Appliances`]) delivers its
//! commands. Everything it decides is the core's; this only carries it out.
//!
//! No retries, supervisors or detached work: each effect, delivery and connection is one task
//! owned by [`run`], aborted when it stops.
use crate::{
    account,
    cloud::{Client, Host as Effects},
    transport,
};
use rusthinq_cloud::{
    bridge::Local,
    link::{self, Appliance, Bridge, Command, Delivery, Failure, Now, Output, Socket, Uplink},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinSet,
};

pub type Delivering = Pin<Box<dyn Future<Output = Delivery> + Send>>;
pub type Saving = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// The appliance side: the daemon's runtime and broker.
pub trait Appliances: Send + Sync + 'static {
    /// Turn the ThinQ2 appliance session's bridge on or off.
    fn bridge_state(&self, local: &Local, generation: u64, active: bool) -> Delivering;
    /// An LG command for a ThinQ2 appliance, as cloud traffic of this bridge generation.
    fn cloud(&self, local: &Local, generation: u64, payload: Vec<u8>) -> Delivering;
    /// An LG command for a ThinQ1 appliance session.
    fn send(&self, local: &Local, payload: Vec<u8>) -> Delivering;
    /// A device's bridge status changed.
    fn changed(&self, device: &str);
    /// Replace the stored pairings atomically and durably.
    fn save_pairings(&self, bytes: Vec<u8>) -> Saving;
}

enum Waiter {
    Operation(oneshot::Sender<Result<Value, Failure>>),
    Account(oneshot::Sender<Result<Value, account::Error>>),
}
struct Shared {
    bridge: Mutex<Bridge>,
    wake: Notify,
    effects: Effects,
    waiters: Mutex<HashMap<u64, Waiter>>,
    next: AtomicU64,
    stopped: AtomicBool,
}
fn stopped() -> Failure {
    Failure {
        kind: "stale",
        message: "cloud management stopped".into(),
    }
}

/// The bridge, shared by its host and whoever feeds it.
#[derive(Clone)]
pub struct Link(Arc<Shared>);
impl Link {
    /// The bridge from what was stored: the account's credentials and `pairings`.
    pub fn open(account: &account::Runtime, pairings: Option<&[u8]>) -> io::Result<Self> {
        let effects = account.effects.clone();
        let now = Now {
            mono: effects.clock(),
            unix_ms: Effects::unix_ms(),
        };
        let invalid = |error: Failure| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("cloud bridge: {}", error.message),
            )
        };
        let client_id = Client::client_id().map_err(|_| io::Error::other("no randomness"))?;
        let mut bridge =
            Bridge::new(&client_id, pairings, account.store.credentials(), now).map_err(invalid)?;
        if let Some(gateway) = &account.gateway {
            bridge = bridge.with_gateway(gateway).map_err(invalid)?;
        }
        bridge.tick(now);
        Ok(Self(Arc::new(Shared {
            bridge: Mutex::new(bridge),
            wake: Notify::new(),
            effects,
            waiters: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            stopped: AtomicBool::new(false),
        })))
    }
    fn now(&self) -> Now {
        Now {
            mono: self.0.effects.clock(),
            unix_ms: Effects::unix_ms(),
        }
    }
    fn bridge(&self) -> std::sync::MutexGuard<'_, Bridge> {
        self.0.bridge.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Feed the bridge, then let the host carry out what it asks.
    fn with<T>(&self, input: impl FnOnce(&mut Bridge, Now) -> T) -> T {
        let now = self.now();
        let result = input(&mut self.bridge(), now);
        self.0.wake.notify_one();
        result
    }
    fn waiter(&self, waiter: Waiter) -> u64 {
        let id = self.0.next.fetch_add(1, Ordering::Relaxed);
        self.0
            .waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, waiter);
        id
    }
    pub fn statuses(&self) -> Vec<link::Status> {
        self.bridge().statuses()
    }
    /// What the appliance side knows about `device` now; `None` once it is gone.
    pub fn appliance(&self, device: &str, appliance: Option<Appliance>) {
        self.with(|bridge, now| bridge.appliance(device, appliance, now));
    }
    /// A ThinQ2 appliance session finished provisioning with `deploy`.
    pub fn ready(&self, local: &Local, deploy: Value) {
        self.with(|bridge, now| bridge.ready(local, deploy, now));
    }
    pub fn uplink(&self, local: &Local, uplink: Uplink) {
        self.with(|bridge, now| bridge.uplink(local, uplink, now));
    }
    /// Appliance events were lost.
    pub fn lost(&self) {
        self.with(|bridge, now| bridge.lost(now));
    }
    /// Before the runtime forgets `device`: whether LG must be told, or why not now.
    pub fn quiesce(&self, device: &str, incarnation: Option<u64>) -> Result<bool, String> {
        self.with(|bridge, _| bridge.quiesce(device, incarnation))
    }
    /// A pairing operation ([`Command::Pair`], `Adopt`, `Enable`, `Unpair`).
    pub async fn operate(&self, command: Command) -> Result<Value, Failure> {
        if self.0.stopped.load(Ordering::Acquire) {
            return Err(stopped());
        }
        let (result, reply) = oneshot::channel();
        let request = self.waiter(Waiter::Operation(result));
        self.with(|bridge, now| bridge.command(request, command, now));
        reply.await.unwrap_or_else(|_| Err(stopped()))
    }
    /// Tell LG the quiesced `device` is gone.
    pub async fn deregister(&self, device: &str) -> Result<(), String> {
        if self.0.stopped.load(Ordering::Acquire) {
            return Err(stopped().message);
        }
        let (result, reply) = oneshot::channel();
        let request = self.waiter(Waiter::Operation(result));
        self.with(|bridge, now| bridge.deregister(request, device, now));
        match reply.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(failure)) => Err(failure.message),
            Err(_) => Err(stopped().message),
        }
    }
    fn account(&self, command: account::Command) {
        let account::Command { action, result, .. } = command;
        let request = self.waiter(Waiter::Account(result));
        self.with(|bridge, now| bridge.command(request, action.command(), now));
    }
    fn answer(&self, request: u64, answer: Answered) {
        let waiter = self
            .0
            .waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&request);
        match (waiter, answer) {
            (Some(Waiter::Operation(sender)), Answered::Operation(result)) => {
                let _ = sender.send(result);
            }
            (Some(Waiter::Account(sender)), Answered::Account(result)) => {
                let _ = sender.send(result);
            }
            _ => {}
        }
    }
}
enum Answered {
    Operation(Result<Value, Failure>),
    Account(Result<Value, account::Error>),
}

/// A published client: its account and when its token ends.
type Published = (Option<String>, Option<std::time::Duration>);
/// What [`run`] keeps between batches of outputs.
struct Host {
    link: Link,
    account: account::Runtime,
    appliances: Option<Arc<dyn Appliances>>,
    tasks: JoinSet<()>,
    connections: HashMap<u64, (mpsc::UnboundedSender<Vec<u8>>, tokio::task::AbortHandle)>,
    pairings: mpsc::UnboundedSender<(u64, Vec<u8>)>,
    credentials: mpsc::UnboundedSender<(u64, Option<account::Credentials>)>,
    /// The client last published and the epoch.
    published: Option<(Option<Published>, u64)>,
}

/// Run the bridge until `stop`: its account's commands, its effects, stores, connections and
/// timers, with `appliances` (none: the account alone).
pub async fn run(
    link: Link,
    mut account: account::Runtime,
    appliances: Option<Arc<dyn Appliances>>,
    mut stop: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut tasks = JoinSet::new();
    // Stores are carried out one at a time, in the order asked.
    let (pairings, mut pairing_stores) = mpsc::unbounded_channel::<(u64, Vec<u8>)>();
    let saver = appliances.clone();
    let owner = link.clone();
    tasks.spawn(async move {
        while let Some((id, bytes)) = pairing_stores.recv().await {
            let result = match &saver {
                Some(appliances) => appliances.save_pairings(bytes).await,
                None => Err(io::Error::other("no pairing store")),
            };
            let result = result.map_err(|error| error.to_string());
            owner.with(|bridge, now| bridge.stored(id, result, now));
        }
    });
    let (credentials, mut credential_stores) =
        mpsc::unbounded_channel::<(u64, Option<account::Credentials>)>();
    let store = account.store.clone();
    let owner = link.clone();
    tasks.spawn(async move {
        while let Some((id, credentials)) = credential_stores.recv().await {
            let result = store
                .save(credentials)
                .await
                .map_err(|error| error.to_string());
            owner.with(|bridge, now| bridge.credentials_stored(id, result, now));
        }
    });
    // Logouts admitted before the start come first, as the daemon's account took them.
    while let Ok(command) = account.logout.try_recv() {
        link.account(command);
    }
    let mut host = Host {
        link: link.clone(),
        account,
        appliances,
        tasks,
        connections: HashMap::new(),
        pairings,
        credentials,
        published: None,
    };
    let (mut commands_open, mut logout_open) = (true, true);
    // Nothing is carried out once stopped, not even what opening asked.
    while !*stop.borrow() {
        let outputs = link.bridge().take();
        host.carry_out(outputs);
        host.publish();
        let deadline = link.bridge().next_deadline();
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            command = host.account.logout.recv(), if logout_open => match command {
                Some(command) => link.account(command),
                None => logout_open = false,
            },
            command = host.account.commands.recv(), if commands_open => match command {
                // Admitted before a logout the bridge has taken since: cancelled.
                Some(command) if command.epoch != host.account.handle.admitted() => {
                    let _ = command.result.send(Err(account::Error::Cancelled));
                }
                Some(command) => link.account(command),
                None => commands_open = false,
            },
            _ = link.0.wake.notified() => {},
            _ = tokio::time::sleep_until(link.0.effects.instant(deadline.unwrap_or_default())),
                if deadline.is_some() => link.with(|bridge, now| bridge.tick(now)),
            Some(_) = host.tasks.join_next(), if !host.tasks.is_empty() => {},
        }
    }
    host.stop().await;
    Ok(())
}

impl Host {
    fn carry_out(&mut self, outputs: Vec<Output>) {
        let mut inventories = Vec::new();
        for output in outputs {
            match output {
                Output::Effect { id, effect } => {
                    let link = self.link.clone();
                    self.tasks.spawn(async move {
                        let answer = link.0.effects.perform(effect).await;
                        link.with(|bridge, now| bridge.answer(id, answer, now));
                    });
                }
                Output::Store { id, bytes } => {
                    let _ = self.pairings.send((id, bytes));
                }
                Output::Credentials { id, credentials } => {
                    let _ = self.credentials.send((id, credentials));
                }
                Output::Connect { conn, device, .. } => self.connect(conn, &device),
                Output::Write { conn, bytes } => {
                    if let Some((writes, _)) = self.connections.get(&conn) {
                        let _ = writes.send(bytes);
                    }
                }
                Output::Close { conn } => {
                    if let Some((_, task)) = self.connections.remove(&conn) {
                        task.abort();
                    }
                }
                Output::BridgeState {
                    local,
                    generation,
                    active,
                    receipt,
                } => {
                    let delivering = self
                        .appliances
                        .as_ref()
                        .map(|a| a.bridge_state(&local, generation, active));
                    self.deliver(receipt, delivering);
                }
                Output::Cloud {
                    local,
                    generation,
                    payload,
                    receipt,
                } => {
                    let delivering = self
                        .appliances
                        .as_ref()
                        .map(|a| a.cloud(&local, generation, payload));
                    self.deliver(Some(receipt), delivering);
                }
                Output::Send {
                    local,
                    payload,
                    receipt,
                } => {
                    let delivering = self.appliances.as_ref().map(|a| a.send(&local, payload));
                    self.deliver(Some(receipt), delivering);
                }
                Output::Reply { request, result } => {
                    self.link.answer(request, Answered::Operation(result))
                }
                Output::AccountReply { request, result } => {
                    self.link.answer(request, Answered::Account(result))
                }
                Output::Status(device) => {
                    if let Some(appliances) = &self.appliances {
                        appliances.changed(&device);
                    }
                }
                Output::Account => {}
                Output::Inventory(devices) => inventories.push(devices),
                Output::Log(line) => crate::cloud::log(&line),
            }
        }
        // After the client they belong to is published.
        self.publish();
        for devices in inventories {
            let (identity, epoch) = {
                let bridge = self.link.bridge();
                let identity = bridge
                    .client()
                    .and_then(|c| c.account_identity())
                    .map(str::to_owned);
                (identity, bridge.epoch())
            };
            if let Some(identity) = identity {
                self.account
                    .handle
                    .publish_inventory(&identity, epoch, serde_json::json!(devices));
            }
        }
    }
    fn deliver(&mut self, receipt: Option<u64>, delivering: Option<Delivering>) {
        let link = self.link.clone();
        match (receipt, delivering) {
            (Some(receipt), Some(delivering)) => {
                self.tasks.spawn(async move {
                    let delivery = delivering.await;
                    link.with(|bridge, now| bridge.delivered(receipt, delivery, now));
                });
            }
            (Some(receipt), None) => {
                link.with(|bridge, now| bridge.delivered(receipt, Delivery::Failed, now))
            }
            // Sent already; nobody waits for its delivery.
            (None, _) => {}
        }
    }
    fn connect(&mut self, conn: u64, device: &str) {
        let material = self
            .link
            .bridge()
            .pairings()
            .record(device)
            .and_then(|record| record.material.clone());
        let (writes, written) = mpsc::unbounded_channel();
        let task = self
            .tasks
            .spawn(connection(self.link.clone(), conn, material, written));
        self.connections.insert(conn, (writes, task));
    }
    /// The account's status and its signed-in client, when they changed.
    fn publish(&mut self) {
        let (status, client, epoch) = {
            let bridge = self.link.bridge();
            (bridge.account(), bridge.client().cloned(), bridge.epoch())
        };
        let effects = &self.link.0.effects;
        let expires = client
            .as_ref()
            .and_then(|c| c.expires_at())
            .map(|at| effects.instant(at));
        let status = account::Status::from_link(status, expires);
        self.account.status.send_if_modified(|current| {
            let changed = *current != status;
            *current = status;
            changed
        });
        let key = client
            .as_ref()
            .map(|c| (c.account_identity().map(str::to_owned), c.expires_at()));
        if self.published.as_ref() != Some(&(key.clone(), epoch))
            && self.account.handle.publish_client(
                epoch,
                client.map(|core| Client::from_parts(effects.clone(), core)),
            )
        {
            self.published = Some((key, epoch));
        }
    }
    async fn stop(mut self) {
        self.link.0.stopped.store(true, Ordering::Release);
        self.connections.clear();
        // Gone once this returns: what they hold (the stores' files) is released.
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
        self.account.commands.close();
        self.account.logout.close();
        while let Ok(command) = self.account.logout.try_recv() {
            let _ = command.result.send(Err(account::Error::Stopped));
        }
        while let Ok(command) = self.account.commands.try_recv() {
            let _ = command.result.send(Err(account::Error::Stopped));
        }
        let waiters = std::mem::take(
            &mut *self
                .link
                .0
                .waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        for (_, waiter) in waiters {
            match waiter {
                Waiter::Operation(sender) => {
                    let _ = sender.send(Err(stopped()));
                }
                Waiter::Account(sender) => {
                    let _ = sender.send(Err(account::Error::Stopped));
                }
            }
        }
        let epoch = self.link.bridge().epoch();
        self.account.handle.publish_client(epoch, None);
        self.account
            .status
            .send_modify(|status| *status = status.clone().stopped());
    }
}

/// One LG connection: OpenSSL TLS as the pairing material says, reported to the bridge until
/// it ends or the bridge closes it.
async fn connection(
    link: Link,
    conn: u64,
    material: Option<crate::pairing::Material>,
    mut writes: mpsc::UnboundedReceiver<Vec<u8>>,
) {
    let report = |socket| link.with(|bridge, now| bridge.socket(conn, socket, now));
    // LG refusing the handshake, or material that cannot connect, stops the bridge until it
    // is enabled again, as the daemon's.
    let failed = |error: &io::Error| Socket::Closed {
        error: Some(error.to_string()),
        rejected: matches!(
            error.kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ),
    };
    let Some(material) = material else {
        return report(Socket::Closed {
            error: Some("cloud owner unavailable or stale".into()),
            rejected: false,
        });
    };
    let prepared = tokio::task::spawn_blocking(move || {
        transport::Connector::new(&material, Default::default())
    })
    .await
    .unwrap_or_else(|error| Err(io::Error::other(error)));
    let stream = match prepared {
        Ok(connector) => connector.connect().await,
        Err(error) => Err(error),
    };
    let stream = match stream {
        Ok(stream) => stream,
        Err(error) => return report(failed(&error)),
    };
    report(Socket::Connected);
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut buffer = vec![0; 16384];
    loop {
        tokio::select! {
            read = reader.read(&mut buffer) => match read {
                Ok(0) => return report(Socket::Closed { error: None, rejected: false }),
                Ok(n) => report(Socket::Data(buffer[..n].to_vec())),
                Err(error) => return report(Socket::Closed {
                    error: Some(error.to_string()),
                    rejected: false,
                }),
            },
            bytes = writes.recv() => match bytes {
                Some(bytes) => {
                    if let Err(error) = writer.write_all(&bytes).await {
                        return report(Socket::Closed {
                            error: Some(error.to_string()),
                            rejected: false,
                        });
                    }
                }
                // Closed from here.
                None => return,
            },
        }
    }
}
