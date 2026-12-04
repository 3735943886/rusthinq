//! L3 ThinQ1 runtime. Admission accepts an already established transport (TCP or TLS).
//! No lifecycle, persistence, scripts, or cloud ownership lives here.
pub mod certificates;
pub mod https;
pub mod mqtt;
pub mod provisioning;
pub mod retained;
pub mod thinq1_http;
pub mod tls;
use rusthinq_broker::{
    Action as BrokerAction, Entry, Receipt as BrokerReceipt, Registry, Settings, Thinq1Connection,
};
pub use rusthinq_broker::{
    BadPacket, Delivery, Disconnect, DownlinkRefusal, Event, MqttDiagnostic, MqttFailure, Protocol,
    Reject, RejectedPublish, SessionId,
};
use rusthinq_protocol::thinq1;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{broadcast, mpsc, oneshot, watch},
    task::JoinSet,
    time::Instant,
};

#[derive(Clone, Debug)]
pub struct Config {
    pub max_payload: usize,
    pub read_chunk: usize,
    pub outbound_capacity: usize,
    pub event_capacity: usize,
    pub max_connections: usize,
    /// Idle deadline for ThinQ1 and pre-CONNECT MQTT. After MQTT CONNECT, the
    /// deadline is the maximum of this value, 300s appliance grace, and 1.5 times
    /// the client keep-alive interval.
    pub idle_timeout: Duration,
    pub write_timeout: Duration,
    /// Must be at least the loaded lifecycle ledger's generation high-water mark.
    pub generation_floor: u64,
    /// Inclusive durable reservation bound; MAX preserves unreserved transport use.
    pub generation_ceiling: u64,
}
impl Config {
    fn validate(&self) -> Result<(), Reject> {
        if self.max_payload == 0
            || self.max_payload > i32::MAX as usize
            || self.read_chunk == 0
            || self.outbound_capacity == 0
            || self.event_capacity == 0
            || self.max_connections == 0
            || self.idle_timeout.is_zero()
            || self.write_timeout.is_zero()
            || self.generation_floor > self.generation_ceiling
        {
            return Err(Reject::InvalidConfig);
        }
        Ok(())
    }
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_payload: 1_000_000,
            read_chunk: 8192,
            outbound_capacity: 16,
            event_capacity: 256,
            max_connections: 256,
            idle_timeout: Duration::from_secs(90),
            write_timeout: Duration::from_secs(10),
            generation_floor: 0,
            generation_ceiling: u64::MAX,
        }
    }
}
/// A queued receipt resolves when the complete frame has been written, not device-ACKed.
pub struct Receipt(oneshot::Receiver<Delivery>);
impl Receipt {
    pub async fn wait(self) -> Delivery {
        self.0.await.unwrap_or(Delivery::Unknown)
    }
}
struct Command {
    frame: Vec<u8>,
    payload: Vec<u8>,
    result: oneshot::Sender<Delivery>,
}
/// How the registry reaches a live connection.
#[derive(Clone)]
struct EntryHandle {
    commands: mpsc::Sender<Command>,
    bridge: Option<mpsc::Sender<mqtt::BridgeCommand>>,
    close: watch::Sender<bool>,
}
type State = Registry<EntryHandle>;
struct Shared {
    stop: watch::Sender<bool>,
    state: Mutex<State>,
    completions: Mutex<HashMap<u64, watch::Receiver<bool>>>,
    events: broadcast::Sender<Event>,
    diagnostics: broadcast::Sender<MqttDiagnostic>,
    admissions: watch::Sender<()>,
    config: Config,
}
impl Shared {
    fn new(config: Config, stop: watch::Sender<bool>) -> Self {
        Self {
            stop,
            state: Mutex::new(Registry::new(
                config.generation_floor,
                config.generation_ceiling,
                config.max_connections,
            )),
            completions: Mutex::new(HashMap::new()),
            events: broadcast::channel(config.event_capacity).0,
            diagnostics: broadcast::channel(config.event_capacity).0,
            admissions: watch::channel(()).0,
            config,
        }
    }
    fn lock(&self) -> MutexGuard<'_, State> {
        // A device panic must not poison shared transport ownership.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
    /// Register a connection's completion signal for `close_and_wait`.
    fn track(&self, generation: u64) -> watch::Sender<bool> {
        let (completed, completion) = watch::channel(false);
        let mut completions = self.completions.lock().unwrap_or_else(|e| e.into_inner());
        completions.retain(|_, receiver| !*receiver.borrow() && receiver.has_changed().is_ok());
        completions.insert(generation, completion);
        completed
    }
    /// Close a replaced entry's connection; report it Down when it was ready.
    fn replaced(&self, old: Entry<EntryHandle>, down: bool) {
        old.handle.close.send_replace(true);
        if down && old.ready {
            let _ = self.events.send(Event::Down(old.id, Disconnect::Closed));
        }
    }
}
#[derive(Clone)]
pub struct ServerHandle(Arc<Shared>);
impl ServerHandle {
    pub fn mqtt_diagnostics(&self) -> broadcast::Receiver<MqttDiagnostic> {
        self.0.diagnostics.subscribe()
    }
    pub fn protocol(&self, session: &SessionId) -> Result<Protocol, Reject> {
        self.0
            .lock()
            .ready(session)
            .map(|entry| entry.protocol)
            .ok_or(Reject::StaleSession)
    }
    /// Apply only a durably committed contiguous extension from the owner.
    pub fn extend_generations(&self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        self.0.lock().extend_generations(floor, ceiling)
    }
    /// Subscribe before reading the budget; includes unidentified admissions and
    /// coalesces bursts without losing the latest budget state.
    pub fn generation_changes(&self) -> watch::Receiver<()> {
        self.0.admissions.subscribe()
    }
    pub fn generation_budget(&self) -> (u64, u64) {
        self.0.lock().generation_budget()
    }
    /// Close the exact ThinQ1 generation and await transport-future completion.
    /// A Down event is emitted earlier and is not this completion barrier.
    pub async fn close_and_wait(&self, session: &SessionId) -> Result<(), Reject> {
        let completion = self
            .0
            .completions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&session.generation)
            .cloned();
        let Some(mut completion) = completion else {
            // A completed ThinQ1 task may have been pruned; an active unsupported
            // transport cannot be treated as completed.
            return if self.0.lock().is_active(session.generation) {
                Err(Reject::StaleSession)
            } else {
                Ok(())
            };
        };
        match self.close(session) {
            Ok(()) | Err(Reject::StaleSession) => {}
            Err(error) => return Err(error),
        }
        while !*completion.borrow() {
            completion.changed().await.map_err(|_| Reject::Stopped)?;
        }
        Ok(())
    }
    /// Broadcast receivers report Lagged explicitly. Recover via snapshot; events carry generations.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.0.events.subscribe()
    }
    pub fn snapshot(&self) -> Vec<SessionId> {
        self.0.lock().snapshot()
    }
    pub fn send(&self, session: &SessionId, payload: &[u8]) -> Result<Receipt, Reject> {
        if payload.len() > self.0.config.max_payload {
            return Err(Reject::PayloadExceeded);
        }
        let state = self.0.lock();
        let entry = state.route(session)?;
        if entry.protocol != Protocol::ThinQ1 {
            return Err(Reject::WrongTransport);
        }
        let _: serde_json::Value =
            serde_json::from_slice(payload).map_err(|_| Reject::InvalidJson)?;
        let frame = thinq1::encode(payload, self.0.config.max_payload)
            .map_err(|_| Reject::PayloadExceeded)?;
        let (result, receipt) = oneshot::channel();
        entry
            .handle
            .commands
            .try_send(Command {
                frame,
                payload: payload.to_vec(),
                result,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Reject::Busy,
                mpsc::error::TrySendError::Closed(_) => Reject::StaleSession,
            })?;
        Ok(Receipt(receipt))
    }
    /// Generation-targeted close cannot accidentally close a replacement connection.
    pub fn close(&self, session: &SessionId) -> Result<(), Reject> {
        let entry = self.0.lock().close(session)?;
        entry.handle.close.send_replace(true);
        let _ = self
            .0
            .events
            .send(Event::Down(session.clone(), Disconnect::Closed));
        Ok(())
    }
}
/// Owns all connection tasks, including unidentified peers. Drop cancels; shutdown cancels and joins.
pub struct Server {
    handle: ServerHandle,
    tasks: JoinSet<()>,
    stop: watch::Sender<bool>,
}
impl Server {
    pub fn new(config: Config) -> Result<Self, Reject> {
        config.validate()?;
        let (stop, _) = watch::channel(false);
        let handle = ServerHandle(Arc::new(Shared::new(config, stop.clone())));
        Ok(Self {
            handle,
            tasks: JoinSet::new(),
            stop,
        })
    }
    pub fn handle(&self) -> ServerHandle {
        self.handle.clone()
    }
    pub fn admit<S>(&mut self, stream: S) -> Result<u64, Reject>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        while self.tasks.try_join_next().is_some() {}
        if self.tasks.len() >= self.handle.0.config.max_connections {
            return Err(Reject::Busy);
        }
        let generation = self.handle.0.lock().admit()?;
        self.handle.0.admissions.send_replace(());
        let shared = self.handle.0.clone();
        let stop = self.stop.subscribe();
        let completed = shared.track(generation);
        self.tasks.spawn(async move {
            run(stream, shared, generation, stop).await;
            completed.send_replace(true);
        });
        Ok(generation)
    }
    pub async fn shutdown(mut self) {
        self.stop();
        while self.tasks.join_next().await.is_some() {}
    }
    fn stop(&self) {
        self.handle.0.lock().stop();
        self.stop.send_replace(true);
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The connection core and its registry release. If the task does not reach `finish` (a
/// panic, or its future dropped), the connection is released and reported Down with
/// `Disconnect::Panic`.
struct Live {
    shared: Arc<Shared>,
    conn: Thinq1Connection,
    finished: bool,
}
impl Drop for Live {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.shared.lock();
        if let Some(id) = state.finish(self.conn.session(), self.conn.generation()) {
            let _ = self.shared.events.send(Event::Down(id, Disconnect::Panic));
        }
    }
}
type Receipts = HashMap<BrokerReceipt, oneshot::Sender<Delivery>>;
type Write = Option<(Vec<u8>, Option<BrokerReceipt>)>;
/// Run a batch's actions other than its write, under the registry lock it was made under.
fn apply(
    shared: &Shared,
    receipts: &mut Receipts,
    batch: Vec<BrokerAction<EntryHandle>>,
) -> Result<Write, Disconnect> {
    for action in batch {
        match action {
            BrokerAction::Write { frame, receipt } => return Ok(Some((frame, receipt))),
            BrokerAction::Resolve(receipt, delivery) => {
                if let Some(result) = receipts.remove(&receipt) {
                    let _ = result.send(delivery);
                }
            }
            BrokerAction::Event(event) => {
                let _ = shared.events.send(event);
            }
            BrokerAction::Replaced(old) => shared.replaced(old, true),
            BrokerAction::Close(reason) => return Err(reason),
            // MQTT only.
            BrokerAction::Diagnostic(_)
            | BrokerAction::GenerationChanged { .. }
            | BrokerAction::FailQueued => {}
        }
    }
    Ok(None)
}
/// The tokio host of one ThinQ1 connection (see `rusthinq_broker::Thinq1Connection`).
async fn run<S>(
    mut stream: S,
    shared: Arc<Shared>,
    generation: u64,
    mut stop: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let config = &shared.config;
    let start = Instant::now();
    let settings = Settings {
        max_payload: config.max_payload,
        outbound_capacity: config.outbound_capacity,
        idle_timeout: config.idle_timeout,
    };
    let mut live = Live {
        shared: shared.clone(),
        conn: Thinq1Connection::new(generation, settings),
        finished: false,
    };
    let (commands, mut outbound) = mpsc::channel::<Command>(config.outbound_capacity);
    let (close, mut closing) = watch::channel(false);
    let handle = EntryHandle {
        commands,
        bridge: None,
        close,
    };
    let mut receipts = Receipts::new();
    let mut next_receipt: BrokerReceipt = 0;
    let mut buffer = vec![0; config.read_chunk];
    // A batch from a tick or command, run before polling on.
    let mut pending = None;
    let reason = 'connection: loop {
        // Everything the core has to do before the next input.
        loop {
            let write = {
                let mut state = shared.lock();
                let batch = match pending.take() {
                    Some(batch) => batch,
                    None => match live.conn.poll(&mut state, &handle, start.elapsed()) {
                        Some(batch) => batch,
                        None => break,
                    },
                };
                match apply(&shared, &mut receipts, batch) {
                    Ok(write) => write,
                    Err(reason) => break 'connection reason,
                }
            };
            if let Some((frame, receipt)) = write
                && let Err((reason, written)) = write_frame(
                    &mut stream,
                    &frame,
                    config.write_timeout,
                    &mut stop,
                    &mut closing,
                )
                .await
            {
                if let Some(result) = receipt.and_then(|receipt| receipts.remove(&receipt)) {
                    let _ = result.send(if written == 0 {
                        Delivery::Failed
                    } else {
                        Delivery::Unknown
                    });
                }
                break 'connection reason;
            }
        }
        if *stop.borrow() || *closing.borrow() {
            break Disconnect::Closed;
        }
        let deadline = start + live.conn.next_deadline();
        pending = Some(tokio::select! {
            _ = stop.changed() => break Disconnect::Closed,
            _ = closing.changed() => break Disconnect::Closed,
            _ = tokio::time::sleep_until(deadline) => live.conn.tick(start.elapsed()),
            command = outbound.recv() => {
                let Some(command) = command else { continue };
                next_receipt += 1;
                receipts.insert(next_receipt, command.result);
                let state = shared.lock();
                live.conn.command(&state, command.frame, command.payload, next_receipt)
            }
            read = stream.read(&mut buffer) => match read {
                Ok(0) => break live.conn.eof(start.elapsed()),
                Ok(count) => {
                    live.conn.feed(&buffer[..count]);
                    continue;
                }
                Err(_) => break Disconnect::Io,
            }
        });
    };
    {
        let mut state = shared.lock();
        let actions = live.conn.finish(&mut state, reason);
        live.finished = true;
        let _ = apply(&shared, &mut receipts, actions);
    }
    // Remove the usable session before reporting queued failures.
    drop(stream);
    outbound.close();
    while let Some(command) = outbound.recv().await {
        let _ = command.result.send(Delivery::Failed);
    }
}
async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    frame: &[u8],
    timeout: Duration,
    stop: &mut watch::Receiver<bool>,
    close: &mut watch::Receiver<bool>,
) -> Result<(), (Disconnect, usize)> {
    let deadline = Instant::now() + timeout;
    let mut written = 0;
    while written < frame.len() {
        if *stop.borrow() || *close.borrow() {
            return Err((Disconnect::Closed, written));
        }
        let count = tokio::select! {
            biased;
            _ = stop.changed() => return Err((Disconnect::Closed, written)),
            _ = close.changed() => return Err((Disconnect::Closed, written)),
            _ = tokio::time::sleep_until(deadline) => return Err((Disconnect::WriteTimeout, written)),
            result = stream.write(&frame[written..]) => result.map_err(|_| (Disconnect::Io, written))?,
        };
        if count == 0 {
            return Err((Disconnect::Io, written));
        }
        written += count;
    }
    // TLS transports may buffer plaintext; Sent requires flushing those bytes too.
    tokio::select! {
        biased;
        _ = stop.changed() => Err((Disconnect::Closed, written)),
        _ = close.changed() => Err((Disconnect::Closed, written)),
        _ = tokio::time::sleep_until(deadline) => Err((Disconnect::WriteTimeout, written)),
        result = stream.flush() => result.map_err(|_| (Disconnect::Io, written)),
    }
}
