//! Local ThinQ2 device MQTT service. No external broker, cloud dial, or device semantics.
use crate::{
    Command, Config, Delivery, Disconnect, EntryHandle, Event, MqttDiagnostic, Protocol, Receipt,
    Reject, ServerHandle, SessionId, Shared, State,
    tls::{LocalFuture, LocalService, Transport},
    write_frame,
};
use chrono::{Datelike, Timelike};
use rusthinq_broker::{Action, Bridge, Connection, Settings, encode_publish};
pub use rusthinq_broker::{Clock, Sample};
use serde_json::Value;
use std::{collections::HashMap, io, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    sync::{broadcast, mpsc, oneshot, watch},
    time::Instant,
};

pub struct SystemClock;
impl Clock for SystemClock {
    fn sample(&self) -> io::Result<Sample> {
        let now = chrono::Utc::now();
        Ok(Sample {
            mid: now
                .timestamp_millis()
                .try_into()
                .map_err(io::Error::other)?,
            calendar: [
                now.year().rem_euclid(100) as u8,
                now.month0() as u8,
                now.day() as u8,
                now.hour() as u8,
                now.minute() as u8,
                now.second() as u8,
                now.weekday().num_days_from_sunday() as u8,
            ],
        })
    }
}
#[derive(Clone)]
pub struct Broker {
    shared: Arc<Shared>,
    clock: Arc<dyn Clock>,
    stop: watch::Sender<bool>,
}
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
}
pub(crate) struct BridgeCommand {
    target: SessionId,
    generation: u64,
    payload: Option<Vec<u8>>,
    active: bool,
    result: oneshot::Sender<Delivery>,
}
impl Handle {
    /// Identity check for L6 owners that route both codecs through one session registry.
    pub fn shares_registry(&self, server: &ServerHandle) -> bool {
        Arc::ptr_eq(&self.shared, &server.0)
    }
    pub fn generation_changes(&self) -> watch::Receiver<()> {
        ServerHandle(self.shared.clone()).generation_changes()
    }
    pub fn generation_budget(&self) -> (u64, u64) {
        ServerHandle(self.shared.clone()).generation_budget()
    }
    pub async fn close_and_wait(&self, session: &SessionId) -> Result<(), Reject> {
        ServerHandle(self.shared.clone())
            .close_and_wait(session)
            .await
    }
    pub fn extend_generations(&self, floor: u64, ceiling: u64) -> Result<(), Reject> {
        ServerHandle(self.shared.clone()).extend_generations(floor, ceiling)
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.shared.events.subscribe()
    }
    pub fn mqtt_diagnostics(&self) -> broadcast::Receiver<MqttDiagnostic> {
        self.shared.diagnostics.subscribe()
    }
    pub fn snapshot(&self) -> Vec<SessionId> {
        ServerHandle(self.shared.clone()).snapshot()
    }
    pub fn close(&self, id: &SessionId) -> Result<(), Reject> {
        ServerHandle(self.shared.clone()).close(id)
    }
    /// Receipt Sent means state was applied in the connection actor, not a wire send.
    pub fn bridge_state(
        &self,
        id: &SessionId,
        generation: u64,
        active: bool,
    ) -> Result<Receipt, Reject> {
        self.bridge_command(id, generation, None, active)
    }
    pub fn cloud(
        &self,
        id: &SessionId,
        generation: u64,
        payload: &[u8],
    ) -> Result<Receipt, Reject> {
        if payload.len() > self.shared.config.max_payload {
            return Err(Reject::PayloadExceeded);
        }
        let value: Value = serde_json::from_slice(payload.strip_suffix(&[0]).unwrap_or(payload))
            .map_err(|_| Reject::InvalidJson)?;
        if value["did"].as_str() != Some(id.device.as_str()) {
            return Err(Reject::InvalidJson);
        }
        self.bridge_command(id, generation, Some(payload.to_vec()), false)
    }
    fn bridge_command(
        &self,
        id: &SessionId,
        generation: u64,
        payload: Option<Vec<u8>>,
        active: bool,
    ) -> Result<Receipt, Reject> {
        let state = self.shared.lock();
        let entry = state.route(id)?;
        let channel = entry.handle.bridge.as_ref().ok_or(Reject::WrongTransport)?;
        let (result, receive) = oneshot::channel();
        channel
            .try_send(BridgeCommand {
                target: id.clone(),
                generation,
                payload,
                active,
                result,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Reject::Busy,
                mpsc::error::TrySendError::Closed(_) => Reject::StaleSession,
            })?;
        Ok(Receipt(receive))
    }
    pub fn send(&self, id: &SessionId, payload: &[u8]) -> Result<Receipt, Reject> {
        if payload.len() > self.shared.config.max_payload {
            return Err(Reject::PayloadExceeded);
        }
        let _: Value = serde_json::from_slice(payload).map_err(|_| Reject::InvalidJson)?;
        let frame = encode_publish(
            &format!("lime/devices/{}", id.device),
            payload,
            &settings(&self.shared.config),
        )
        .map_err(|_| Reject::PayloadExceeded)?;
        let state = self.shared.lock();
        let entry = state.route(id)?;
        if entry.protocol != Protocol::ThinQ2 {
            return Err(Reject::WrongTransport);
        }
        let (result, receive) = oneshot::channel();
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
        Ok(Receipt(receive))
    }
}
impl Broker {
    pub fn new(config: Config, clock: Arc<dyn Clock>) -> Result<Self, Reject> {
        config.validate()?;
        let (stop, _) = watch::channel(false);
        let shared = Arc::new(Shared::new(config, stop.clone()));
        Ok(Self {
            shared,
            clock,
            stop,
        })
    }
    pub fn handle(&self) -> Handle {
        Handle {
            shared: self.shared.clone(),
        }
    }
    /// Share the ThinQ1 owner's sessions, allocator, admission bound and stop signal.
    /// MQTT transport tasks remain caller/front-door owned.
    pub fn sharing(server: ServerHandle, clock: Arc<dyn Clock>) -> Self {
        Self {
            stop: server.0.stop.clone(),
            shared: server.0,
            clock,
        }
    }
    /// Signals all connections separately from data queues. Their caller/front door owns joins.
    pub fn stop(&self) {
        self.shared.lock().stop();
        self.stop.send_replace(true);
    }
    pub async fn run<S: AsyncRead + AsyncWrite + Unpin + Send>(&self, stream: S) -> io::Result<()> {
        let generation = self.shared.lock().admit().map_err(|error| match error {
            Reject::GenerationExhausted => io::Error::other("generation exhausted"),
            _ => io::Error::other("broker stopped or full"),
        })?;
        self.shared.admissions.send_replace(());
        let completed = self.shared.track(generation);
        connection(stream, self, generation).await;
        completed.send_replace(true);
        Ok(())
    }
}
impl LocalService for Broker {
    fn serve(&self, stream: Transport) -> LocalFuture {
        let broker = self.clone();
        Box::pin(async move { broker.run(stream).await })
    }
}
fn settings(config: &Config) -> Settings {
    Settings {
        max_payload: config.max_payload,
        outbound_capacity: config.outbound_capacity,
        idle_timeout: config.idle_timeout,
    }
}

/// The connection core and its registry release. If the pump does not reach `finish`
/// (a panic, or its future dropped), the connection is released and reported Down with
/// `Disconnect::Panic`, as the registry guard did before.
struct Live {
    shared: Arc<Shared>,
    conn: Connection,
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

type Write = Option<(Vec<u8>, Option<rusthinq_broker::Receipt>)>;

/// The tokio host of one connection: it feeds the core, runs its actions in order and
/// performs its writes (see `rusthinq_broker::Connection` for the rules).
struct Pump<W> {
    shared: Arc<Shared>,
    clock: Arc<dyn Clock>,
    live: Live,
    handle: EntryHandle,
    receipts: HashMap<rusthinq_broker::Receipt, oneshot::Sender<Delivery>>,
    next_receipt: rusthinq_broker::Receipt,
    outbound: mpsc::Receiver<Command>,
    writer: W,
    stop: watch::Receiver<bool>,
    closing: watch::Receiver<bool>,
    start: Instant,
}
impl<W: AsyncWrite + Unpin> Pump<W> {
    fn now(&self) -> std::time::Duration {
        self.start.elapsed()
    }
    fn receipt(&mut self, result: oneshot::Sender<Delivery>) -> rusthinq_broker::Receipt {
        self.next_receipt += 1;
        self.receipts.insert(self.next_receipt, result);
        self.next_receipt
    }
    fn resolve(&mut self, receipt: rusthinq_broker::Receipt, delivery: Delivery) {
        if let Some(result) = self.receipts.remove(&receipt) {
            let _ = result.send(delivery);
        }
    }
    /// Run a batch's actions other than its write. Callers hold the registry lock the batch
    /// was produced under (`_locked`), so its effects land in the order they were decided.
    fn apply(
        &mut self,
        _locked: &mut State,
        batch: Vec<Action<EntryHandle>>,
    ) -> Result<Write, Disconnect> {
        for action in batch {
            match action {
                Action::Write { frame, receipt } => return Ok(Some((frame, receipt))),
                Action::Resolve(receipt, delivery) => self.resolve(receipt, delivery),
                Action::Event(event) => {
                    let _ = self.shared.events.send(event);
                }
                Action::Diagnostic(diagnostic) => {
                    let _ = self.shared.diagnostics.send(diagnostic);
                }
                Action::Replaced(old) => self.shared.replaced(old, true),
                Action::GenerationChanged { from, to } => {
                    self.shared.admissions.send_replace(());
                    let mut completions = self
                        .shared
                        .completions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(completion) = completions.remove(&from) {
                        completions.insert(to, completion);
                    }
                }
                Action::FailQueued => {
                    while let Ok(command) = self.outbound.try_recv() {
                        let _ = command.result.send(Delivery::Failed);
                    }
                }
                Action::Close(reason) => return Err(reason),
            }
        }
        Ok(None)
    }
    async fn write(&mut self, write: Write) -> Result<(), Disconnect> {
        let Some((frame, receipt)) = write else {
            return Ok(());
        };
        let timeout = self.shared.config.write_timeout;
        if let Err((reason, written)) = write_frame(
            &mut self.writer,
            &frame,
            timeout,
            &mut self.stop,
            &mut self.closing,
        )
        .await
        {
            if let Some(receipt) = receipt {
                let delivery = if written == 0 {
                    Delivery::Failed
                } else {
                    Delivery::Unknown
                };
                self.resolve(receipt, delivery);
            }
            return Err(reason);
        }
        Ok(())
    }
    /// Poll the core until it has nothing left to do before the next input.
    async fn drain(&mut self) -> Result<(), Disconnect> {
        loop {
            let shared = self.shared.clone();
            let write = {
                let mut state = shared.lock();
                let now = self.now();
                let Some(batch) =
                    self.live
                        .conn
                        .poll(&mut state, &self.handle, now, self.clock.as_ref())
                else {
                    return Ok(());
                };
                self.apply(&mut state, batch)?
            };
            self.write(write).await?;
        }
    }
    fn tick(&mut self) -> Result<Write, Disconnect> {
        let shared = self.shared.clone();
        let mut state = shared.lock();
        let batch = self.live.conn.tick(self.now());
        self.apply(&mut state, batch)
    }
    fn command(&mut self, command: Command) -> Result<Write, Disconnect> {
        let receipt = self.receipt(command.result);
        let shared = self.shared.clone();
        let mut state = shared.lock();
        let batch = self
            .live
            .conn
            .command(&state, command.frame, command.payload, receipt);
        self.apply(&mut state, batch)
    }
    fn bridge(&mut self, command: BridgeCommand) -> Result<Write, Disconnect> {
        let receipt = self.receipt(command.result);
        let now = self.now();
        let shared = self.shared.clone();
        let mut state = shared.lock();
        let batch = self.live.conn.bridge(
            &state,
            Bridge {
                target: command.target,
                generation: command.generation,
                payload: command.payload.as_deref(),
                active: command.active,
            },
            receipt,
            now,
        );
        self.apply(&mut state, batch)
    }
    fn finish(&mut self, reason: Disconnect) {
        let shared = self.shared.clone();
        let mut state = shared.lock();
        let actions = self.live.conn.finish(&mut state, reason);
        self.live.finished = true;
        let _ = self.apply(&mut state, actions);
    }
}

enum Wake {
    Closed,
    Tick,
    Bridge(BridgeCommand),
    Command(Option<Command>),
    Read(io::Result<usize>),
}

async fn connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    broker: &Broker,
    generation: u64,
) {
    let shared = broker.shared.clone();
    let config = shared.config.clone();
    let (close, closing) = watch::channel(false);
    let (commands, outbound) = mpsc::channel::<Command>(config.outbound_capacity);
    let (bridge_commands, mut bridge_inputs) =
        mpsc::channel::<BridgeCommand>(config.outbound_capacity);
    // Reads persist across outbound command selection; cancellation never loses partial packets.
    let (mut reader, writer) = tokio::io::split(stream);
    let mut pump = Pump {
        live: Live {
            shared: shared.clone(),
            conn: Connection::new(generation, settings(&config)),
            finished: false,
        },
        shared,
        clock: broker.clock.clone(),
        handle: EntryHandle {
            commands,
            bridge: Some(bridge_commands),
            close,
        },
        receipts: HashMap::new(),
        next_receipt: 0,
        outbound,
        writer,
        stop: broker.stop.subscribe(),
        closing,
        start: Instant::now(),
    };
    let mut buffer = vec![0; config.read_chunk];
    let reason = loop {
        if let Err(reason) = pump.drain().await {
            break reason;
        }
        if *pump.stop.borrow() || *pump.closing.borrow() {
            break Disconnect::Closed;
        }
        let deadline = pump.start + pump.live.conn.next_deadline();
        let connected = pump.live.conn.connected();
        let wake = tokio::select! {
            _ = pump.stop.changed() => Wake::Closed,
            _ = pump.closing.changed() => Wake::Closed,
            _ = tokio::time::sleep_until(deadline) => Wake::Tick,
            Some(command) = bridge_inputs.recv(), if connected => Wake::Bridge(command),
            command = pump.outbound.recv(), if connected => Wake::Command(command),
            read = reader.read(&mut buffer) => Wake::Read(read),
        };
        let write = match wake {
            Wake::Closed => break Disconnect::Closed,
            Wake::Tick => pump.tick(),
            Wake::Bridge(command) => pump.bridge(command),
            Wake::Command(Some(command)) => pump.command(command),
            Wake::Command(None) => Ok(None),
            Wake::Read(Ok(0) | Err(_)) => break pump.live.conn.eof(),
            Wake::Read(Ok(count)) => {
                pump.live.conn.feed(&buffer[..count]);
                Ok(None)
            }
        };
        if let Err(reason) = async { pump.write(write?).await }.await {
            break reason;
        }
    };
    pump.finish(reason);
    drop(reader);
    let Pump {
        writer,
        mut outbound,
        receipts,
        ..
    } = pump;
    drop(writer);
    // Unresolved receipts read as Unknown, as a dropped result always has.
    drop(receipts);
    bridge_inputs.close();
    while let Some(command) = bridge_inputs.recv().await {
        let _ = command.result.send(Delivery::Failed);
    }
    outbound.close();
    while let Some(command) = outbound.recv().await {
        let _ = command.result.send(Delivery::Failed);
    }
}

#[cfg(test)]
mod idle_tests {
    use rusthinq_broker::mqtt_idle_timeout;
    use std::time::Duration;
    #[test]
    fn appliance_grace_never_shortens_configured_or_declared_interval() {
        for keep_alive in [0, 1, 30, 200] {
            assert_eq!(
                mqtt_idle_timeout(keep_alive, Duration::from_secs(90)),
                Duration::from_secs(300)
            );
        }
        assert_eq!(
            mqtt_idle_timeout(600, Duration::from_secs(90)),
            Duration::from_secs(900)
        );
        assert_eq!(
            mqtt_idle_timeout(0, Duration::from_secs(600)),
            Duration::from_secs(600)
        );
    }
}
