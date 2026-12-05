//! L4 registration ownership and generation-fenced ThinQ1 downlink dispatch, on
//! `rusthinq_cloud::bridge::Registry`. Cloud adapters must supply authenticated downlinks and
//! confirmed deregistration.
use crate::passthrough::Relay;
pub use rusthinq_cloud::bridge::Registration;
use rusthinq_cloud::bridge::{self as core, Change, Local, Registry};
use rusthinq_server::{Receipt, Reject, ServerHandle, SessionId};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

pub type DeregisterFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>;
/// Cloud adapter operation. Success must mean confirmed remote deregistration.
/// Dropping the future must cancel its work; no detached retries are allowed.
pub trait Deregistration: Send + Sync {
    fn deregister(&self, registration: Registration) -> DeregisterFuture;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub registration: Registration,
    pub enabled: bool,
    pub local: Option<SessionId>,
    pub last_local_generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Changed(Status),
    Deregistered(Registration),
}
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    InvalidConfig,
    InvalidIdentity,
    Capacity,
    GenerationExhausted,
    Stale,
    Disabled,
    Offline,
    IncarnationConflict,
    InvalidPayload,
    HostEvidence(String),
    Transport(Reject),
}
fn local(id: &SessionId) -> Local {
    Local {
        device: id.device.clone(),
        generation: id.generation,
    }
}
fn session(local: Local) -> SessionId {
    SessionId {
        device: local.device,
        generation: local.generation,
    }
}
fn status(status: core::Status) -> Status {
    Status {
        registration: status.registration,
        enabled: status.enabled,
        local: status.local.map(session),
        last_local_generation: status.last_local_generation,
    }
}
fn event(change: Change) -> Event {
    match change {
        Change::Changed(changed) => Event::Changed(status(changed)),
        Change::Deregistered(registration) => Event::Deregistered(registration),
    }
}
impl From<core::Error> for Error {
    fn from(error: core::Error) -> Self {
        match error {
            core::Error::InvalidConfig => Self::InvalidConfig,
            core::Error::InvalidIdentity => Self::InvalidIdentity,
            core::Error::Capacity => Self::Capacity,
            core::Error::GenerationExhausted => Self::GenerationExhausted,
            core::Error::Stale => Self::Stale,
            core::Error::Disabled => Self::Disabled,
            core::Error::IncarnationConflict => Self::IncarnationConflict,
            core::Error::InvalidPayload => Self::InvalidPayload,
        }
    }
}
struct Shared {
    registry: Mutex<Registry>,
    events: broadcast::Sender<Event>,
}
/// The daemon's registry: the core's, shared between tasks, with its changes broadcast.
#[derive(Clone)]
pub struct BridgeHandle(Arc<Shared>);
impl BridgeHandle {
    pub fn new(capacity: usize, max_payload: usize, event_capacity: usize) -> Result<Self, Error> {
        if event_capacity == 0 {
            return Err(Error::InvalidConfig);
        }
        let registry = Registry::new(capacity, max_payload)?;
        let (events, _) = broadcast::channel(event_capacity);
        Ok(Self(Arc::new(Shared {
            registry: Mutex::new(registry),
            events,
        })))
    }
    fn registry(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.0.registry.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn publish(&self, change: Change) {
        let _ = self.0.events.send(event(change));
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.0.events.subscribe()
    }
    pub fn snapshot(&self) -> Vec<Status> {
        self.registry().snapshot().into_iter().map(status).collect()
    }
    /// Record a registration established by the cloud adapter. Re-enabling the
    /// same incarnation preserves its registration; local reconnect never dials.
    pub fn registered(&self, device: String, incarnation: u64) -> Result<Registration, Error> {
        let mut registry = self.registry();
        let (registration, change) = registry.registered(device, incarnation)?;
        self.publish(change);
        Ok(registration)
    }
    pub fn bind(&self, registration: &Registration, local: SessionId) -> Result<(), Error> {
        let mut registry = self.registry();
        let change = registry.bind(registration, self::local(&local))?;
        self.publish(change);
        Ok(())
    }
    pub fn unbind(&self, registration: &Registration, local: &SessionId) -> Result<(), Error> {
        let mut registry = self.registry();
        let change = registry.unbind(registration, &self::local(local))?;
        self.publish(change);
        Ok(())
    }
    pub fn disable(&self, registration: &Registration) -> Result<(), Error> {
        let mut registry = self.registry();
        let change = registry.disable(registration)?;
        self.publish(change);
        Ok(())
    }
    /// Call only after the cloud adapter confirms deregistration. Failure leaves
    /// registration intact; delayed results cannot remove a successor.
    pub fn deregistered(&self, registration: &Registration) -> Result<(), Error> {
        let mut registry = self.registry();
        let change = registry.deregistered(registration)?;
        self.publish(change);
        Ok(())
    }
    /// Token and exact local target must come from this cloud connection's
    /// captured context. Never substitute a latest token for delayed traffic.
    /// No offline buffering, replay, byte retry, or cloud dial occurs here.
    pub fn downlink(
        &self,
        registration: &Registration,
        local: &SessionId,
        payload: &[u8],
        server: &ServerHandle,
        firmware: Option<&Relay>,
    ) -> Result<Receipt, Error> {
        let registry = self.registry();
        // The order they always ran in: the binding, the live session and its transport, then
        // the payload.
        registry.bound(registration, &self::local(local))?;
        if !server.snapshot().contains(local) {
            return Err(Error::Offline);
        }
        if server.protocol(local) != Ok(rusthinq_server::Protocol::ThinQ1) {
            return Err(Error::Transport(Reject::WrongTransport));
        }
        let json = registry.thinq1_payload(registration, payload)?;
        // Evidence is from a validated cloud-adapter command, never local data.
        if let Some(firmware) = firmware {
            firmware
                .learn_command(&json)
                .map_err(|error| Error::HostEvidence(error.to_string()))?;
        }
        server.send(local, payload).map_err(Error::Transport)
    }
}
