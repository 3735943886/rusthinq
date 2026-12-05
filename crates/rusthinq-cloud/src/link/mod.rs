//! The whole LG bridge as one state machine, for a host that owns sockets, HTTPS, keys,
//! storage and the appliance side: the account and its renewal, the pairing operations
//! (pair, adopt, enable, unpair, forget), the account reconciliation, and one cloud session
//! per enabled appliance with its reconnect policy and command routing.
//!
//! The host feeds facts and events in and carries out [`Output`]s in order:
//!
//! - what it knows about each appliance ([`Bridge::appliance`], [`Bridge::ready`]) and what the
//!   appliance sent ([`Bridge::uplink`]);
//! - commands ([`Bridge::command`]), answered by [`Output::Reply`] (the account's by
//!   [`Output::AccountReply`]);
//! - effects ([`Output::Effect`]: HTTPS, randomness, keys, signatures, RSA, X.509), answered
//!   by [`Bridge::answer`]; stores ([`Output::Store`], [`Output::Credentials`]) by
//!   [`Bridge::stored`] and [`Bridge::credentials_stored`];
//! - LG connections ([`Output::Connect`], [`Output::Write`], [`Output::Close`]) and their
//!   events ([`Bridge::socket`]);
//! - appliance commands ([`Output::BridgeState`], [`Output::Cloud`], [`Output::Send`]) and
//!   their delivery ([`Bridge::delivered`]);
//! - the time: call [`Bridge::tick`] once [`Bridge::next_deadline`] passed.
//!
//! It follows the daemon's `cloud_devices` and `account`: the same checks in the same order,
//! the same durable checkpoints before and after each remote mutation, and the same session
//! lifecycle. Sleeps and the clock are answered here from the host's `now`.
mod account_jobs;
mod operations;
mod sessions;

use self::{account_jobs::*, operations::*, sessions::*};
use crate::{
    account::{self, Credentials, Renewal},
    api::{self, Client, NewDevice},
    bridge::{self, Downlink, Local, Platform, Reconnect, Registration, Registry},
    effects::{Answer, Effect, Io, Step, Task},
    pairing::{Check, Material},
    pairings::{self, Attempt, Owner, Pairings},
    session::{self, Identity, MqttConfig, RtiUplink, Thinq1, Thinq2, Trace},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

/// What the host knows about an appliance right now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Appliance {
    pub incarnation: u64,
    pub online: bool,
    /// Being forgotten.
    pub removing: bool,
    /// The generation of its current session, while it has one.
    pub session: Option<u64>,
    /// The model its driver was chosen by, else its stored model name.
    pub model: Option<String>,
    /// The stored device type (ThinQ1 needs it).
    pub device_type: Option<String>,
    /// The stored protocol, once known.
    pub thinq2: Option<bool>,
    /// A driver runs for the current session (it acks LG's commands itself).
    pub driver: bool,
}
/// What a host's runtime holds of an appliance. [`Appliance::from_known`] makes the bridge's
/// facts of it, so every host decides them alike.
#[derive(Clone, Copy, Debug, Default)]
pub struct Known<'a> {
    pub incarnation: u64,
    pub online: bool,
    pub removing: bool,
    /// The generation of its current session.
    pub session: Option<u64>,
    /// The session generation, model and protocol its driver was chosen by.
    pub chosen: Option<(u64, &'a str, bool)>,
    /// The session generation its driver runs for.
    pub driver: Option<u64>,
    /// Its stored metadata.
    pub stored: Option<Stored<'a>>,
    /// The device type it reported itself (ThinQ1 metadata).
    pub reported_type: Option<&'a str>,
}
/// An appliance's stored metadata, for [`Known`].
#[derive(Clone, Copy, Debug, Default)]
pub struct Stored<'a> {
    pub incarnation: u64,
    pub model_name: &'a str,
    pub device_type: &'a str,
    pub thinq2: bool,
}
impl Appliance {
    /// The facts: a driver's choice counts for the current session only, stored metadata for
    /// the current incarnation only, and empty text as unknown. The model is the driver's
    /// choice, else the stored one; the device type the reported one, else the stored one.
    pub fn from_known(known: Known<'_>) -> Self {
        let text = |text: &str| (!text.is_empty()).then(|| text.to_owned());
        let current = |generation: u64| known.session == Some(generation);
        let chosen = known
            .chosen
            .filter(|(generation, _, _)| current(*generation));
        let stored = known
            .stored
            .filter(|stored| stored.incarnation == known.incarnation);
        Self {
            incarnation: known.incarnation,
            online: known.online,
            removing: known.removing,
            session: known.session,
            model: chosen
                .and_then(|(_, model, _)| text(model))
                .or_else(|| stored.and_then(|stored| text(stored.model_name))),
            device_type: known
                .reported_type
                .and_then(text)
                .or_else(|| stored.and_then(|stored| text(stored.device_type))),
            thinq2: chosen
                .map(|(_, _, thinq2)| thinq2)
                .or(stored.map(|stored| stored.thinq2)),
            driver: known.driver.is_some_and(current),
        }
    }
}
/// The host's clock: monotonic, and the wall clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Now {
    pub mono: Duration,
    pub unix_ms: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    Failed,
    Unknown,
}
/// How an LG connection went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Socket {
    Connected,
    Data(Vec<u8>),
    /// The connection ended. `rejected` when LG refused the TLS handshake (TCP connected, TLS
    /// did not): the bridge then stops until it is enabled again. Nothing else is: the bridge
    /// checks the material is valid now before each connection itself.
    Closed {
        error: Option<String>,
        rejected: bool,
    },
}
/// What an appliance sent that may go to LG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Uplink {
    /// A ThinQ2 message the broker routed to this bridge generation.
    Bridged { generation: u64, payload: Vec<u8> },
    /// A ThinQ2 publish outside CLIP (the broker ignored it): relayed verbatim on its topic.
    OutsideClip { topic: String, payload: Vec<u8> },
    /// ThinQ1 data.
    Data(Vec<u8>),
    /// The appliance session ended.
    Down,
}
/// TLS for an LG connection: the host verifies the server against `ca` (the system roots
/// when absent) and the name `host`, TLS 1.2 or later, and presents `certificate` (a PEM
/// chain, leaf first) with `key` when given.
#[derive(Clone, PartialEq, Eq)]
pub struct Tls {
    pub ca: Option<String>,
    pub certificate: Option<String>,
    pub key: Option<String>,
}
impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls")
            .field("ca", &self.ca.is_some())
            .field("certificate", &self.certificate.is_some())
            .finish_non_exhaustive()
    }
}
pub use crate::effects::{Level, Log};
#[derive(Debug)]
pub enum Output {
    /// Carry out the effect, then [`Bridge::answer`] with its id.
    Effect {
        id: u64,
        effect: Effect,
    },
    /// Replace the stored pairing inventory atomically and durably, then [`Bridge::stored`].
    Store {
        id: u64,
        bytes: Vec<u8>,
    },
    /// Replace the stored account credentials (none: delete them) atomically and durably,
    /// in the order asked, then [`Bridge::credentials_stored`].
    Credentials {
        id: u64,
        credentials: Option<Credentials>,
    },
    /// Open a TCP+TLS connection within 10 s, then report it with [`Bridge::socket`].
    Connect {
        conn: u64,
        device: String,
        host: String,
        port: u16,
        tls: Tls,
    },
    Write {
        conn: u64,
        bytes: Vec<u8>,
    },
    /// Close the connection; no event is expected for it any more.
    Close {
        conn: u64,
    },
    /// Turn the appliance session's bridge on or off (ThinQ2). With a receipt, report its
    /// delivery.
    BridgeState {
        local: Local,
        generation: u64,
        active: bool,
        receipt: Option<u64>,
    },
    /// An LG command for a ThinQ2 appliance, as cloud traffic of this bridge generation.
    Cloud {
        local: Local,
        generation: u64,
        payload: Vec<u8>,
        receipt: u64,
    },
    /// An LG command for a ThinQ1 appliance session.
    Send {
        local: Local,
        payload: Vec<u8>,
        receipt: u64,
    },
    Reply {
        request: u64,
        result: Result<Value, Failure>,
    },
    /// The answer to an account command ([`Command::Login`], [`Command::Complete`],
    /// [`Command::Refresh`], [`Command::Logout`]), as the daemon's account answers it.
    AccountReply {
        request: u64,
        result: Result<Value, account::Error>,
    },
    /// A device's bridge status changed ([`Bridge::statuses`]).
    Status(String),
    /// The account's status changed ([`Bridge::account`]).
    Account,
    /// What the LG account lists, after each reconciliation.
    Inventory(Vec<Value>),
    Log(Log),
}
/// Why a command failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Failure {
    pub kind: &'static str,
    pub message: String,
}
impl Failure {
    fn new(kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
    fn stale() -> Self {
        Self::new("stale", "cloud owner unavailable or stale")
    }
    fn remote(error: &api::Error) -> Self {
        Self::new("remote", error.to_string())
    }
    /// An account command's failure, for hosts that report kinds.
    pub fn account(error: &account::Error) -> Self {
        let kind = match error {
            account::Error::Busy => "busy",
            account::Error::Stopped => "stopped",
            account::Error::InvalidInput => "invalid_input",
            account::Error::Unavailable => "unavailable",
            account::Error::Remote(_) => "remote",
            account::Error::Storage => "storage",
            account::Error::Cancelled => "cancelled",
            account::Error::Authentication(_) => "authentication",
            account::Error::Rejected(_) => "rejected",
        };
        Self::new(kind, error.to_string())
    }
}
/// A pairing for [`Command::Pair`]. What is left out is what the bridge knows of the
/// appliance when the pairing starts ([`Appliance`]); the alias defaults to the model.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pair {
    pub device: String,
    pub incarnation: u64,
    pub alias: Option<String>,
    pub device_type: Option<String>,
    pub model: Option<String>,
    pub thinq2: Option<bool>,
}
#[derive(Clone, Debug)]
pub enum Command {
    /// The LG sign-in page for a country: `{url}`. The sign-in it starts replaces any earlier
    /// one; signing in again replaces the account.
    Login {
        country: String,
    },
    /// The URL LG's sign-in ended on: the credentials are stored, then the account is used.
    Complete {
        url: String,
    },
    /// Sign in again with the stored credentials.
    Refresh,
    /// At once: the account stops being used and what was admitted before is cancelled. Then
    /// the stored credentials are deleted.
    Logout,
    Pair(Pair),
    /// Pairing material as `rusthinqctl migrate` converts a 0.1 registration.
    Adopt {
        device: String,
        incarnation: u64,
        archive: Value,
    },
    Enable {
        device: String,
        incarnation: u64,
        enabled: bool,
    },
    Unpair {
        device: String,
        incarnation: u64,
    },
    /// The account's appliances as LG lists them now: `{devices}`, and
    /// [`Output::Inventory`]. An operation like the others, one at a time.
    Inventory,
}
/// A device's bridge, as the daemon reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub device: String,
    pub incarnation: u64,
    pub attempt: u64,
    pub paired: bool,
    pub enabled: bool,
    pub connected: bool,
    pub error: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountStatus {
    pub logged_in: bool,
    /// The signed-in account's LG user number.
    pub account: Option<String>,
    /// Credentials are stored.
    pub stored: bool,
    /// The stored credentials' country.
    pub country: Option<String>,
    pub busy: bool,
    /// How the last account command failed.
    pub error: Option<String>,
}

/// What a flow asks of this bridge, answered here, never by the host.
#[derive(Debug)]
pub enum Query {
    Appliance(String),
    Pairings,
    /// Store this change and apply it.
    Commit(pairings::Commit),
    /// Whether the registry still holds this registration.
    Registered(Registration),
    /// Start the device's bridge afresh.
    Reset(String),
    /// The account's appliances as LG listed them: [`Output::Inventory`].
    Inventory(Vec<Value>),
}
#[derive(Debug)]
pub enum Reply {
    Appliance(Option<Appliance>),
    Pairings(Box<Pairings>),
    Stored(Result<(), String>),
    Registered(bool),
    Done,
}

const OPERATIONS: usize = 16;
const ACTIVATION: Duration = Duration::from_secs(15);
/// How long an LG connection may take to come up; then the bridge closes it.
pub const CONNECT: Duration = Duration::from_secs(10);
const RECONCILE: Duration = Duration::from_secs(900);
const RECHECK: Duration = Duration::from_secs(60);
/// The longest an operation runs; pairing gets the daemon's 30 s preparation and 90 s outcome.
const PAIRING: Duration = Duration::from_secs(150);
const OPERATION: Duration = Duration::from_secs(60);

enum Done {
    Url(Client, Result<String, api::Error>),
    SignedIn(Client, Result<api::Token, account::Error>),
    /// With the credentials to store when the client is new.
    Renewed(Client, Option<Credentials>, Result<(), api::Error>),
    AccountFailed(account::Error),
    Operation(Result<Value, Failure>),
    Setup(Result<(), api::Error>),
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    Running,
    External(u64),
    Sleep(Duration),
    Store(u64),
}
struct Running {
    task: Task<Done>,
    wait: Wait,
}
#[derive(Clone, PartialEq, Eq, Debug)]
enum Slot {
    Account,
    Operation,
    Setup(String),
}
pub struct Bridge {
    now: Now,
    client_id: String,
    gateway: Option<String>,
    /// The account in use, and the sign-in started by the last login.
    active: Option<Client>,
    pending: Option<Client>,
    /// As last stored.
    credentials: Option<Credentials>,
    /// Bumped by each logout: what was admitted before it is cancelled.
    epoch: u64,
    renewal: Renewal,
    account_error: Option<String>,
    logged_error: Option<String>,
    account_job: Option<AccountJob>,
    account_task: Option<Running>,
    account_queue: VecDeque<(Option<u64>, AccountAction, u64)>,
    /// Credential stores asked for and not yet answered, in order.
    saves: VecDeque<(u64, Option<Credentials>)>,
    pairings: Pairings,
    registry: Registry,
    appliances: BTreeMap<String, Appliance>,
    deploys: BTreeMap<String, (u64, Value)>,
    links: BTreeMap<String, Link>,
    setups: BTreeMap<String, Running>,
    operation: Option<Operation>,
    queue: VecDeque<(Requester, OpCommand)>,
    captured: BTreeMap<String, Registration>,
    storing: Option<(u64, pairings::Commit)>,
    /// What each client operation in flight is, and on which device: for its log and status.
    targets: BTreeMap<u64, (Option<String>, &'static str)>,
    /// Failed operations on devices without a bridge, until one has its own status.
    errors: BTreeMap<String, String>,
    reconcile_at: Duration,
    absent: BTreeSet<String>,
    next: u64,
    generation: u64,
    out: Vec<Output>,
}
fn current(appliance: &Option<Appliance>, incarnation: u64) -> bool {
    appliance
        .as_ref()
        .is_some_and(|a| a.incarnation == incarnation && !a.removing)
}
fn text(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
impl Bridge {
    /// `client_id` is the LG client ID: 64 random hex digits (the daemon makes one per start).
    /// `pairings` and `credentials` are what was stored. Nothing starts before the first
    /// [`Bridge::tick`] (or other input): stored credentials then sign in at once.
    pub fn new(
        client_id: &str,
        pairings: Option<&[u8]>,
        credentials: Option<Credentials>,
        now: Now,
    ) -> Result<Self, Failure> {
        if client_id.len() != 64 || !client_id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Failure::new(
                "invalid_input",
                "the client ID is 64 hex digits",
            ));
        }
        if let Some(credentials) = &credentials {
            account::country(&credentials.country)
                .map_err(|_| Failure::new("invalid_input", "invalid stored country"))?;
        }
        let pairings = match pairings {
            Some(bytes) => Pairings::load(bytes, pairings::CAPACITY),
            None => Pairings::new(pairings::CAPACITY),
        }
        .map_err(pairing_failure)?;
        let registry = Registry::new(pairings::CAPACITY, session::MAX)
            .map_err(|_| Failure::new("invalid_input", "invalid bridge limits"))?;
        let mut bridge = Self {
            now,
            client_id: client_id.into(),
            gateway: None,
            active: None,
            pending: None,
            renewal: Renewal::new(credentials.is_some(), now.mono),
            credentials,
            epoch: 0,
            account_error: None,
            logged_error: None,
            account_job: None,
            account_task: None,
            account_queue: VecDeque::new(),
            saves: VecDeque::new(),
            pairings,
            registry,
            appliances: BTreeMap::new(),
            deploys: BTreeMap::new(),
            links: BTreeMap::new(),
            setups: BTreeMap::new(),
            operation: None,
            queue: VecDeque::new(),
            captured: BTreeMap::new(),
            storing: None,
            targets: BTreeMap::new(),
            errors: BTreeMap::new(),
            reconcile_at: now.mono,
            absent: BTreeSet::new(),
            next: 0,
            generation: 2,
            out: Vec::new(),
        };
        bridge.sync();
        Ok(bridge)
    }
    /// Test seam: an LG-compatible gateway instead of LG's own.
    pub fn with_gateway(mut self, gateway: &str) -> Result<Self, Failure> {
        Client::new("KR", &self.client_id)
            .and_then(|client| client.with_gateway(gateway))
            .map_err(|_| Failure::new("invalid_input", "invalid gateway"))?;
        self.gateway = Some(gateway.into());
        Ok(self)
    }
    /// What to carry out, in order.
    pub fn take(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.out)
    }
    pub fn pairings(&self) -> &Pairings {
        &self.pairings
    }
    pub fn statuses(&self) -> Vec<Status> {
        self.pairings
            .records()
            .into_iter()
            .map(|record| {
                let link = self.links.get(&record.attempt.owner.device);
                Status {
                    device: record.attempt.owner.device.clone(),
                    incarnation: record.attempt.owner.incarnation,
                    attempt: record.attempt.sequence,
                    paired: record.material.is_some(),
                    enabled: record.enabled,
                    connected: link.is_some_and(|l| l.connected),
                    error: link
                        .and_then(|l| l.error.clone())
                        .or_else(|| self.errors.get(&record.attempt.owner.device).cloned()),
                }
            })
            .collect()
    }
    pub fn account(&self) -> AccountStatus {
        AccountStatus {
            logged_in: self.signed_in().is_some(),
            account: self.identity(),
            stored: self.credentials.is_some(),
            country: self.credentials.as_ref().map(|c| c.country.clone()),
            busy: self.account_job.is_some(),
            error: self.account_error.clone(),
        }
    }
    /// The signed-in account's client, for a host that reads LG on its own (the inventory,
    /// notifications). It changes with each sign-in, renewal and logout.
    pub fn client(&self) -> Option<&Client> {
        self.signed_in()
    }
    /// Bumped by each logout.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn next_deadline(&self) -> Option<Duration> {
        let mut deadlines = vec![self.renewal.next];
        let sleeping = |running: &Running| match running.wait {
            Wait::Sleep(until) => Some(until),
            _ => None,
        };
        deadlines.extend(self.account_task.as_ref().map(sleeping));
        deadlines.extend(self.setups.values().map(sleeping));
        if let Some(operation) = &self.operation {
            deadlines.push(sleeping(&operation.running));
            deadlines.push(Some(operation.deadline));
        }
        if self.operation.is_none() && self.reconciliation_needed() {
            deadlines.push(Some(self.reconcile_at));
        }
        for link in self.links.values() {
            deadlines.push(match &link.state {
                State::Backoff(until) => Some(*until),
                State::Connecting { deadline, .. } => Some(*deadline),
                State::Up(up) => [
                    up.activating.map(|(_, at)| at),
                    up.delivering.as_ref().map(|d| d.1),
                    (up.delivering.is_none()).then(|| up.session.next_deadline()),
                ]
                .into_iter()
                .flatten()
                .min(),
                _ => None,
            });
        }
        if let Some(expires) = self.signed_in().and_then(|c| c.expires_at()) {
            deadlines.push(Some(expires));
        }
        deadlines.into_iter().flatten().min()
    }

    // Inputs.

    /// What the host knows about `device` now; `None` once it is gone.
    pub fn appliance(&mut self, device: &str, appliance: Option<Appliance>, now: Now) {
        self.now = now;
        match appliance {
            Some(appliance) => self.appliances.insert(device.into(), appliance),
            None => self.appliances.remove(device),
        };
        self.evaluate(device);
        self.advance();
    }
    /// A ThinQ2 appliance session finished provisioning: what it deployed.
    /// A ThinQ2 appliance session finished provisioning: what it deployed. Its cloud session
    /// starts only after this.
    pub fn ready(&mut self, local: &Local, deploy: Value, now: Now) {
        self.now = now;
        self.deploys
            .insert(local.device.clone(), (local.generation, deploy));
        self.evaluate(&local.device);
        self.advance();
    }
    /// Appliance events were lost: what the cloud sessions relay can no longer be trusted, so
    /// they start again, as the daemon's.
    pub fn lost(&mut self, now: Now) {
        self.now = now;
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            self.end(
                &device,
                Err("cloud source events lost".into()),
                Cause::Ended,
            );
        }
        self.advance();
    }
    pub fn uplink(&mut self, local: &Local, uplink: Uplink, now: Now) {
        self.now = now;
        self.appliance_uplink(local, uplink);
        self.advance();
    }
    pub fn command(&mut self, request: u64, command: Command, now: Now) {
        self.now = now;
        let action = |action| Err::<OpCommand, _>(Ok(action));
        let operation = match command {
            Command::Login { country } => match account::country(&country) {
                Ok(()) => action(AccountAction::Login(country)),
                Err(error) => Err(Err(error)),
            },
            Command::Complete { url } => match account::code(&url) {
                Ok(_) => action(AccountAction::Complete(url)),
                Err(error) => Err(Err(error)),
            },
            Command::Refresh => action(AccountAction::Refresh),
            Command::Logout => {
                self.logout(request);
                self.advance();
                return;
            }
            Command::Pair(pair) => Ok(OpCommand::Pair(pair)),
            Command::Adopt {
                device,
                incarnation,
                archive,
            } => Ok(OpCommand::Adopt {
                device,
                incarnation,
                archive,
            }),
            Command::Enable {
                device,
                incarnation,
                enabled,
            } => Ok(OpCommand::Enable {
                device,
                incarnation,
                enabled,
            }),
            Command::Unpair {
                device,
                incarnation,
            } => Ok(OpCommand::Unpair {
                device,
                incarnation,
                registration: None,
            }),
            Command::Inventory => Ok(OpCommand::Inventory),
        };
        let operation = match operation {
            Ok(operation) => operation,
            Err(Ok(action)) if self.account_queue.len() < ACCOUNT_QUEUE => {
                self.account_queue
                    .push_back((Some(request), action, self.epoch));
                self.advance();
                return;
            }
            Err(Ok(_)) => return self.account_refused(request, account::Error::Busy),
            Err(Err(error)) => return self.account_refused(request, error),
        };
        let target = match &operation {
            OpCommand::Pair(pair) => Some((Some(pair.device.clone()), "pair")),
            OpCommand::Adopt { device, .. } => Some((Some(device.clone()), "adopt")),
            OpCommand::Enable {
                device, enabled, ..
            } => Some((
                Some(device.clone()),
                if *enabled { "enable" } else { "disable" },
            )),
            OpCommand::Unpair { device, .. } => Some((Some(device.clone()), "unpair")),
            OpCommand::Inventory => Some((None, "inventory")),
            OpCommand::Reconcile => None,
        };
        if let Some(target) = target {
            self.targets.insert(request, target);
        }
        self.enqueue(Requester::Client(request), operation);
        self.advance();
    }
    /// Before the runtime forgets `device`: stop its bridge. Whether LG must be told
    /// ([`Bridge::deregister`]), or why the removal is refused.
    pub fn quiesce(&mut self, device: &str, incarnation: Option<u64>) -> Result<bool, String> {
        if self
            .pairings
            .record(device)
            .is_some_and(|record| record.material.is_none())
        {
            return Err("pending pairing outcome; unpair before forget".into());
        }
        if let Some(status) = self
            .registry
            .snapshot()
            .into_iter()
            .find(|status| status.registration.device == device)
        {
            if incarnation != Some(status.registration.incarnation) {
                return Err("bridge incarnation conflicts with lifecycle".into());
            }
            if self
                .captured
                .get(device)
                .is_some_and(|captured| *captured != status.registration)
            {
                return Err("bridge registration changed during removal".into());
            }
            // Disabled registrations still require remote deregistration.
            self.registry
                .disable(&status.registration)
                .map_err(|error| format!("bridge quiesce: {error:?}"))?;
            self.end(device, Ok(()), Cause::Changed);
            if let Some(link) = self.links.get_mut(device) {
                link.state = State::Stopped;
            }
            self.captured
                .entry(device.into())
                .or_insert(status.registration);
        }
        Ok(self.captured.contains_key(device))
    }
    /// Tell LG the forgotten `device` is gone; [`Output::Reply`] to `request` says how it went.
    pub fn deregister(&mut self, request: u64, device: &str, now: Now) {
        self.now = now;
        match self.captured.get(device).cloned() {
            Some(registration) => self.enqueue(
                Requester::Deregister(request),
                OpCommand::Unpair {
                    device: device.into(),
                    incarnation: registration.incarnation,
                    registration: Some(registration),
                },
            ),
            None => self.reply(
                Requester::Deregister(request),
                Err(Failure::new("stale", "no captured bridge registration")),
            ),
        }
        self.advance();
    }
    pub fn answer(&mut self, id: u64, answer: Answer, now: Now) {
        self.now = now;
        if let Some(slot) = self.slot_waiting(Wait::External(id)) {
            self.drive(slot, Some(answer));
        }
        self.advance();
    }
    /// The store [`Output::Store`] asked for finished. A store that succeeded takes effect even
    /// if the operation that asked for it ended meanwhile: memory follows what is stored.
    pub fn stored(&mut self, id: u64, result: Result<(), String>, now: Now) {
        self.now = now;
        let reply = match self.storing.take() {
            Some((stored, commit)) if stored == id => {
                if result.is_ok() {
                    self.pairings.apply(commit);
                    self.sync();
                }
                result
            }
            other => {
                self.storing = other;
                return;
            }
        };
        if let Some(slot) = self.slot_waiting(Wait::Store(id)) {
            self.drive(slot, Some(Answer::Link(Reply::Stored(reply))));
        }
        self.advance();
    }
    pub fn socket(&mut self, conn: u64, socket: Socket, now: Now) {
        self.now = now;
        let Some(device) = self.device_of(conn) else {
            return;
        };
        match socket {
            Socket::Connected => self.connected(&device),
            Socket::Data(bytes) => self.received(&device, bytes),
            Socket::Closed { error, rejected } => {
                let error =
                    error.unwrap_or_else(|| match self.links.get(&device).map(|l| &l.state) {
                        Some(State::Up(up)) => up.session.eof().to_string(),
                        _ => "cloud TCP/TLS connect failed".into(),
                    });
                let cause = if rejected {
                    Cause::Permanent
                } else {
                    Cause::Ended
                };
                self.end(&device, Err(error), cause);
            }
        }
        self.advance();
    }
    pub fn delivered(&mut self, receipt: u64, delivery: Delivery, now: Now) {
        self.now = now;
        let found = self
            .links
            .iter()
            .find_map(|(device, link)| match &link.state {
                State::Up(up) if up.activating.is_some_and(|(r, _)| r == receipt) => {
                    Some((device.clone(), true))
                }
                State::Up(up) if up.delivering.as_ref().is_some_and(|d| d.0 == receipt) => {
                    Some((device.clone(), false))
                }
                _ => None,
            });
        if let Some((device, activation)) = found {
            if activation {
                self.activated(&device, delivery == Delivery::Sent);
            } else {
                self.command_delivered(&device, delivery == Delivery::Sent);
            }
        }
        self.advance();
    }
    pub fn tick(&mut self, now: Now) {
        self.now = now;
        let mono = now.mono;
        for slot in self.slots() {
            if self
                .running(&slot)
                .is_some_and(|r| matches!(r.wait, Wait::Sleep(at) if at <= mono))
            {
                self.drive(slot, Some(Answer::Slept));
            }
        }
        // An operation ends with the account it runs for, as the daemon's.
        if self.signed_in().is_none()
            && let Some(operation) = self.operation.take()
        {
            self.finish_operation(operation.requester, Err(Failure::stale()));
        }
        if let Some(operation) = self.operation.take_if(|op| op.deadline <= mono) {
            self.finish_operation(
                operation.requester,
                Err(Failure::new(
                    "timed_out",
                    "cloud operation timed out; remote outcome unknown",
                )),
            );
        }
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            self.link_tick(&device);
        }
        self.advance();
    }

    // The account, as the daemon's account runtime: one command at a time, credentials
    // stored before the account they sign in is used, logout at once.
}

impl Bridge {
    fn slots(&self) -> Vec<Slot> {
        let mut slots = Vec::new();
        if self.account_task.is_some() {
            slots.push(Slot::Account);
        }
        if self.operation.is_some() {
            slots.push(Slot::Operation);
        }
        slots.extend(self.setups.keys().cloned().map(Slot::Setup));
        slots
    }
    fn running(&self, slot: &Slot) -> Option<&Running> {
        match slot {
            Slot::Account => self.account_task.as_ref(),
            Slot::Operation => self.operation.as_ref().map(|op| &op.running),
            Slot::Setup(device) => self.setups.get(device),
        }
    }
    fn slot_waiting(&self, wait: Wait) -> Option<Slot> {
        self.slots()
            .into_iter()
            .find(|slot| self.running(slot).is_some_and(|r| r.wait == wait))
    }
    fn next_id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
    fn drive(&mut self, slot: Slot, mut answer: Option<Answer>) {
        let mut running = match &slot {
            Slot::Account => self.account_task.take(),
            Slot::Operation => self.operation.as_mut().map(|op| {
                std::mem::replace(
                    &mut op.running,
                    Running {
                        task: Task::new(|_| async { Done::Operation(Err(Failure::stale())) }),
                        wait: Wait::Running,
                    },
                )
            }),
            Slot::Setup(device) => self.setups.remove(device),
        };
        let Some(running) = running.as_mut() else {
            return;
        };
        loop {
            match running.task.resume(answer.take()) {
                Step::Done(done) => return self.done(slot, done),
                Step::Stalled => {
                    let failed = match &slot {
                        Slot::Account => {
                            Done::AccountFailed(account::Error::Remote(api::Error::Crypto))
                        }
                        Slot::Operation => {
                            Done::Operation(Err(Failure::new("remote", "flow stalled")))
                        }
                        Slot::Setup(_) => Done::Setup(Err(api::Error::Crypto)),
                    };
                    return self.done(slot, failed);
                }
                Step::Effect(effect) => match effect {
                    Effect::Now => {
                        answer = Some(Answer::Now {
                            clock: self.now.mono,
                            unix_ms: self.now.unix_ms,
                        })
                    }
                    Effect::Sleep(duration) => {
                        running.wait = Wait::Sleep(self.now.mono + duration);
                        break;
                    }
                    Effect::Log(log) => {
                        self.out.push(Output::Log(log));
                        answer = Some(Answer::Logged);
                    }
                    Effect::Link(query) => match self.query(query) {
                        Ok(reply) => answer = Some(Answer::Link(reply)),
                        Err(id) => {
                            running.wait = Wait::Store(id);
                            break;
                        }
                    },
                    effect => {
                        let id = self.next_id();
                        self.out.push(Output::Effect { id, effect });
                        running.wait = Wait::External(id);
                        break;
                    }
                },
            }
        }
        // Waiting: put it back where it came from.
        let running = std::mem::replace(
            running,
            Running {
                task: Task::new(|_| async { Done::Setup(Ok(())) }),
                wait: Wait::Running,
            },
        );
        match slot {
            Slot::Account => self.account_task = Some(running),
            Slot::Operation => {
                if let Some(op) = self.operation.as_mut() {
                    op.running = running;
                }
            }
            Slot::Setup(device) => {
                self.setups.insert(device, running);
            }
        }
    }
    fn done(&mut self, slot: Slot, done: Done) {
        match slot {
            Slot::Account => self.account_done(done),
            Slot::Operation => {
                if let (Some(operation), Done::Operation(result)) = (self.operation.take(), done) {
                    self.finish_operation(operation.requester, result);
                }
            }
            Slot::Setup(device) => {
                if let Done::Setup(result) = done {
                    self.setup_done(&device, result);
                }
            }
        }
    }
    /// A query answered at once, or the id of the store it waits for.
    fn query(&mut self, query: Query) -> Result<Reply, u64> {
        Ok(match query {
            Query::Appliance(device) => Reply::Appliance(self.appliances.get(&device).cloned()),
            Query::Pairings => Reply::Pairings(Box::new(self.pairings.clone())),
            Query::Commit(commit) => {
                let id = self.next_id();
                self.out.push(Output::Store {
                    id,
                    bytes: commit.bytes().to_vec(),
                });
                self.storing = Some((id, commit));
                return Err(id);
            }
            Query::Registered(registration) => Reply::Registered(
                self.registry
                    .snapshot()
                    .iter()
                    .any(|s| s.registration == registration),
            ),
            Query::Reset(device) => {
                self.end(&device, Ok(()), Cause::Changed);
                if let Some(link) = self.links.get_mut(&device) {
                    link.state = State::Idle;
                    link.reconnect = Reconnect::default();
                }
                self.evaluate(&device);
                Reply::Done
            }
            Query::Inventory(devices) => {
                self.out.push(Output::Inventory(devices));
                Reply::Done
            }
        })
    }
    /// Start whatever is due.
    fn advance(&mut self) {
        self.start_account();
        self.start_operation();
        // A token that expired ends the sessions that used it.
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            self.evaluate(&device);
        }
    }

    // The bridges.
}

impl Bridge {
    fn log(&mut self, level: Level, device: Option<&str>, message: &str, fields: Value) {
        self.out.push(Output::Log(Log {
            level,
            device: device.map(str::to_owned),
            message: message.into(),
            fields,
        }));
    }
}
