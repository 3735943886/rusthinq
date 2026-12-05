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
    /// The connection ended. `rejected` when LG refused the TLS handshake: the bridge then
    /// stops until it is enabled again, as the daemon's.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Debug,
    Info,
    Warn,
}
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
    Log {
        level: Level,
        device: Option<String>,
        message: String,
        fields: Value,
    },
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
/// A pairing for [`Command::Pair`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pair {
    pub device: String,
    pub incarnation: u64,
    pub alias: String,
    pub device_type: String,
    pub model: String,
    pub thinq2: bool,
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
const CONNECT: Duration = Duration::from_secs(10);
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
enum AccountAction {
    Login(String),
    Complete(String),
    Refresh,
    Logout,
}
/// The account command being carried out: its task runs in [`Slot::Account`], then it may
/// wait for its credentials to be stored.
struct AccountJob {
    /// None for the renewal timer.
    request: Option<u64>,
    refreshing: bool,
    /// The store it waits for, the client to use once stored, and its answer.
    saving: Option<(u64, Option<Box<Client>>, Value)>,
}
/// Account commands waiting, as the daemon's queue.
const ACCOUNT_QUEUE: usize = 8;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Requester {
    Client(u64),
    /// The runtime's removal; its request id.
    Deregister(u64),
    Reconcile,
}
struct Operation {
    requester: Requester,
    running: Running,
    deadline: Duration,
}
enum Session {
    Thinq2(Box<Thinq2>),
    Thinq1(Box<Thinq1>),
}
impl Session {
    fn feed(
        &mut self,
        bytes: &[u8],
        now: Duration,
    ) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.feed(bytes, now),
            Self::Thinq1(s) => s.feed(bytes, now),
        }
    }
    fn tick(&mut self, now: Duration) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.tick(now),
            Self::Thinq1(s) => s.tick(now),
        }
    }
    fn delivered(&mut self, now: Duration) -> Result<Vec<session::Output>, session::Error> {
        match self {
            Self::Thinq2(s) => s.delivered(now),
            Self::Thinq1(s) => s.delivered(now),
        }
    }
    fn next_deadline(&self) -> Duration {
        match self {
            Self::Thinq2(s) => s.next_deadline(),
            Self::Thinq1(s) => s.next_deadline(),
        }
    }
    fn eof(&self) -> session::Error {
        match self {
            Self::Thinq2(s) => s.eof(),
            Self::Thinq1(s) => s.eof(),
        }
    }
}
struct Up {
    conn: u64,
    local: Local,
    generation: u64,
    session: Session,
    ready: bool,
    /// ThinQ2: bridge_state(true) on its way to the appliance.
    activating: Option<(u64, Duration)>,
    /// A command on its way to the appliance; the session waits for it.
    delivering: Option<(u64, Duration, Option<String>, usize)>,
    /// What the session said after the command, and what LG sent meanwhile.
    pending: VecDeque<session::Output>,
    held: Vec<u8>,
}
enum State {
    Idle,
    Backoff(Duration),
    /// Until enabled again.
    Stopped,
    /// ThinQ1's setup request runs.
    Setup {
        local: Local,
        generation: u64,
    },
    Connecting {
        conn: u64,
        local: Local,
        generation: u64,
        deadline: Duration,
    },
    Up(Box<Up>),
}
struct Link {
    attempt: Attempt,
    material: Material,
    registration: Registration,
    reconnect: Reconnect,
    state: State,
    connected: bool,
    error: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cause {
    /// Retry after the backoff.
    Ended,
    /// Something it depends on changed: look again at once.
    Changed,
    /// Until enabled again.
    Permanent,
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
    targets: BTreeMap<u64, (String, &'static str)>,
    /// Failed operations on devices without a bridge, until one has its own status.
    errors: BTreeMap<String, String>,
    reconcile_at: Duration,
    absent: BTreeSet<String>,
    next: u64,
    generation: u64,
    out: Vec<Output>,
}
enum OpCommand {
    Pair(Pair),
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
        registration: Option<Registration>,
    },
    Reconcile,
}

fn current(appliance: &Option<Appliance>, incarnation: u64) -> bool {
    appliance
        .as_ref()
        .is_some_and(|a| a.incarnation == incarnation && !a.removing)
}
fn text(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
/// The LG address of a material: host and port, as the daemon's connector reads it.
fn address(material: &Material) -> Result<(String, u16), api::Error> {
    let (endpoint, default) = match material {
        Material::ThinQ1 { rti_server, .. } => (crate::pairing::service(rti_server)?, None),
        Material::ThinQ2 { mqtt_server, .. } => (crate::pairing::service(mqtt_server)?, Some(8883)),
    };
    let host = endpoint
        .host_str()
        .ok_or(api::Error::InvalidResponse)?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = endpoint
        .port()
        .or(default)
        .ok_or(api::Error::InvalidResponse)?;
    Ok((host, port))
}

// The flows' side of the queries.
async fn query(io: &Io, query: Query) -> Reply {
    match io.effect(Effect::Link(query)).await {
        Answer::Link(reply) => reply,
        _ => Reply::Done,
    }
}
async fn appliance(io: &Io, device: &str) -> Option<Appliance> {
    match query(io, Query::Appliance(device.into())).await {
        Reply::Appliance(appliance) => appliance,
        _ => None,
    }
}
async fn snapshot(io: &Io) -> Result<Pairings, Failure> {
    match query(io, Query::Pairings).await {
        Reply::Pairings(pairings) => Ok(*pairings),
        _ => Err(Failure::stale()),
    }
}
fn not_signed_in() -> Failure {
    Failure::new("not_signed_in", "cloud account is not logged in")
}
fn pairing_failure(error: pairings::Error) -> Failure {
    let kind = match error {
        pairings::Error::AlreadyOwned | pairings::Error::AlreadyCompleted => "already_exists",
        _ => "storage",
    };
    Failure::new(kind, error.to_string())
}
async fn commit(
    io: &Io,
    change: impl FnOnce(&Pairings) -> Result<pairings::Commit, pairings::Error>,
) -> Result<(), Failure> {
    let pairings = snapshot(io).await?;
    let commit = change(&pairings).map_err(pairing_failure)?;
    match query(io, Query::Commit(commit)).await {
        Reply::Stored(Ok(())) => Ok(()),
        Reply::Stored(Err(error)) => Err(Failure::new("storage", error)),
        _ => Err(Failure::stale()),
    }
}
async fn verify(io: &Io, material: &Material, current: bool) -> Result<(), Failure> {
    match io
        .effect(Effect::Verify(Check::Material(material.clone(), current)))
        .await
    {
        Answer::Verified(Ok(())) => Ok(()),
        Answer::Verified(Err(error)) => Err(Failure::new(
            "invalid_input",
            format!("invalid pairing material: {error}"),
        )),
        _ => Err(Failure::stale()),
    }
}
async fn inline<T: Send + 'static>(io: &Io, task: Task<T>) -> Result<T, Failure> {
    crate::effects::run_inline(io, task)
        .await
        .ok_or_else(|| Failure::new("remote", "flow stalled"))
}

/// The daemon's `Operation::Pair`.
async fn pair(io: Io, client: Client, pair: Pair) -> Result<Value, Failure> {
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    for value in [&pair.device, &pair.model, &pair.alias, &pair.device_type] {
        if !text(value) {
            return Err(Failure::new("invalid_input", "invalid pairing input"));
        }
    }
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    if snapshot(&io).await?.record(&pair.device).is_some() {
        return Err(Failure::new(
            "already_exists",
            "pairing intent already owned",
        ));
    }
    let device = NewDevice {
        id: pair.device.clone(),
        alias: pair.alias.clone(),
        model: pair.model.clone(),
        device_type: pair.device_type.clone(),
        platform: if pair.thinq2 { "thinq2" } else { "thinq1" }.into(),
        ciphertext: None,
    };
    let route = api::endpoint(api::IOT_BASE_URL).map_err(|e| Failure::remote(&e))?;
    // Reads only, so a failure records nothing and pairing can simply be tried again.
    let prepared = inline(&io, client.prepare_pairing(device.clone(), route))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    let owner = Owner {
        device: pair.device.clone(),
        incarnation: pair.incarnation,
        account: identity,
    };
    let mut attempt = None;
    commit(&io, |pairings| {
        let (commit, made) = pairings.begin(owner)?;
        attempt = Some(made);
        Ok(commit)
    })
    .await?;
    let attempt = attempt.ok_or_else(Failure::stale)?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    // Intent is already durable. Unknown remote outcomes stay owned and are never retried.
    let material = inline(&io, client.finish_pairing(device, prepared))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    verify(&io, &material, true).await?;
    commit(&io, |pairings| pairings.complete(&attempt, material)).await?;
    if !current(&appliance(&io, &pair.device).await, pair.incarnation) {
        return Err(Failure::stale());
    }
    commit(&io, |pairings| pairings.set_enabled(&attempt, true)).await?;
    query(&io, Query::Reset(pair.device)).await;
    Ok(json!({}))
}
/// The daemon's `Operation::Adopt`.
async fn adopt(
    io: Io,
    client: Client,
    device: String,
    incarnation: u64,
    archive: Value,
) -> Result<Value, Failure> {
    let found = appliance(&io, &device).await;
    if !current(&found, incarnation) {
        return Err(Failure::stale());
    }
    let invalid = || Failure::new("invalid_input", "invalid archived pairing material");
    let material: Material = serde_json::from_value(archive).map_err(|_| invalid())?;
    material.check_structure().map_err(|_| invalid())?;
    verify(&io, &material, false).await.map_err(|_| invalid())?;
    if found
        .as_ref()
        .and_then(|a| a.thinq2)
        .is_some_and(|thinq2| thinq2 != matches!(material, Material::ThinQ2 { .. }))
    {
        return Err(Failure::stale());
    }
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    if let Material::ThinQ2 { country, .. } = &material
        && country != client.country()
    {
        return Err(Failure::stale());
    }
    let devices = inline(&io, client.list_devices())
        .await?
        .map_err(|_| Failure::new("remote", "cloud inventory unavailable"))?;
    if !devices
        .iter()
        .any(|entry| entry["deviceId"] == device.as_str())
    {
        return Err(Failure::new(
            "permission_denied",
            "registration absent from authenticated account",
        ));
    }
    if !current(&appliance(&io, &device).await, incarnation) {
        return Err(Failure::stale());
    }
    let owner = Owner {
        device,
        incarnation,
        account: identity,
    };
    commit(&io, |pairings| pairings.adopt(owner, material)).await?;
    Ok(json!({}))
}
/// The daemon's `Operation::Enable`.
/// Disabling needs no account, as the daemon's.
async fn enable(
    io: Io,
    client: Option<Client>,
    device: String,
    incarnation: u64,
    enabled: bool,
) -> Result<Value, Failure> {
    if !current(&appliance(&io, &device).await, incarnation) {
        return Err(Failure::stale());
    }
    let record = snapshot(&io)
        .await?
        .record(&device)
        .filter(|r| r.attempt.owner.incarnation == incarnation)
        .cloned()
        .ok_or_else(Failure::stale)?;
    let material = record.material.ok_or_else(Failure::stale)?;
    if enabled {
        let client = client.ok_or_else(not_signed_in)?;
        if client.account_identity() != Some(record.attempt.owner.account.as_str()) {
            return Err(Failure::stale());
        }
        verify(&io, &material, true).await?;
    }
    let attempt = record.attempt;
    commit(&io, |pairings| pairings.set_enabled(&attempt, enabled)).await?;
    query(&io, Query::Reset(device)).await;
    Ok(json!({}))
}
/// The daemon's `Operation::Unpair`; with `registration`, the runtime's removal.
async fn unpair(
    io: Io,
    client: Client,
    device: String,
    incarnation: u64,
    registration: Option<Registration>,
) -> Result<Value, Failure> {
    let record = snapshot(&io)
        .await?
        .record(&device)
        .filter(|r| r.attempt.owner.incarnation == incarnation)
        .cloned()
        .ok_or_else(Failure::stale)?;
    if client.account_identity() != Some(record.attempt.owner.account.as_str()) {
        return Err(Failure::stale());
    }
    if let Some(registration) = registration
        && !matches!(
            query(&io, Query::Registered(registration)).await,
            Reply::Registered(true)
        )
    {
        return Err(Failure::stale());
    }
    let attempt = record.attempt;
    commit(&io, |pairings| pairings.set_enabled(&attempt, false)).await?;
    inline(&io, client.remove_device(device))
        .await?
        .map_err(|e| Failure::remote(&e))?;
    commit(&io, |pairings| pairings.remove_confirmed(&attempt, true)).await?;
    Ok(json!({}))
}
/// The daemon's `reconcile_account`: a device deleted from the LG account is unpaired, once
/// a second poll confirms it is absent.
async fn reconcile(io: Io, client: Client, absent: BTreeSet<String>) -> Result<Value, Failure> {
    let identity = client
        .account_identity()
        .ok_or_else(Failure::stale)?
        .to_owned();
    let inventory = inline(&io, client.list_devices())
        .await?
        .map_err(|_| Failure::new("remote", "account inventory unavailable"))?;
    let mut unconfirmed = Vec::new();
    let mut removed = Vec::new();
    for record in snapshot(&io).await?.records() {
        let owner = &record.attempt.owner;
        if owner.account != identity
            || !record.enabled
            || record.material.is_none()
            || !current(&appliance(&io, &owner.device).await, owner.incarnation)
            || inventory
                .iter()
                .any(|device| device["deviceId"] == owner.device.as_str())
        {
            continue;
        }
        if !absent.contains(&owner.device) {
            unconfirmed.push(owner.device.clone());
            continue;
        }
        let attempt = record.attempt.clone();
        commit(&io, |pairings| pairings.remove_confirmed(&attempt, true)).await?;
        removed.push(owner.device.clone());
    }
    Ok(json!({ "inventory": inventory, "absent": unconfirmed, "removed": removed }))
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
            OpCommand::Pair(pair) => Some((pair.device.clone(), "pair")),
            OpCommand::Adopt { device, .. } => Some((device.clone(), "adopt")),
            OpCommand::Enable {
                device, enabled, ..
            } => Some((device.clone(), if *enabled { "enable" } else { "disable" })),
            OpCommand::Unpair { device, .. } => Some((device.clone(), "unpair")),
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

    fn signed_in(&self) -> Option<&Client> {
        self.active
            .as_ref()
            .filter(|c| c.authenticated(self.now.mono) && c.account_identity().is_some())
    }
    fn identity(&self) -> Option<String> {
        self.signed_in()
            .and_then(|c| c.account_identity())
            .map(str::to_owned)
    }
    fn fresh_client(&self, country: &str) -> Result<Client, account::Error> {
        let client =
            Client::new(country, &self.client_id).map_err(|_| account::Error::InvalidInput)?;
        match &self.gateway {
            Some(gateway) => client
                .with_gateway(gateway)
                .map_err(|_| account::Error::InvalidInput),
            None => Ok(client),
        }
    }
    fn account_refused(&mut self, request: u64, error: account::Error) {
        self.out.push(Output::AccountReply {
            request,
            result: Err(error),
        });
    }
    fn save_credentials(&mut self, credentials: Option<Credentials>) -> u64 {
        let id = self.next_id();
        self.saves.push_back((id, credentials.clone()));
        self.out.push(Output::Credentials { id, credentials });
        id
    }
    /// The account in use changed: reconcile again, and when it is another account (or none),
    /// what ran for the old one ends.
    fn set_active(&mut self, client: Option<Client>) {
        let before = self.identity();
        self.active = client;
        self.absent.clear();
        self.reconcile_at = self.now.mono;
        if self.identity() != before {
            self.account_changed();
        }
    }
    fn logout(&mut self, request: u64) {
        self.epoch += 1;
        // A logout already on its way finishes; anything else admitted before is cancelled.
        if self
            .account_job
            .as_ref()
            .is_some_and(|job| job.saving.as_ref().is_none_or(|s| s.1.is_some()))
        {
            // What it asked and the host has not taken yet is never carried out.
            if let Some(Running {
                wait: Wait::External(id),
                ..
            }) = self.account_task.take()
            {
                self.out
                    .retain(|output| !matches!(output, Output::Effect { id: i, .. } if *i == id));
            }
            if let Some(request) = self.account_job.take().and_then(|job| job.request) {
                self.account_refused(request, account::Error::Cancelled);
            }
        }
        for (request, _, _) in std::mem::take(&mut self.account_queue) {
            if let Some(request) = request {
                self.account_refused(request, account::Error::Cancelled);
            }
        }
        self.pending = None;
        self.renewal.next = None;
        self.set_active(None);
        if let Some(operation) = self.operation.take() {
            self.finish_operation(operation.requester, Err(Failure::stale()));
        }
        self.account_queue
            .push_back((Some(request), AccountAction::Logout, self.epoch));
        self.out.push(Output::Account);
    }
    fn account_changed(&mut self) {
        if let Some(operation) = self.operation.take() {
            self.finish_operation(operation.requester, Err(Failure::stale()));
        }
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            if self
                .links
                .get(&device)
                .is_some_and(|l| !matches!(l.state, State::Stopped))
            {
                self.end(&device, Ok(()), Cause::Changed);
            }
            self.evaluate(&device);
        }
    }
    fn start_account(&mut self) {
        if self.account_job.is_some() {
            return;
        }
        let (request, action, epoch) = match self.account_queue.pop_front() {
            Some(next) => next,
            None if self.renewal.next.is_some_and(|at| at <= self.now.mono) => {
                (None, AccountAction::Refresh, self.epoch)
            }
            None => return,
        };
        if epoch != self.epoch {
            if let Some(request) = request {
                self.account_refused(request, account::Error::Cancelled);
            }
            return self.start_account();
        }
        let refreshing = matches!(action, AccountAction::Refresh);
        self.account_job = Some(AccountJob {
            request,
            refreshing,
            saving: None,
        });
        // An attempt in progress shows no error.
        self.account_error = None;
        self.out.push(Output::Account);
        let task = match action {
            AccountAction::Login(country) => match self.fresh_client(&country) {
                Ok(client) => client
                    .sign_in_url()
                    .map(|(client, result)| Done::Url(client, result)),
                Err(error) => return self.account_finished(Err(error)),
            },
            AccountAction::Complete(url) => {
                let code = match account::code(&url) {
                    Ok(code) => code,
                    Err(error) => return self.account_finished(Err(error)),
                };
                let Some(client) = self.pending.take() else {
                    return self.account_finished(Err(account::Error::Unavailable));
                };
                account::complete(client, code, self.now.unix_ms)
                    .map(|(client, result)| Done::SignedIn(client, result))
            }
            AccountAction::Refresh => {
                let Some(credentials) = self.credentials.clone() else {
                    return self.account_finished(Err(account::Error::Unavailable));
                };
                // The account in use renews in place; otherwise a new client signs in, and
                // is used once its credentials are stored again.
                let (client, store) = match &self.active {
                    Some(client) => (client.clone(), None),
                    None => match self.fresh_client(&credentials.country) {
                        Ok(client) => (client, Some(credentials.clone())),
                        Err(error) => return self.account_finished(Err(error)),
                    },
                };
                client
                    .authenticate(credentials.refresh)
                    .map(move |(client, result)| Done::Renewed(client, store, result))
            }
            AccountAction::Logout => {
                let id = self.save_credentials(None);
                if let Some(job) = self.account_job.as_mut() {
                    job.saving = Some((id, None, json!({ "ok": true })));
                }
                return;
            }
        };
        self.account_task = Some(Running {
            task,
            wait: Wait::Running,
        });
        self.drive(Slot::Account, None);
    }
    fn account_done(&mut self, done: Done) {
        let ok = json!({ "ok": true });
        let (client, credentials) = match done {
            Done::Url(client, result) => {
                let result = result.map_err(account::classify).map(|url| {
                    self.pending = Some(client);
                    json!({ "url": url })
                });
                return self.account_finished(result);
            }
            Done::SignedIn(client, Ok(token)) => {
                let credentials = Credentials {
                    country: client.country().to_owned(),
                    refresh: token.refresh_token().to_owned(),
                };
                (client, credentials)
            }
            Done::Renewed(client, None, Ok(())) => {
                self.set_active(Some(client));
                return self.account_finished(Ok(ok));
            }
            Done::Renewed(client, Some(credentials), Ok(())) => (client, credentials),
            Done::SignedIn(_, Err(error)) | Done::AccountFailed(error) => {
                return self.account_finished(Err(error));
            }
            Done::Renewed(_, _, Err(error)) => {
                return self.account_finished(Err(account::classify(error)));
            }
            _ => return,
        };
        // Stored first, so a restart signs in to the account in use.
        let id = self.save_credentials(Some(credentials));
        if let Some(job) = self.account_job.as_mut() {
            job.saving = Some((id, Some(Box::new(client)), ok));
        }
    }
    fn account_finished(&mut self, result: Result<Value, account::Error>) {
        self.account_task = None;
        let Some(job) = self.account_job.take() else {
            return;
        };
        if job.refreshing {
            match &result {
                Ok(_) => self.renewed(),
                Err(error) => {
                    self.renewal.failed(error, self.now.mono);
                    if matches!(error, account::Error::Authentication(_)) {
                        self.set_active(None);
                    }
                }
            }
        }
        self.account_error = result.as_ref().err().map(ToString::to_string);
        if self.account_error != self.logged_error {
            let logged_in = self.signed_in().is_some();
            match &self.account_error {
                Some(error) => self.log(
                    Level::Warn,
                    None,
                    "cloud account failed",
                    json!({ "error": error, "logged_in": logged_in }),
                ),
                None => self.log(
                    Level::Info,
                    None,
                    "cloud account recovered",
                    json!({ "logged_in": logged_in }),
                ),
            }
            self.logged_error = self.account_error.clone();
        }
        if let Some(request) = job.request {
            self.out.push(Output::AccountReply { request, result });
        }
        self.out.push(Output::Account);
    }
    fn renewed(&mut self) {
        if let Some(expires) = self.active.as_ref().and_then(Client::expires_at) {
            let remaining = expires.saturating_sub(self.now.mono);
            self.renewal.succeeded(remaining, self.now.mono);
        }
    }
    /// The credentials asked for by [`Output::Credentials`] `id` were stored, or not.
    pub fn credentials_stored(&mut self, id: u64, result: Result<(), String>, now: Now) {
        self.now = now;
        let Some(position) = self.saves.iter().position(|(i, _)| *i == id) else {
            return;
        };
        let Some((_, credentials)) = self.saves.remove(position) else {
            return;
        };
        if result.is_ok() {
            self.credentials = credentials;
        }
        let waiting = self
            .account_job
            .as_ref()
            .and_then(|job| job.saving.as_ref())
            .is_some_and(|(i, _, _)| *i == id);
        if waiting {
            let saving = self.account_job.as_mut().and_then(|job| job.saving.take());
            let outcome = match (result, saving) {
                (Ok(()), Some((_, client, reply))) => {
                    if let Some(client) = client {
                        self.set_active(Some(*client));
                    }
                    Ok(reply)
                }
                _ => Err(account::Error::Storage),
            };
            self.account_finished(outcome);
        }
        self.advance();
    }

    // Operations.

    fn enqueue(&mut self, requester: Requester, command: OpCommand) {
        if self.queue.len() >= OPERATIONS {
            self.reply(
                requester,
                Err(Failure::new("busy", "cloud management busy or stopped")),
            );
            return;
        }
        self.queue.push_back((requester, command));
    }
    fn reconciliation_needed(&self) -> bool {
        let Some(identity) = self.signed_in().and_then(|c| c.account_identity()) else {
            return false;
        };
        self.pairings.records().iter().any(|record| {
            record.enabled
                && record.material.is_some()
                && record.attempt.owner.account == identity
                && current(
                    &self.appliances.get(&record.attempt.owner.device).cloned(),
                    record.attempt.owner.incarnation,
                )
        })
    }
    fn start_operation(&mut self) {
        // One at a time, and never on top of a store still on its way.
        if self.operation.is_some() || self.storing.is_some() {
            return;
        }
        let (requester, command) = match self.queue.pop_front() {
            Some(next) => next,
            None if self.reconciliation_needed() && self.reconcile_at <= self.now.mono => {
                (Requester::Reconcile, OpCommand::Reconcile)
            }
            None => return,
        };
        let disabling = matches!(command, OpCommand::Enable { enabled: false, .. });
        let (client, signed_in) = match self.signed_in() {
            Some(client) => (client.clone(), true),
            // Never signed in: the flow does not use it.
            None if disabling => match self.fresh_client("KR") {
                Ok(client) => (client, false),
                Err(error) => {
                    self.finish_operation(requester, Err(Failure::account(&error)));
                    return self.start_operation();
                }
            },
            None => {
                let failure = if matches!(command, OpCommand::Reconcile) {
                    Failure::stale()
                } else {
                    not_signed_in()
                };
                self.finish_operation(requester, Err(failure));
                return self.start_operation();
            }
        };
        let mut limit = OPERATION;
        let task = match command {
            OpCommand::Pair(pair) => {
                limit = PAIRING;
                Task::new(move |io| pair_flow(io, client, pair))
            }
            OpCommand::Adopt {
                device,
                incarnation,
                archive,
            } => Task::new(move |io| adopt(io, client, device, incarnation, archive)),
            OpCommand::Enable {
                device,
                incarnation,
                enabled,
            } => {
                let client = signed_in.then_some(client);
                Task::new(move |io| enable(io, client, device, incarnation, enabled))
            }
            OpCommand::Unpair {
                device,
                incarnation,
                registration,
            } => Task::new(move |io| unpair(io, client, device, incarnation, registration)),
            OpCommand::Reconcile => {
                let absent = self.absent.clone();
                Task::new(move |io| reconcile(io, client, absent))
            }
        };
        self.operation = Some(Operation {
            requester,
            running: Running {
                task: task.map(Done::Operation),
                wait: Wait::Running,
            },
            deadline: self.now.mono + limit,
        });
        self.drive(Slot::Operation, None);
    }
    fn finish_operation(&mut self, requester: Requester, result: Result<Value, Failure>) {
        match requester {
            Requester::Reconcile => {
                let recheck = match &result {
                    Ok(value) => {
                        if let Some(inventory) = value["inventory"].as_array() {
                            self.out.push(Output::Inventory(inventory.clone()));
                        }
                        for device in value["removed"].as_array().into_iter().flatten() {
                            if let Some(device) = device.as_str() {
                                self.log(
                                    Level::Warn,
                                    Some(device),
                                    "device left the LG account; bridge unpaired",
                                    json!({}),
                                );
                            }
                        }
                        self.absent = value["absent"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|d| d.as_str().map(str::to_owned))
                            .collect();
                        !self.absent.is_empty()
                    }
                    Err(_) => false,
                };
                self.reconcile_at = self.now.mono + if recheck { RECHECK } else { RECONCILE };
            }
            Requester::Client(_) | Requester::Deregister(_) => {
                self.reconcile_at = self.now.mono;
                self.reply(requester, result);
            }
        }
    }
    fn reply(&mut self, requester: Requester, result: Result<Value, Failure>) {
        let request = match requester {
            Requester::Client(request) | Requester::Deregister(request) => request,
            Requester::Reconcile => return,
        };
        if let Requester::Client(request) = requester {
            let (device, operation) = self
                .targets
                .remove(&request)
                .map_or((None, ""), |(device, operation)| (Some(device), operation));
            match &result {
                Ok(_) => self.log(
                    Level::Info,
                    device.as_deref(),
                    "bridge operation completed",
                    json!({ "operation": operation }),
                ),
                Err(error) => {
                    self.log(
                        Level::Warn,
                        device.as_deref(),
                        "bridge operation failed",
                        json!({ "operation": operation, "kind": error.kind, "error": error.message }),
                    );
                    // The device's status says why, as the daemon's did.
                    if let Some(device) = device {
                        match self.links.get_mut(&device) {
                            Some(link) => link.error = Some(error.message.clone()),
                            None => {
                                self.errors.insert(device.clone(), error.message.clone());
                            }
                        }
                        self.out.push(Output::Status(device));
                    }
                }
            }
        }
        if let (Requester::Deregister(_), Ok(_)) = (requester, &result) {
            // Deregistered: the registry no longer holds what was captured for it.
            let registered = self.registry.snapshot();
            self.captured
                .retain(|_, r| registered.iter().any(|s| s.registration == *r));
        }
        self.out.push(Output::Reply { request, result });
    }

    // Driving flows.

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

    /// Registrations and links as the inventory says.
    fn sync(&mut self) {
        let records = self.pairings.records();
        for record in &records {
            let device = &record.attempt.owner.device;
            let Some(material) = &record.material else {
                continue;
            };
            let registration = match self
                .registry
                .registered(device.clone(), record.attempt.owner.incarnation)
            {
                Ok((registration, _)) => registration,
                Err(error) => {
                    self.log(
                        Level::Warn,
                        Some(device),
                        "bridge registration refused",
                        json!({ "error": format!("{error:?}") }),
                    );
                    continue;
                }
            };
            if !record.enabled {
                let _ = self.registry.disable(&registration);
                if self.links.contains_key(device) {
                    self.end(device, Ok(()), Cause::Changed);
                    self.links.remove(device);
                    self.out.push(Output::Status(device.clone()));
                }
                continue;
            }
            let same = self
                .links
                .get(device)
                .is_some_and(|link| link.attempt == record.attempt);
            if !same {
                if self.links.contains_key(device) {
                    self.end(device, Ok(()), Cause::Changed);
                }
                self.links.insert(
                    device.clone(),
                    Link {
                        attempt: record.attempt.clone(),
                        material: material.clone(),
                        registration,
                        reconnect: Reconnect::default(),
                        state: State::Idle,
                        connected: false,
                        error: None,
                    },
                );
                self.out.push(Output::Status(device.clone()));
            }
        }
        let gone: Vec<String> = self
            .links
            .keys()
            .filter(|device| {
                !records.iter().any(|r| {
                    &r.attempt.owner.device == *device && r.enabled && r.material.is_some()
                })
            })
            .cloned()
            .collect();
        for device in gone {
            self.end(&device, Ok(()), Cause::Changed);
            self.links.remove(&device);
            self.out.push(Output::Status(device));
        }
        // A removed record's registration goes too.
        for status in self.registry.snapshot() {
            let device = &status.registration.device;
            if !records.iter().any(|r| &r.attempt.owner.device == device) {
                let _ = self.registry.deregistered(&status.registration);
                self.out.push(Output::Status(device.clone()));
            }
        }
        // An operation's error stays with the device: in its bridge once it has one.
        let errors = std::mem::take(&mut self.errors);
        for (device, error) in errors {
            if let Some(link) = self.links.get_mut(&device) {
                link.error.get_or_insert(error);
            } else if records.iter().any(|r| r.attempt.owner.device == device) {
                self.errors.insert(device, error);
            }
        }
        let devices: Vec<String> = self.links.keys().cloned().collect();
        for device in devices {
            self.evaluate(&device);
        }
    }
    fn device_of(&self, conn: u64) -> Option<String> {
        self.links
            .iter()
            .find_map(|(device, link)| match &link.state {
                State::Connecting { conn: c, .. } if *c == conn => Some(device.clone()),
                State::Up(up) if up.conn == conn => Some(device.clone()),
                _ => None,
            })
    }
    /// The appliance session this link may bridge now.
    fn local(&self, device: &str, link: &Link) -> Option<Local> {
        let appliance = self.appliances.get(device)?;
        if appliance.incarnation != link.attempt.owner.incarnation
            || appliance.removing
            || !appliance.online
        {
            return None;
        }
        let generation = appliance.session?;
        if matches!(link.material, Material::ThinQ2 { .. })
            && self.deploys.get(device).map(|(g, _)| *g) != Some(generation)
        {
            return None;
        }
        Some(generation).map(|generation| Local {
            device: device.into(),
            generation,
        })
    }
    fn wanted(&self, link: &Link) -> bool {
        self.signed_in()
            .is_some_and(|c| c.account_identity() == Some(link.attempt.owner.account.as_str()))
    }
    fn evaluate(&mut self, device: &str) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let wanted = self.wanted(link);
        let local = self.local(device, link);
        let current = match &link.state {
            State::Setup { local, .. } | State::Connecting { local, .. } => Some(local.clone()),
            State::Up(up) => Some(up.local.clone()),
            State::Backoff(until) if *until <= self.now.mono => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Idle;
                }
                return self.evaluate(device);
            }
            State::Idle => {
                if let (true, Some(local)) = (wanted, local) {
                    self.start(device, local);
                }
                return;
            }
            State::Backoff(_) | State::Stopped => return,
        };
        if !wanted {
            // Expired or another account: look again once it is back.
            self.end(device, Ok(()), Cause::Changed);
        } else if current != local {
            self.end(device, Ok(()), Cause::Ended);
        }
    }
    fn start(&mut self, device: &str, local: Local) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let registration = link.registration.clone();
        let material = link.material.clone();
        let _ = self
            .registry
            .registered(device.into(), registration.incarnation);
        // Stale here means the local session was replaced or closed since the snapshot:
        // wait for the appliance to change rather than ending the bridge.
        match self.registry.bind(&registration, local.clone()) {
            Ok(_) => {}
            Err(bridge::Error::Stale) => return,
            Err(error) => {
                let message = format!("{error:?}");
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Stopped;
                    link.error = Some(message);
                }
                self.out.push(Output::Status(device.into()));
                return;
            }
        }
        let generation = self.generation;
        self.generation = self.generation.saturating_add(2);
        let appliance = self.appliances.get(device).cloned().unwrap_or_default();
        match &material {
            Material::ThinQ1 { .. } => {
                let task = appliance
                    .model
                    .as_deref()
                    .zip(appliance.device_type.as_deref().filter(|t| !t.is_empty()))
                    .ok_or(api::Error::InvalidInput)
                    .and_then(|(model, device_type)| {
                        crate::pairing::thinq1_setup(&material, device, model, device_type)
                    });
                match task {
                    Ok(task) => {
                        if let Some(link) = self.links.get_mut(device) {
                            link.state = State::Setup {
                                local: local.clone(),
                                generation,
                            };
                        }
                        self.setups.insert(
                            device.into(),
                            Running {
                                task: task.map(Done::Setup),
                                wait: Wait::Running,
                            },
                        );
                        self.drive(Slot::Setup(device.into()), None);
                    }
                    Err(_) => self.failed_start(device, local, generation),
                }
            }
            Material::ThinQ2 { .. } => self.connect(device, local, generation),
        }
    }
    fn failed_start(&mut self, device: &str, local: Local, generation: u64) {
        if let Some(link) = self.links.get_mut(device) {
            link.state = State::Setup { local, generation };
        }
        self.end(
            device,
            Err("cloud owner unavailable or stale".into()),
            Cause::Ended,
        );
    }
    fn setup_done(&mut self, device: &str, result: Result<(), api::Error>) {
        let Some(State::Setup { local, generation }) = self.links.get(device).map(|l| &l.state)
        else {
            return;
        };
        let (local, generation) = (local.clone(), *generation);
        match result {
            Ok(()) => self.connect(device, local, generation),
            Err(api::Error::Http(_)) => {
                self.end(device, Err("ThinQ1 setup rejected".into()), Cause::Ended)
            }
            Err(_) => self.end(
                device,
                Err("ThinQ1 setup request failed".into()),
                Cause::Ended,
            ),
        }
    }
    fn connect(&mut self, device: &str, local: Local, generation: u64) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let tls = match &link.material {
            Material::ThinQ1 { .. } => Tls {
                ca: None,
                certificate: None,
                key: None,
            },
            Material::ThinQ2 {
                ca_certificate,
                certificate,
                private_key,
                ..
            } => Tls {
                ca: Some(ca_certificate.clone()),
                certificate: Some(certificate.clone()),
                key: Some(private_key.clone()),
            },
        };
        let (host, port) = match address(&link.material) {
            Ok(address) => address,
            Err(_) => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Setup { local, generation };
                }
                return self.end(device, Err("invalid LG address".into()), Cause::Permanent);
            }
        };
        let conn = self.next_id();
        self.out.push(Output::Connect {
            conn,
            device: device.into(),
            host,
            port,
            tls,
        });
        if let Some(link) = self.links.get_mut(device) {
            link.state = State::Connecting {
                conn,
                local,
                generation,
                deadline: self.now.mono + CONNECT,
            };
        }
    }
    fn connected(&mut self, device: &str) {
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Connecting {
            conn,
            local,
            generation,
            ..
        } = &link.state
        else {
            return;
        };
        let (conn, local, generation) = (*conn, local.clone(), *generation);
        let appliance = self.appliances.get(device).cloned().unwrap_or_default();
        let Some(model) = appliance.model.clone() else {
            return self.end(
                device,
                Err("cloud owner unavailable or stale".into()),
                Cause::Ended,
            );
        };
        let identity = Identity {
            device: device.into(),
            model,
        };
        let started = match &link.material {
            Material::ThinQ1 { .. } => Thinq1::start(identity, self.now.mono)
                .map(|(session, outputs)| (Session::Thinq1(Box::new(session)), outputs)),
            Material::ThinQ2 {
                pub_topic,
                prov_topic,
                sub_topic,
                ..
            } => {
                let Some(deploy) = self
                    .deploys
                    .get(device)
                    .filter(|(g, _)| *g == local.generation)
                    .map(|(_, deploy)| deploy.clone())
                else {
                    return self.end(
                        device,
                        Err("cloud owner unavailable or stale".into()),
                        Cause::Ended,
                    );
                };
                Thinq2::start(
                    MqttConfig {
                        identity,
                        publish: pub_topic.clone(),
                        provisioning: prov_topic.clone(),
                        subscribe: sub_topic.clone(),
                        deploy,
                    },
                    self.now.mono,
                )
                .map(|(session, connect)| {
                    (
                        Session::Thinq2(Box::new(session)),
                        vec![session::Output::Write(connect)],
                    )
                })
            }
        };
        match started {
            Ok((session, outputs)) => {
                if let Some(link) = self.links.get_mut(device) {
                    link.state = State::Up(Box::new(Up {
                        conn,
                        local,
                        generation,
                        session,
                        ready: false,
                        activating: None,
                        delivering: None,
                        pending: outputs.into(),
                        held: Vec::new(),
                    }));
                }
                self.perform(device);
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    fn up(&mut self, device: &str) -> Option<&mut Up> {
        match &mut self.links.get_mut(device)?.state {
            State::Up(up) => Some(up),
            _ => None,
        }
    }
    fn received(&mut self, device: &str, bytes: Vec<u8>) {
        let now = self.now.mono;
        let Some(up) = self.up(device) else {
            return;
        };
        if up.delivering.is_some() || !up.pending.is_empty() {
            up.held.extend_from_slice(&bytes);
            return;
        }
        match up.session.feed(&bytes, now) {
            Ok(outputs) => {
                up.pending.extend(outputs);
                self.perform(device);
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    /// Carry out what the session said, up to a command for the appliance.
    fn perform(&mut self, device: &str) {
        loop {
            let now = self.now.mono;
            let Some(up) = self.up(device) else {
                return;
            };
            if up.delivering.is_some() {
                return;
            }
            let Some(output) = up.pending.pop_front() else {
                if up.held.is_empty() {
                    return;
                }
                let held = std::mem::take(&mut up.held);
                match up.session.feed(&held, now) {
                    Ok(outputs) => {
                        up.pending.extend(outputs);
                        continue;
                    }
                    Err(error) => return self.end(device, Err(error.to_string()), Cause::Ended),
                }
            };
            let conn = up.conn;
            match output {
                session::Output::Write(bytes) => self.out.push(Output::Write { conn, bytes }),
                session::Output::Ready => self.session_ready(device),
                session::Output::Trace(trace) => self.trace(device, trace),
                session::Output::Downlink(payload) => self.downlink(device, payload),
            }
        }
    }
    fn session_ready(&mut self, device: &str) {
        let receipt = self.next_id();
        let now = self.now.mono;
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        let thinq2 = matches!(link.material, Material::ThinQ2 { .. });
        let State::Up(up) = &mut link.state else {
            return;
        };
        if thinq2 {
            up.activating = Some((receipt, now + ACTIVATION));
            let (local, generation) = (up.local.clone(), up.generation);
            self.out.push(Output::BridgeState {
                local,
                generation,
                active: true,
                receipt: Some(receipt),
            });
        } else {
            up.ready = true;
            link.connected = true;
            link.error = None;
            self.out.push(Output::Status(device.into()));
        }
    }
    fn activated(&mut self, device: &str, sent: bool) {
        if !sent {
            return self.end(
                device,
                Err("cloud owner unavailable or stale".into()),
                Cause::Ended,
            );
        }
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        if let State::Up(up) = &mut link.state {
            up.activating = None;
            up.ready = true;
        }
        link.connected = true;
        link.error = None;
        self.out.push(Output::Status(device.into()));
        self.perform(device);
    }
    fn trace(&mut self, device: &str, trace: Trace) {
        let (level, message, fields) = match trace {
            Trace::Relayed {
                cmd,
                topic,
                payload_len,
            } => (
                Level::Debug,
                "appliance message relayed to LG",
                json!({ "cmd": cmd, "topic": topic, "payload_len": payload_len }),
            ),
            Trace::NotRelayed { cmd, payload_len } => (
                Level::Warn,
                "appliance message not relayed to LG",
                json!({ "cmd": cmd, "payload_len": payload_len }),
            ),
            Trace::Received {
                cmd,
                payload_len,
                ready,
            } => (
                Level::Debug,
                "LG command received",
                json!({ "cmd": cmd, "payload_len": payload_len, "ready": ready }),
            ),
        };
        self.log(level, Some(device), message, fields);
    }
    fn downlink(&mut self, device: &str, payload: Vec<u8>) {
        let receipt = self.next_id();
        let now = self.now.mono;
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Up(up) = &link.state else {
            return;
        };
        let platform = match link.material {
            Material::ThinQ1 { .. } => Platform::ThinQ1,
            Material::ThinQ2 { .. } => Platform::ThinQ2,
        };
        let appliance = self.appliances.get(device);
        let driver = platform == Platform::ThinQ2
            && appliance.is_some_and(|a| a.driver && a.session == Some(up.local.generation));
        let (local, generation, ready) = (up.local.clone(), up.generation, up.ready);
        let cmd = bridge::command_name(&payload);
        let length = payload.len();
        let output = match bridge::downlink(platform, ready, driver, &payload) {
            // A device with a driver gets its acks from the driver (aabb_common's ack), as
            // upstream rethink does.
            Downlink::Withheld => {
                self.log(
                    Level::Debug,
                    Some(device),
                    "LG ack withheld; the driver acks this device",
                    json!({}),
                );
                return self.command_delivered_now(device);
            }
            Downlink::Thinq1 => {
                let checked = self
                    .registry
                    .bound(&link.registration, &local)
                    .and_then(|()| self.registry.thinq1_payload(&link.registration, &payload));
                let online =
                    appliance.is_some_and(|a| a.online && a.session == Some(local.generation));
                match checked {
                    Ok(_) if online => Some(Output::Send {
                        local,
                        payload,
                        receipt,
                    }),
                    _ => None,
                }
            }
            Downlink::Thinq2(_) => Some(Output::Cloud {
                local,
                generation,
                payload,
                receipt,
            }),
            Downlink::NotReady => None,
            Downlink::Invalid => {
                return self.end(device, Err("LG message is not JSON".into()), Cause::Ended);
            }
        };
        let Some(output) = output else {
            if ready {
                self.log(
                    Level::Warn,
                    Some(device),
                    "LG message not delivered to device",
                    json!({ "cmd": cmd, "payload_len": length }),
                );
            }
            return self.end(
                device,
                Err("cloud downlink not delivered".into()),
                Cause::Ended,
            );
        };
        if let Some(up) = self.up(device) {
            up.delivering = Some((receipt, now + session::DEADLINE, cmd, length));
        }
        self.out.push(output);
    }
    fn command_delivered_now(&mut self, device: &str) {
        let now = self.now.mono;
        let Some(up) = self.up(device) else {
            return;
        };
        match up.session.delivered(now) {
            Ok(outputs) => {
                for output in outputs.into_iter().rev() {
                    up.pending.push_front(output);
                }
            }
            Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
        }
    }
    fn command_delivered(&mut self, device: &str, sent: bool) {
        let Some(up) = self.up(device) else {
            return;
        };
        let Some((_, _, cmd, length)) = up.delivering.take() else {
            return;
        };
        let ready = up.ready;
        if !sent {
            if ready {
                self.log(
                    Level::Warn,
                    Some(device),
                    "LG message not delivered to device",
                    json!({ "cmd": cmd, "payload_len": length }),
                );
            }
            return self.end(
                device,
                Err("cloud downlink not delivered".into()),
                Cause::Ended,
            );
        }
        self.command_delivered_now(device);
        self.perform(device);
    }
    fn appliance_uplink(&mut self, local: &Local, uplink: Uplink) {
        let device = local.device.as_str();
        let Some(link) = self.links.get(device) else {
            return;
        };
        let State::Up(up) = &link.state else {
            return;
        };
        if up.local != *local {
            return;
        }
        let (conn, ready, generation) = (up.conn, up.ready, up.generation);
        match uplink {
            Uplink::Down => self.end(device, Ok(()), Cause::Ended),
            _ if !ready => {
                if let Uplink::OutsideClip { topic, payload } = uplink {
                    self.log(
                        Level::Debug,
                        Some(device),
                        "publish outside CLIP dropped: bridge not ready",
                        json!({ "topic": topic, "payload_len": payload.len() }),
                    );
                }
            }
            Uplink::Bridged {
                generation: g,
                payload,
            } => {
                if g != generation {
                    return;
                }
                self.thinq2_uplink(device, conn, &payload, None);
            }
            // LG-005 traffic that never rides CLIP: relayed to LG verbatim on its own topic
            // while the bridge is up, as the daemon does, on the trust that a paired device
            // is the operator's own appliance.
            Uplink::OutsideClip { topic, payload } => {
                self.thinq2_uplink(device, conn, &payload, Some(&topic));
            }
            Uplink::Data(payload) => {
                let Some(State::Up(up)) = self.links.get_mut(device).map(|l| &mut l.state) else {
                    return;
                };
                let Session::Thinq1(session) = &mut up.session else {
                    return;
                };
                match session.uplink(&payload) {
                    Ok(RtiUplink::Write(bytes)) => self.out.push(Output::Write { conn, bytes }),
                    Ok(RtiUplink::Saved) => {}
                    Ok(RtiUplink::Rejected(error)) | Err(error) => {
                        self.end(device, Err(error.to_string()), Cause::Ended)
                    }
                }
            }
        }
    }
    fn thinq2_uplink(&mut self, device: &str, conn: u64, payload: &[u8], topic: Option<&str>) {
        let Some(State::Up(up)) = self.links.get_mut(device).map(|l| &mut l.state) else {
            return;
        };
        let Session::Thinq2(session) = &mut up.session else {
            return;
        };
        let (result, trace) = session.uplink(payload, topic);
        if let Some(trace) = trace {
            self.trace(device, trace);
        }
        if let Ok(bytes) = result {
            self.out.push(Output::Write { conn, bytes });
        }
    }
    fn link_tick(&mut self, device: &str) {
        let now = self.now.mono;
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        match &mut link.state {
            State::Backoff(until) if *until <= now => {
                link.state = State::Idle;
                self.evaluate(device);
            }
            State::Connecting { deadline, .. } if *deadline <= now => {
                self.end(
                    device,
                    Err("cloud TCP/TLS connect timed out".into()),
                    Cause::Ended,
                );
            }
            State::Up(up) => {
                if up.activating.is_some_and(|(_, at)| at <= now) {
                    return self.end(
                        device,
                        Err("cloud owner unavailable or stale".into()),
                        Cause::Ended,
                    );
                }
                if up.delivering.as_ref().is_some_and(|d| d.1 <= now) {
                    return self.command_delivered(device, false);
                }
                if up.delivering.is_none() && up.session.next_deadline() <= now {
                    match up.session.tick(now) {
                        Ok(outputs) => {
                            up.pending.extend(outputs);
                            self.perform(device);
                        }
                        Err(error) => self.end(device, Err(error.to_string()), Cause::Ended),
                    }
                }
            }
            _ => {}
        }
    }
    /// The cloud session ended, or never started.
    fn end(&mut self, device: &str, result: Result<(), String>, cause: Cause) {
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        let thinq2 = matches!(link.material, Material::ThinQ2 { .. });
        let (local, generation) = match std::mem::replace(&mut link.state, State::Idle) {
            State::Up(up) => {
                self.out.push(Output::Close { conn: up.conn });
                (up.local, up.generation)
            }
            State::Connecting {
                conn,
                local,
                generation,
                ..
            } => {
                self.out.push(Output::Close { conn });
                (local, generation)
            }
            State::Setup { local, generation } => {
                self.setups.remove(device);
                (local, generation)
            }
            state => {
                link.state = state;
                return;
            }
        };
        if thinq2 {
            self.out.push(Output::BridgeState {
                local: local.clone(),
                generation: generation + 1,
                active: false,
                receipt: None,
            });
        }
        // Only the cloud session may have ended. Unbind means the *local* session is
        // finished, after which it can never be bound again; keep the binding while that
        // local session is still current so the next cloud session can reuse it.
        let still = self
            .appliances
            .get(device)
            .is_some_and(|a| a.online && !a.removing && a.session == Some(local.generation));
        let Some(link) = self.links.get_mut(device) else {
            return;
        };
        if !still {
            let _ = self.registry.unbind(&link.registration, &local);
        }
        // A session that reached Ready was healthy: reconnect promptly, as 0.1 did.
        // Reconnecting repeats the same failure; a change or a lost healthy session is news.
        let error = result.err();
        let log = link.reconnect.ended(link.connected, error.as_deref());
        link.connected = false;
        link.error = error;
        link.state = match cause {
            Cause::Changed => State::Idle,
            Cause::Permanent => State::Stopped,
            Cause::Ended => State::Backoff(self.now.mono + link.reconnect.delay()),
        };
        if let Some(error) = log {
            self.log(
                Level::Warn,
                Some(device),
                "bridge connection failed",
                json!({ "error": error }),
            );
        }
        self.out.push(Output::Status(device.into()));
    }
    fn log(&mut self, level: Level, device: Option<&str>, message: &str, fields: Value) {
        self.out.push(Output::Log {
            level,
            device: device.map(str::to_owned),
            message: message.into(),
            fields,
        });
    }
}
fn pair_flow(
    io: Io,
    client: Client,
    pair_: Pair,
) -> impl std::future::Future<Output = Result<Value, Failure>> + Send {
    pair(io, client, pair_)
}
