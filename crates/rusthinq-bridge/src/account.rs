//! The daemon's account: its commands, and what is published of it (status, the signed-in
//! client, the bridge's account epoch, the account's inventory). The account itself runs
//! in the bridge, `rusthinq_cloud::link`, which [`crate::host`] drives: sign-in, renewal and
//! credential storage happen there, as `rusthinq_cloud::account` decides.
use crate::{
    cloud::{Client, Host},
    host::Link,
};
pub use rusthinq_cloud::account::{Credentials, Error};
use rusthinq_cloud::link;
use serde::Serialize;
use std::{
    io,
    sync::{Arc, Mutex},
};
use tokio::sync::{oneshot, watch};
/// Storage is supplied by L6; L4 owns network policy, not checkpoint files.
pub trait CredentialStore: Send + Sync {
    fn credentials(&self) -> Option<Credentials>;
    fn save(
        &self,
        credentials: Option<Credentials>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + '_>>;
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub logged_in: bool,
    pub stored: bool,
    pub country: Option<String>,
    pub busy: bool,
    pub error: Option<String>,
    #[serde(skip)]
    expires: Option<tokio::time::Instant>,
}
impl Status {
    /// The bridge's account status; `expires` when the signed-in token ends.
    pub(crate) fn from_link(
        status: link::AccountStatus,
        expires: Option<tokio::time::Instant>,
    ) -> Self {
        Self {
            logged_in: status.logged_in,
            stored: status.stored,
            country: status.country,
            busy: status.busy,
            error: status.error,
            expires,
        }
    }
    pub(crate) fn stopped(mut self) -> Self {
        self.logged_in = false;
        self.busy = false;
        self.error = Some("Stopped".into());
        self.expires = None;
        self
    }
}
type Reply = oneshot::Sender<Result<serde_json::Value, Error>>;
/// Where account commands go: the bridge once it is open; before that, in order, until it
/// opens. What is published of the bridge's account (its epoch and signed-in client) changes
/// under this lock only.
pub(crate) struct Admission {
    link: Option<Link>,
    waiting: Vec<(link::Command, Reply)>,
    epoch: watch::Sender<u64>,
    client: watch::Sender<Option<Arc<Client>>>,
}
impl Admission {
    fn submit(&mut self, link: &Link, command: link::Command, reply: Reply) {
        let logout = matches!(command, link::Command::Logout);
        let epoch = link.account(command, reply);
        // A logout ends the account at once, not when the bridge gets round to it.
        if logout {
            self.client.send_replace(None);
            self.epoch.send_replace(epoch);
        }
    }
    /// The bridge opened: what waited for it goes in, in order.
    pub(crate) fn open(&mut self, link: Link) {
        for (command, reply) in std::mem::take(&mut self.waiting) {
            self.submit(&link, command, reply);
        }
        self.link = Some(link);
    }
}
/// Commands that may wait for the bridge to open, as many as it queues.
const WAITING: usize = 8;
#[derive(Clone)]
pub struct Handle {
    pub(crate) admission: Arc<Mutex<Admission>>,
    status: watch::Receiver<Status>,
    client: watch::Receiver<Option<Arc<Client>>>,
    inventory: Arc<watch::Sender<Option<(String, u64, serde_json::Value)>>>,
}
/// The account's side of the bridge host: its store and publications. The host takes it
/// ([`crate::host::run`]); [`Runtime::run`] runs one without appliances.
pub struct Runtime {
    pub(crate) store: Arc<dyn CredentialStore>,
    pub(crate) effects: Host,
    pub(crate) gateway: Option<String>,
    pub(crate) status: watch::Sender<Status>,
    pub(crate) handle: Handle,
}
pub fn new(store: Arc<dyn CredentialStore>) -> io::Result<(Handle, Runtime)> {
    let effects = Host::new().map_err(|error| io::Error::other(format!("LG client: {error:?}")))?;
    let credentials = store.credentials();
    let status = Status {
        logged_in: false,
        stored: credentials.is_some(),
        country: credentials.as_ref().map(|c| c.country.clone()),
        busy: false,
        error: None,
        expires: None,
    };
    let (status, watched) = watch::channel(status);
    let (client, clients) = watch::channel(None);
    let handle = Handle {
        admission: Arc::new(Mutex::new(Admission {
            link: None,
            waiting: Vec::new(),
            epoch: watch::channel(0).0,
            client,
        })),
        status: watched,
        client: clients,
        inventory: Arc::new(watch::channel(None).0),
    };
    Ok((
        handle.clone(),
        Runtime {
            store,
            effects,
            gateway: None,
            status,
            handle,
        },
    ))
}
impl Runtime {
    /// Test seam: an LG-compatible service at `gateway`, trusted by `root_pem`, with `names`
    /// resolved to `address`.
    #[cfg(feature = "test-support")]
    pub fn with_test_service(
        mut self,
        gateway: &str,
        root_pem: &str,
        names: &[&str],
        address: std::net::SocketAddr,
    ) -> Result<Self, crate::cloud::Error> {
        self.effects = self.effects.with_test_service(root_pem, names, address)?;
        self.gateway = Some(gateway.into());
        Ok(self)
    }
    /// The account alone, with no appliances to bridge.
    pub async fn run(self, stop: watch::Receiver<bool>) -> io::Result<()> {
        let link = Link::open(&self, None)?;
        crate::host::run(link, self, None, stop).await
    }
}
/// How the bridge's operation failed, as an account error.
fn error(failure: link::Failure) -> Error {
    match failure.kind {
        "busy" => Error::Busy,
        "stale" | "not_signed_in" => Error::Unavailable,
        "cancelled" => Error::Cancelled,
        "invalid_input" => Error::InvalidInput,
        // The bridge logged it.
        _ => Error::Remote(rusthinq_cloud::api::Error::Api(failure.message)),
    }
}
impl Handle {
    fn admission(&self) -> std::sync::MutexGuard<'_, Admission> {
        self.admission.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The host's signed-in client, unless a logout was admitted that the host has not
    /// published yet (`epoch` is the bridge's). Whether it was published.
    pub(crate) fn publish_client(&self, epoch: u64, client: Option<Client>) -> bool {
        let admission = self.admission();
        if *admission.epoch.borrow() != epoch {
            return false;
        }
        admission.client.send_replace(client.map(Arc::new));
        true
    }
    /// Share successful account inventory reads without issuing another LG request.
    pub fn publish_inventory(&self, account: &str, epoch: u64, devices: serde_json::Value) {
        let admission = self.admission();
        if devices.is_array()
            && *admission.epoch.borrow() == epoch
            && admission.client.borrow().as_ref().is_some_and(|client| {
                client.authenticated() && client.account_identity() == Some(account)
            })
        {
            self.inventory
                .send_replace(Some((account.to_owned(), epoch, devices)));
        }
    }
    pub fn inventory_updates(&self) -> watch::Receiver<Option<(String, u64, serde_json::Value)>> {
        self.inventory.subscribe()
    }
    /// Refuse results belonging to a logged-out or replaced account lease.
    pub fn inventory_snapshot(&self) -> Option<serde_json::Value> {
        let admission = self.admission();
        let saved = self.inventory.borrow();
        let (account, epoch, devices) = saved.as_ref()?;
        (*admission.epoch.borrow() == *epoch
            && admission.client.borrow().as_ref().is_some_and(|client| {
                client.authenticated() && client.account_identity() == Some(account.as_str())
            }))
        .then(|| devices.clone())
    }

    /// Composition-only authenticated client snapshots. Never expose through adapters.
    /// Logout admission cancels existing leases before its checkpoint completes.
    pub fn clients(&self) -> watch::Receiver<Option<Arc<Client>>> {
        self.client.clone()
    }
    /// The bridge's account epoch: it moves on at each logout.
    pub fn cancellation(&self) -> watch::Receiver<u64> {
        self.admission().epoch.subscribe()
    }
    /// The account's appliances as LG lists them now ([`link::Command::Inventory`]).
    pub async fn list_devices(&self) -> Result<serde_json::Value, Error> {
        let link = self.admission().link.clone().ok_or(Error::Unavailable)?;
        link.operate(link::Command::Inventory).await.map_err(error)
    }
    /// Read-only account status changes for application observers.
    pub fn status_updates(&self) -> watch::Receiver<Status> {
        self.status.clone()
    }
    pub fn status(&self) -> Status {
        let mut status = self.status.borrow().clone();
        if status
            .expires
            .is_some_and(|expires| tokio::time::Instant::now() >= expires)
        {
            status.logged_in = false;
        }
        status
    }
    async fn request(&self, command: link::Command) -> Result<serde_json::Value, Error> {
        let (result, reply) = oneshot::channel();
        {
            let mut admission = self.admission();
            match admission.link.clone() {
                Some(link) => admission.submit(&link, command, result),
                None if admission.waiting.len() < WAITING => {
                    admission.waiting.push((command, result))
                }
                None => return Err(Error::Busy),
            }
        }
        reply.await.map_err(|_| Error::Stopped)?
    }
    pub async fn login(&self, country: String) -> Result<serde_json::Value, Error> {
        self.request(link::Command::Login { country }).await
    }
    pub async fn complete(&self, url: String) -> Result<serde_json::Value, Error> {
        self.request(link::Command::Complete { url }).await
    }
    pub async fn refresh(&self) -> Result<serde_json::Value, Error> {
        self.request(link::Command::Refresh).await
    }
    pub async fn logout(&self) -> Result<serde_json::Value, Error> {
        self.request(link::Command::Logout).await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Memory(Mutex<Option<Credentials>>);
    impl CredentialStore for Memory {
        fn credentials(&self) -> Option<Credentials> {
            self.0.lock().unwrap().clone()
        }
        fn save(
            &self,
            credentials: Option<Credentials>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + '_>>
        {
            Box::pin(async move {
                *self.0.lock().unwrap() = credentials;
                Ok(())
            })
        }
    }
    #[tokio::test(start_paused = true)]
    async fn status_stops_reporting_a_login_once_its_token_expires() {
        let now = tokio::time::Instant::now();
        let (status, watched) = watch::channel(Status {
            logged_in: true,
            stored: true,
            country: Some("KR".into()),
            busy: false,
            error: None,
            expires: Some(now + std::time::Duration::from_secs(5)),
        });
        let handle = Handle {
            admission: Arc::new(Mutex::new(Admission {
                link: None,
                waiting: Vec::new(),
                epoch: watch::channel(0).0,
                client: watch::channel(None).0,
            })),
            status: watched,
            client: watch::channel(None).1,
            inventory: Arc::new(watch::channel(None).0),
        };
        assert!(handle.status().logged_in);
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        assert!(!handle.status().logged_in);
        drop(status);
    }
    #[tokio::test]
    async fn logout_cancels_a_queued_login_and_deletes_the_credentials_without_lg() {
        let store = Arc::new(Memory(Mutex::new(Some(Credentials {
            country: "KR".into(),
            refresh: "saved".into(),
        }))));
        let (handle, runtime) = new(store.clone()).unwrap();
        // Admitted before the logout, taken after it: cancelled.
        let login = tokio::spawn({
            let handle = handle.clone();
            async move { handle.login("KR".into()).await }
        });
        tokio::task::yield_now().await;
        let logout = tokio::spawn({
            let handle = handle.clone();
            async move { handle.logout().await }
        });
        tokio::task::yield_now().await;
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(runtime.run(stopped));
        let timeout = std::time::Duration::from_secs(2);
        tokio::time::timeout(timeout, logout)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(timeout, login).await.unwrap().unwrap(),
            Err(Error::Cancelled)
        ));
        assert!(!handle.status().stored);
        assert!(matches!(handle.refresh().await, Err(Error::Unavailable)));
        stop.send_replace(true);
        task.await.unwrap().unwrap();
        assert!(store.credentials().is_none());
        assert!(matches!(handle.logout().await, Err(Error::Stopped)));
    }
}
