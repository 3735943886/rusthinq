//! The daemon's account: commands and their admission, and what is published of it (status,
//! the signed-in client, the logout epoch, the account's inventory). The account itself runs
//! in the bridge, `rusthinq_cloud::link`, which [`crate::host`] drives: sign-in, renewal and
//! credential storage happen there, as `rusthinq_cloud::account` decides.
use crate::cloud::{Client, Host};
pub use rusthinq_cloud::account::{Credentials, Error};
use rusthinq_cloud::{account::code, link};
use serde::Serialize;
use std::{
    io,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot, watch};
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
pub(crate) enum Action {
    Login(String),
    Complete(String),
    Refresh,
    Logout,
}
impl Action {
    pub(crate) fn command(self) -> link::Command {
        match self {
            Self::Login(country) => link::Command::Login { country },
            Self::Complete(url) => link::Command::Complete { url },
            Self::Refresh => link::Command::Refresh,
            Self::Logout => link::Command::Logout,
        }
    }
}
pub(crate) struct Command {
    pub(crate) action: Action,
    pub(crate) epoch: u64,
    pub(crate) result: oneshot::Sender<Result<serde_json::Value, Error>>,
}
struct Admission {
    commands: mpsc::Sender<Command>,
    logout: mpsc::Sender<Command>,
    epoch: watch::Sender<u64>,
    client: watch::Sender<Option<Arc<Client>>>,
}
#[derive(Clone)]
pub struct Handle {
    admission: Arc<Mutex<Admission>>,
    status: watch::Receiver<Status>,
    client: watch::Receiver<Option<Arc<Client>>>,
    inventory: Arc<watch::Sender<Option<(String, u64, serde_json::Value)>>>,
}
/// The account's side of the bridge host: its commands, store and publications. The host
/// takes it ([`crate::host::run`]); [`Runtime::run`] runs one without appliances.
pub struct Runtime {
    pub(crate) store: Arc<dyn CredentialStore>,
    pub(crate) effects: Host,
    pub(crate) gateway: Option<String>,
    pub(crate) commands: mpsc::Receiver<Command>,
    pub(crate) logout: mpsc::Receiver<Command>,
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
    let (commands, received) = mpsc::channel(8);
    let (logout, urgent) = mpsc::channel(1);
    let (epoch, cancelled) = watch::channel(0);
    drop(cancelled);
    let handle = Handle {
        admission: Arc::new(Mutex::new(Admission {
            commands,
            logout,
            epoch,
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
            commands: received,
            logout: urgent,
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
        let link = crate::host::Link::open(&self, None)?;
        crate::host::run(link, self, None, stop).await
    }
}
impl Handle {
    /// The host's signed-in client, unless a logout was admitted that the bridge has not
    /// taken yet (`epoch` is the bridge's). Whether it was published.
    pub(crate) fn publish_client(&self, epoch: u64, client: Option<Client>) -> bool {
        let admission = self.admission.lock().unwrap_or_else(|e| e.into_inner());
        if *admission.epoch.borrow() != epoch {
            return false;
        }
        admission.client.send_replace(client.map(Arc::new));
        true
    }
    /// The epoch admitted so far: logouts the bridge must take before anything newer.
    pub(crate) fn admitted(&self) -> u64 {
        *self
            .admission
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epoch
            .borrow()
    }
    /// Share successful account inventory reads without issuing another LG request.
    pub fn publish_inventory(&self, account: &str, epoch: u64, devices: serde_json::Value) {
        let admission = self.admission.lock().unwrap_or_else(|e| e.into_inner());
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
        let admission = self.admission.lock().unwrap_or_else(|e| e.into_inner());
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
    pub fn cancellation(&self) -> watch::Receiver<u64> {
        self.admission
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epoch
            .subscribe()
    }
    pub fn authenticated_client(&self) -> Result<Arc<Client>, Error> {
        let client = self
            .client
            .borrow()
            .clone()
            .filter(|c| c.authenticated())
            .ok_or(Error::Unavailable)?;
        Ok(client)
    }
    /// Read-only cloud inventory, bound to the captured authenticated account lease.
    pub async fn list_devices(&self) -> Result<serde_json::Value, Error> {
        let mut cancelled = self.cancellation();
        let epoch = *cancelled.borrow();
        let client = self.authenticated_client()?;
        let mut clients = self.clients();
        let account = client
            .account_identity()
            .ok_or(Error::Unavailable)?
            .to_owned();
        let deadline = client
            .expires_at()
            .ok_or(Error::Unavailable)?
            .min(tokio::time::Instant::now() + std::time::Duration::from_secs(30));
        let request = client.list_devices();
        tokio::pin!(request);
        loop {
            tokio::select! { biased;
                _ = cancelled.changed() => return Err(Error::Cancelled),
                _ = tokio::time::sleep_until(deadline) => return Err(Error::Unavailable),
                changed = clients.changed() => {
                    if changed.is_err() || !clients.borrow().as_ref().is_some_and(|c| c.authenticated() && c.account_identity() == Some(account.as_str())) { return Err(Error::Cancelled); }
                }
                result = &mut request => {
                    let devices = result.map_err(Error::Remote)?;
                    self.publish_inventory(&account, epoch, serde_json::json!(devices));
                    return Ok(serde_json::json!({"devices":devices}));
                },
            }
        }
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
    async fn request(&self, action: Action) -> Result<serde_json::Value, Error> {
        let (result, reply) = oneshot::channel();
        {
            let admission = self
                .admission
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let previous = *admission.epoch.borrow();
            let urgent = matches!(action, Action::Logout);
            let epoch = if urgent {
                previous.checked_add(1).ok_or(Error::Stopped)?
            } else {
                previous
            };
            let sender = if urgent {
                &admission.logout
            } else {
                &admission.commands
            };
            sender
                .try_send(Command {
                    action,
                    epoch,
                    result,
                })
                .map_err(|error| match error {
                    mpsc::error::TrySendError::Full(_) => Error::Busy,
                    mpsc::error::TrySendError::Closed(_) => Error::Stopped,
                })?;
            if urgent {
                admission.client.send_replace(None);
                admission.epoch.send_replace(epoch);
            }
        }
        reply.await.map_err(|_| Error::Stopped)?
    }
    pub async fn login(&self, country: String) -> Result<serde_json::Value, Error> {
        if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err(Error::InvalidInput);
        }
        self.request(Action::Login(country)).await
    }
    pub async fn complete(&self, url: String) -> Result<serde_json::Value, Error> {
        code(&url)?;
        self.request(Action::Complete(url)).await
    }
    pub async fn refresh(&self) -> Result<serde_json::Value, Error> {
        self.request(Action::Refresh).await
    }
    pub async fn logout(&self) -> Result<serde_json::Value, Error> {
        self.request(Action::Logout).await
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
        let (commands, _) = mpsc::channel(1);
        let (logout, _) = mpsc::channel(1);
        let (epoch, _) = watch::channel(0);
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
                commands,
                logout,
                epoch,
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
