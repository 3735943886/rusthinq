//! L4 raw TLS relay. L3 owns the returned future and its cancellation/join.
use crate::firmware::{Error, Hosts};
use rusthinq_server::tls::{Passthrough, PassthroughFuture, PrefixedStream};
use serde_json::Value;
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{io::copy_bidirectional, net::TcpStream, sync::Semaphore, time::timeout};

pub type ConnectFuture = Pin<Box<dyn Future<Output = io::Result<TcpStream>> + Send>>;

/// Destination policy belongs to L4. This future must not spawn detached work.
pub trait Connector: Send + Sync {
    fn connect(&self, name: String) -> ConnectFuture;
}

/// Resolve the selected SNI name and connect to its real HTTPS endpoint.
pub struct HttpsConnector;
impl Connector for HttpsConnector {
    fn connect(&self, name: String) -> ConnectFuture {
        Box::pin(async move { crate::resolver::connect_tcp(&name, 443).await })
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub host_capacity: usize,
    pub max_connections: usize,
    pub connect_timeout: Duration,
    /// Absolute transfer bound, not an idle timeout. Expiry never retries bytes.
    pub transfer_timeout: Option<Duration>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            host_capacity: crate::firmware::CAPACITY,
            max_connections: crate::firmware::RELAYS,
            connect_timeout: crate::firmware::CONNECT,
            transfer_timeout: None,
        }
    }
}

#[derive(Clone)]
pub struct Relay {
    inner: Arc<State>,
}
struct State {
    config: Config,
    hosts: Mutex<Hosts>,
    epoch: Instant,
    slots: Arc<Semaphore>,
    connector: Arc<dyn Connector>,
}
impl Relay {
    pub fn new(config: Config, connector: Arc<dyn Connector>) -> io::Result<Self> {
        if config.host_capacity == 0
            || config.max_connections == 0
            || config.max_connections > Semaphore::MAX_PERMITS
            || config.connect_timeout.is_zero()
            || config.transfer_timeout.is_some_and(|value| value.is_zero())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid relay configuration",
            ));
        }
        Ok(Self {
            inner: Arc::new(State {
                hosts: Mutex::new(Hosts::new(config.host_capacity).map_err(policy_error)?),
                slots: Arc::new(Semaphore::new(config.max_connections)),
                config,
                epoch: Instant::now(),
                connector,
            }),
        })
    }

    fn with_hosts<T>(&self, f: impl FnOnce(&mut Hosts, u64) -> Result<T, Error>) -> io::Result<T> {
        let mut hosts = self
            .inner
            .hosts
            .lock()
            .map_err(|_| io::Error::other("host policy poisoned"))?;
        let now = u64::try_from(self.inner.epoch.elapsed().as_millis())
            .map_err(|_| policy_error(Error::Clock))?;
        f(&mut hosts, now).map_err(policy_error)
    }

    /// Diagnostics advances expiry without renewing suspected leases.
    pub fn snapshot(
        &self,
    ) -> io::Result<std::collections::BTreeMap<String, crate::firmware::Evidence>> {
        self.with_hosts(|hosts, now| hosts.snapshot(now))
    }
    pub fn learn_command(&self, payload: &Value) -> io::Result<()> {
        self.with_hosts(|hosts, now| hosts.learn_command(payload, now))
    }
    /// An LG command as it goes to `device`'s appliance; a refusal is the line to write, and
    /// that delivery fails.
    pub fn learn_delivery(
        &self,
        device: &str,
        payload: &[u8],
    ) -> Result<(), rusthinq_cloud::effects::Log> {
        let mut hosts = self.inner.hosts.lock().unwrap_or_else(|e| e.into_inner());
        let now = u64::try_from(self.inner.epoch.elapsed().as_millis())
            .map_err(|_| crate::firmware::refused(device, &Error::Clock))?;
        hosts
            .learn_payload(payload, now)
            .map_err(|error| crate::firmware::refused(device, &error))
    }
    pub fn confirm_local(&self, host: &str) -> io::Result<()> {
        self.with_hosts(|hosts, now| hosts.confirm_local(host, now))
    }
    pub fn protect_local_endpoints(&self, payload: &Value) -> io::Result<()> {
        self.with_hosts(|hosts, now| hosts.protect_local_endpoints(payload, now))
    }
    /// Explicit suspicion from a URL. Without front-door minting, refused unlearned SNI
    /// names are suspected by `relay`; with it, failed local handshakes are.
    pub fn suspect(&self, download_url: &str) -> io::Result<()> {
        self.with_hosts(|hosts, now| hosts.suspect(download_url, now))
    }
}

impl Passthrough for Relay {
    /// 0.1: only a name already known as a firmware host is spliced to the real server.
    fn claims(&self, name: &str) -> bool {
        self.with_hosts(|hosts, now| Ok(hosts.front_door(Some(name), now)))
            .is_ok_and(|route| matches!(route, crate::firmware::Route::Relay(_)))
    }
    fn handshake_succeeded(&self, name: &str) {
        let _ = self.with_hosts(|hosts, now| hosts.handshake(name, true, now));
    }
    fn handshake_failed(&self, name: &str) {
        match self.with_hosts(|hosts, now| hosts.handshake(name, false, now)) {
            Ok(()) => tracing::info!(
                host = name,
                "firmware passthrough: local handshake failed, host suspected; retries are relayed"
            ),
            Err(error) => tracing::warn!(
                host = name,
                %error,
                "firmware passthrough: local handshake failed, host not suspected"
            ),
        }
    }
    fn relay(&self, name: String, mut stream: PrefixedStream) -> PassthroughFuture {
        let relay = self.clone();
        Box::pin(async move {
            let host = name.trim_end_matches('.').to_ascii_lowercase();
            let outcome = async {
                let _permit = relay
                    .inner
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "relay capacity"))?;
                if !relay.with_hosts(|hosts, now| hosts.route_or_suspect(&name, now))? {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "unlearned or local host",
                    ));
                }
                tracing::info!(host, "firmware passthrough: relay started");
                let mut remote = timeout(
                    relay.inner.config.connect_timeout,
                    relay.inner.connector.connect(host.clone()),
                )
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "relay connect timeout"))??;
                let transfer = copy_bidirectional(&mut stream, &mut remote);
                if let Some(limit) = relay.inner.config.transfer_timeout {
                    timeout(limit, transfer).await.map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "relay transfer timeout")
                    })?
                } else {
                    transfer.await
                }
            }
            .await;
            match &outcome {
                Ok((sent, received)) => {
                    tracing::info!(host, sent, received, "firmware passthrough: relay finished")
                }
                Err(error) => {
                    tracing::warn!(host, %error, "firmware passthrough: relay failed")
                }
            }
            outcome.map(|_| ())
        })
    }
}

fn policy_error(error: Error) -> io::Error {
    io::Error::new(
        match error {
            Error::Capacity => io::ErrorKind::WouldBlock,
            Error::InvalidHost | Error::PayloadExceeded | Error::NotJson => {
                io::ErrorKind::InvalidInput
            }
            Error::Clock => io::ErrorKind::Other,
        },
        format!("firmware host policy: {error:?}"),
    )
}
