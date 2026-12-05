//! The LG bridge for the daemon's appliances: `rusthinq_cloud::link::Bridge`, hosted by
//! `rusthinq_bridge::host`, fed from what the runtime knows and from its events, its appliance
//! commands delivered through the broker and the transport server, and its pairings in the
//! L6 checkpoint file.
use crate::{
    pairing_storage::Store,
    runtime::{Event as AppEvent, Handle as App},
};
use rusthinq_bridge::{
    account,
    host::{self, Delivering, Link, Saving},
};
pub use rusthinq_cloud::link::Status;
use rusthinq_cloud::{
    bridge::Local,
    link::{self, Appliance, Delivery, Failure, Uplink},
};
use rusthinq_server::{ServerHandle, SessionId, mqtt};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time::timeout};

#[derive(Clone, Debug)]
pub struct Pair {
    pub device: String,
    pub incarnation: u64,
    pub alias: String,
    pub device_type: String,
    pub model: String,
    pub thinq2: bool,
}
#[derive(Clone)]
pub enum Operation {
    Pair(Pair),
    /// `archive` is pairing material as `rusthinqctl migrate` converts a 0.1 registration.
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
impl Operation {
    fn command(self) -> link::Command {
        match self {
            Self::Pair(pair) => link::Command::Pair(link::Pair {
                device: pair.device,
                incarnation: pair.incarnation,
                alias: pair.alias,
                device_type: pair.device_type,
                model: pair.model,
                thinq2: pair.thinq2,
            }),
            Self::Adopt {
                device,
                incarnation,
                archive,
            } => link::Command::Adopt {
                device,
                incarnation,
                archive,
            },
            Self::Enable {
                device,
                incarnation,
                enabled,
            } => link::Command::Enable {
                device,
                incarnation,
                enabled,
            },
            Self::Unpair {
                device,
                incarnation,
            } => link::Command::Unpair {
                device,
                incarnation,
            },
        }
    }
}
#[derive(Clone)]
pub struct Handle(Link);
impl Handle {
    pub fn snapshot(&self) -> Vec<Status> {
        self.0.statuses()
    }
    pub async fn operate(&self, operation: Operation) -> Result<(), Failure> {
        self.0.operate(operation.command()).await.map(|_| ())
    }
}
impl crate::runtime::CloudRemoval for Handle {
    fn quiesce(&self, device: &str, incarnation: Option<u64>) -> Result<bool, String> {
        self.0.quiesce(device, incarnation)
    }
    fn deregister(
        &self,
        device: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>> {
        let link = self.0.clone();
        Box::pin(async move { link.deregister(&device).await })
    }
}

/// What the runtime knows of each appliance, as the bridge takes it.
fn appliances(app: &App) -> BTreeMap<String, (Appliance, Option<Value>)> {
    let drivers = app.driver_models();
    let persisted = app.persisted_models();
    let scripts = app.script_states();
    app.snapshot()
        .into_iter()
        .map(|device| {
            let id = device.entry.id.clone();
            let session = device.session.map(|s| s.generation);
            let stored = persisted
                .get(&id)
                .filter(|m| m.incarnation == device.entry.incarnation);
            let appliance = Appliance {
                incarnation: device.entry.incarnation,
                online: device.online,
                removing: device.removal.is_some(),
                session,
                model: drivers
                    .get(&id)
                    .map(|m| m.1.clone())
                    .or_else(|| persisted.get(&id).map(|m| m.model_name.clone())),
                device_type: persisted
                    .get(&id)
                    .map(|m| m.device_type.clone())
                    .filter(|t| !t.is_empty()),
                thinq2: drivers.get(&id).map(|m| m.2).or(stored.map(|m| m.thinq2)),
                driver: session.is_some_and(|generation| {
                    scripts
                        .get(&id)
                        .is_some_and(|(key, _, _)| key.generation == generation)
                }),
            };
            let deploy = session.and_then(|generation| app.cloud_deploy(&id, generation));
            (id, (appliance, deploy))
        })
        .collect()
}
fn local(id: &SessionId) -> Local {
    Local {
        device: id.device.clone(),
        generation: id.generation,
    }
}
fn session(local: &Local) -> SessionId {
    SessionId {
        device: local.device.clone(),
        generation: local.generation,
    }
}

/// The appliance side of the host: the broker, the transport server, the firmware relay and
/// the pairing file.
struct Side {
    app: App,
    server: ServerHandle,
    broker: mqtt::Handle,
    firmware: rusthinq_bridge::passthrough::Relay,
    store: Arc<Mutex<Store>>,
}
fn waited(receipt: Result<rusthinq_server::Receipt, rusthinq_server::Reject>) -> Delivering {
    Box::pin(async move {
        let Ok(receipt) = receipt else {
            return Delivery::Failed;
        };
        match timeout(Duration::from_secs(15), receipt.wait()).await {
            Ok(rusthinq_server::Delivery::Sent) => Delivery::Sent,
            Ok(rusthinq_server::Delivery::Failed) => Delivery::Failed,
            _ => Delivery::Unknown,
        }
    })
}
impl Side {
    /// The firmware relay learns what LG commands before the appliance gets it.
    fn learn(&self, payload: &[u8]) -> Result<(), ()> {
        let value: Value = serde_json::from_slice(payload.strip_suffix(&[0]).unwrap_or(payload))
            .map_err(|_| ())?;
        self.firmware.learn_command(&value).map_err(|error| {
            tracing::warn!(%error, "LG command refused by the firmware relay");
        })
    }
}
impl host::Appliances for Side {
    fn bridge_state(&self, local: &Local, generation: u64, active: bool) -> Delivering {
        waited(
            self.broker
                .bridge_state(&session(local), generation, active),
        )
    }
    fn cloud(&self, local: &Local, generation: u64, payload: Vec<u8>) -> Delivering {
        if self.learn(&payload).is_err() {
            return Box::pin(async { Delivery::Failed });
        }
        waited(self.broker.cloud(&session(local), generation, &payload))
    }
    fn send(&self, local: &Local, payload: Vec<u8>) -> Delivering {
        if self.learn(&payload).is_err() {
            return Box::pin(async { Delivery::Failed });
        }
        waited(self.server.send(&session(local), &payload))
    }
    fn changed(&self, device: &str) {
        self.app.cloud_changed(device.into());
    }
    fn save_pairings(&self, bytes: Vec<u8>) -> Saving {
        let store = self.store.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                store
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .replace(&bytes)
            })
            .await
            .map_err(|e| io::Error::other(format!("{e:?}")))?
        })
    }
}

pub struct Runtime {
    link: Link,
    account: account::Runtime,
    side: Arc<Side>,
}
impl Runtime {
    /// The bridge with the pairings stored at `path`, the account's runtime, and the appliance
    /// side.
    pub async fn open(
        path: PathBuf,
        account: account::Runtime,
        app: App,
        server: ServerHandle,
        broker: mqtt::Handle,
        firmware: rusthinq_bridge::passthrough::Relay,
    ) -> io::Result<(Handle, Self)> {
        let store = tokio::task::spawn_blocking(move || {
            Store::open(&path, rusthinq_cloud::pairings::CAPACITY)
        })
        .await
        .map_err(|e| io::Error::other(format!("{e:?}")))??;
        let link = Link::open(&account, Some(&store.bytes()))?;
        app.cloud_changed(String::new());
        Ok((
            Handle(link.clone()),
            Self {
                link,
                account,
                side: Arc::new(Side {
                    app,
                    server,
                    broker,
                    firmware,
                    store: Arc::new(Mutex::new(store)),
                }),
            },
        ))
    }
    pub async fn run(self, stop: watch::Receiver<bool>) -> io::Result<()> {
        let Self {
            link,
            account,
            side,
        } = self;
        let feed = feed(link.clone(), side.app.clone(), stop.clone());
        let side: Arc<dyn host::Appliances> = side;
        let (hosted, _) = tokio::join!(host::run(link, account, Some(side), stop), feed);
        hosted
    }
}

/// Tell the bridge what the runtime knows and what appliances send, until `stop`.
async fn feed(link: Link, app: App, mut stop: watch::Receiver<bool>) {
    let mut told: BTreeMap<String, (Appliance, bool)> = BTreeMap::new();
    let mut tell = |link: &Link| {
        let facts = appliances(&app);
        for device in told.keys().cloned().collect::<Vec<_>>() {
            if !facts.contains_key(&device) {
                told.remove(&device);
                link.appliance(&device, None);
            }
        }
        for (device, (appliance, deploy)) in facts {
            let ready = deploy.is_some();
            if told.get(&device) == Some(&(appliance.clone(), ready)) {
                continue;
            }
            told.insert(device.clone(), (appliance.clone(), ready));
            if let (Some(deploy), Some(generation)) = (deploy, appliance.session) {
                link.ready(
                    &Local {
                        device: device.clone(),
                        generation,
                    },
                    deploy,
                );
            }
            link.appliance(&device, Some(appliance));
        }
    };
    let mut states = app.state_changes();
    let mut events = app.subscribe();
    tell(&link);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            changed = states.changed() => {
                if changed.is_err() {
                    return;
                }
                tell(&link);
            }
            event = events.recv() => {
                use rusthinq_server::Event as Transport;
                let uplink = match event {
                    Ok(AppEvent::Transport(Transport::BridgedCloudBound(id, generation, payload))) => {
                        Some((local(&id), Uplink::Bridged { generation, payload }))
                    }
                    // LG-005 traffic that never rides CLIP: the bridge speaks to LG as the
                    // device, so such a publish is relayed to LG verbatim on its own topic
                    // while the bridge is up, on the trust that a paired device is the
                    // operator's own appliance.
                    Ok(AppEvent::Transport(Transport::PublishIgnored(
                        id,
                        rusthinq_protocol::thinq2::Error::OutsideClip,
                        topic,
                        payload,
                    ))) => {
                        Some((local(&id), Uplink::OutsideClip { topic, payload }))
                    }
                    Ok(AppEvent::Transport(Transport::Data(id, data))) => {
                        Some((local(&id), Uplink::Data(data)))
                    }
                    Ok(AppEvent::Transport(Transport::Down(id, _))) => {
                        Some((local(&id), Uplink::Down))
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    Err(_) | Ok(AppEvent::Lost { .. }) => {
                        link.lost();
                        None
                    }
                    _ => None,
                };
                // What the event changed (a session, a Ready, a driver) first.
                tell(&link);
                if let Some((local, uplink)) = uplink {
                    link.uplink(&local, uplink);
                }
            }
        }
    }
}
