#![cfg(feature = "scripting")]
//! The scenarios every runtime host must pass, through the daemon's host.
//! `rusthinq-wasm/js/conformance.test.mjs` runs the same file through the wasm host.
use rusthinq_app::{
    lifecycle_storage::Storage,
    runtime::{Event, Handle, Runtime},
};
use rusthinq_lifecycle::{Action, SessionKey};
use rusthinq_protocol::mqtt;
use rusthinq_server::{
    Config,
    mqtt::{Broker, SystemClock},
};
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::{broadcast, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

const SCENARIOS: &str = include_str!("../../../core/rusthinq-runtime/tests/host-scenarios.json");
const LIMIT: Duration = Duration::from_secs(3);

struct Run {
    broker: Broker,
    handle: Handle,
    events: broadcast::Receiver<Event>,
    stop: watch::Sender<bool>,
    app: Option<JoinHandle<std::io::Result<()>>>,
}
struct Rig {
    directory: tempfile::TempDir,
    grace: Duration,
    run: Run,
    peers: HashMap<String, (DuplexStream, String)>,
    /// The last known target of each device, for requests after its session is gone.
    scripts: HashMap<String, (SessionKey, u64)>,
    incarnations: HashMap<String, u64>,
    trace: Vec<String>,
}

fn open(directory: &std::path::Path, grace: Duration) -> Run {
    let storage = Storage::open(&directory.join("devices.json"), 8).unwrap();
    let config = Config {
        generation_floor: storage.state().generation_floor,
        ..Config::default()
    };
    let broker = Broker::new(config, Arc::new(SystemClock)).unwrap();
    let runtime = Runtime::new_mqtt(storage, broker.handle(), grace, 256)
        .unwrap()
        .with_drivers(rusthinq_app::drivers::Config {
            directory: directory.join("drivers"),
            topic_prefix: "rusthinq".into(),
            limits: Default::default(),
            bindings: Default::default(),
            watch: false,
        })
        .unwrap();
    let handle = runtime.handle();
    let events = handle.subscribe();
    let (stop, stopped) = watch::channel(false);
    let app = Some(tokio::spawn(runtime.run(stopped)));
    Run {
        broker,
        handle,
        events,
        stop,
        app,
    }
}
fn entry(event: Event) -> Option<String> {
    Some(match event {
        Event::Lifecycle(Action::Online { id, .. }) => format!("online {id}"),
        Event::Lifecycle(Action::Offline { id, .. }) => format!("offline {id}"),
        Event::Lifecycle(Action::Removed { id, .. }) => format!("removed {id}"),
        Event::Lifecycle(Action::ForgetFailed { id, .. }) => format!("forget_failed {id}"),
        Event::ScriptOutput { context, payload } => {
            format!("publish {} {payload}", context.device)
        }
        _ => return None,
    })
}
fn ended<T, E>(result: Result<T, E>) -> &'static str {
    if result.is_ok() { "ok" } else { "error" }
}

impl Rig {
    fn new(grace: Duration, driver: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join("drivers")).unwrap();
        std::fs::write(directory.path().join("drivers/MODEL.rhai"), driver).unwrap();
        let run = open(directory.path(), grace);
        Self {
            directory,
            grace,
            run,
            peers: HashMap::new(),
            scripts: HashMap::new(),
            incarnations: HashMap::new(),
            trace: Vec::new(),
        }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.directory.path().join(name)
    }
    fn remember(&mut self) {
        for (id, (session, generation, _)) in self.run.handle.script_states() {
            self.scripts.insert(id, (session, generation));
        }
        for device in self.run.handle.snapshot() {
            self.incarnations
                .insert(device.entry.id, device.entry.incarnation);
        }
    }
    async fn stop(&mut self) -> &'static str {
        self.run.broker.stop();
        self.run.stop.send_replace(true);
        let app = self.run.app.take().unwrap();
        let _ = timeout(LIMIT, app).await.expect("stop ends").unwrap();
        while let Ok(event) = self.run.events.try_recv() {
            self.trace.extend(entry(event));
        }
        "ok"
    }
    async fn step(&mut self, step: &Value) -> &'static str {
        let text = |name: &str| step[name].as_str().map(str::to_owned);
        if self.run.app.is_some() {
            self.remember();
        }
        let handle = self.run.handle.clone();
        if let Some(name) = text("connect") {
            let device = text("device").unwrap();
            let peer = self.provision(&device).await;
            self.peers.insert(name, (peer, device));
        } else if let Some(name) = text("disconnect") {
            let (peer, device) = self.peers.remove(&name).unwrap();
            drop(peer);
            timeout(LIMIT, async {
                while handle
                    .snapshot()
                    .iter()
                    .any(|known| known.entry.id == device && known.session.is_some())
                {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("session gone");
        } else if let Some(name) = text("packet") {
            let (peer, device) = self.peers.get_mut(&name).unwrap();
            let body = json!({"did":device,"cmd":"device_packet","type":2,"data":step["data"]});
            publish(peer, &format!("clip/message/devices/{device}"), body).await;
        } else if let Some(device) = text("command") {
            let Some((session, generation)) = self.target(&device) else {
                return "error";
            };
            let input = json!({"prop":step["prop"],"value":step["value"]}).to_string();
            let call = handle.invoke_script(device, session, generation, "__command".into(), input);
            return ended(timeout(LIMIT, call).await.expect("command ends"));
        } else if let Some(device) = text("reload") {
            let (session, generation) = self.target(&device).unwrap();
            let call = handle.reload_configured_driver(device, session, generation);
            return ended(timeout(LIMIT, call).await.expect("reload ends"));
        } else if let Some(device) = text("forget") {
            let Some(incarnation) = self.incarnations.get(&device).copied() else {
                return "error";
            };
            let call = handle.forget_scoped(device, incarnation);
            return ended(timeout(LIMIT, call).await.expect("forget ends"));
        } else if let Some(source) = text("source") {
            std::fs::write(self.path("drivers/MODEL.rhai"), source).unwrap();
        } else if step["break_store"] == true {
            std::fs::remove_file(self.path("devices.json")).unwrap();
            std::fs::create_dir(self.path("devices.json")).unwrap();
        } else if step["restart"] == true {
            self.stop().await;
            self.scripts.clear();
            self.incarnations.clear();
            self.peers.clear();
            // The old handle keeps nothing of the store open.
            self.run = open(self.directory.path(), self.grace);
        } else if step["stop"] == true {
            return self.stop().await;
        } else if let Some(ms) = step["quiet"].as_u64() {
            sleep(Duration::from_millis(ms)).await;
        } else {
            panic!("unknown step {step}");
        }
        "ok"
    }
    /// A driver that is attached, or after a stop the last one that was.
    fn target(&self, device: &str) -> Option<(SessionKey, u64)> {
        if self.run.app.is_some() {
            let states = self.run.handle.script_states();
            return states.get(device).map(|(s, g, _)| (*s, *g));
        }
        self.scripts.get(device).copied()
    }
    /// Exactly these entries come next.
    async fn expect(&mut self, entries: &[String], what: &str) {
        let _ = timeout(LIMIT, async {
            while self.trace.len() < entries.len() {
                match self.run.events.recv().await {
                    Ok(event) => self.trace.extend(entry(event)),
                    Err(_) => return,
                }
            }
        })
        .await;
        while let Ok(event) = self.run.events.try_recv() {
            self.trace.extend(entry(event));
        }
        assert_eq!(std::mem::take(&mut self.trace), entries, "{what}");
    }
    async fn provision(&self, device: &str) -> DuplexStream {
        let (stream, mut peer) = tokio::io::duplex(8192);
        let broker = self.run.broker.clone();
        tokio::spawn(async move { broker.run(stream).await });
        connect(&mut peer, device).await;
        publish(
            &mut peer,
            &format!("clip/provisioning/devices/{device}"),
            json!({"did":device,"cmd":"deploy","kind":"MODEL","data":{}}),
        )
        .await;
        packet(&mut peer).await;
        publish(
            &mut peer,
            &format!("clip/message/devices/{device}"),
            json!({"did":device,"cmd":"completeProvisioning_ack"}),
        )
        .await;
        peer
    }
}

#[tokio::test]
async fn daemon_host_passes_every_scenario() {
    let file: Value = serde_json::from_str(SCENARIOS).unwrap();
    let grace = Duration::from_millis(file["grace_ms"].as_u64().unwrap());
    for scenario in file["scenarios"].as_array().unwrap() {
        let mut rig = Rig::new(grace, file["driver"].as_str().unwrap());
        for step in scenario["steps"].as_array().unwrap() {
            let what = format!("{}: {step}", scenario["name"]);
            let expected = step["result"].as_str().unwrap_or("ok");
            assert_eq!(rig.step(step).await, expected, "{what}");
            let entries: Vec<String> = step["expect"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|entry| entry.as_str().unwrap().into())
                .collect();
            rig.expect(&entries, &what).await;
        }
        sleep(Duration::from_millis(100)).await;
        rig.expect(&[], "after the last step").await;
    }
}

async fn packet(peer: &mut DuplexStream) -> Vec<u8> {
    timeout(LIMIT, async {
        let mut bytes = vec![peer.read_u8().await.unwrap()];
        loop {
            if let Some(total) = mqtt::length(&bytes, 8192).unwrap() {
                let offset = bytes.len();
                bytes.resize(total, 0);
                peer.read_exact(&mut bytes[offset..]).await.unwrap();
                return bytes;
            }
            bytes.push(peer.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap()
}
async fn publish(peer: &mut DuplexStream, topic: &str, value: Value) {
    peer.write_all(&mqtt::publish(topic, value.to_string().as_bytes(), 8192).unwrap())
        .await
        .unwrap();
}
async fn connect(peer: &mut DuplexStream, device: &str) {
    let hello = [0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 1, b'x'];
    peer.write_all(&mqtt::frame(0x10, &hello, 8192).unwrap())
        .await
        .unwrap();
    assert_eq!(packet(peer).await, [0x20, 2, 0, 0]);
    let topic = format!("lime/devices/{device}");
    let mut body = vec![0, 1, 0, topic.len() as u8];
    body.extend_from_slice(topic.as_bytes());
    body.push(0);
    peer.write_all(&mqtt::frame(0x82, &body, 8192).unwrap())
        .await
        .unwrap();
    assert_eq!(packet(peer).await, [0x90, 3, 0, 1, 0]);
}
