#![cfg(feature = "bridge")]
//! The scenarios every host of the LG bridge must pass, through the daemon's host.
//! `rusthinq-wasm/js/lg-conformance.test.mjs` runs the same file through the wasm host.
use rusthinq_app::{
    api::AppHandle,
    lifecycle_storage::Storage,
    pairing_storage::{Owner, Store},
    tls_runtime::Service,
};
use rusthinq_bridge::{account, pairing::Material, passthrough};
use rusthinq_lifecycle::{Entry, Ledger};
use rusthinq_protocol::lg_compat::TlsPolicy;
use rusthinq_server::{
    Config,
    mqtt::SystemClock,
    tls::{Config as TlsConfig, FrontDoor},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, WriteHalf},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_openssl::SslStream;

mod support;
use support::lg::*;

const SCENARIOS: &str = include_str!("../../../core/rusthinq-cloud/tests/bridge-scenarios.json");

type Trace = Arc<Mutex<Vec<String>>>;
type Writer = Arc<tokio::sync::Mutex<WriteHalf<SslStream<TcpStream>>>>;

enum Control {
    Command(String),
    Drop,
}

/// LG's MQTT side: accepts each connection, provisions it, records what it receives and, on
/// request, sends a command or closes the current connection.
async fn fake_lg(
    listener: TcpListener,
    trace: Trace,
    mut control: mpsc::UnboundedReceiver<Control>,
) {
    let acceptor = acceptor("localhost");
    let mut current: Option<(Writer, JoinHandle<()>)> = None;
    loop {
        tokio::select! {
            stream = accept_tls(&listener, &acceptor) => {
                trace.lock().unwrap().push("lg connect".into());
                let (reader, writer) = tokio::io::split(stream);
                let writer = Arc::new(tokio::sync::Mutex::new(writer));
                let serving = tokio::spawn(serve_lg(reader, writer.clone(), trace.clone()));
                current = Some((writer, serving));
            }
            Some(control) = control.recv() => {
                let Some((writer, serving)) = current.as_ref() else { continue };
                match control {
                    Control::Command(cmd) => {
                        let payload = json!({"did":"d","cmd":cmd}).to_string();
                        publish(&mut *writer.lock().await, "lg/down", payload.as_bytes()).await;
                    }
                    Control::Drop => {
                        serving.abort();
                        let _ = writer.lock().await.shutdown().await;
                        current = None;
                        trace.lock().unwrap().push("lg closed".into());
                    }
                }
            }
        }
    }
}
async fn serve_lg(
    mut reader: tokio::io::ReadHalf<SslStream<TcpStream>>,
    writer: Writer,
    trace: Trace,
) {
    while let Some(packet) = try_packet(&mut reader).await {
        let mut writer = writer.lock().await;
        let reply: Option<Vec<u8>> = match packet[0] >> 4 {
            1 => Some(vec![0x20, 2, 0, 0]),
            8 => Some(vec![0x90, 3, packet[2], packet[3], 1]),
            12 => Some(vec![0xd0, 0]),
            3 => {
                let (topic, payload, id) = published(&packet);
                let payload = payload.strip_suffix(&[0]).unwrap_or(&payload);
                let message: Value = serde_json::from_slice(payload).unwrap_or_default();
                let cmd = message["cmd"].as_str().unwrap_or_default().to_owned();
                trace.lock().unwrap().push(format!("lg {topic} {cmd}"));
                if let Some(id) = id {
                    let id = id.to_be_bytes();
                    let _ = writer.write_all(&[0x40, 2, id[0], id[1]]).await;
                }
                if cmd == "preDeploy" {
                    let done = br#"{"did":"d","mid":8,"cmd":"completeProvisioning"}"#;
                    publish(&mut *writer, "lg/down", done).await;
                }
                None
            }
            _ => None,
        };
        if let Some(reply) = reply
            && writer.write_all(&reply).await.is_err()
        {
            break;
        }
    }
    trace.lock().unwrap().push("lg closed".into());
}

/// The appliance `d`: what it receives from the bridge is traced as `appliance <cmd>`.
struct Appliance {
    writer: WriteHalf<SslStream<TcpStream>>,
    reader: JoinHandle<()>,
}

struct Rig {
    trace: Trace,
    seen: usize,
    connected: bool,
    app: AppHandle,
    account: account::Handle,
    events: broadcast::Receiver<rusthinq_app::runtime::Event>,
    local: SocketAddr,
    lg: mpsc::UnboundedSender<Control>,
    appliance: Option<Appliance>,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<std::io::Result<()>>>,
    servers: Vec<JoinHandle<()>>,
    _directory: tempfile::TempDir,
}

impl Rig {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let trace = Trace::default();
        let mut storage = Storage::open(&directory.path().join("devices.json"), 8).unwrap();
        storage
            .save(&Ledger {
                revision: 1,
                next_incarnation: 2,
                entries: vec![Entry {
                    id: "d".into(),
                    incarnation: 1,
                    last_generation: 0,
                }],
            })
            .unwrap();
        let block = storage.reserve_generations(64).unwrap();
        let cloud_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (certificate, private_key) = client_identity();
        let material = Material::ThinQ2 {
            country: "KR".into(),
            api_server: "https://lg.test/api".into(),
            mqtt_server: format!(
                "ssl://localhost:{}",
                cloud_listener.local_addr().unwrap().port()
            ),
            ca_certificate: authority().certificate_pem().into(),
            private_key,
            certificate,
            pub_topic: "lg/up".into(),
            prov_topic: "lg/provision".into(),
            sub_topic: "lg/down".into(),
        };
        let pairings = directory.path().join("pairings.json");
        let owner = Owner {
            device: "d".into(),
            incarnation: 1,
            account: "user-1".into(),
        };
        Store::open(&pairings, 8)
            .unwrap()
            .adopt(owner, material)
            .unwrap();
        std::fs::write(
            directory.path().join("account.json"),
            json!({"schema":1,"credentials":{"country":"KR","refresh":"refresh"}}).to_string(),
        )
        .unwrap();

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_address = http_listener.local_addr().unwrap();
        let inventory = Arc::new(Mutex::new(vec!["d".to_owned()]));
        let (lg, control) = mpsc::unbounded_channel();
        let servers = vec![
            tokio::spawn(lg_http_traced(http_listener, inventory, trace.clone())),
            tokio::spawn(fake_lg(cloud_listener, trace.clone(), control)),
        ];
        let (account, account_runtime) =
            rusthinq_app::cloud_account::open(directory.path().join("account.json"))
                .await
                .unwrap();
        let account_runtime = account_runtime
            .with_test_service(
                "https://lg.test/gateway",
                authority().certificate_pem(),
                &["lg.test"],
                http_address,
            )
            .unwrap();
        let door = |name: &str| {
            let identity = authority()
                .server_identity(name, TlsPolicy::Baseline)
                .unwrap();
            FrontDoor::new(TlsConfig::default(), vec![identity], None).unwrap()
        };
        let thin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = local_listener.local_addr().unwrap();
        let relay =
            passthrough::Relay::new(Default::default(), Arc::new(passthrough::HttpsConnector))
                .unwrap();
        let service = Service::new(
            storage,
            Config {
                generation_floor: block.floor,
                generation_ceiling: block.ceiling,
                ..Config::default()
            },
            Arc::new(SystemClock),
            Duration::ZERO,
            256,
            None,
        )
        .unwrap()
        .with_firmware(relay.clone());
        service
            .handle()
            .attach_cloud_account(account.clone())
            .unwrap();
        let (service, cloud) = service
            .with_cloud_devices(pairings, account_runtime, relay)
            .await
            .unwrap();
        let handle = service.handle();
        let app = AppHandle::from(handle.clone());
        let events = handle.subscribe();
        let (stop, stopped) = watch::channel(false);
        let tasks = vec![
            tokio::spawn(cloud.run(stopped.clone())),
            tokio::spawn(service.serve(
                (door("thin.example"), thin_listener),
                (door("mqtt.example"), local_listener),
                stopped,
            )),
        ];
        timeout(Duration::from_secs(5), async {
            while !account.status().logged_in {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("signed in");
        // Paired and enabled, as every scenario starts.
        app.cloud_device("d".into(), 1, "enable", json!({}))
            .await
            .unwrap();
        let seen = trace.lock().unwrap().len();
        let mut rig = Self {
            seen,
            trace,
            connected: false,
            app,
            account,
            events,
            local,
            lg,
            appliance: None,
            stop,
            tasks,
            servers,
            _directory: directory,
        };
        rig.status();
        rig
    }

    /// `bridge connected` / `bridge disconnected` as `d`'s status changes.
    fn status(&mut self) {
        let status = self.app.cloud_devices();
        let connected = status["devices"].as_array().is_some_and(|d| {
            d.iter()
                .any(|s| s["device"] == "d" && s["connected"] == true)
        });
        if connected != self.connected {
            let entry = if connected {
                "connected"
            } else {
                "disconnected"
            };
            self.trace.lock().unwrap().push(format!("bridge {entry}"));
            self.connected = connected;
        }
    }

    async fn run(&mut self, step: &Value) {
        let operation = |action: &'static str| {
            let app = self.app.clone();
            async move {
                app.cloud_device("d".into(), 1, action, json!({}))
                    .await
                    .unwrap_or_else(|e| panic!("{action}: {e:?}"));
            }
        };
        if step["connect"] == true {
            let device = local_device(self.local, "d", &mut self.events).await;
            let (mut reader, writer) = tokio::io::split(device);
            let trace = self.trace.clone();
            let reader = tokio::spawn(async move {
                while let Some(packet) = try_packet(&mut reader).await {
                    if packet[0] >> 4 == 3 {
                        let (_, payload, _) = published(&packet);
                        let payload = payload.strip_suffix(&[0]).unwrap_or(&payload);
                        let message: Value = serde_json::from_slice(payload).unwrap_or_default();
                        let cmd = message["cmd"].as_str().unwrap_or_default();
                        trace.lock().unwrap().push(format!("appliance {cmd}"));
                    }
                }
            });
            self.appliance = Some(Appliance { writer, reader });
        } else if step["leave"] == true {
            let appliance = self.appliance.take().expect("an appliance");
            appliance.reader.abort();
            drop(appliance.writer);
        } else if let Some(cmd) = step["report"].as_str() {
            let appliance = self.appliance.as_mut().expect("an appliance");
            let message = json!({"did":"d","cmd":cmd}).to_string();
            publish(
                &mut appliance.writer,
                "clip/message/devices/d",
                message.as_bytes(),
            )
            .await;
        } else if let Some(cmd) = step["lg_command"].as_str() {
            self.lg.send(Control::Command(cmd.into())).unwrap();
        } else if step["lg_drop"] == true {
            self.lg.send(Control::Drop).unwrap();
        } else if step["enable"] == true {
            operation("enable").await;
        } else if step["disable"] == true {
            operation("disable").await;
        } else if step["unpair"] == true {
            operation("unpair").await;
        } else if step["logout"] == true {
            self.account.logout().await.unwrap();
        } else if step["stop"] == true {
            self.stop.send_replace(true);
            for task in self.tasks.drain(..) {
                timeout(Duration::from_secs(5), task)
                    .await
                    .expect("stopped")
                    .unwrap()
                    .unwrap();
            }
        } else if let Some(ms) = step["quiet"].as_u64() {
            sleep(Duration::from_millis(ms)).await;
        } else {
            panic!("unknown step {step}");
        }
    }

    fn missing(&self, entries: &[Value]) -> Vec<String> {
        let mut left: Vec<String> = entries
            .iter()
            .map(|e| e.as_str().unwrap().to_owned())
            .collect();
        for entry in &self.trace.lock().unwrap()[self.seen..] {
            if let Some(at) = left.iter().position(|e| e == entry) {
                left.remove(at);
            }
        }
        left
    }

    async fn expect(&mut self, entries: &[Value], what: &str) {
        for _ in 0..1000 {
            self.status();
            if self.missing(entries).is_empty() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        let trace = self.trace.lock().unwrap()[self.seen..].to_vec();
        assert_eq!(
            self.missing(entries),
            Vec::<String>::new(),
            "{what}: {trace:?}"
        );
        self.seen = self.trace.lock().unwrap().len();
    }

    fn new_entries(&self) -> Vec<String> {
        self.trace.lock().unwrap()[self.seen..].to_vec()
    }
}
impl Drop for Rig {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
        if let Some(appliance) = &self.appliance {
            appliance.reader.abort();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bridge_scenarios() {
    let file: Value = serde_json::from_str(SCENARIOS).unwrap();
    for scenario in file["scenarios"].as_array().unwrap() {
        let name = scenario["name"].as_str().unwrap();
        let mut rig = Rig::open().await;
        for (index, step) in scenario["steps"].as_array().unwrap().iter().enumerate() {
            let what = format!("{name}: step {index} {step}");
            timeout(Duration::from_secs(15), rig.run(step))
                .await
                .unwrap_or_else(|_| panic!("{what}: did not end"));
            if step["quiet"].is_u64() {
                rig.status();
                assert_eq!(rig.new_entries(), Vec::<String>::new(), "{what}");
            }
            let expect = step["expect"].as_array().cloned().unwrap_or_default();
            rig.expect(&expect, &what).await;
        }
    }
}
