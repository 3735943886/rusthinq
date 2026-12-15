#![cfg(feature = "bridge")]
//! Composed bridge path: a local ThinQ2 appliance through the daemon's TLS front door, the
//! cloud owner and a fake LG service (HTTP account API and TLS MQTT). No real LG endpoint.
use rusthinq_app::{
    lifecycle_storage::Storage,
    pairing_storage::{Owner, Store},
    runtime::Event,
    tls_runtime::Service,
};
use rusthinq_bridge::{pairing::Material, passthrough};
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
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
    time::timeout,
};

mod support;
use support::lg::*;

#[tokio::test]
async fn bridged_thinq2_device_relays_through_fake_lg_cloud_and_gets_no_host_acks() {
    bridge_round_trips(false).await;
}

#[tokio::test]
async fn late_local_reconnection_ignores_events_accumulated_while_offline() {
    bridge_round_trips(true).await;
}

async fn bridge_round_trips(late_local: bool) {
    const EVENT_CAPACITY: usize = 256;
    let directory = tempfile::tempdir().unwrap();
    // The device is known as incarnation 1, and its cloud registration was adopted earlier.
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
    Store::open(&pairings, 8)
        .unwrap()
        .adopt(
            Owner {
                device: "d".into(),
                incarnation: 1,
                account: "user-1".into(),
            },
            material,
        )
        .unwrap();
    std::fs::write(
        directory.path().join("account.json"),
        json!({"schema":1,"credentials":{"country":"KR","refresh":"refresh"}}).to_string(),
    )
    .unwrap();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_address: SocketAddr = http_listener.local_addr().unwrap();
    let lg = tokio::spawn(lg_http(http_listener, "d"));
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

    let thin = FrontDoor::new(
        TlsConfig::default(),
        vec![
            authority()
                .server_identity("thin.example", TlsPolicy::Baseline)
                .unwrap(),
        ],
        None,
    )
    .unwrap();
    let local = FrontDoor::new(
        TlsConfig::default(),
        vec![
            authority()
                .server_identity("mqtt.example", TlsPolicy::Baseline)
                .unwrap(),
        ],
        None,
    )
    .unwrap();
    let thin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_address = local_listener.local_addr().unwrap();
    let relay =
        passthrough::Relay::new(Default::default(), Arc::new(passthrough::HttpsConnector)).unwrap();
    let service = Service::new(
        storage,
        Config {
            generation_floor: block.floor,
            generation_ceiling: block.ceiling,
            ..Config::default()
        },
        Arc::new(SystemClock),
        Duration::ZERO,
        EVENT_CAPACITY,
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
    let app = rusthinq_app::api::AppHandle::from(handle.clone());
    let connected = |app: &rusthinq_app::api::AppHandle| {
        app.cloud_devices()["devices"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["device"] == "d" && s["connected"] == true)
    };
    let mut events = handle.subscribe();
    let (stop, stopped) = watch::channel(false);
    let cloud_task = tokio::spawn(cloud.run(stopped.clone()));
    let task = tokio::spawn(service.serve((thin, thin_listener), (local, local_listener), stopped));

    let mut device = local_device(local_address, "d", &mut events).await;
    let frame = json!({"did":"d","cmd":"device_packet","data":rusthinq_protocol::thinq2::encode_hex(&rusthinq_protocol::aabb::wrap(&[0xf0,1,4]).unwrap())}).to_string();
    // Acks are the driver's (this device has none), so the host itself never answers.
    publish(&mut device, "clip/message/devices/d", frame.as_bytes()).await;
    nothing_pending(&mut device).await;

    timeout(Duration::from_secs(5), async {
        while !account.status().logged_in {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let inventory = app.cloud_inventory().await.unwrap();
    assert!(inventory.is_array());
    assert_eq!(inventory[0]["deviceId"], "d");
    assert_eq!(inventory[0]["alias"], "LG room");
    assert_eq!(account.inventory_snapshot().unwrap(), inventory);
    timeout(
        Duration::from_secs(5),
        app.cloud_device("d".into(), 1, "enable", json!({})),
    )
    .await
    .unwrap()
    .unwrap();

    let lg_acceptor = acceptor("localhost");
    let mut previous_end = None;
    let mut noise_device = None;
    for session in 0..if late_local { 2 } else { 3 } {
        let Ok(mut lg_mqtt) = timeout(
            Duration::from_secs(5),
            accept_tls(&cloud_listener, &lg_acceptor),
        )
        .await
        else {
            panic!(
                "session {session}: no reconnect; cloud status {}",
                app.cloud_devices()
            );
        };
        if let Some(ended) = previous_end {
            // A session that reached Ready resets the backoff: every reconnect waits ~1 s,
            // not 1, 2, 4 s.
            let waited = Instant::now().duration_since(ended);
            assert!(
                waited < Duration::from_millis(1800),
                "session {session}: {waited:?}"
            );
        }
        cloud_ready(&mut lg_mqtt).await;
        until(
            &mut events,
            |event| matches!(event, Event::CloudChanged { device } if device == "d"),
        )
        .await;
        timeout(Duration::from_secs(5), async {
            while !connected(&app) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        // Uplink: the appliance's bytes reach LG unchanged, and no local ACK is sent.
        publish(&mut device, "clip/message/devices/d", frame.as_bytes()).await;
        let (topic, uplink, _) = published(&packet(&mut lg_mqtt).await);
        assert_eq!(topic, "lg/up");
        // As 0.1's sendClip (rethink Connection.sendClip): the packet is kept, mid/kind are
        // restamped by the cloud session.
        let uplink: Value = serde_json::from_slice(&uplink).unwrap();
        let sent: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(
            (&uplink["cmd"], &uplink["data"], &uplink["did"]),
            (&sent["cmd"], &sent["data"], &sent["did"])
        );
        assert_eq!(uplink["kind"], "MODEL");
        assert!(uplink["mid"].is_u64());
        nothing_pending(&mut device).await;

        // Downlink: an LG command reaches the appliance byte for byte.
        let command = br#"{"did":"d","mid":999,"cmd":"reqUniversalCtrl","data":{"messageId":"m"}}"#;
        publish(&mut lg_mqtt, "lg/down", command).await;
        let (topic, delivered, _) = published(&packet(&mut device).await);
        assert_eq!(topic, "lime/devices/d");
        assert_eq!(delivered.strip_suffix(&[0]).unwrap_or(&delivered), command);
        // Without a driver to ack, LG's own acks reach the appliance.
        let ack = br#"{"did":"d","mid":1000,"cmd":"ack","type":1,"data":"AA08F000C5043EBB"}"#;
        publish(&mut lg_mqtt, "lg/down", ack).await;
        let (_, delivered, _) = published(&packet(&mut device).await);
        assert_eq!(delivered.strip_suffix(&[0]).unwrap_or(&delivered), ack);

        // LG drops the connection: the appliance is served locally again.
        drop(lg_mqtt);
        timeout(Duration::from_secs(5), async {
            while connected(&app) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        previous_end = Some(Instant::now());
        publish(&mut device, "clip/message/devices/d", frame.as_bytes()).await;
        nothing_pending(&mut device).await;
        if late_local && session == 0 {
            // The completed first cloud session proves the supervisor has started.
            // Remove its local session so it cannot subscribe/start a new cloud
            // session partway through the flood, regardless of backoff timing.
            drop(device);
            // The runtime folds the transport's Down into the lifecycle: the app sees the
            // device lose its session, not a Down event.
            until(&mut events, |event| {
                matches!(
                    event,
                    Event::Lifecycle(rusthinq_lifecycle::Action::Changed(device))
                        if device.entry.id == "d" && device.session.is_none()
                )
            })
            .await;
            assert!(
                handle
                    .snapshot()
                    .iter()
                    .find(|d| d.entry.id == "d")
                    .unwrap()
                    .session
                    .is_none()
            );
            let mut noise = local_device(local_address, "noise", &mut events).await;
            let noise_frame = json!({"did":"noise","cmd":"device_packet","data":rusthinq_protocol::thinq2::encode_hex(&rusthinq_protocol::aabb::wrap(&[0xf0,1,4]).unwrap())}).to_string();
            let mut lag_probe = handle.subscribe();
            for _ in 0..=EVENT_CAPACITY {
                publish(
                    &mut noise,
                    "clip/message/devices/noise",
                    noise_frame.as_bytes(),
                )
                .await;
                // App-level acknowledgement of each individual packet prevents
                // overflowing the transport queue and proves broadcast emission.
                timeout(Duration::from_secs(5), async {
                    loop {
                        match events.recv().await.unwrap() {
                            Event::Transport(rusthinq_server::Event::Data(id, _))
                                if id.device == "noise" =>
                            {
                                break;
                            }
                            Event::Lost { .. } => {
                                panic!("transport events lost while creating app backlog")
                            }
                            _ => {}
                        }
                    }
                })
                .await
                .unwrap();
            }
            assert!(
                matches!(lag_probe.try_recv(), Err(broadcast::error::TryRecvError::Lagged(n)) if n > 0),
                "the app broadcast must actually overflow an unread receiver"
            );
            assert!(!connected(&app));
            assert!(
                handle
                    .snapshot()
                    .iter()
                    .find(|d| d.entry.id == "d")
                    .unwrap()
                    .session
                    .is_none()
            );
            device = local_device(local_address, "d", &mut events).await;
            noise_device = Some(noise);
            // This scenario measures correctness after a local reconnect; the
            // original test above retains the cloud-only backoff timing check.
            previous_end = None;
        }
    }

    // Logout ends cloud access: no further LG connection is attempted.
    account.logout().await.unwrap();
    assert!(account.inventory_snapshot().is_none());
    assert!(
        timeout(Duration::from_millis(2500), cloud_listener.accept())
            .await
            .is_err()
    );

    drop(noise_device);
    stop.send_replace(true);
    timeout(Duration::from_secs(5), cloud_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    lg.abort();
}

/// A refusal while pairing only reads can be retried right away. Once the registering request has
/// gone out, the attempt stays owned until it is reconciled.
#[tokio::test]
async fn pairing_failure_before_any_change_leaves_nothing_owned() {
    let dir = tempfile::tempdir().unwrap();
    let mut storage = Storage::open(&dir.path().join("devices.json"), 8).unwrap();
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
    let server = rusthinq_server::Server::new(Default::default()).unwrap();
    let runtime =
        rusthinq_app::runtime::Runtime::new(storage, server.handle(), Duration::ZERO, 32).unwrap();
    std::fs::write(
        dir.path().join("account.json"),
        json!({"schema":1,"credentials":{"country":"KR","refresh":"refresh"}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let lg_inventory = Arc::new(std::sync::Mutex::new(vec!["refuse-list".to_owned()]));
    let lg = tokio::spawn(lg_http_with(listener, lg_inventory.clone()));
    let (account, account_runtime) =
        rusthinq_app::cloud_account::open(dir.path().join("account.json"))
            .await
            .unwrap();
    let account_runtime = account_runtime
        .with_test_service(
            "https://lg.test/gateway",
            authority().certificate_pem(),
            &["lg.test"],
            address,
        )
        .unwrap();
    let broker = rusthinq_server::mqtt::Broker::sharing(server.handle(), Arc::new(SystemClock));
    let relay =
        passthrough::Relay::new(Default::default(), Arc::new(passthrough::HttpsConnector)).unwrap();
    let (handle, cloud) = rusthinq_app::cloud_devices::Runtime::open(
        dir.path().join("pairings.json"),
        account_runtime,
        runtime.handle(),
        server.handle(),
        broker.handle(),
        relay,
    )
    .await
    .unwrap();
    let (stop, stopped) = watch::channel(false);
    let cloud_task = tokio::spawn(cloud.run(stopped));
    timeout(Duration::from_secs(5), async {
        while !account.status().logged_in {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pair = || {
        rusthinq_app::cloud_devices::Operation::Pair(rusthinq_cloud::link::Pair {
            device: "d".into(),
            incarnation: 1,
            alias: Some("Model".into()),
            device_type: Some("401".into()),
            model: Some("Model".into()),
            thinq2: Some(false),
        })
    };

    handle.operate(pair()).await.unwrap_err();
    assert!(handle.snapshot().is_empty());

    *lg_inventory.lock().unwrap() = vec!["refuse-add".to_owned()];
    handle.operate(pair()).await.unwrap_err();
    assert_eq!(handle.snapshot().len(), 1);
    lg_inventory.lock().unwrap().clear();
    let owned = handle.operate(pair()).await.unwrap_err();
    assert_eq!(owned.kind, "already_exists");

    stop.send_replace(true);
    timeout(Duration::from_secs(5), cloud_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    lg.abort();
}

#[tokio::test]
async fn device_deleted_from_the_account_is_unpaired_and_pairing_registers_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut storage = Storage::open(&dir.path().join("devices.json"), 8).unwrap();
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
    let server = rusthinq_server::Server::new(Default::default()).unwrap();
    let runtime =
        rusthinq_app::runtime::Runtime::new(storage, server.handle(), Duration::ZERO, 32).unwrap();
    let path = dir.path().join("pairings.json");
    let material = Material::ThinQ1 {
        http_server: "https://lg.test/api".into(),
        rti_server: "localhost:5222".into(),
    };
    {
        let mut store = Store::open(&path, 8).unwrap();
        store
            .adopt(
                Owner {
                    device: "d".into(),
                    incarnation: 1,
                    account: "user-1".into(),
                },
                material.clone(),
            )
            .unwrap();
        let attempt = store.snapshot()[0].attempt.clone();
        store.set_enabled(&attempt, true).unwrap();
    }
    std::fs::write(
        dir.path().join("account.json"),
        json!({"schema":1,"credentials":{"country":"KR","refresh":"refresh"}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let lg_inventory = Arc::new(std::sync::Mutex::new(vec!["some-other-device".to_owned()]));
    let lg = tokio::spawn(lg_http_with(listener, lg_inventory.clone()));
    let (account, account_runtime) =
        rusthinq_app::cloud_account::open(dir.path().join("account.json"))
            .await
            .unwrap();
    let account_runtime = account_runtime
        .with_test_service(
            "https://lg.test/gateway",
            authority().certificate_pem(),
            &["lg.test"],
            address,
        )
        .unwrap();
    let broker = rusthinq_server::mqtt::Broker::sharing(server.handle(), Arc::new(SystemClock));
    let relay =
        passthrough::Relay::new(Default::default(), Arc::new(passthrough::HttpsConnector)).unwrap();
    let (handle, cloud) = rusthinq_app::cloud_devices::Runtime::open(
        path.clone(),
        account_runtime,
        runtime.handle(),
        server.handle(),
        broker.handle(),
        relay,
    )
    .await
    .unwrap();
    let (stop, stopped) = watch::channel(false);
    let cloud_task = tokio::spawn(cloud.run(stopped));
    // Any bridge operation brings the next account check forward. Each one returns only after
    // the check before it, so this waits for the first absence to be seen, then confirms it.
    let mut checks = account.inventory_updates();
    timeout(Duration::from_secs(5), checks.changed())
        .await
        .unwrap()
        .unwrap();
    let resume = || rusthinq_app::cloud_devices::Operation::Enable {
        device: "d".into(),
        incarnation: 1,
        enabled: true,
    };
    // Listed again before the second check: the first absence is forgotten.
    lg_inventory.lock().unwrap().push("d".into());
    checks.borrow_and_update();
    handle.operate(resume()).await.unwrap();
    timeout(Duration::from_secs(5), checks.changed())
        .await
        .unwrap()
        .unwrap();
    lg_inventory.lock().unwrap().retain(|id| id != "d");
    checks.borrow_and_update();
    handle.operate(resume()).await.unwrap();
    timeout(Duration::from_secs(5), checks.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(handle.snapshot().len(), 1);
    handle.operate(resume()).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !handle.snapshot().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Reconciliation publishes its existing read; snapshots issue no additional LG I/O.
    let inventory = account.inventory_snapshot().unwrap();
    assert_eq!(inventory[0]["alias"], "LG room");
    let mut updates = account.inventory_updates();
    account.publish_inventory("wrong-account", 0, json!([]));
    account.publish_inventory("user-1", u64::MAX, json!([]));
    assert!(!updates.has_changed().unwrap());
    assert_eq!(account.inventory_snapshot().unwrap(), inventory);
    updates.borrow_and_update();
    handle
        .operate(rusthinq_app::cloud_devices::Operation::Pair(
            rusthinq_cloud::link::Pair {
                device: "d".into(),
                incarnation: 1,
                alias: Some("Model".into()),
                device_type: Some("401".into()),
                model: Some("Model".into()),
                thinq2: Some(false),
            },
        ))
        .await
        .unwrap();
    assert!(lg_inventory.lock().unwrap().iter().any(|id| id == "d"));
    stop.send_replace(true);
    timeout(Duration::from_secs(5), cloud_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let restored = Store::open(&path, 8).unwrap().snapshot();
    assert_eq!(restored.len(), 1);
    assert!(restored[0].enabled);
    assert!(restored[0].material.is_some());
    assert_eq!(restored[0].attempt.owner.account, "user-1");
    server.shutdown().await;
    lg.abort();
}
