use rusthinq_bridge::pairing::Validate;
use rusthinq_tools::{Client, capture_event, decode, encode, mcp, read_capture};
use serde_json::json;
#[test]
fn management_endpoints_and_offline_bounds() {
    assert!(Client::new("http://example.com/", None, None).is_err());
    assert!(Client::new("http://localhost:8080/", None, None).is_ok());
    assert!(Client::new("https://user:secret@example.com/", None, None).is_err());
    assert!(Client::new("https://example.com/?token=secret", None, None).is_err());
    assert!(encode(&json!({"protocol":"tlv","tlv":[{"t":1024,"v":1}]})).is_err());
    assert!(encode(&json!({"protocol":"tlv","tlv":[{"t":1,"v":16777216}]})).is_err());
    assert_eq!(decode(&json!({"hex":"zz"})).unwrap()["protocol"], "Unknown");
}
#[test]
fn legacy_capture_and_actual_send_observation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capture.jsonl");
    std::fs::write(&path,"{\"k\":\"note\",\"text\":\"old\"}\n{\"k\":\"rx\",\"hex\":\"aabb\"}\n{\"k\":\"tx\",\"type\":\"packet\",\"hex\":\"0011\"}\n").unwrap();
    let result = read_capture(&json!({"path":path,"type":"packet","offset":1})).unwrap();
    assert_eq!(result["events"].as_array().unwrap().len(), 1);
    assert_eq!(result["events"][0]["hex"], "0011");
    let event = capture_event(&json!({"type":"sent","device":"d","hex":"0011"}), "d").unwrap();
    assert_eq!(event["k"], "tx");
    assert!(capture_event(&json!({"type":"sent","device":"other","hex":"0011"}), "d").is_none());
}
#[tokio::test]
async fn mcp_notifications_offline_tools_and_explicit_injection() {
    let mut client = None;
    assert!(
        mcp::dispatch(
            &mut client,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        )
        .await
        .is_none()
    );
    let reply=mcp::dispatch(&mut client,json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"inject","arguments":{"device_id":"d","hex":"00","inject_ok":false}}})).await.unwrap();
    assert_eq!(reply["result"]["isError"], true);
    let reply = mcp::dispatch(
        &mut client,
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    )
    .await
    .unwrap();
    assert!(
        reply["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["name"] == "read_capture")
    );
}

#[test]
fn migration_stages_preserves_secrets_and_refuses_unsupported_cutover() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("old.toml");
    let state = dir.path().join("state");
    std::fs::create_dir(&state).unwrap();
    let original = "hostname='rusthinq.lan'\nhttps_port=443\nmqtts_port=8883\nthinq1_port=47878\n[bridge]\nstorage_path='state'\n";
    std::fs::write(&source, original).unwrap();
    let credential = "{\"refreshToken\":\"private-secret\",\"env\":{\"countryCode\":\"KR\"}}";
    std::fs::write(state.join("oauth2.json"), credential).unwrap();
    std::fs::write(
        state.join("device_d.json"),
        br#"{"httpServer":"https://api.example","rtiServer":"cloud.example:5222"}"#,
    )
    .unwrap();
    std::fs::write(state.join("device_bad.json"), br#"{"apiServer":"x"}"#).unwrap();
    std::fs::write(
        dir.path().join("mqtt_state.json"),
        br#"{"d":["power"],"gone":["power"]}"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("known_devices.json"),
        br#"{"d":{"modelId":"m","modelName":"D140110","platform":"thinq1","last_seen_unix":123}}"#,
    )
    .unwrap();
    let dest = dir.path().join("new");
    let report = rusthinq_tools::migration::migrate(&source, &dest).unwrap();
    assert_eq!(report["requiresReview"], true);
    assert_eq!(report["retainedTopics"], 1);
    assert_eq!(report["migratedDevices"], 1);
    let warnings = report["warnings"].to_string();
    assert!(warnings.contains("1 retained 0.1 topics belong to devices absent"));
    assert!(warnings.contains("legacy-cloud/device_bad.json was not migrated"));
    let imported =
        rusthinq_app::lifecycle_storage::Storage::open(&dest.join("devices.json"), 4096).unwrap();
    assert_eq!(imported.state().metadata["d"].model_name, "D140110");
    // The 0.1 registration is staged as the pairing material adoption takes.
    assert_eq!(
        report["archivedCloudFiles"],
        json!(["device_d.json", "oauth2.json"])
    );
    let material: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dest.join("legacy-cloud/device_d.json")).unwrap())
            .unwrap();
    assert_eq!(
        material,
        json!({"platform":"thinq1","http_server":"https://api.example","rti_server":"cloud.example:5222"})
    );
    assert!(
        serde_json::from_value::<rusthinq_bridge::pairing::Material>(material)
            .unwrap()
            .validate_stored()
            .is_ok()
    );
    // Imported retained topics belong to the migrated device incarnation.
    let retained = std::fs::read(dest.join("retained-import.json")).unwrap();
    let retained = rusthinq_server::retained::Cleanup::restore(16384, &retained).unwrap();
    assert!(retained.requested().is_empty());
    assert_eq!(
        retained.pending(),
        [rusthinq_server::retained::Tombstone {
            owner: rusthinq_app::lifecycle_cleanup::device_owner("d", 1).unwrap(),
            topic: "rusthinq/d/power".into(),
        }]
    );
    assert!(!report.to_string().contains("private-secret"));
    assert_eq!(std::fs::read_to_string(&source).unwrap(), original);
    assert_eq!(
        std::fs::read_to_string(state.join("oauth2.json")).unwrap(),
        credential
    );
    let account: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dest.join("account.json")).unwrap()).unwrap();
    assert_eq!(account["credentials"]["refresh"], "private-secret");
    assert!(rusthinq_tools::migration::migrate(&source, &dest).is_err());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(dest.join("account.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    // Settings 0.1 itself rejects are still refused, and nothing is staged.
    for bad in [
        "https_port={bind=4433,advertise=true}\n",
        "https_port={bind=4433,unknown=1}\n",
        "[mqtt]\nmqtt_url='ws://broker'\nrusthinq_prefix='p'\n",
        "[bridge]\nstorage_path='state'\ndns=['system']\n",
    ] {
        std::fs::write(&source, format!("hostname='rusthinq.lan'\n{bad}")).unwrap();
        assert!(
            rusthinq_tools::migration::migrate(&source, &dir.path().join("bad")).is_err(),
            "{bad}"
        );
        assert!(!dir.path().join("bad").exists());
    }
}

/// Every 0.1 setting with a 0.2 equivalent is carried over, so nothing a working 0.1
/// installation uses is refused or silently dropped.
#[test]
fn every_legacy_listener_proxy_mqtt_gui_and_dns_setting_carries_over() {
    use rusthinq_app::daemon::Advertise;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("state")).unwrap();
    let source = dir.path().join("config.toml");
    std::fs::write(
        &source,
        "hostname='rusthinq.lan'\nadvertise_requested_host=true\ncustom_root_cert_file='root.cert'\n\
         https_port={bind=4433,address='192.168.0.111',advertise=443}\n\
         mqtts_port={advertise='ssl://proxy.example:8883'}\nhttp_port={bind=80,address='127.0.0.1'}\n\
         thinq1_https_port=46031\nthinq1_port={bind=47879,advertise=1}\n\
         [mqtt]\nmqtt_url='mqtts://broker.lan'\nmqtt_user='u'\nmqtt_pass='p'\nrusthinq_prefix='home'\n\
         raw_prefix='home'\nraw=['rx','inject']\n\
         [bridge]\nstorage_path='state'\ndns=['https://1.1.1.1/dns-query','9.9.9.9:53']\n\
         [gui]\ngui_port={bind=8080,address='192.168.0.111'}\ngui_user='admin'\ngui_pass='secret'\n",
    )
    .unwrap();
    let dest = dir.path().join("new");
    rusthinq_tools::migration::migrate(&source, &dest).unwrap();
    let config = rusthinq_app::daemon::Config::load(&dest.join("config.toml")).unwrap();
    assert_eq!(
        config.https_bind,
        Some("192.168.0.111:4433".parse().unwrap())
    );
    assert_eq!(config.https_advertise, Some(Advertise::Port(443)));
    assert_eq!(config.mqtt_bind, None);
    assert_eq!(
        config.mqtt_advertise,
        Some(Advertise::Url("ssl://proxy.example:8883".into()))
    );
    assert_eq!(config.http_bind, Some("127.0.0.1:80".parse().unwrap()));
    assert_eq!(
        config.thinq1_https_bind,
        Some("0.0.0.0:46031".parse().unwrap())
    );
    assert_eq!(config.thinq1_http_bind, None);
    assert_eq!(config.thinq1_bind, Some("0.0.0.0:47879".parse().unwrap()));
    assert_eq!(
        config.custom_root_certificate.unwrap(),
        dir.path().canonicalize().unwrap().join("root.cert")
    );
    assert_eq!(
        config.bridge_dns,
        ["https://1.1.1.1/dns-query", "9.9.9.9:53"]
    );
    let mqtt = config.external_mqtt.unwrap();
    assert_eq!(
        (mqtt.host.as_str(), mqtt.port, mqtt.tls),
        ("broker.lan", 8883, true)
    );
    std::fs::write(dir.path().join("mqtt_state.json"), br#"{"d":["power"]}"#).unwrap();
    assert_eq!(mqtt.username.as_deref(), Some("u"));
    assert_eq!(mqtt.password.as_deref(), Some("p"));
    let management = config.management.unwrap();
    assert_eq!(management.bind, "192.168.0.111:8080".parse().unwrap());
    assert_eq!(management.credentials.unwrap().user, "admin");
    assert!(management.raw_inject_toggle);
    assert!(
        !management
            .raw_inject
            .load(std::sync::atomic::Ordering::Relaxed)
    );

    // As in 0.1, a GUI without credentials keeps its LAN bind, unauthenticated.
    std::fs::write(
        &source,
        "hostname='rusthinq.lan'\n[mqtt]\nmqtt_url='mqtt://broker.lan:1884'\nrusthinq_prefix='home'\n\
         [gui]\ngui_port=8080\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("known_devices.json"),
        br#"{"d":{"modelName":"D140110","platform":"thinq1"}}"#,
    )
    .unwrap();
    let dest = dir.path().join("open-gui");
    rusthinq_tools::migration::migrate(&source, &dest).unwrap();
    let config = rusthinq_app::daemon::Config::load(&dest.join("config.toml")).unwrap();
    let management = config.management.unwrap();
    assert_eq!(management.bind, "0.0.0.0:8080".parse().unwrap());
    assert!(management.credentials.is_none());
    let mqtt = config.external_mqtt.unwrap();
    assert_eq!(
        (mqtt.port, mqtt.tls, mqtt.username.clone()),
        (1884, false, None)
    );
    // The imported 0.1 inventory is the adapter's durable ledger, not a side file.
    assert!(mqtt.inventory.ends_with("retained-import.json"));
    let mut ledger = rusthinq_app::retained_cleanup::Ledger::open(&mqtt.inventory, 16384).unwrap();
    assert!(ledger.requested().is_empty());
    let owner = rusthinq_app::lifecycle_cleanup::device_owner("d", 1).unwrap();
    let imported = rusthinq_server::retained::Tombstone {
        owner: owner.clone(),
        topic: "home/d/power".into(),
    };
    assert_eq!(ledger.pending(), std::slice::from_ref(&imported));
    // The migrated device's 0.2 driver republishes the 0.1 topic as its own...
    ledger
        .inventory_topic(owner, "home/d/power".into())
        .unwrap();
    assert_eq!(ledger.pending(), std::slice::from_ref(&imported));
    // ...and another owner still conflicts.
    assert!(
        ledger
            .inventory_topic(
                rusthinq_app::lifecycle_cleanup::device_owner("d", 2).unwrap(),
                "home/d/power".into()
            )
            .is_err()
    );
    assert_eq!(
        config.thinq1_https_bind,
        Some("0.0.0.0:46030".parse().unwrap())
    );
}

#[test]
fn legacy_retained_inventory_belongs_to_migrated_devices_and_requires_explicit_cleanup() {
    use rusthinq_server::retained::Cleanup;
    let old = br#"{"d":["temperature","power"],"other":["power"],"gone":["power"]}"#;
    let current=br#"{"d":{"properties":["power","temperature"],"last_seen_unix":123},"other":{"properties":["power"],"last_seen_unix":0},"gone":{"properties":["power"],"last_seen_unix":0}}"#;
    let ledger = rusthinq_tools::migration::legacy_devices(
        br#"{"d":{"modelName":"m","platform":"thinq2"},"other":{"modelName":"m","platform":"thinq2"}}"#,
    )
    .unwrap();
    let (plan, omitted) =
        rusthinq_tools::migration::legacy_retained(old, "home/lg", &ledger).unwrap();
    assert_eq!(omitted, 1);
    assert_eq!(
        (plan.clone(), omitted),
        rusthinq_tools::migration::legacy_retained(current, "home/lg", &ledger).unwrap()
    );
    let bytes = serde_json::to_vec(&plan).unwrap();
    let mut ledger_state = Cleanup::restore(16384, &bytes).unwrap();
    assert_eq!(ledger_state.pending().len(), 3);
    assert!(ledger_state.requested().is_empty());
    assert_eq!(ledger_state.pending()[0].topic, "home/lg/d/power");
    let owner = |topic: &str| {
        ledger_state
            .pending()
            .into_iter()
            .find(|item| item.topic == topic)
            .unwrap()
            .owner
    };
    assert_eq!(
        owner("home/lg/d/temperature"),
        rusthinq_app::lifecycle_cleanup::device_owner("d", 1).unwrap()
    );
    assert_eq!(
        owner("home/lg/other/power"),
        rusthinq_app::lifecycle_cleanup::device_owner("other", 2).unwrap()
    );
    ledger_state
        .request_delete(&ledger_state.pending())
        .unwrap();
    let mut restarted = Cleanup::restore(16384, &ledger_state.checkpoint()).unwrap();
    assert_eq!(restarted.requested().len(), 3);
    let attempt = restarted.begin("home/lg/d/power").unwrap();
    assert!(restarted.complete(&attempt, false));
    assert_eq!(restarted.pending().len(), 3);
    assert_eq!(restarted.requested().len(), 3);
    let attempt = restarted.begin("home/lg/d/power").unwrap();
    assert!(restarted.complete(&attempt, true));
    assert_eq!(restarted.pending().len(), 2);
    assert!(
        rusthinq_tools::migration::legacy_retained(br##"{"d":["#"]}"##, "home/lg", &ledger)
            .is_err()
    );
    assert!(rusthinq_tools::migration::legacy_retained(old, "home/+", &ledger).is_err());
}

#[test]
fn legacy_registrations_become_pairing_material_without_invented_deploy_information() {
    use rusthinq_bridge::pairing::Material;
    use rusthinq_tools::migration::legacy_material;
    let thinq2 = json!({
        "countryCode": "KR", "apiServer": "https://kic-api.example", "mqttServer": "ssl://mqtt.example:8883",
        "caCertificate": "ca", "privateKey": "key", "certificate": "cert",
        "pubTopic": "pub", "provTopic": "prov", "subTopic": "sub",
        "deployAppInfo": {"protocolVer": "7"}
    });
    let material = legacy_material(thinq2.clone(), None).unwrap();
    assert_eq!(material["platform"], "thinq2");
    assert_eq!(material["country"], "KR");
    assert_eq!(material["certificate"], "cert");
    assert!(serde_json::from_value::<Material>(material).is_ok());
    // snake_case keys read the same; both spellings of one key are ambiguous.
    let mut snake = thinq2.clone();
    let api = snake.as_object_mut().unwrap().remove("apiServer").unwrap();
    snake["api_server"] = api;
    assert_eq!(
        legacy_material(snake, None).unwrap(),
        legacy_material(thinq2.clone(), None).unwrap()
    );
    let mut ambiguous = thinq2.clone();
    ambiguous["country_code"] = json!("US");
    assert!(legacy_material(ambiguous, None).is_err());
    // An older registration without a country takes the 0.1 account's, never a placeholder.
    let mut no_country = thinq2.clone();
    no_country.as_object_mut().unwrap().remove("countryCode");
    assert!(legacy_material(no_country.clone(), None).is_err());
    assert_eq!(
        legacy_material(no_country, Some("US")).unwrap()["country"],
        "US"
    );
    assert_eq!(
        legacy_material(thinq2, Some("US")).unwrap()["country"],
        "KR"
    );
    // ThinQ1 needs no country; a contradicting platform and missing fields are refused.
    let thinq1 = legacy_material(
        json!({"httpServer":"https://api.example","rtiServer":"cloud.example:5222","platform":"thinq1","privateKey":"unused"}),
        None,
    )
    .unwrap();
    assert_eq!(
        thinq1,
        json!({"platform":"thinq1","http_server":"https://api.example","rti_server":"cloud.example:5222"})
    );
    assert!(
        serde_json::from_value::<Material>(thinq1)
            .unwrap()
            .validate()
            .is_ok()
    );
    assert!(legacy_material(json!({"httpServer":"https://api.example","rtiServer":"cloud.example:5222","platform":"thinq2"}), None).is_err());
    assert!(legacy_material(json!({"rtiServer":"cloud.example:5222"}), None).is_err());
    assert!(legacy_material(json!([]), None).is_err());
}

#[test]
fn legacy_known_devices_open_in_production_storage_and_survive_restart() {
    use rusthinq_app::lifecycle_storage::Storage;
    let legacy=br#"{"d":{"modelId":"m","modelName":"D140110","deviceType":"201","platform":"thinq1","last_seen_unix":123},"orphan":{"modelId":"","modelName":"","platform":"","last_seen_unix":0}}"#;
    let ledger = rusthinq_tools::migration::legacy_devices(legacy).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("devices.json");
    std::fs::write(&path, serde_json::to_vec(&ledger).unwrap()).unwrap();
    let mut store = Storage::open(&path, 4096).unwrap();
    assert_eq!(store.state().ledger.entries.len(), 2);
    assert_eq!(store.state().metadata["d"].model_name, "D140110");
    assert!(!store.state().metadata["d"].thinq2);
    assert!(!store.state().metadata.contains_key("orphan"));
    let block = store.reserve_generations(16).unwrap();
    assert_eq!(block.floor, 0);
    drop(store);
    let mut restarted = Storage::open(&path, 4096).unwrap();
    assert_eq!(restarted.state().ledger.entries, store_entries(&ledger));
    assert_eq!(restarted.reserve_generations(16).unwrap().floor, 16);
    assert!(
        rusthinq_tools::migration::legacy_devices(
            br#"{"d":{"modelName":"x","platform":"unknown"}}"#
        )
        .is_err()
    );
}
fn store_entries(value: &serde_json::Value) -> Vec<rusthinq_lifecycle::Entry> {
    value["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| rusthinq_lifecycle::Entry {
            id: e["id"].as_str().unwrap().into(),
            incarnation: e["incarnation"].as_u64().unwrap(),
            last_generation: 0,
        })
        .collect()
}

#[test]
fn staged_full_legacy_configuration_loads_in_the_daemon_and_flags_retired_settings() {
    let dir = tempfile::tempdir().unwrap();
    let scripts = dir.path().join("rusthinq-scripts");
    std::fs::create_dir(&scripts).unwrap();
    let source = dir.path().join("config.toml");
    let original = "hostname='rusthinq.lan'\nadvertise_requested_host=true\nca_key_file='ca.key'\nca_cert_file='ca.cert'\n\
        https_port=443\nmqtts_port=8883\nthinq1_port=47878\nlog=['status']\n\
        [mqtt]\nmqtt_url='mqtt://localhost:1883'\nrusthinq_prefix='home'\nraw_prefix='home-raw'\n\
        [scripting]\nrhai_dir='rusthinq-scripts'\nwatch=true\nil_prefix='il'\n\
        [gui]\ngui_port=8080\n";
    std::fs::write(&source, original).unwrap();
    let dest = dir.path().join("new");
    let report = rusthinq_tools::migration::migrate(&source, &dest).unwrap();
    let warnings = report["warnings"].to_string();
    for retired in [
        "il_prefix = \\\"il\\\"",
        "il_common.rhai",
        "raw observation streams",
        "log categories",
    ] {
        assert!(warnings.contains(retired), "{retired}: {warnings}");
    }
    let config = rusthinq_app::daemon::Config::load(&dest.join("config.toml")).unwrap();
    let drivers = config.drivers.unwrap();
    assert_eq!(drivers.topic_prefix, "home");
    assert!(drivers.watch);
    assert_eq!(
        drivers.directory.canonicalize().unwrap(),
        scripts.canonicalize().unwrap()
    );
    assert!(config.management.is_some());
    // 0.1's DNAT mode and its always-on legacy device TLS profile carry over.
    assert!(config.advertise_requested_host);
    assert!(config.legacy_tls);
    // The original installation is untouched: rollback is restarting 0.1 on it.
    assert_eq!(std::fs::read_to_string(&source).unwrap(), original);
    assert_eq!(
        std::fs::read_to_string(dest.join("config.0.1.toml")).unwrap(),
        original
    );
}

#[test]
fn cloud_capture_records_keep_observation_time_and_cannot_be_replayed_as_device_packets() {
    let event = json!({"type":"cloudNotification","t":123,"sequence":"9007199254740993","topic":"account/state","payload":{"did":"d"},"raw":"{\"did\":\"d\"}","devices":["d"]});
    let record = rusthinq_tools::notification_capture(&event).unwrap();
    assert_eq!(record["k"], "cloud");
    assert_eq!(record["observedAt"], 123);
    assert_eq!(record["sequence"], "9007199254740993");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cloud.jsonl");
    std::fs::write(
        &path,
        format!("{{\"k\":\"session\",\"cloud\":true}}\n{record}\n{{\"k\":\"rx\",\"type\":\"packet\",\"hex\":\"0102\"}}\n"),
    )
    .unwrap();
    assert_eq!(rusthinq_tools::replay::plan(&path).unwrap(), vec!["0102"]);
    assert_eq!(
        rusthinq_tools::notification_capture(&json!({"type":"cloudLoss","events":3})).unwrap()["k"],
        "lost"
    );
}

#[tokio::test]
async fn mcp_live_tools_keep_session_history_and_endpoint_changes_release_it() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        socket
            .send(Message::Text(
                json!({"type":"snapshot","state":{"devices":{"d":{"generation":"2"}}}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        // Endpoint replacement drops the owned stream, rather than detaching it.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
            .await
            .unwrap();
    });
    let mut session = mcp::Session::default();
    async fn call(
        session: &mut mcp::Session,
        name: &str,
        args: serde_json::Value,
    ) -> serde_json::Value {
        session.dispatch(json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}})).await.unwrap()["result"].clone()
    }
    assert_eq!(
        call(
            &mut session,
            "set_api_endpoint",
            json!({"endpoint":endpoint})
        )
        .await["isError"],
        false
    );
    for _ in 0..2 {
        assert_eq!(
            call(&mut session, "device_start", json!({"device_id":"d"})).await["isError"],
            false
        );
    }
    let page = call(&mut session, "read_device", json!({"device_id":"d"})).await;
    let page: serde_json::Value =
        serde_json::from_str(page["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(
        call(
            &mut session,
            "set_api_endpoint",
            json!({"endpoint":endpoint})
        )
        .await["isError"],
        false
    );
    assert_eq!(
        call(&mut session, "read_device", json!({"device_id":"d"})).await["isError"],
        true
    );
    server.await.unwrap();
}
