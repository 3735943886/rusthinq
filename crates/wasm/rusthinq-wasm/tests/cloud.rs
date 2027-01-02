//! The LG bridge through the JSON ABI, answered as a JavaScript host would.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusthinq_wasm::{Engine, handle};
use serde_json::{Value, json};

fn call(engine: &mut Engine, request: Value) -> Value {
    serde_json::from_str(&handle(engine, &request.to_string())).unwrap()
}
fn reply(status: u16, body: Value) -> Value {
    json!({ "response": { "status": status, "body": STANDARD.encode(body.to_string()) } })
}
/// Run a flow to its end, answering each HTTP request with the next reply. Its log lines are
/// left in `logs`.
fn run_logged(
    engine: &mut Engine,
    start: Value,
    replies: &mut Vec<Value>,
    logs: &mut Vec<Value>,
) -> (Value, Vec<Value>) {
    let mut sent = Vec::new();
    let mut response = call(engine, start.clone());
    loop {
        if let Some(lines) = response["logs"].as_array() {
            logs.extend(lines.iter().cloned());
        }
        if let Some(done) = response.get("done") {
            return (done.clone(), sent);
        }
        let effect = &response["effect"];
        let answer = if effect.get("send").is_some() {
            sent.push(effect["send"].clone());
            replies.remove(0)
        } else if let Some(count) = effect["random"].as_u64() {
            json!({ "random": STANDARD.encode(vec![0xab; count as usize]) })
        } else if effect.get("now").is_some() {
            json!({ "now": { "clock_ms": 1000, "unix_ms": 1_577_836_800_000u64 } })
        } else if effect.get("sleep").is_some() {
            json!({ "slept": true })
        } else {
            panic!("{response}")
        };
        response = call(
            engine,
            json!({ "op": "cloud_resume", "task": start["task"], "answer": answer }),
        );
    }
}
fn run(engine: &mut Engine, start: Value, replies: &mut Vec<Value>) -> (Value, Vec<Value>) {
    run_logged(engine, start, replies, &mut Vec::new())
}
fn ok(result: Value) -> Value {
    reply(200, json!({ "resultCode": "0000", "result": result }))
}

#[test]
fn a_host_signs_in_and_lists_devices_by_answering_effects() {
    let mut engine = Engine::default();
    let made = call(
        &mut engine,
        json!({ "op": "cloud_client", "client": "a", "country": "KR", "client_id": "c".repeat(64), "gateway": "https://gw.example/" }),
    );
    assert_eq!(made, json!({}));
    let api = "https://api.example/";
    let mut replies = vec![
        ok(
            json!({ "uris": { "empFrontBaseUri2": api, "empOauthBaseUri": api }, "thinq2Uri": api }),
        ),
        reply(200, json!({ "access_token": "access", "expires_in": 600 })),
        reply(200, json!({ "status": 1, "account": { "userNo": "user" } })),
        ok(Value::Null),
        ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
    ];
    let (done, sent) = run(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "t", "client": "a", "flow": "authenticate", "refresh": "r" }),
        &mut replies,
    );
    assert_eq!(done, json!({ "ok": {} }), "{sent:?}");
    assert_eq!(sent[1]["method"], "POST");
    let status = call(
        &mut engine,
        json!({ "op": "cloud_client_status", "client": "a", "now_ms": 1000 }),
    );
    assert_eq!(status["account"], "user");
    assert_eq!(status["household"], "home");
    assert_eq!(status["authenticated"], true);
    assert_eq!(status["expires_ms"], 601_000);

    let mut replies = vec![reply(401, json!({}))];
    let (done, _) = run(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "t", "client": "a", "flow": "list_devices" }),
        &mut replies,
    );
    assert_eq!(done["error"]["kind"], "http");
    assert_eq!(done["error"]["status"], 401);
    assert_eq!(done["error"]["class"], "authentication");
    let next = call(
        &mut engine,
        json!({ "op": "cloud_renewal", "client": "a", "now_ms": 0, "stored": true }),
    );
    assert_eq!(next["next_ms"], 0);
    let next = call(
        &mut engine,
        json!({ "op": "cloud_renewal", "client": "a", "now_ms": 0, "failed": "authentication" }),
    );
    assert_eq!(next["next_ms"], 300_000);

    // A flow's log lines come back with its step, for the host to write.
    let mut replies = vec![
        ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
        reply(400, json!({ "resultCode": "0101" })),
    ];
    let mut logs = Vec::new();
    let (done, _) = run_logged(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "t", "client": "a", "flow": "remove_device", "device": "d" }),
        &mut replies,
        &mut logs,
    );
    assert_eq!(done, json!({ "ok": {} }));
    assert_eq!(
        logs,
        [
            json!({ "level": "info", "device": "d", "message": "LG registration already absent", "fields": {} })
        ]
    );
}

#[test]
fn an_answer_of_the_wrong_shape_keeps_the_task() {
    let mut engine = Engine::default();
    call(
        &mut engine,
        json!({ "op": "cloud_client", "client": "a", "country": "KR", "client_id": "c".repeat(64), "gateway": "https://gw.example/" }),
    );
    let mut step = call(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "t", "client": "a", "flow": "sign_in_url" }),
    );
    while let Some(count) = step["effect"]["random"].as_u64() {
        step = call(
            &mut engine,
            json!({ "op": "cloud_resume", "task": "t", "answer": { "random": STANDARD.encode(vec![1; count as usize]) } }),
        );
    }
    assert!(step["effect"].get("send").is_some(), "{step}");
    let wrong = call(
        &mut engine,
        json!({ "op": "cloud_resume", "task": "t", "answer": { "response": {} } }),
    );
    assert_eq!(wrong["error"]["kind"], "invalid_request");
    let busy = call(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "t", "client": "a", "flow": "sign_in_url" }),
    );
    assert_eq!(busy["error"]["kind"], "busy");
    // Reads are retried after a sleep; every attempt fails on the network.
    while step.get("done").is_none() {
        let answer = if step["effect"].get("sleep").is_some() {
            json!({ "slept": true })
        } else {
            json!({ "error": { "kind": "network" } })
        };
        step = call(
            &mut engine,
            json!({ "op": "cloud_resume", "task": "t", "answer": answer }),
        );
    }
    assert_eq!(step["done"]["error"]["kind"], "network");
    assert_eq!(step["done"]["error"]["class"], "remote");
}

#[test]
fn a_thinq1_session_is_ready_at_once_and_saves_status_until_monitoring() {
    let mut engine = Engine::default();
    let opened = call(
        &mut engine,
        json!({ "op": "cloud_open", "id": "s", "platform": "thinq1", "device": "d", "model": "M", "now_ms": 0 }),
    );
    assert_eq!(opened["outputs"], json!([{ "ready": true }]));
    assert_eq!(opened["deadline_ms"], 0);
    let ticked = call(
        &mut engine,
        json!({ "op": "cloud_tick", "id": "s", "now_ms": 0 }),
    );
    assert!(ticked["outputs"][0]["write"].is_string(), "{ticked}");
    assert_eq!(ticked["deadline_ms"], 60_000);
    let status = json!({ "Body": { "Format": "B64", "Data": "AAE=" } }).to_string();
    let saved = call(
        &mut engine,
        json!({ "op": "cloud_uplink", "id": "s", "payload": STANDARD.encode(status) }),
    );
    assert_eq!(saved, json!({ "saved": true }));
    let ended = call(&mut engine, json!({ "op": "cloud_eof", "id": "s" }));
    assert!(ended["ended"]["kind"].is_string(), "{ended}");
    let gone = call(
        &mut engine,
        json!({ "op": "cloud_tick", "id": "s", "now_ms": 1 }),
    );
    assert_eq!(gone["error"]["kind"], "unknown");
}

#[test]
fn reconnects_back_off_and_commands_are_routed() {
    let mut engine = Engine::default();
    let delays: Vec<_> = (0..3)
        .map(|_| {
            call(&mut engine, json!({ "op": "cloud_delay", "device": "d" }))["delay_ms"].clone()
        })
        .collect();
    assert_eq!(delays, [1000, 2000, 4000]);
    let logged = call(
        &mut engine,
        json!({ "op": "cloud_ended", "device": "d", "ready": false, "error": "refused" }),
    );
    assert_eq!(logged["log"], "refused");
    let repeated = call(
        &mut engine,
        json!({ "op": "cloud_ended", "device": "d", "ready": false, "error": "refused" }),
    );
    assert_eq!(repeated["log"], Value::Null);
    let route = |engine: &mut Engine, driver: bool, payload: &str| {
        call(
            engine,
            json!({ "op": "cloud_route", "platform": "thinq2", "ready": true, "driver": driver, "payload": STANDARD.encode(payload) }),
        )
    };
    let ack = r#"{"cmd":"ack"}"#;
    assert_eq!(route(&mut engine, true, ack)["route"], "withheld");
    let sent = route(&mut engine, false, ack);
    assert_eq!(
        (&sent["route"], &sent["command"]["cmd"]),
        (&json!("thinq2"), &json!("ack"))
    );
    assert_eq!(route(&mut engine, false, "nope")["route"], "invalid");
}

#[test]
fn the_registry_fences_thinq1_downlinks_by_session() {
    let mut engine = Engine::default();
    let early = call(&mut engine, json!({ "op": "bridge_snapshot" }));
    assert_eq!(early["error"]["kind"], "not_ready");
    call(
        &mut engine,
        json!({ "op": "bridge_configure", "capacity": 4, "max_payload": 1024 }),
    );
    let registered = call(
        &mut engine,
        json!({ "op": "bridge_registered", "device": "d", "incarnation": 1 }),
    );
    let registration = registered["registration"].clone();
    let local = json!({ "device": "d", "generation": 3 });
    let bound = call(
        &mut engine,
        json!({ "op": "bridge_bind", "registration": registration, "local": local }),
    );
    assert_eq!(bound["change"]["changed"]["local"], local);
    let payload = STANDARD.encode(json!({ "Body": { "Cmd": "Control" } }).to_string());
    let sent = call(
        &mut engine,
        json!({ "op": "bridge_downlink", "registration": registration, "local": local, "payload": payload }),
    );
    assert_eq!(sent["command"]["Body"]["Cmd"], "Control");
    let stale = call(
        &mut engine,
        json!({ "op": "bridge_downlink", "registration": registration, "local": { "device": "d", "generation": 2 }, "payload": payload }),
    );
    assert_eq!(stale["error"]["kind"], "stale");
}

#[test]
fn a_notification_subscription_handshakes_and_acknowledges() {
    let mut engine = Engine::default();
    let opened = call(
        &mut engine,
        json!({ "op": "notify_open", "id": "n", "client_id": "o", "filters": ["a/#"], "now_ms": 0 }),
    );
    assert_eq!(opened["deadline_ms"], 15_000);
    let feed = |engine: &mut Engine, bytes: &[u8]| {
        call(
            engine,
            json!({ "op": "notify_feed", "id": "n", "data": STANDARD.encode(bytes), "now_ms": 1 }),
        )
    };
    assert!(feed(&mut engine, &[0x20, 2, 0, 0])["outputs"][0]["write"].is_string());
    assert_eq!(
        feed(&mut engine, &[0x90, 3, 0, 1, 1])["outputs"],
        json!([{ "ready": true }])
    );
    let mut publish = vec![0x32, 0, 0, 3];
    publish.extend_from_slice(b"a/b");
    publish.extend_from_slice(&[0, 9]);
    publish.extend_from_slice(b"{}");
    publish[1] = (publish.len() - 2) as u8;
    let delivered = feed(&mut engine, &publish);
    assert_eq!(delivered["outputs"][0]["notification"]["topic"], "a/b");
    assert_eq!(
        delivered["outputs"][1]["write"],
        STANDARD.encode([0x40, 2, 0, 9])
    );
    let ended = call(
        &mut engine,
        json!({ "op": "notify_tick", "id": "n", "now_ms": 61_001 }),
    );
    assert_eq!(ended["ended"]["kind"], "timed_out");
}

#[test]
fn the_observer_identity_asks_for_a_key_and_a_signature_and_builds_the_request() {
    let mut engine = Engine::default();
    call(
        &mut engine,
        json!({ "op": "cloud_client", "client": "a", "country": "KR", "client_id": "c".repeat(64) }),
    );
    let started = call(
        &mut engine,
        json!({ "op": "cloud_flow", "task": "i", "client": "a", "flow": "observer_identity" }),
    );
    assert_eq!(started["effect"], json!({ "key": "rsa2048" }), "{started}");
    // Any SubjectPublicKeyInfo the host made; a P-256 one here.
    let spki = "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEaxfR8uEsQkf4vOblY6RA8ncDfYEt6zOg9KE5RdiYwpZP40Li/hp/m47n60p8D54WK84zV2sxXs7LtkBoN79R9Q==";
    let signing = call(
        &mut engine,
        json!({ "op": "cloud_resume", "task": "i", "answer": { "key": { "private": "PEM", "public": spki } } }),
    );
    assert_eq!(signing["effect"]["sign"]["private"], "PEM");
    assert!(signing["effect"]["sign"]["data"].is_string());
    let done = call(
        &mut engine,
        json!({ "op": "cloud_resume", "task": "i", "answer": { "signed": STANDARD.encode([0x30, 6, 2, 1, 1, 2, 1, 1]) } }),
    );
    assert_eq!(done["done"]["ok"]["private_key"], "PEM");
    let csr = done["done"]["ok"]["csr"].as_str().unwrap();
    assert!(
        csr.starts_with("-----BEGIN CERTIFICATE REQUEST-----\n"),
        "{csr}"
    );
}
