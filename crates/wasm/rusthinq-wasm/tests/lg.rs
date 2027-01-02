//! The LG bridge inside the runtime, through the JSON ABI, answered as a JavaScript host would.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusthinq_cloud::{
    pairing::Material,
    pairings::{CAPACITY, Owner, Pairings},
};
use rusthinq_wasm::{Engine, handle};
use serde_json::{Value, json};

fn call(engine: &mut Engine, mut request: Value) -> Value {
    request["mono_ms"] = json!(1000);
    request["unix_ms"] = json!(1_577_836_800_000u64);
    let response: Value = serde_json::from_str(&handle(engine, &request.to_string())).unwrap();
    assert!(response.get("error").is_none(), "{request} → {response}");
    response
}
fn reply(status: u16, body: Value) -> Value {
    json!({ "response": { "status": status, "body": STANDARD.encode(body.to_string()) } })
}
fn ok(result: Value) -> Value {
    reply(200, json!({ "resultCode": "0000", "result": result }))
}
fn paired() -> String {
    let mut pairings = Pairings::new(CAPACITY).unwrap();
    let owner = Owner {
        device: "d".into(),
        incarnation: 1,
        account: "user".into(),
    };
    let material = Material::ThinQ1 {
        http_server: "https://thinq1.example".into(),
        rti_server: "rti.example:47878".into(),
    };
    let commit = pairings.adopt(owner, material).unwrap();
    pairings.apply(commit);
    STANDARD.encode(pairings.bytes())
}

/// Answers effects and stores from `replies` until only other work is left; that work.
struct Host {
    replies: Vec<Value>,
    sent: Vec<Value>,
    stored: Vec<Vec<u8>>,
    credentials: Vec<Value>,
    other: Vec<Value>,
}
impl Host {
    fn settle(&mut self, engine: &mut Engine, mut response: Value) {
        loop {
            let mut next = None;
            for item in response["out"].as_array().cloned().unwrap_or_default() {
                if next.is_some() {
                    self.other.push(item);
                    continue;
                }
                if let Some(effect) = item.get("lg_effect") {
                    let answer = if let Some(send) = effect.get("send") {
                        self.sent.push(send.clone());
                        self.replies.remove(0)
                    } else if let Some(count) = effect["random"].as_u64() {
                        json!({ "random": STANDARD.encode(vec![0xab; count as usize]) })
                    } else {
                        panic!("{effect}")
                    };
                    next = Some(json!({ "op": "lg_answer", "id": effect["id"], "answer": answer }));
                } else if let Some(saved) = item.get("lg_credentials") {
                    self.credentials.push(saved["credentials"].clone());
                    next = Some(json!({ "op": "lg_credentials_stored", "id": saved["id"] }));
                } else if let Some(store) = item.get("lg_store") {
                    self.stored
                        .push(STANDARD.decode(store["b64"].as_str().unwrap()).unwrap());
                    next = Some(json!({ "op": "lg_stored", "id": store["id"] }));
                } else {
                    self.other.push(item);
                }
            }
            match next {
                Some(request) => response = call(engine, request),
                None => return,
            }
        }
    }
}

#[test]
fn the_bridge_signs_in_from_stored_credentials_and_unpairs_through_the_host() {
    let mut engine = Engine::default();
    let opened = call(&mut engine, json!({ "op": "runtime_open" }));
    assert!(opened["out"][0]["store"].is_string());
    call(&mut engine, json!({ "op": "runtime_stored" }));
    let api = "https://api.example/";
    let mut host = Host {
        replies: vec![
            ok(
                json!({ "uris": { "empFrontBaseUri2": api, "empOauthBaseUri": api }, "thinq2Uri": api }),
            ),
            reply(200, json!({ "access_token": "access", "expires_in": 600 })),
            reply(200, json!({ "status": 1, "account": { "userNo": "user" } })),
            ok(Value::Null),
            ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
        ],
        sent: Vec::new(),
        stored: Vec::new(),
        credentials: Vec::new(),
        other: Vec::new(),
    };
    let response = call(
        &mut engine,
        json!({
            "op": "lg_open", "client_id": "c".repeat(64),
            "pairings_b64": paired(), "credentials": { "country": "KR", "refresh": "refresh" },
        }),
    );
    host.settle(&mut engine, response);
    let status = call(&mut engine, json!({ "op": "lg_status" }));
    assert_eq!(status["account"]["loggedIn"], true, "{status}");
    assert_eq!(status["account"]["account"], "user");
    assert_eq!(status["account"]["stored"], true);
    // The restored sign-in stored its credentials again before it was used.
    assert_eq!(
        host.credentials,
        [json!({ "country": "KR", "refresh": "refresh" })]
    );
    assert_eq!(
        status["devices"],
        json!([{ "device": "d", "incarnation": 1, "attempt": 1, "paired": true,
                 "enabled": false, "connected": false, "error": null }])
    );
    // Renewal came first; the account then renews before the token's end.
    assert!(
        host.other
            .iter()
            .any(|item| item["event"]["type"] == "lg_account")
    );

    // The runtime does not know the device: its incarnation must be given.
    let unknown = handle(
        &mut engine,
        &json!({ "op": "lg_command", "request": 1, "command": "unpair", "device": "d",
                 "mono_ms": 1000, "unix_ms": 0 })
        .to_string(),
    );
    assert!(unknown.contains("unknown_device"), "{unknown}");

    host.replies.extend([
        ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
        ok(Value::Null),
    ]);
    let response = call(
        &mut engine,
        json!({ "op": "lg_command", "request": 2, "command": "unpair", "device": "d", "incarnation": 1 }),
    );
    host.settle(&mut engine, response);
    assert_eq!(
        host.sent.last().unwrap()["url"],
        "https://api.example/service/homes/home/devices/delete"
    );
    // Disabled first, removed once LG confirmed it.
    assert_eq!(host.stored.len(), 2);
    assert!(
        host.other
            .iter()
            .any(|item| item["reply"] == json!({ "request": 2, "error": null, "result": {} })),
        "{:?}",
        host.other
    );
    let status = call(&mut engine, json!({ "op": "lg_status" }));
    assert_eq!(status["devices"], json!([]));

    // A callback from elsewhere is refused before anything is asked of LG.
    let response = call(
        &mut engine,
        json!({ "op": "lg_command", "request": 3, "command": "complete",
                "url": "https://evil.example/login/iabClose?code=x" }),
    );
    assert_eq!(
        response["out"][0]["reply"]["error"]["kind"],
        "invalid_input"
    );
    let response = call(
        &mut engine,
        json!({ "op": "lg_command", "request": 4, "command": "logout" }),
    );
    host.settle(&mut engine, response);
    assert_eq!(host.credentials.last(), Some(&Value::Null));
    assert!(
        host.other.iter().any(|item| item["reply"]
            == json!({ "request": 4, "error": null, "result": { "ok": true } })),
    );
}

#[test]
fn lg_ops_need_an_open_runtime_and_bridge() {
    let mut engine = Engine::default();
    let refused = handle(
        &mut engine,
        &json!({ "op": "lg_status", "mono_ms": 0, "unix_ms": 0 }).to_string(),
    );
    assert!(refused.contains("not_open"), "{refused}");
    call(&mut engine, json!({ "op": "runtime_open" }));
    call(&mut engine, json!({ "op": "runtime_stored" }));
    let refused = handle(
        &mut engine,
        &json!({ "op": "lg_command", "request": 1, "command": "logout", "mono_ms": 0, "unix_ms": 0 })
            .to_string(),
    );
    assert!(refused.contains("not_open"), "{refused}");
    let refused = handle(
        &mut engine,
        &json!({ "op": "lg_open", "client_id": "short", "mono_ms": 0, "unix_ms": 0 }).to_string(),
    );
    assert!(refused.contains("invalid_input"), "{refused}");
}
