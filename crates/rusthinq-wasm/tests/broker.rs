//! The broker ops of the wasm engine, natively.
use base64::Engine as _;
use rusthinq_wasm::{Engine, handle};
use serde_json::{Value, json};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

fn call(engine: &mut Engine, request: Value) -> Value {
    serde_json::from_str(&handle(engine, &request.to_string())).unwrap()
}
fn feed(engine: &mut Engine, conn: &Value, bytes: &[u8]) {
    let fed = call(
        engine,
        json!({ "op": "conn_feed", "conn": conn, "b64": B64.encode(bytes) }),
    );
    assert_eq!(fed, json!({}));
}
fn poll(engine: &mut Engine, conn: &Value, now_ms: u64) -> Value {
    call(
        engine,
        json!({ "op": "conn_poll", "conn": conn, "now_ms": now_ms,
                "clock": { "mid": 123456, "calendar": [26, 9, 1, 5, 6, 7, 4] } }),
    )
}
fn connect(client: &str) -> Vec<u8> {
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60];
    body.extend_from_slice(&(client.len() as u16).to_be_bytes());
    body.extend_from_slice(client.as_bytes());
    rusthinq_protocol::mqtt::frame(0x10, &body, 4096).unwrap()
}

#[test]
fn a_connection_is_admitted_framed_and_answered() {
    let mut engine = Engine::default();
    let opened = call(&mut engine, json!({ "op": "conn_open" }));
    assert_eq!(opened["generation"], 1);
    assert_eq!(
        opened["next_deadline_ms"], 90_000,
        "the daemon's idle default"
    );
    let conn = opened["conn"].clone();
    // Settings are fixed once a connection exists.
    let late = call(
        &mut engine,
        json!({ "op": "broker_configure", "idle_timeout_ms": 5 }),
    );
    assert_eq!(late["error"]["kind"], "invalid_config");

    let frame = connect("x");
    feed(&mut engine, &conn, &frame[..4]);
    assert_eq!(
        poll(&mut engine, &conn, 0)["actions"],
        Value::Null,
        "incomplete"
    );
    feed(&mut engine, &conn, &frame[4..]);
    // The packet's own batch, then the reply queued behind it.
    let handled = poll(&mut engine, &conn, 0);
    assert_eq!(handled["actions"][0]["type"], "diagnostic");
    assert_eq!(handled["actions"].as_array().unwrap().len(), 1);
    let reply = poll(&mut engine, &conn, 0);
    assert_eq!(
        reply["actions"],
        json!([{ "type": "write", "b64": B64.encode([0x20, 2, 0, 0]), "receipt": null }])
    );
    assert_eq!(reply["ended"], false);
    assert_eq!(
        reply["next_deadline_ms"], 300_000,
        "the appliance grace after CONNECT"
    );
    assert_eq!(poll(&mut engine, &conn, 0)["actions"], Value::Null);
}

#[test]
fn work_without_effects_is_an_empty_list_not_idle() {
    let mut engine = Engine::default();
    let conn = call(&mut engine, json!({ "op": "conn_open" }))["conn"].clone();
    feed(&mut engine, &conn, &connect("x"));
    poll(&mut engine, &conn, 0);
    // A QoS 0 publish: no reply, its handling is queued behind an empty batch.
    let publish = rusthinq_protocol::mqtt::publish("clip/message/devices/d", b"{}", 4096).unwrap();
    feed(&mut engine, &conn, &publish);
    let reply = poll(&mut engine, &conn, 0);
    assert!(reply["actions"].is_array(), "{reply}");
}

#[test]
fn the_core_ends_a_connection_with_its_close_sequence() {
    let mut engine = Engine::default();
    let conn = call(&mut engine, json!({ "op": "conn_open" }))["conn"].clone();
    feed(&mut engine, &conn, &[0xc0, 0]);
    let reply = poll(&mut engine, &conn, 0);
    assert_eq!(reply["ended"], true);
    let actions = reply["actions"].as_array().unwrap();
    assert_eq!(
        actions.last().unwrap(),
        &json!({ "type": "closed", "reason": "Mqtt(BeforeConnect)" })
    );
    let gone = call(
        &mut engine,
        json!({ "op": "conn_tick", "conn": conn, "now_ms": 1 }),
    );
    assert_eq!(gone["error"]["kind"], "unknown_connection");
}

#[test]
fn eof_finish_route_and_stop() {
    let mut engine = Engine::default();
    let conn = call(&mut engine, json!({ "op": "conn_open" }))["conn"].clone();
    feed(&mut engine, &conn, &connect("x")[..3]);
    let eof = call(&mut engine, json!({ "op": "conn_eof", "conn": conn }));
    assert_eq!(
        eof["actions"].as_array().unwrap().last().unwrap()["reason"],
        "Mqtt(Truncated)"
    );

    let stale = call(
        &mut engine,
        json!({ "op": "route", "device": "d", "generation": 1 }),
    );
    assert_eq!(stale["error"]["kind"], "stale_session");
    let bad = call(
        &mut engine,
        json!({ "op": "conn_finish", "conn": 9, "reason": "closed" }),
    );
    assert_eq!(bad["error"]["kind"], "unknown_connection");

    let second = call(&mut engine, json!({ "op": "conn_open" }))["conn"].clone();
    assert_eq!(
        call(&mut engine, json!({ "op": "broker_stop" })),
        json!({ "conns": [second] })
    );
    let refused = call(&mut engine, json!({ "op": "conn_open" }));
    assert_eq!(refused["error"]["kind"], "stopped");
    let closed = call(
        &mut engine,
        json!({ "op": "conn_finish", "conn": second, "reason": "closed" }),
    );
    assert_eq!(closed["ended"], true);
    assert_eq!(
        call(&mut engine, json!({ "op": "sessions" })),
        json!({ "sessions": [] })
    );
}
