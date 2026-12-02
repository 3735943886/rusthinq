use rusthinq_wasm::{ABI_VERSION, Engine, handle};
use serde_json::{Value, json};

fn call(engine: &mut Engine, request: Value) -> Value {
    serde_json::from_str(&handle(engine, &request.to_string())).unwrap()
}
fn kind(response: &Value) -> &str {
    response["error"]["kind"].as_str().unwrap_or("<no error>")
}
const DRIVER: &str = r#"
import "base";
fn start(ctx) {
    let n = if ctx.state_has("starts") { ctx.state_get("starts") } else { 0 };
    ctx.state_set("starts", n + 1);
    ctx.publish_raw(ctx.device_topic() + "/starts", (n + 1).to_string(), true);
    ctx.set_timer("poll", 1000);
}
fn on_timer(ctx, name) { ctx.publish_raw(ctx.device_topic() + "/timer", name, false); }
"#;

fn loaded() -> Engine {
    let mut engine = Engine::default();
    let loaded = call(
        &mut engine,
        json!({ "op": "sources", "drivers": { "M": DRIVER }, "modules": { "base": "fn on_data(ctx, data) {}" } }),
    );
    assert_eq!(loaded, json!({ "drivers": 1, "modules": 1 }));
    engine
}

#[test]
fn abi_reports_its_version() {
    let response = call(&mut Engine::default(), json!({ "op": "abi" }));
    assert_eq!(response["abi"], ABI_VERSION);
    assert_eq!(response["version"], env!("CARGO_PKG_VERSION"));
}

#[test]
fn malformed_requests_fail_without_touching_state() {
    let mut engine = Engine::default();
    for (request, expected) in [
        ("not json", "invalid_request"),
        ("[]", "invalid_request"),
        (r#"{"op":"nope"}"#, "invalid_request"),
        (
            r#"{"op":"prepare","id":"d","model":"M"}"#,
            "invalid_request",
        ),
        (
            r#"{"op":"invoke","id":"d","generation":1,"function":"__init","input":""}"#,
            "unknown_device",
        ),
        (
            r#"{"op":"configure","topic_prefix":"a/#"}"#,
            "invalid_config",
        ),
        (
            r#"{"op":"configure","limits":{"nope":1}}"#,
            "invalid_request",
        ),
    ] {
        let response: Value = serde_json::from_str(&handle(&mut engine, request)).unwrap();
        assert_eq!(kind(&response), expected, "{request}");
    }
    assert_eq!(
        call(&mut engine, json!({ "op": "devices" })),
        json!({ "devices": [] })
    );
}

#[test]
fn prepare_invoke_and_reload_keep_driver_state() {
    let mut engine = loaded();
    let prepare = json!({ "op": "prepare", "id": "d", "model": "M", "thinq2": true, "seed": 1 });
    let prepared = call(&mut engine, prepare.clone());
    assert_eq!(prepared["generation"], 1);
    assert_eq!(prepared["state_kept"], false);
    assert_eq!(prepared["identity"]["driver"]["path"], "drivers/M.rhai");
    assert_eq!(
        prepared["identity"]["modules"][0]["path"],
        "modules/base.rhai"
    );
    let revision = call(
        &mut engine,
        json!({ "op": "revision", "id": "d", "model": "M" }),
    );
    assert_eq!(revision["revision"], prepared["revision"]);

    let invoke = |generation| json!({ "op": "invoke", "id": "d", "generation": generation, "function": "__init", "input": "" });
    let first = call(&mut engine, invoke(1));
    assert_eq!(first["error"], Value::Null, "{first}");
    assert_eq!(
        first["outputs"],
        json!([
            { "publish": "{\"payload\":\"1\",\"retain\":true,\"topic\":\"rusthinq/d/starts\"}" },
            { "timer": { "name": "poll", "after_ms": 1000 } },
        ])
    );
    let timer = call(
        &mut engine,
        json!({ "op": "invoke", "id": "d", "generation": 1, "function": "__timer", "input": "poll" }),
    );
    assert_eq!(
        timer["outputs"][0]["publish"],
        "{\"payload\":\"poll\",\"retain\":false,\"topic\":\"rusthinq/d/timer\"}"
    );

    // A second prepare reloads: a new generation, the ctx state carried over.
    let reloaded = call(&mut engine, prepare);
    assert_eq!(
        (
            reloaded["generation"].clone(),
            reloaded["state_kept"].clone()
        ),
        (json!(2), json!(true))
    );
    // The engine fences the old generation inside a successful response.
    assert_eq!(call(&mut engine, invoke(1))["error"]["kind"], "stale");
    let second = call(&mut engine, invoke(2));
    assert!(
        second["outputs"][0]["publish"]
            .as_str()
            .unwrap()
            .contains("\"payload\":\"2\""),
        "{second}"
    );

    assert_eq!(
        call(&mut engine, json!({ "op": "devices" })),
        json!({ "devices": [{ "id": "d", "generation": 2 }] })
    );
    assert_eq!(
        call(&mut engine, json!({ "op": "drop", "id": "d" })),
        json!({ "dropped": true })
    );
    assert_eq!(kind(&call(&mut engine, invoke(2))), "unknown_device");
}

#[test]
fn settings_apply_to_later_preparations() {
    let mut engine = loaded();
    let configured = call(
        &mut engine,
        json!({ "op": "configure", "topic_prefix": "il/thinq", "bindings": { "bound": "M" }, "limits": { "input_bytes": 4 } }),
    );
    assert_eq!(configured, json!({}));
    call(
        &mut engine,
        json!({ "op": "prepare", "id": "bound", "model": "Unknown", "seed": 0 }),
    );
    let invoked = call(
        &mut engine,
        json!({ "op": "invoke", "id": "bound", "generation": 1, "function": "__init", "input": "" }),
    );
    assert!(
        invoked["outputs"][0]["publish"]
            .as_str()
            .unwrap()
            .contains("il/thinq/bound/starts"),
        "{invoked}"
    );
    let oversized = call(
        &mut engine,
        json!({ "op": "invoke", "id": "bound", "generation": 1, "function": "__data", "input": "0011223344" }),
    );
    assert_eq!(kind(&oversized), "input_exceeded");
    let missing = call(
        &mut engine,
        json!({ "op": "prepare", "id": "x", "model": "Absent", "seed": 0 }),
    );
    assert_eq!(kind(&missing), "compile");
    assert!(
        missing["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Absent.rhai not found")
    );
}

#[test]
fn describe_without_a_describe_function_is_null() {
    let mut engine = loaded();
    call(
        &mut engine,
        json!({ "op": "prepare", "id": "d", "model": "M", "seed": 0 }),
    );
    let described = call(
        &mut engine,
        json!({ "op": "describe", "id": "d", "data_hex": "00ff" }),
    );
    assert_eq!(described, json!({ "description": null }));
    let bad = call(
        &mut engine,
        json!({ "op": "describe", "id": "d", "data_hex": "zz" }),
    );
    assert_eq!(kind(&bad), "invalid_request");
}
