//! The rusthinq driver engine and appliance broker for WebAssembly hosts, behind a small
//! JSON ABI.
//!
//! Built for `wasm32-unknown-unknown`, the module imports nothing: the host hands over driver
//! sources, time (as message seeds) and every input, and reads back the outputs.
//!
//! # ABI
//!
//! Every value crossing the boundary is a UTF-8 JSON document in the module's memory.
//!
//! - `rq_alloc(len) -> ptr`: a buffer of exactly `len` bytes for the host to write into.
//! - `rq_free(ptr, len)`: release a buffer from `rq_alloc`, or a response from `rq_call` or
//!   `rq_panic`.
//! - `rq_call(ptr, len) -> u64`: handle the request in that buffer (the host still frees it).
//!   Returns the response as `ptr << 32 | len`.
//! - `rq_panic() -> u64`: after a trap, the panic message as `ptr << 32 | len` (0 if none).
//!   A panic aborts on this target, so the instance must be discarded after a trap; this is
//!   for diagnostics only.
//!
//! A request is `{"op": NAME, ...}`. A response is the op's result object, or
//! `{"error": {"kind": KIND, "message": TEXT}}`. See [`handle`] for the ops.

use rusthinq_scripting::{
    Host, Output,
    drivers::{self, Identity, Kind, Memory, Request, Settings},
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

mod broker;
mod certificates;
mod cloud;
mod https;
mod lg;
mod runtime;

/// Bumped when a request or response changes incompatibly.
pub const ABI_VERSION: u32 = 1;

/// The engine state one module instance holds.
pub struct Engine {
    settings: Settings,
    sources: Memory,
    devices: BTreeMap<String, Host>,
    broker: broker::Broker,
    runtime: runtime::Slot,
    cloud: cloud::Cloud,
}
impl Default for Engine {
    fn default() -> Self {
        Self {
            settings: Settings {
                limits: Default::default(),
                topic_prefix: "rusthinq".into(),
                bindings: Default::default(),
            },
            sources: Memory::default(),
            devices: BTreeMap::new(),
            broker: broker::Broker::default(),
            runtime: runtime::Slot::default(),
            cloud: cloud::Cloud::default(),
        }
    }
}

pub(crate) struct Failure {
    kind: &'static str,
    message: String,
}
pub(crate) fn failure(kind: &'static str, message: impl Into<String>) -> Failure {
    Failure {
        kind,
        message: message.into(),
    }
}
pub(crate) fn invalid(message: impl Into<String>) -> Failure {
    failure("invalid_request", message)
}
fn engine_kind(error: &rusthinq_scripting::Error) -> (&'static str, Option<&str>) {
    use rusthinq_scripting::Error::*;
    match error {
        Busy => ("busy", None),
        Stopped => ("stopped", None),
        InputExceeded => ("input_exceeded", None),
        Worker(message) => ("worker", Some(message)),
        InvalidConfig => ("invalid_config", None),
        Compile(message) => ("compile", Some(message)),
        Execution(message) => ("execution", Some(message)),
        Faulted => ("faulted", None),
        Stale => ("stale", None),
        GenerationExhausted => ("generation_exhausted", None),
    }
}
/// An engine error inside a successful response (an invocation's `error`).
fn engine_error(error: &rusthinq_scripting::Error) -> Value {
    let (kind, message) = engine_kind(error);
    json!({ "kind": kind, "message": message })
}
/// An engine error that fails the request.
fn engine_failure(error: &rusthinq_scripting::Error) -> Failure {
    let (kind, message) = engine_kind(error);
    failure(kind, message.unwrap_or(kind))
}

fn field<'a>(request: &'a Map<String, Value>, name: &str) -> Result<&'a Value, Failure> {
    request
        .get(name)
        .ok_or_else(|| invalid(format!("missing `{name}`")))
}
pub(crate) fn string<'a>(request: &'a Map<String, Value>, name: &str) -> Result<&'a str, Failure> {
    field(request, name)?
        .as_str()
        .ok_or_else(|| invalid(format!("`{name}` must be a string")))
}
fn boolean(request: &Map<String, Value>, name: &str, default: bool) -> Result<bool, Failure> {
    match request.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| invalid(format!("`{name}` must be a boolean"))),
    }
}
pub(crate) fn unsigned(request: &Map<String, Value>, name: &str) -> Result<u64, Failure> {
    field(request, name)?
        .as_u64()
        .ok_or_else(|| invalid(format!("`{name}` must be a non-negative integer")))
}
fn sources_of(value: Option<&Value>, name: &str) -> Result<Vec<(String, String)>, Failure> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let files = value
        .as_object()
        .ok_or_else(|| invalid(format!("`{name}` must map names to sources")))?;
    files
        .iter()
        .map(|(file, source)| {
            source
                .as_str()
                .map(|source| (file.clone(), source.to_owned()))
                .ok_or_else(|| invalid(format!("`{name}.{file}` must be a string")))
        })
        .collect()
}
fn identity(identity: &Identity) -> Value {
    let file = |file: &drivers::SourceFile| json!({ "path": file.path, "sha256": file.sha256 });
    json!({
        "driver": file(&identity.driver),
        "modules": identity.modules.iter().map(file).collect::<Vec<_>>(),
        "digest": identity.digest,
    })
}
/// Revisions are full u64 fingerprints; as hex they survive a JavaScript number.
fn revision(revision: u64) -> String {
    format!("{revision:016x}")
}
fn outputs(outputs: &[Output]) -> Value {
    outputs
        .iter()
        .map(|output| match output {
            Output::Publish(text) => json!({ "publish": text }),
            Output::Send(text) => json!({ "send": text }),
            Output::Timer { name, after_ms } => {
                json!({ "timer": { "name": name, "after_ms": after_ms } })
            }
        })
        .collect()
}

/// Handle one request. The ops:
///
/// - `abi` → `{abi, version}`.
/// - `configure {topic_prefix?, limits?, bindings?}` → `{}`. `limits` takes any subset of the
///   driver limits (as in the daemon's `[drivers.limits]`); `bindings` maps device ids to
///   models. Prepared devices keep the settings they were prepared with.
/// - `sources {drivers?, modules?}` → `{drivers, modules}` (counts). Replaces every source;
///   each map is name (without `.rhai`) → source text. Prepared devices are unaffected.
/// - `prepare {id, model, thinq2?, consumer?, metadata?: [model_name, sw_version], seed}` →
///   `{generation, revision, identity, state_kept}`. `seed` is the message seed, the wall
///   clock in ms for the daemon. A device already prepared is reloaded: its `ctx` state
///   carries over (`state_kept`) unless it had faulted, and its generation increases.
/// - `invoke {id, generation, function, input}` → `{generation, outputs, error}`. `outputs`
///   are `{publish}`, `{send}` or `{timer: {name, after_ms}}`; `error` is null or
///   `{kind, message}`. Outputs before a failure are kept, as natively.
/// - `describe {id, data_hex, to_device?}` → `{description}` (null without a `describe`).
/// - `revision {id, model}` → `{revision}`: the fingerprint `prepare` would give now.
/// - `drop {id}` → `{dropped}`.
/// - `devices` → `{devices: [{id, generation}]}`.
///
/// Appliance connections (ThinQ2 MQTT), for a host that owns the sockets: `broker_configure`,
/// `conn_open`, `conn_feed`, `conn_poll`, `conn_tick`, `conn_command`, `conn_eof`,
/// `conn_finish`, `route`, `sessions`, `session_close` and `broker_stop`. See `broker.rs` and
/// `js/broker.mjs`, which drives them from Node sockets.
///
/// The app runtime (`rusthinq-runtime`) on top of both: `runtime_open`, `runtime_stored`,
/// `runtime_step`, `runtime_delivered`, `runtime_metadata` (what a ThinQ1 appliance told over
/// HTTPS), `runtime_command`, `runtime_reload`,
/// `runtime_forget`, `runtime_devices` and `runtime_stop`. See `runtime.rs` and
/// `js/runtime.mjs`, which drives it.
///
/// Certificates: `cert_authority`, `cert_server`, `cert_client` and `cert_assemble`. See
/// `certificates.rs` and `js/authority.mjs`, which adds Node's keys and signatures.
///
/// HTTPS (ThinQ2 provisioning, ThinQ1 XML): `https_head`, `https_body` and `https_signed`. See
/// `https.rs` and `js/https.mjs`, which serves them.
///
/// The LG bridge (`rusthinq-cloud`): cloud sessions (`cloud_open`, `cloud_feed`, `cloud_tick`,
/// `cloud_delivered`, `cloud_uplink`, `cloud_eof`, `cloud_close`), the HTTP API as flows whose
/// effects the host answers (`cloud_client`, `cloud_client_status`, `cloud_logout`,
/// `cloud_flow`, `cloud_resume`, `cloud_code`, `cloud_renewal`), reconnecting and routing
/// (`cloud_ended`, `cloud_delay`, `cloud_forget`, `cloud_route`), the registry (`bridge_*`) and
/// account notifications (`notify_*`). See `cloud.rs`. The whole bridge inside the open runtime:
/// `lg_open`, `lg_command`, `lg_answer`, `lg_stored`, `lg_credentials_stored`, `lg_socket`
/// and `lg_status`; see `lg.rs` and `js/runtime.mjs`, which drives it with `js/cloud.mjs`.
pub fn handle(engine: &mut Engine, request: &str) -> String {
    let response = serde_json::from_str::<Value>(request)
        .map_err(|error| invalid(format!("not JSON: {error}")))
        .and_then(|request| match request {
            Value::Object(request) => dispatch(engine, &request),
            _ => Err(invalid("a request is a JSON object")),
        });
    match response {
        Ok(value) => value.to_string(),
        Err(Failure { kind, message }) => {
            json!({ "error": { "kind": kind, "message": message } }).to_string()
        }
    }
}

fn dispatch(engine: &mut Engine, request: &Map<String, Value>) -> Result<Value, Failure> {
    match string(request, "op")? {
        "abi" => Ok(json!({ "abi": ABI_VERSION, "version": env!("CARGO_PKG_VERSION") })),
        "configure" => configure(engine, request),
        "sources" => {
            let drivers = sources_of(request.get("drivers"), "drivers")?;
            let modules = sources_of(request.get("modules"), "modules")?;
            let counts = json!({ "drivers": drivers.len(), "modules": modules.len() });
            let mut sources = Memory::default();
            for (name, source) in drivers {
                sources.insert(Kind::Driver, name, source);
            }
            for (name, source) in modules {
                sources.insert(Kind::Module, name, source);
            }
            engine.sources = sources;
            Ok(counts)
        }
        "prepare" => prepare(engine, request),
        "invoke" => {
            let id = string(request, "id")?;
            let generation = unsigned(request, "generation")?;
            let function = string(request, "function")?;
            let input = string(request, "input")?;
            let input_bytes = engine.settings.limits.input_bytes;
            let host = device(engine, id)?;
            // The native worker admits no larger input; the engine itself checks string_bytes.
            if input.len() > input_bytes {
                return Err(failure("input_exceeded", "invocation input exceeded"));
            }
            let outcome = host.invoke(generation, function, input);
            Ok(json!({
                "generation": outcome.generation,
                "outputs": outputs(&outcome.outputs),
                "error": outcome.error.as_ref().map(engine_error),
            }))
        }
        "describe" => {
            let id = string(request, "id")?;
            let data = rusthinq_protocol::hex::decode(string(request, "data_hex")?)
                .map_err(|_| invalid("`data_hex` is not hex"))?;
            let to_device = boolean(request, "to_device", false)?;
            let description = device(engine, id)?
                .describe(&data, to_device)
                .map_err(|error| engine_failure(&error))?;
            Ok(json!({ "description": description }))
        }
        "revision" => {
            let id = string(request, "id")?;
            let model = string(request, "model")?;
            let fingerprint =
                drivers::source_revision(&engine.sources, &engine.settings, id, model)
                    .map_err(|error| failure("sources", error.to_string()))?;
            Ok(json!({ "revision": revision(fingerprint) }))
        }
        "drop" => {
            let id = string(request, "id")?;
            Ok(json!({ "dropped": engine.devices.remove(id).is_some() }))
        }
        "devices" => Ok(json!({
            "devices": engine
                .devices
                .iter()
                .map(|(id, host)| json!({ "id": id, "generation": host.generation() }))
                .collect::<Vec<_>>(),
        })),
        "conn_open" if engine.runtime.opening() => Err(failure(
            "not_ready",
            "the first generation block is not stored yet",
        )),
        other => runtime::dispatch(engine, other, request)
            .or_else(|| broker::dispatch(&mut engine.broker, other, request))
            .or_else(|| certificates::dispatch(other, request))
            .or_else(|| https::dispatch(other, request))
            .or_else(|| cloud::dispatch(&mut engine.cloud, other, request))
            .unwrap_or_else(|| Err(invalid(format!("unknown op `{other}`")))),
    }
}

fn device<'a>(engine: &'a mut Engine, id: &str) -> Result<&'a mut Host, Failure> {
    engine
        .devices
        .get_mut(id)
        .ok_or_else(|| failure("unknown_device", format!("`{id}` is not prepared")))
}

fn configure(engine: &mut Engine, request: &Map<String, Value>) -> Result<Value, Failure> {
    let mut settings = engine.settings.clone();
    if request.contains_key("topic_prefix") {
        settings.topic_prefix = string(request, "topic_prefix")?.to_owned();
    }
    if let Some(limits) = request.get("limits") {
        settings.limits = serde_json::from_value(limits.clone())
            .map_err(|error| invalid(format!("`limits`: {error}")))?;
    }
    if let Some(bindings) = request.get("bindings") {
        settings.bindings = sources_of(Some(bindings), "bindings")?
            .into_iter()
            .collect();
    }
    settings
        .validate()
        .map_err(|error| failure("invalid_config", error.to_string()))?;
    engine.settings = settings;
    Ok(json!({}))
}

fn prepare(engine: &mut Engine, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
        return Err(invalid("`id` must be 1 to 256 printable characters"));
    }
    let model = string(request, "model")?;
    let metadata = match request.get("metadata") {
        None | Some(Value::Null) => None,
        Some(Value::Array(pair)) => match pair.as_slice() {
            [Value::String(name), Value::String(version)] => {
                Some((name.as_str(), version.as_str()))
            }
            _ => return Err(invalid("`metadata` is [model_name, sw_version]")),
        },
        Some(_) => return Err(invalid("`metadata` is [model_name, sw_version]")),
    };
    let seed = field(request, "seed")?
        .as_i64()
        .filter(|seed| *seed >= 0)
        .ok_or_else(|| invalid("`seed` must be a non-negative integer"))?;
    let compiled = drivers::prepare(
        &engine.sources,
        &engine.settings,
        Request {
            id,
            model,
            thinq2: boolean(request, "thinq2", false)?,
            consumer: boolean(request, "consumer", true)?,
            metadata,
            message_seed: seed,
        },
    )
    .map_err(|error| engine_failure(&error))?;
    let fingerprint = compiled.driver_revision().map(revision);
    let source = compiled.driver_identity().map(|found| identity(&found));
    let (generation, state_kept) = match engine.devices.get_mut(id) {
        Some(host) => {
            let reloaded = host
                .reload(compiled)
                .map_err(|error| engine_failure(&error))?;
            (reloaded.generation, reloaded.state_kept)
        }
        None => {
            let host = Host::new(compiled);
            let generation = host.generation();
            engine.devices.insert(id.to_owned(), host);
            (generation, false)
        }
    };
    Ok(json!({
        "generation": generation,
        "revision": fingerprint,
        "identity": source,
        "state_kept": state_kept,
    }))
}

#[cfg(target_arch = "wasm32")]
mod abi {
    use super::{Engine, handle};
    use std::cell::RefCell;

    thread_local! {
        static ENGINE: RefCell<Engine> = RefCell::new(Engine::default());
        static PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
    }

    fn leak(bytes: Box<[u8]>) -> u64 {
        let len = bytes.len() as u64;
        let ptr = Box::into_raw(bytes) as *mut u8 as u64;
        (ptr << 32) | len
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn rq_alloc(len: usize) -> *mut u8 {
        Box::into_raw(vec![0u8; len].into_boxed_slice()) as *mut u8
    }

    /// # Safety
    /// `ptr` and `len` must come from `rq_alloc` or a packed response, freed once.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn rq_free(ptr: *mut u8, len: usize) {
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
    }

    /// # Safety
    /// `ptr` and `len` must describe a live buffer from `rq_alloc`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn rq_call(ptr: *const u8, len: usize) -> u64 {
        static HOOK: std::sync::Once = std::sync::Once::new();
        HOOK.call_once(|| {
            std::panic::set_hook(Box::new(|info| {
                PANIC.with(|panic| *panic.borrow_mut() = Some(info.to_string()));
            }))
        });
        let request = unsafe { std::slice::from_raw_parts(ptr, len) };
        let response = match std::str::from_utf8(request) {
            Ok(request) => ENGINE.with(|engine| handle(&mut engine.borrow_mut(), request)),
            Err(_) => r#"{"error":{"kind":"invalid_request","message":"not UTF-8"}}"#.into(),
        };
        leak(response.into_bytes().into_boxed_slice())
    }

    #[unsafe(no_mangle)]
    pub extern "C" fn rq_panic() -> u64 {
        PANIC
            .with(|panic| panic.borrow().clone())
            .map_or(0, |message| leak(message.into_bytes().into_boxed_slice()))
    }
}
