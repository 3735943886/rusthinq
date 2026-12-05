//! The LG bridge (`rusthinq-cloud`), for a host that owns the sockets, HTTPS, keys and clock.
//! Bytes are base64; times are milliseconds on the host's monotonic clock (`now_ms`) unless
//! named `unix_ms`. Up to 256 entries of each kind are kept.
//!
//! LG cloud sessions, one per bridged appliance:
//!
//! - `cloud_open {id, platform: "thinq2", device, model, publish, provisioning, subscribe,
//!   deploy, now_ms}` or `{id, platform: "thinq1", device, model, now_ms}` → `{outputs,
//!   deadline_ms}`. Connect to LG first; reopening an `id` replaces it.
//! - `cloud_feed {id, data, now_ms}`, `cloud_tick {id, now_ms}` (once `deadline_ms` passed) and
//!   `cloud_delivered {id, now_ms}` → `{outputs, deadline_ms}`. Outputs are `{write}`,
//!   `{ready: true}`, `{downlink}` or `{trace}`, in order. Write every `write`; at a `downlink`,
//!   deliver it to the appliance, then call `cloud_delivered`: the session reads nothing until
//!   then. A failed delivery ends the session: `cloud_close` it.
//! - `cloud_uplink {id, payload, topic?}`, an appliance message for LG → ThinQ2: `{write?,
//!   trace?, rejected?}` (a rejection fails this message only); ThinQ1: `{write}` or
//!   `{saved: true}` (sent when LG starts monitoring).
//! - `cloud_eof {id}` → `{ended}`; `cloud_close {id}` → `{closed}`.
//!
//! When LG's side fails, a session op answers `{ended: {kind, message, refused?}}` and the
//! session is gone. `trace` is what to log: `relayed` and `received` at debug, `not_relayed` as a
//! warning.
//!
//! The LG HTTP API runs as flows that ask the host for effects:
//!
//! - `cloud_client {client, country, client_id, gateway?}` → `{}`: a signed-out client.
//!   `cloud_client_status {client, now_ms}` → `{country, account, household, authenticated,
//!   expires_ms}`; `cloud_logout {client}` → `{}`.
//! - `cloud_flow {task, client, flow, ...}` starts a flow → `{effect}` or `{done}`; then
//!   `cloud_resume {task, answer}` until `{done}`. `done` is `{ok}` or `{error}`. Either may
//!   carry `logs`, `[{level, device, message, fields}]`: lines the flow wrote, for the host to
//!   log at that level (`debug`, `info` or `warn`). Flows that
//!   sign in (`sign_in_url`, `complete`, `authenticate`) update the client when they finish; run
//!   one of those at a time per client.
//!   - `sign_in_url` → `{url}`. Open it; LG redirects to its callback, whose URL
//!     `cloud_code {url}` → `{code}` reads.
//!   - `complete {code, unix_ms}` → `{refresh_token, valid_until_ms}`: store the refresh token.
//!   - `authenticate {refresh}` → `{}`, with a stored refresh token.
//!   - `list_devices` → `{devices}`; `remove_device {device}` → `{}`.
//!   - `certificate_otp` → `{otp, key}`.
//!   - `observer_identity` → `{private_key, csr}` for `notification_subscription
//!     {private_key, csr, route?}` → `{client_id, filters, material}`.
//!   - `prepare_pairing {device, route?}` → `{prepared}`, then `finish_pairing {device,
//!     prepared}` → `{material}`. `device` is `{id, alias, model, device_type, platform,
//!     ciphertext?}`. Record the intent before `finish_pairing`: its outcome can be unknown.
//!   - `register_paired_device {device, listed, inventory}` → `{}`; `add_device {device}` →
//!     `{result}`.
//! - Effects and their answers:
//!   - `{send: {step, method, url, headers: [[name, value]], body?, timeout_ms?}}` →
//!     `{response: {status, body}}` or `{error}`. HTTPS only, no redirects or retries, 15 s
//!     unless `timeout_ms`, a body over 1 MB is `response_exceeded`. Never log `x-emp-token` or
//!     `authorization`.
//!   - `{sleep: ms}` → `{slept: true}`; `{random: n}` → `{random}` (cryptographic);
//!     `{now: true}` → `{now: {clock_ms, unix_ms}}`.
//!   - `{key: "p256" | "rsa2048"}` → `{key: {private, public}}` or `{error}`: a new key as
//!     PKCS#8 PEM and its public key (SubjectPublicKeyInfo DER, base64).
//!   - `{sign: {private, data}}` → `{signed}` or `{error}`: a SHA-256 signature of `data` with
//!     that key, ECDSA in DER or RSA PKCS#1 v1.5. Certificate requests are built here.
//!   - `{encrypt: {key, plain}}` → `{encrypted}` or `{error}`: RSA PKCS#1 v1.5 with LG's key.
//!   - `{verify: {material, current}}` or `{verify: {certificates}}` → `{verified: true}` or
//!     `{error}`; see `rusthinq_cloud::pairing::Check`.
//!   - An `error` is `{kind, status?, code?, class}`: `kind` one of `invalid_input`, `network`,
//!     `http` (with `status`), `response_exceeded`, `invalid_response`, `api` (with LG's
//!     `code`), `not_authenticated`, `crypto`. In answers only `kind` (and `status`/`code`)
//!     matter; in results `class` says who can fix it: `authentication`, `remote` or `rejected`.
//!
//! Account renewal, per client: `cloud_renewal {client, now_ms, stored}` starts the schedule,
//! `{.., succeeded: remaining_ms}` after a sign-in, `{.., failed: class}` after a failure (any
//! other class stops) → `{next_ms}`, null when nothing is due.
//!
//! Bridging, per appliance:
//!
//! - `cloud_ended {device, ready, error?}` → `{log}`: the error to warn about, or null when it
//!   repeats. `cloud_delay {device}` → `{delay_ms}` before reconnecting (1 s doubling to a
//!   minute, reset by a session that reached Ready). `cloud_forget {device}` → `{}`.
//! - `cloud_route {platform, ready, driver, payload}` → `{route, command?, cmd}`: where an LG
//!   command goes. `route` is `withheld` (report it delivered), `thinq1`, `thinq2` (with the
//!   parsed `command`), `not_ready` (not delivered) or `invalid` (end the session); `cmd` names
//!   it for a warning.
//! - The registry: `bridge_configure {capacity, max_payload}`, `bridge_registered {device,
//!   incarnation}` → `{registration, change}`, `bridge_bind`/`bridge_unbind {registration,
//!   local}`, `bridge_disable`/`bridge_deregistered {registration}` → `{change}`,
//!   `bridge_downlink {registration, local, payload}` → `{command}` once the host knows the
//!   appliance session is live and ThinQ1, `bridge_snapshot` → `{statuses}`. `local` is
//!   `{device, generation}`.
//!
//! Account notifications: `notify_open {id, client_id, filters, now_ms}`, `notify_feed {id, data,
//! now_ms}`, `notify_tick {id, now_ms}` → `{outputs, deadline_ms}` with outputs `{write}`,
//! `{ready: true}` or `{notification}`, or `{ended}`; `notify_close {id}` → `{closed}`.

use crate::{Failure, failure, invalid, string, unsigned};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusthinq_cloud::{
    account::{self, Renewal},
    api::{self, Client, Method, NewDevice, PreparedPairing, Response},
    bridge::{self, Change, Downlink, Local, Platform, Reconnect, Registration, Registry},
    effects::{Answer, Effect, Key, KeyKind, Step, Task},
    notifications::{self, Observer},
    pairing::Check,
    session::{self, Identity, MqttConfig, RtiUplink, Thinq1, Thinq2, Trace},
};
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, time::Duration};

const ENTRIES: usize = 256;

enum Session {
    Thinq2(Thinq2),
    Thinq1(Thinq1),
}
/// What a flow left behind: the client it signed in, the pairing it prepared, its result.
struct Done {
    client: Option<Client>,
    prepared: Option<PreparedPairing>,
    result: Result<Value, Value>,
}
struct Pending {
    task: Task<Done>,
    client: String,
    waiting: Kind,
}
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Send,
    Sleep,
    Random,
    Now,
    Key,
    Sign,
    Encrypt,
    Verify,
}

#[derive(Default)]
pub(crate) struct Cloud {
    sessions: BTreeMap<String, Session>,
    clients: BTreeMap<String, Client>,
    tasks: BTreeMap<String, Pending>,
    prepared: BTreeMap<String, PreparedPairing>,
    renewals: BTreeMap<String, Renewal>,
    reconnects: BTreeMap<String, Reconnect>,
    registry: Option<Registry>,
    observers: BTreeMap<String, Observer>,
}

pub(crate) fn dispatch(
    cloud: &mut Cloud,
    op: &str,
    request: &Map<String, Value>,
) -> Option<Result<Value, Failure>> {
    Some(match op {
        "cloud_open" => open(cloud, request),
        "cloud_feed" => session_op(cloud, request, |session, now, request| {
            let data = bytes(request, "data")?;
            Ok(match session {
                Session::Thinq2(s) => s.feed(&data, now),
                Session::Thinq1(s) => s.feed(&data, now),
            })
        }),
        "cloud_tick" => session_op(cloud, request, |session, now, _| {
            Ok(match session {
                Session::Thinq2(s) => s.tick(now),
                Session::Thinq1(s) => s.tick(now),
            })
        }),
        "cloud_delivered" => session_op(cloud, request, |session, now, _| {
            Ok(match session {
                Session::Thinq2(s) => s.delivered(now),
                Session::Thinq1(s) => s.delivered(now),
            })
        }),
        "cloud_uplink" => uplink(cloud, request),
        "cloud_eof" => (|| {
            let id = string(request, "id")?;
            let session = cloud
                .sessions
                .remove(id)
                .ok_or_else(|| unknown("session", id))?;
            let error = match session {
                Session::Thinq2(s) => s.eof(),
                Session::Thinq1(s) => s.eof(),
            };
            Ok(json!({ "ended": session_error(&error) }))
        })(),
        "cloud_close" => {
            string(request, "id").map(|id| json!({ "closed": cloud.sessions.remove(id).is_some() }))
        }
        "cloud_client" => new_client(cloud, request),
        "cloud_client_status" => (|| {
            let client = client(cloud, request)?;
            let now = now(request)?;
            Ok(json!({
                "country": client.country(),
                "account": client.account_identity(),
                "household": client.household(),
                "authenticated": client.authenticated(now),
                "expires_ms": client.expires_at().map(|at| at.as_millis() as u64),
            }))
        })(),
        "cloud_logout" => (|| {
            let name = string(request, "client")?;
            let client = cloud
                .clients
                .get_mut(name)
                .ok_or_else(|| unknown("client", name))?;
            client.logout();
            Ok(json!({}))
        })(),
        "cloud_flow" => flow(cloud, request),
        "cloud_resume" => resume(cloud, request),
        "cloud_code" => string(request, "url").and_then(|url| {
            account::code(url)
                .map(|code| json!({ "code": code }))
                .map_err(|_| invalid("not LG's sign-in callback"))
        }),
        "cloud_renewal" => renewal(cloud, request),
        "cloud_ended" => (|| {
            let device = string(request, "device")?;
            let ready = flag(request, "ready")?;
            let error = optional(request, "error")?;
            let reconnect = entry(&mut cloud.reconnects, device)?;
            Ok(json!({ "log": reconnect.ended(ready, error) }))
        })(),
        "cloud_delay" => (|| {
            let device = string(request, "device")?;
            let delay = entry(&mut cloud.reconnects, device)?.delay();
            Ok(json!({ "delay_ms": delay.as_millis() as u64 }))
        })(),
        "cloud_forget" => string(request, "device").map(|device| {
            cloud.reconnects.remove(device);
            json!({})
        }),
        "cloud_route" => route(request),
        "bridge_configure" => (|| {
            let capacity = unsigned(request, "capacity")? as usize;
            let max_payload = unsigned(request, "max_payload")? as usize;
            cloud.registry = Some(Registry::new(capacity, max_payload).map_err(bridge_failure)?);
            Ok(json!({}))
        })(),
        "bridge_registered" => registry(cloud, request, |registry, request| {
            let device = string(request, "device")?.to_owned();
            let incarnation = unsigned(request, "incarnation")?;
            let (registration, change) = registry
                .registered(device, incarnation)
                .map_err(bridge_failure)?;
            Ok(json!({ "registration": registration, "change": change_json(change) }))
        }),
        "bridge_bind" => registry(cloud, request, |registry, request| {
            let change = registry
                .bind(&registration(request)?, local(request)?)
                .map_err(bridge_failure)?;
            Ok(json!({ "change": change_json(change) }))
        }),
        "bridge_unbind" => registry(cloud, request, |registry, request| {
            let change = registry
                .unbind(&registration(request)?, &local(request)?)
                .map_err(bridge_failure)?;
            Ok(json!({ "change": change_json(change) }))
        }),
        "bridge_disable" => registry(cloud, request, |registry, request| {
            let change = registry
                .disable(&registration(request)?)
                .map_err(bridge_failure)?;
            Ok(json!({ "change": change_json(change) }))
        }),
        "bridge_deregistered" => registry(cloud, request, |registry, request| {
            let change = registry
                .deregistered(&registration(request)?)
                .map_err(bridge_failure)?;
            Ok(json!({ "change": change_json(change) }))
        }),
        "bridge_downlink" => registry(cloud, request, |registry, request| {
            let command = registry
                .thinq1_downlink(
                    &registration(request)?,
                    &local(request)?,
                    &bytes(request, "payload")?,
                )
                .map_err(bridge_failure)?;
            Ok(json!({ "command": command }))
        }),
        "bridge_snapshot" => registry(cloud, request, |registry, _| {
            Ok(json!({ "statuses": registry.snapshot() }))
        }),
        "notify_open" => notify_open(cloud, request),
        "notify_feed" => notify_op(cloud, request, |observer, now, request| {
            Ok(observer.feed(&bytes(request, "data")?, now))
        }),
        "notify_tick" => notify_op(cloud, request, |observer, now, _| Ok(observer.tick(now))),
        "notify_close" => string(request, "id")
            .map(|id| json!({ "closed": cloud.observers.remove(id).is_some() })),
        _ => return None,
    })
}

fn unknown(what: &str, id: &str) -> Failure {
    failure("unknown", format!("no {what} `{id}`"))
}
fn optional<'a>(request: &'a Map<String, Value>, name: &str) -> Result<Option<&'a str>, Failure> {
    match request.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(invalid(format!("`{name}` must be a string"))),
    }
}
fn flag(request: &Map<String, Value>, name: &str) -> Result<bool, Failure> {
    request
        .get(name)
        .and_then(Value::as_bool)
        .ok_or_else(|| invalid(format!("`{name}` must be a boolean")))
}
fn bytes(request: &Map<String, Value>, name: &str) -> Result<Vec<u8>, Failure> {
    STANDARD
        .decode(string(request, name)?)
        .map_err(|_| invalid(format!("`{name}` must be base64")))
}
fn now(request: &Map<String, Value>) -> Result<Duration, Failure> {
    unsigned(request, "now_ms").map(Duration::from_millis)
}
fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}
/// The entry for `key`, created if there is room.
fn entry<'a, T: Default>(
    map: &'a mut BTreeMap<String, T>,
    key: &str,
) -> Result<&'a mut T, Failure> {
    admit(map, key)?;
    Ok(map.entry(key.to_owned()).or_default())
}
fn admit<T>(map: &BTreeMap<String, T>, key: &str) -> Result<(), Failure> {
    if map.len() >= ENTRIES && !map.contains_key(key) {
        return Err(failure("capacity", format!("at most {ENTRIES} entries")));
    }
    if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err(invalid("an id is 1 to 256 printable characters"));
    }
    Ok(())
}

// Sessions.

fn session_error(error: &session::Error) -> Value {
    let kind = match error.kind {
        session::Kind::InvalidData => "invalid_data",
        session::Kind::TimedOut => "timed_out",
        session::Kind::ConnectionReset => "connection_reset",
        session::Kind::UnexpectedEof => "unexpected_eof",
        session::Kind::WouldBlock => "would_block",
    };
    let refused = error.refused.as_ref().map(|refused| {
        json!({
            "reason": refused.reason, "topic": refused.topic,
            "qos": refused.qos, "payload_len": refused.payload_len,
        })
    });
    json!({ "kind": kind, "message": error.message, "refused": refused })
}
fn trace(trace: &Trace) -> Value {
    match trace {
        Trace::Relayed {
            cmd,
            topic,
            payload_len,
        } => json!({ "relayed": { "cmd": cmd, "topic": topic, "payload_len": payload_len } }),
        Trace::NotRelayed { cmd, payload_len } => {
            json!({ "not_relayed": { "cmd": cmd, "payload_len": payload_len } })
        }
        Trace::Received {
            cmd,
            payload_len,
            ready,
        } => json!({ "received": { "cmd": cmd, "payload_len": payload_len, "ready": ready } }),
    }
}
fn session_outputs(outputs: Vec<session::Output>) -> Value {
    outputs
        .into_iter()
        .map(|output| match output {
            session::Output::Write(bytes) => json!({ "write": STANDARD.encode(bytes) }),
            session::Output::Ready => json!({ "ready": true }),
            session::Output::Downlink(bytes) => json!({ "downlink": STANDARD.encode(bytes) }),
            session::Output::Trace(made) => json!({ "trace": trace(&made) }),
        })
        .collect()
}
fn deadline(session: &Session) -> u64 {
    millis(match session {
        Session::Thinq2(s) => s.next_deadline(),
        Session::Thinq1(s) => s.next_deadline(),
    })
}
fn open(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    admit(&cloud.sessions, id)?;
    let now = now(request)?;
    let identity = Identity {
        device: string(request, "device")?.to_owned(),
        model: string(request, "model")?.to_owned(),
    };
    let (session, outputs) = match string(request, "platform")? {
        "thinq2" => {
            let config = MqttConfig {
                identity,
                publish: string(request, "publish")?.to_owned(),
                provisioning: string(request, "provisioning")?.to_owned(),
                subscribe: string(request, "subscribe")?.to_owned(),
                deploy: request
                    .get("deploy")
                    .cloned()
                    .ok_or_else(|| invalid("missing `deploy`"))?,
            };
            let (session, connect) = Thinq2::start(config, now)
                .map_err(|error| failure("invalid_session", error.message.into_owned()))?;
            (
                Session::Thinq2(session),
                vec![session::Output::Write(connect)],
            )
        }
        "thinq1" => {
            let (session, outputs) = Thinq1::start(identity, now)
                .map_err(|error| failure("invalid_session", error.message.into_owned()))?;
            (Session::Thinq1(session), outputs)
        }
        _ => return Err(invalid("`platform` is `thinq2` or `thinq1`")),
    };
    let deadline = deadline(&session);
    cloud.sessions.insert(id.to_owned(), session);
    Ok(json!({ "outputs": session_outputs(outputs), "deadline_ms": deadline }))
}
type Outputs = Result<Vec<session::Output>, session::Error>;
fn session_op(
    cloud: &mut Cloud,
    request: &Map<String, Value>,
    op: impl FnOnce(&mut Session, Duration, &Map<String, Value>) -> Result<Outputs, Failure>,
) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    let now = now(request)?;
    let session = cloud
        .sessions
        .get_mut(id)
        .ok_or_else(|| unknown("session", id))?;
    match op(session, now, request)? {
        Ok(outputs) => Ok(json!({
            "outputs": session_outputs(outputs),
            "deadline_ms": deadline(session),
        })),
        Err(error) => {
            cloud.sessions.remove(id);
            Ok(json!({ "ended": session_error(&error) }))
        }
    }
}
fn uplink(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    let payload = bytes(request, "payload")?;
    let topic = optional(request, "topic")?;
    let session = cloud
        .sessions
        .get_mut(id)
        .ok_or_else(|| unknown("session", id))?;
    match session {
        Session::Thinq2(session) => {
            let (result, made) = session.uplink(&payload, topic);
            let mut out = json!({ "trace": made.as_ref().map(trace) });
            match result {
                Ok(bytes) => out["write"] = STANDARD.encode(bytes).into(),
                Err(error) => out["rejected"] = session_error(&error),
            }
            Ok(out)
        }
        Session::Thinq1(session) => {
            if topic.is_some() {
                return Err(invalid("a ThinQ1 uplink has no `topic`"));
            }
            let ended = match session.uplink(&payload) {
                Ok(RtiUplink::Write(bytes)) => {
                    return Ok(json!({ "write": STANDARD.encode(bytes) }));
                }
                Ok(RtiUplink::Saved) => return Ok(json!({ "saved": true })),
                Ok(RtiUplink::Rejected(error)) | Err(error) => error,
            };
            cloud.sessions.remove(id);
            Ok(json!({ "ended": session_error(&ended) }))
        }
    }
}

// The HTTP API.

fn client<'a>(cloud: &'a Cloud, request: &Map<String, Value>) -> Result<&'a Client, Failure> {
    let name = string(request, "client")?;
    cloud
        .clients
        .get(name)
        .ok_or_else(|| unknown("client", name))
}
fn new_client(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let name = string(request, "client")?;
    admit(&cloud.clients, name)?;
    let made = Client::new(string(request, "country")?, string(request, "client_id")?)
        .map_err(|_| invalid("`country` or `client_id` is not valid"))?;
    let made = match optional(request, "gateway")? {
        Some(gateway) => made
            .with_gateway(gateway)
            .map_err(|_| invalid("`gateway` is not an HTTPS URL"))?,
        None => made,
    };
    cloud.clients.insert(name.to_owned(), made);
    Ok(json!({}))
}
fn api_error(error: &api::Error) -> Value {
    use api::Error::*;
    let (kind, status, code) = match error {
        InvalidInput => ("invalid_input", None, None),
        Network => ("network", None, None),
        Http(status) => ("http", Some(*status), None),
        ResponseExceeded => ("response_exceeded", None, None),
        InvalidResponse => ("invalid_response", None, None),
        Api(code) => ("api", None, Some(code.as_str())),
        NotAuthenticated => ("not_authenticated", None, None),
        Crypto => ("crypto", None, None),
    };
    let class = match account::classify(error.clone()) {
        account::Error::Authentication(_) => "authentication",
        account::Error::Remote(_) => "remote",
        _ => "rejected",
    };
    json!({ "kind": kind, "status": status, "code": code, "class": class })
}
fn parse_api_error(value: &Value) -> api::Error {
    use api::Error::*;
    match value["kind"].as_str() {
        Some("invalid_input") => InvalidInput,
        Some("network") => Network,
        Some("http") => value["status"]
            .as_u64()
            .and_then(|status| u16::try_from(status).ok())
            .map_or(InvalidResponse, Http),
        Some("response_exceeded") => ResponseExceeded,
        Some("api") => Api(value["code"].as_str().unwrap_or_default().to_owned()),
        Some("not_authenticated") => NotAuthenticated,
        Some("crypto") => Crypto,
        _ => InvalidResponse,
    }
}
fn account_error(error: &account::Error) -> Value {
    match error {
        account::Error::Remote(error)
        | account::Error::Authentication(error)
        | account::Error::Rejected(error) => api_error(error),
        other => json!({ "kind": format!("{other:?}").to_lowercase(), "class": "local" }),
    }
}
fn device(request: &Map<String, Value>) -> Result<NewDevice, Failure> {
    let device = request
        .get("device")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("`device` must be an object"))?;
    Ok(NewDevice {
        id: string(device, "id")?.to_owned(),
        alias: string(device, "alias")?.to_owned(),
        model: string(device, "model")?.to_owned(),
        device_type: string(device, "device_type")?.to_owned(),
        platform: string(device, "platform")?.to_owned(),
        ciphertext: optional(device, "ciphertext")?.map(str::to_owned),
    })
}
fn route_url(request: &Map<String, Value>) -> Result<url::Url, Failure> {
    api::endpoint(optional(request, "route")?.unwrap_or(api::IOT_BASE_URL))
        .map_err(|_| invalid("`route` is not an HTTPS URL"))
}
fn finished<T: Send + 'static>(
    task: Task<Result<T, api::Error>>,
    ok: impl FnOnce(T) -> Value + Send + 'static,
) -> Task<Done> {
    task.map(|result| Done {
        client: None,
        prepared: None,
        result: result.map(ok).map_err(|error| api_error(&error)),
    })
}
fn signing_in<T: Send + 'static, E: Send + 'static>(
    task: Task<(Client, Result<T, E>)>,
    ok: impl FnOnce(T) -> Value + Send + 'static,
    error: impl FnOnce(&E) -> Value + Send + 'static,
) -> Task<Done> {
    task.map(|(client, result)| Done {
        client: Some(client),
        prepared: None,
        result: result.map(ok).map_err(|e| error(&e)),
    })
}
fn flow(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "task")?;
    admit(&cloud.tasks, id)?;
    if cloud.tasks.contains_key(id) {
        return Err(failure("busy", format!("task `{id}` is running")));
    }
    let name = string(request, "client")?;
    let client = client(cloud, request)?.clone();
    let task = match string(request, "flow")? {
        "sign_in_url" => signing_in(client.sign_in_url(), |url| json!({ "url": url }), api_error),
        "complete" => signing_in(
            account::complete(
                client.clone(),
                string(request, "code")?.to_owned(),
                unsigned(request, "unix_ms")?,
            ),
            |token| {
                json!({
                    "refresh_token": token.refresh_token(),
                    "valid_until_ms": token.valid_until_ms,
                })
            },
            account_error,
        ),
        "authenticate" => signing_in(
            client.authenticate(string(request, "refresh")?.to_owned()),
            |()| json!({}),
            api_error,
        ),
        "list_devices" => finished(
            client.list_devices(),
            |devices| json!({ "devices": devices }),
        ),
        "remove_device" => finished(
            client.remove_device(string(request, "device")?.to_owned()),
            |()| json!({}),
        ),
        "observer_identity" => finished(
            api::observer_identity(),
            |(private_key, csr)| json!({ "private_key": private_key, "csr": csr }),
        ),
        "certificate_otp" => finished(
            client.certificate_otp(),
            |(otp, key)| json!({ "otp": otp, "key": key }),
        ),
        "notification_subscription" => finished(
            client.notification_subscription(
                string(request, "private_key")?.to_owned(),
                string(request, "csr")?.to_owned(),
                route_url(request)?,
            ),
            |subscription| {
                json!({
                    "client_id": subscription.client_id,
                    "filters": subscription.filters,
                    "material": subscription.material,
                })
            },
        ),
        "prepare_pairing" => {
            let task = id.to_owned();
            client
                .prepare_pairing(device(request)?, route_url(request)?)
                .map(move |result| match result {
                    Ok(prepared) => Done {
                        client: None,
                        prepared: Some(prepared),
                        result: Ok(json!({ "prepared": task })),
                    },
                    Err(error) => Done {
                        client: None,
                        prepared: None,
                        result: Err(api_error(&error)),
                    },
                })
        }
        "finish_pairing" => {
            let key = string(request, "prepared")?;
            let device = device(request)?;
            let prepared = cloud
                .prepared
                .remove(key)
                .ok_or_else(|| unknown("prepared pairing", key))?;
            finished(
                client.finish_pairing(device, prepared),
                |material| json!({ "material": material }),
            )
        }
        "register_paired_device" => finished(
            client.register_paired_device(
                device(request)?,
                flag(request, "listed")?,
                string(request, "inventory")?.to_owned(),
            ),
            |()| json!({}),
        ),
        "add_device" => finished(
            client.add_device(device(request)?),
            |result| json!({ "result": result }),
        ),
        other => return Err(invalid(format!("unknown flow `{other}`"))),
    };
    step(
        cloud,
        id,
        Pending {
            task,
            client: name.to_owned(),
            waiting: Kind::Send,
        },
        None,
    )
}
fn resume(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "task")?;
    let answer = request
        .get("answer")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("`answer` must be an object"))?;
    let pending = cloud.tasks.remove(id).ok_or_else(|| unknown("task", id))?;
    let answer = parse_answer(pending.waiting, answer);
    let answer = match answer {
        Ok(answer) => answer,
        Err(error) => {
            // Keep the task: the host can answer again.
            cloud.tasks.insert(id.to_owned(), pending);
            return Err(error);
        }
    };
    step(cloud, id, pending, Some(answer))
}
fn step(
    cloud: &mut Cloud,
    id: &str,
    mut pending: Pending,
    mut answer: Option<Answer>,
) -> Result<Value, Failure> {
    let mut logs = Vec::new();
    let reply = |mut value: Value, logs: Vec<rusthinq_cloud::effects::Log>| {
        if !logs.is_empty() {
            value["logs"] = json!(logs);
        }
        Ok(value)
    };
    loop {
        match pending.task.resume(answer.take()) {
            // Only the link's own flows ask it; nothing here does.
            Step::Effect(Effect::Link(_)) => {
                answer = Some(Answer::Link(rusthinq_cloud::link::Reply::Done))
            }
            Step::Effect(Effect::Log(log)) => {
                logs.push(log);
                answer = Some(Answer::Logged);
            }
            Step::Effect(effect) => {
                let (kind, value) = effect_json(effect);
                pending.waiting = kind;
                cloud.tasks.insert(id.to_owned(), pending);
                return reply(json!({ "effect": value }), logs);
            }
            Step::Done(done) => {
                if let Some(client) = done.client {
                    cloud.clients.insert(pending.client, client);
                }
                if let Some(prepared) = done.prepared {
                    admit(&cloud.prepared, id)?;
                    cloud.prepared.insert(id.to_owned(), prepared);
                }
                let result = match done.result {
                    Ok(value) => json!({ "ok": value }),
                    Err(error) => json!({ "error": error }),
                };
                return reply(json!({ "done": result }), logs);
            }
            Step::Stalled => return Err(failure("stalled", "the flow can make no progress")),
        }
    }
}
pub(crate) fn effect_json(effect: Effect) -> (Kind, Value) {
    match effect {
        Effect::Send(request) => (
            Kind::Send,
            json!({ "send": {
                "step": request.step,
                "method": match request.method { Method::Get => "GET", Method::Post => "POST" },
                "url": request.url.as_str(),
                "headers": request.headers.iter().map(|(k, v)| [k, v]).collect::<Vec<_>>(),
                "body": request.body,
                "timeout_ms": millis(request.timeout.unwrap_or(rusthinq_cloud::api::TIMEOUT)),
                "limit": rusthinq_cloud::api::LIMIT,
                "connect_ms": millis(rusthinq_cloud::api::CONNECT),
            }}),
        ),
        Effect::Sleep(duration) => (Kind::Sleep, json!({ "sleep": millis(duration) })),
        Effect::Random(count) => (Kind::Random, json!({ "random": count })),
        Effect::Now => (Kind::Now, json!({ "now": true })),
        Effect::Key(kind) => (
            Kind::Key,
            json!({ "key": match kind { KeyKind::P256 => "p256", KeyKind::Rsa2048 => "rsa2048" } }),
        ),
        Effect::Sign { private, data } => (
            Kind::Sign,
            json!({ "sign": { "private": private, "data": STANDARD.encode(data) } }),
        ),
        Effect::Encrypt { key, plain } => (
            Kind::Encrypt,
            json!({ "encrypt": { "key": key, "plain": STANDARD.encode(plain) } }),
        ),
        Effect::Verify(Check::Material(material, current)) => (
            Kind::Verify,
            json!({ "verify": { "material": material, "current": current } }),
        ),
        Effect::Verify(Check::Certificates(pem)) => {
            (Kind::Verify, json!({ "verify": { "certificates": pem } }))
        }
        // Answered without the host: `step` and the link.
        Effect::Link(_) | Effect::Log(_) => (Kind::Verify, Value::Null),
    }
}
pub(crate) fn parse_answer(kind: Kind, answer: &Map<String, Value>) -> Result<Answer, Failure> {
    let error = answer.get("error").map(parse_api_error);
    let base64 = |name: &str| bytes(answer, name);
    Ok(match kind {
        Kind::Send => Answer::Response(match error {
            Some(error) => Err(error),
            None => {
                let response = answer
                    .get("response")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid("`response` must be an object"))?;
                let status = u16::try_from(unsigned(response, "status")?)
                    .map_err(|_| invalid("`status` must be an HTTP status"))?;
                let body = bytes(response, "body")?;
                if body.len() > api::LIMIT {
                    Err(api::Error::ResponseExceeded)
                } else {
                    Ok(Response { status, body })
                }
            }
        }),
        Kind::Sleep => Answer::Slept,
        Kind::Random => Answer::Random(base64("random")?),
        Kind::Now => {
            let now = answer
                .get("now")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid("`now` must be an object"))?;
            Answer::Now {
                clock: Duration::from_millis(unsigned(now, "clock_ms")?),
                unix_ms: unsigned(now, "unix_ms")?,
            }
        }
        Kind::Key => Answer::Key(match error {
            Some(error) => Err(error),
            None => {
                let key = answer
                    .get("key")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid("`key` must be an object"))?;
                Ok(Key {
                    private: string(key, "private")?.to_owned(),
                    public: bytes(key, "public")?,
                })
            }
        }),
        Kind::Sign => Answer::Signed(match error {
            Some(error) => Err(error),
            None => Ok(base64("signed")?),
        }),
        Kind::Encrypt => Answer::Encrypted(match error {
            Some(error) => Err(error),
            None => Ok(base64("encrypted")?),
        }),
        Kind::Verify => Answer::Verified(match error {
            Some(error) => Err(error),
            None => Ok(()),
        }),
    })
}
fn renewal(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let name = string(request, "client")?;
    let now = now(request)?;
    let renewal = if let Some(stored) = request.get("stored") {
        let stored = stored
            .as_bool()
            .ok_or_else(|| invalid("`stored` must be a boolean"))?;
        admit(&cloud.renewals, name)?;
        cloud
            .renewals
            .insert(name.to_owned(), Renewal::new(stored, now));
        cloud.renewals.get_mut(name)
    } else {
        cloud.renewals.get_mut(name)
    }
    .ok_or_else(|| unknown("renewal", name))?;
    if request.contains_key("succeeded") {
        renewal.succeeded(Duration::from_millis(unsigned(request, "succeeded")?), now);
    } else if request.contains_key("failed") {
        let error = api::Error::Network;
        let failed = match string(request, "failed")? {
            "remote" => account::Error::Remote(error),
            "authentication" => account::Error::Authentication(error),
            "rejected" => account::Error::Rejected(error),
            _ => account::Error::Storage,
        };
        renewal.failed(&failed, now);
    }
    Ok(json!({ "next_ms": renewal.next.map(millis) }))
}

// Bridging.

fn route(request: &Map<String, Value>) -> Result<Value, Failure> {
    let platform = match string(request, "platform")? {
        "thinq1" => Platform::ThinQ1,
        "thinq2" => Platform::ThinQ2,
        _ => return Err(invalid("`platform` is `thinq2` or `thinq1`")),
    };
    let payload = bytes(request, "payload")?;
    let cmd = bridge::command_name(&payload);
    let routed = bridge::downlink(
        platform,
        flag(request, "ready")?,
        flag(request, "driver")?,
        &payload,
    );
    Ok(match routed {
        Downlink::Withheld => json!({ "route": "withheld", "cmd": cmd }),
        Downlink::Thinq1 => json!({ "route": "thinq1", "cmd": cmd }),
        Downlink::Thinq2(command) => json!({ "route": "thinq2", "command": command, "cmd": cmd }),
        Downlink::NotReady => json!({ "route": "not_ready", "cmd": cmd }),
        Downlink::Invalid => json!({ "route": "invalid", "cmd": cmd }),
    })
}
fn bridge_failure(error: bridge::Error) -> Failure {
    use bridge::Error::*;
    let kind = match error {
        InvalidConfig => "invalid_config",
        InvalidIdentity => "invalid_identity",
        Capacity => "capacity",
        GenerationExhausted => "generation_exhausted",
        Stale => "stale",
        Disabled => "disabled",
        IncarnationConflict => "incarnation_conflict",
        InvalidPayload => "invalid_payload",
    };
    failure(kind, kind)
}
fn change_json(change: Change) -> Value {
    match change {
        Change::Changed(status) => json!({ "changed": status }),
        Change::Deregistered(registration) => json!({ "deregistered": registration }),
    }
}
fn parsed<T: serde::de::DeserializeOwned>(
    request: &Map<String, Value>,
    name: &str,
) -> Result<T, Failure> {
    serde_json::from_value(
        request
            .get(name)
            .cloned()
            .ok_or_else(|| invalid(format!("missing `{name}`")))?,
    )
    .map_err(|error| invalid(format!("`{name}`: {error}")))
}
fn registration(request: &Map<String, Value>) -> Result<Registration, Failure> {
    parsed(request, "registration")
}
fn local(request: &Map<String, Value>) -> Result<Local, Failure> {
    parsed(request, "local")
}
fn registry(
    cloud: &mut Cloud,
    request: &Map<String, Value>,
    op: impl FnOnce(&mut Registry, &Map<String, Value>) -> Result<Value, Failure>,
) -> Result<Value, Failure> {
    let registry = cloud
        .registry
        .as_mut()
        .ok_or_else(|| failure("not_ready", "`bridge_configure` first"))?;
    op(registry, request)
}

// Notifications.

fn notify_outputs(outputs: Vec<notifications::Output>) -> Value {
    outputs
        .into_iter()
        .map(|output| match output {
            notifications::Output::Write(bytes) => json!({ "write": STANDARD.encode(bytes) }),
            notifications::Output::Ready => json!({ "ready": true }),
            notifications::Output::Notification(value) => json!({ "notification": value }),
        })
        .collect()
}
fn notify_error(error: &notifications::Error) -> Value {
    let kind = match error.kind {
        notifications::Kind::Invalid => "invalid_data",
        notifications::Kind::TimedOut => "timed_out",
    };
    json!({ "kind": kind, "message": error.message })
}
fn notify_open(cloud: &mut Cloud, request: &Map<String, Value>) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    admit(&cloud.observers, id)?;
    let filters: Vec<String> = parsed(request, "filters")?;
    let (observer, connect) =
        Observer::start(string(request, "client_id")?, &filters, now(request)?)
            .map_err(|error| failure("invalid_subscription", error.message.into_owned()))?;
    let deadline = millis(observer.next_deadline());
    cloud.observers.insert(id.to_owned(), observer);
    Ok(json!({
        "outputs": notify_outputs(vec![notifications::Output::Write(connect)]),
        "deadline_ms": deadline,
    }))
}
fn notify_op(
    cloud: &mut Cloud,
    request: &Map<String, Value>,
    op: impl FnOnce(
        &mut Observer,
        Duration,
        &Map<String, Value>,
    ) -> Result<Result<Vec<notifications::Output>, notifications::Error>, Failure>,
) -> Result<Value, Failure> {
    let id = string(request, "id")?;
    let now = now(request)?;
    let observer = cloud
        .observers
        .get_mut(id)
        .ok_or_else(|| unknown("subscription", id))?;
    match op(observer, now, request)? {
        Ok(outputs) => Ok(json!({
            "outputs": notify_outputs(outputs),
            "deadline_ms": millis(observer.next_deadline()),
        })),
        Err(error) => {
            cloud.observers.remove(id);
            Ok(json!({ "ended": notify_error(&error) }))
        }
    }
}
