//! What appliances ask over HTTPS: ThinQ2 provisioning (`rusthinq_protocol::provisioning`) and
//! ThinQ1's XML requests (`rusthinq_protocol::thinq1_http`), for a host that serves HTTPS and
//! signs with its CA:
//!
//! - `https_head {routes, method, path, query?, host?, content_type?, content_length?,
//!   device_id?, device_type?}` → `{reply}`, `{body}` or `{unhandled: {path, host}}`.
//!   `routes` is `{hostname, root, https_port?, mqtts_port?, advertise_requested_host?,
//!   api_server?, mqtt_server?}`, ports 443 and 8883 by default. `device_id` and
//!   `device_type` are the `x-lgedm-*` headers.
//! - For `{body: {max_body, ...}}`, read at most `max_body` bytes, then
//!   `https_body {pending, body, unix_ms}` with `pending` the `body` object as it came and
//!   `body` base64, or `unread` (`too_large`, `timed_out` or `malformed`) instead of `body`.
//!   → `{reply, metadata?}` or `{sign: {device, csr}}`. Hand `metadata` to the runtime
//!   (`runtime_metadata`); if that fails, answer 503 instead.
//! - After `sign`: `https_signed {pem}` or `{unsigned}` (`busy` or `refused`) → `{reply}`.
//!
//! A `reply` is `{status, content_type?, text?}`, an empty body when `text` is absent. For
//! `unhandled`, send 200 with an empty `text/xml;charset=utf-8` body.

use crate::{Failure, invalid, string};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusthinq_protocol::{
    provisioning::{self, Body, Head, Reply, Routes, Unread, Unsigned, signed},
    thinq1_http,
};
use serde_json::{Map, Value, json};

pub(crate) fn dispatch(op: &str, request: &Map<String, Value>) -> Option<Result<Value, Failure>> {
    Some(match op {
        "https_head" => head(request),
        "https_body" => read(request),
        "https_signed" => sign(request),
        _ => return None,
    })
}

fn optional<'a>(request: &'a Map<String, Value>, name: &str) -> Result<Option<&'a str>, Failure> {
    match request.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(invalid(format!("`{name}` must be a string"))),
    }
}
fn number(request: &Map<String, Value>, name: &str) -> Result<Option<u64>, Failure> {
    match request.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| invalid(format!("`{name}` must be a non-negative integer"))),
    }
}
fn port(request: &Map<String, Value>, name: &str, default: u16) -> Result<u16, Failure> {
    number(request, name)?.map_or(Ok(default), |port| {
        u16::try_from(port).map_err(|_| invalid(format!("`{name}` must be a port")))
    })
}
fn routes(request: &Map<String, Value>) -> Result<Routes, Failure> {
    let routes = request
        .get("routes")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("`routes` must be an object"))?;
    let advertise = match routes.get("advertise_requested_host") {
        None | Some(Value::Null) => false,
        Some(value) => value
            .as_bool()
            .ok_or_else(|| invalid("`advertise_requested_host` must be a boolean"))?,
    };
    let made = Routes {
        hostname: string(routes, "hostname")?.to_owned(),
        root: string(routes, "root")?.to_owned(),
        https_port: port(routes, "https_port", 443)?,
        mqtts_port: port(routes, "mqtts_port", 8883)?,
        advertise_requested_host: advertise,
        api_server: optional(routes, "api_server")?.map(str::to_owned),
        mqtt_server: optional(routes, "mqtt_server")?.map(str::to_owned),
    };
    if !made.valid() {
        return Err(invalid("`routes` cannot be served"));
    }
    Ok(made)
}
fn reply(reply: Reply) -> Value {
    let mut out = json!({ "status": reply.status });
    if let Some(value) = reply.json {
        out["content_type"] = "application/json".into();
        out["text"] = value.to_string().into();
    }
    json!({ "reply": out })
}
fn thinq1_reply(reply: thinq1_http::Reply) -> Value {
    json!({ "reply": {
        "status": reply.status, "content_type": reply.content_type, "text": reply.body,
    }})
}

fn head(request: &Map<String, Value>) -> Result<Value, Failure> {
    let path = string(request, "path")?;
    let method = string(request, "method")?;
    let length = number(request, "content_length")?;
    if thinq1_http::is_thinq1(path) {
        let max_body = thinq1_http::MAX_BODY;
        let head = thinq1_http::head(
            method,
            path,
            optional(request, "device_id")?,
            optional(request, "device_type")?,
            length,
            max_body,
        );
        return Ok(match head {
            thinq1_http::Head::Reply(made) => thinq1_reply(made),
            thinq1_http::Head::Body(pending) => json!({ "body": {
                "max_body": max_body, "thinq1": {
                    "path": pending.path, "device_id": pending.device_id,
                    "device_type": pending.device_type,
                },
            }}),
        });
    }
    let max_body = provisioning::MAX_BODY;
    let head = routes(request)?.head(
        method,
        path,
        optional(request, "query")?,
        optional(request, "host")?,
        optional(request, "content_type")?,
        length,
        max_body,
    );
    Ok(match head {
        Head::Reply(made) => reply(made),
        Head::Body { device } => json!({ "body": { "max_body": max_body, "device": device } }),
        Head::Unhandled { path, host } => json!({ "unhandled": { "path": path, "host": host } }),
    })
}
fn read(request: &Map<String, Value>) -> Result<Value, Failure> {
    let pending = request
        .get("pending")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("`pending` must be the `body` of `https_head`"))?;
    let bytes = match optional(request, "unread")? {
        Some("too_large") => Err(Unread::TooLarge),
        Some("timed_out") => Err(Unread::TimedOut),
        Some("malformed") => Err(Unread::Malformed),
        Some(other) => return Err(invalid(format!("unknown `unread` `{other}`"))),
        None => Ok(STANDARD
            .decode(string(request, "body")?)
            .map_err(|_| invalid("`body` is not base64"))?),
    };
    let bytes = bytes.as_deref().map_err(|e| *e);
    if let Some(thinq1) = pending.get("thinq1").and_then(Value::as_object) {
        let pending = thinq1_http::Pending {
            path: string(thinq1, "path")?.to_owned(),
            device_id: optional(thinq1, "device_id")?.map(str::to_owned),
            device_type: optional(thinq1, "device_type")?.map(str::to_owned),
        };
        let (made, metadata) = thinq1_http::body(pending, bytes, number(request, "unix_ms")?);
        let mut out = thinq1_reply(made);
        if let Some(metadata) = metadata {
            out["metadata"] = json!({
                "device_id": metadata.device_id, "model_name": metadata.model_name,
                "device_type": metadata.device_type, "model_id": metadata.model_id,
                "sw_version": metadata.sw_version,
            });
        }
        return Ok(out);
    }
    let device = string(pending, "device")?.to_owned();
    Ok(match provisioning::body(device, bytes) {
        Body::Reply(made) => reply(made),
        Body::Sign { device, csr } => json!({ "sign": { "device": device, "csr": csr } }),
    })
}
fn sign(request: &Map<String, Value>) -> Result<Value, Failure> {
    let result = match (optional(request, "pem")?, optional(request, "unsigned")?) {
        (Some(pem), None) => Ok(pem.to_owned()),
        (None, Some("busy")) => Err(Unsigned::Busy),
        (None, Some("refused")) => Err(Unsigned::Refused),
        _ => return Err(invalid("give `pem`, or `unsigned` as `busy` or `refused`")),
    };
    Ok(reply(signed(result)))
}
