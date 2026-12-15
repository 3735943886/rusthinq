//! ThinQ2 HTTPS provisioning without I/O: what a request is answered with. The host reads the
//! request, its body within its own limits and deadlines, signs requests with its CA and writes
//! the [`Reply`].
//!
//! 1. [`Routes::head`] with the method, path and headers.
//! 2. For [`Head::Body`], read the body, then [`Routes::body`].
//! 3. For [`Body::Sign`], sign, then [`signed`].
use crate::client_hello::hostname;
use serde_json::{Value, json};

/// The largest body a host may read (and the default).
pub const MAX_BODY: usize = 65536;
/// How much of an unhandled path a host should report.
pub const MAX_REPORTED_PATH: usize = 256;
const MAX_URL: usize = 2048;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Routes {
    pub hostname: String,
    pub https_port: u16,
    pub mqtts_port: u16,
    /// Answer `/route` with the name the appliance asked for, not `hostname`.
    pub advertise_requested_host: bool,
    /// Verbatim `/route` endpoints (0.1 `advertise = "<url>"`), e.g. a reverse proxy.
    pub api_server: Option<String>,
    pub mqtt_server: Option<String>,
    /// PEM served by `/route/certificate`: the CA, or a custom root.
    pub root: String,
}

/// An HTTP response. `json` absent is an empty body.
#[derive(Clone, Debug, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub json: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Head {
    Reply(Reply),
    /// Read at most `max_body` bytes, then call [`Routes::body`] for this appliance.
    Body {
        device: String,
    },
    /// No route: answer 200 with an empty `text/xml;charset=utf-8` body, and report it.
    Unhandled {
        path: String,
        host: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum Body {
    Reply(Reply),
    /// Sign `csr` for `device` with the CA, then [`signed`].
    Sign {
        device: String,
        csr: String,
    },
}

/// Why a host could not sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsigned {
    /// Too many requests at once, or stopping: the appliance may retry.
    Busy,
    /// Anything else, an invalid request among them.
    Refused,
}

/// Why a host's body could not be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unread {
    TooLarge,
    TimedOut,
    Malformed,
}

impl Routes {
    pub fn new(hostname: String, root: String) -> Self {
        Self {
            hostname,
            https_port: 443,
            mqtts_port: 8883,
            advertise_requested_host: false,
            api_server: None,
            mqtt_server: None,
            root,
        }
    }

    /// Whether this can be served. The host checks that `root` holds certificates.
    pub fn valid(&self) -> bool {
        let url = |url: &String| {
            url.is_empty() || url.len() > MAX_URL || url.chars().any(char::is_control)
        };
        hostname(&self.hostname)
            && self.https_port != 0
            && self.mqtts_port != 0
            && !self.root.is_empty()
            && self.root.len() <= 262144
            && ![&self.api_server, &self.mqtt_server]
                .into_iter()
                .flatten()
                .any(url)
    }

    /// The answer to a request's head. `query` is the part after `?`; `content_length` the
    /// header's value, when it is a number.
    #[allow(clippy::too_many_arguments)]
    pub fn head(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        host: Option<&str>,
        content_type: Option<&str>,
        content_length: Option<u64>,
        max_body: usize,
    ) -> Head {
        let only = |allowed: &str, reply: Reply| {
            Head::Reply(if method == allowed { reply } else { empty(405) })
        };
        match path {
            "/route" => {
                let name = match host.and_then(host_name) {
                    Some(requested) if self.advertise_requested_host => requested,
                    _ => &self.hostname,
                };
                let api = self.api_server.clone();
                let mqtt = self.mqtt_server.clone();
                only(
                    "GET",
                    ok(json!({
                        "apiServer": api.unwrap_or_else(|| endpoint("https", name, self.https_port)),
                        "mqttServer": mqtt.unwrap_or_else(|| endpoint("ssl", name, self.mqtts_port)),
                    })),
                )
            }
            "/route/certificate" => only("GET", self.root_certificate(query)),
            _ if path.starts_with("/device/") && path.ends_with("/certificate") => {
                if method != "POST" {
                    return Head::Reply(empty(405));
                }
                let Some(device) = path.get(8..path.len() - 12).and_then(device_id) else {
                    return Head::Reply(empty(400));
                };
                if !content_type.is_some_and(json_type) {
                    return Head::Reply(empty(415));
                }
                if content_length.is_some_and(|length| length > max_body as u64) {
                    return Head::Reply(empty(413));
                }
                Head::Body { device }
            }
            _ => {
                let mut end = path.len().min(MAX_REPORTED_PATH);
                while !path.is_char_boundary(end) {
                    end -= 1;
                }
                Head::Unhandled {
                    path: path[..end].to_owned(),
                    host: host.and_then(host_name).map(str::to_owned),
                }
            }
        }
    }

    fn root_certificate(&self, query: Option<&str>) -> Reply {
        let named = query.is_some_and(|query| {
            query.split('&').any(|pair| {
                percent_decode(pair.split('=').next().unwrap_or("")).as_deref() == Some("name")
            })
        });
        ok(if named {
            json!({ "certificatePem": self.root })
        } else {
            json!(["common-server", "aws-iot"])
        })
    }
}

/// The answer once the body of [`Head::Body`] was read, or could not be.
pub fn body(device: String, body: Result<&[u8], Unread>) -> Body {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(Unread::TooLarge) => return Body::Reply(empty(413)),
        Err(Unread::TimedOut) => return Body::Reply(empty(408)),
        Err(Unread::Malformed) => return Body::Reply(empty(400)),
    };
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Body::Reply(empty(400));
    };
    match value.get("csr").and_then(Value::as_str) {
        Some(csr) => Body::Sign {
            device,
            csr: csr.to_owned(),
        },
        None => Body::Reply(empty(422)),
    }
}

/// The answer once the host signed (its certificate, PEM) or could not.
pub fn signed(result: Result<String, Unsigned>) -> Reply {
    match result {
        Ok(pem) => ok(json!({ "certificatePem": pem })),
        Err(Unsigned::Busy) => Reply {
            status: 503,
            json: Some(json!({ "resultCode": "9999" })),
        },
        Err(Unsigned::Refused) => Reply {
            status: 200,
            json: Some(json!({ "resultCode": "9999" })),
        },
    }
}

/// A `Host` header's name, without its port; none when it is not a hostname.
pub fn host_name(host: &str) -> Option<&str> {
    let name = if let Some((name, port)) = host.rsplit_once(':') {
        port.parse::<u16>().ok().filter(|port| *port != 0)?;
        name
    } else {
        host
    };
    hostname(name).then_some(name)
}

fn device_id(encoded: &str) -> Option<String> {
    let device = percent_decode(encoded)?;
    (!device.is_empty() && device.len() <= 256 && !device.contains(['/', '+', '#', '\0']))
        .then_some(device)
}
fn json_type(value: &str) -> bool {
    let mime = value.split(';').next().unwrap_or("").trim();
    mime.eq_ignore_ascii_case("application/json")
        || (mime.starts_with("application/") && mime.ends_with("+json"))
}
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        let hex = |at: usize| bytes.get(at).and_then(|b| (*b as char).to_digit(16));
        match (byte, hex(index + 1), hex(index + 2)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                index += 3;
            }
            _ => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}
fn endpoint(scheme: &str, host: &str, port: u16) -> String {
    format!("{scheme}://{host}:{port}")
}
fn ok(result: Value) -> Reply {
    Reply {
        status: 200,
        json: Some(json!({ "resultCode": "0000", "result": result })),
    }
}
fn empty(status: u16) -> Reply {
    Reply { status, json: None }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routes() -> Routes {
        Routes::new("rusthinq.lan".into(), "ROOT".into())
    }
    fn head(method: &str, path: &str, query: Option<&str>, host: Option<&str>) -> Head {
        routes().head(
            method,
            path,
            query,
            host,
            Some("application/json"),
            None,
            MAX_BODY,
        )
    }
    fn reply(head: Head) -> Reply {
        match head {
            Head::Reply(reply) => reply,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn route_advertises_the_configured_or_requested_name() {
        let result = |reply: Reply| reply.json.unwrap()["result"].clone();
        let got = result(reply(head("GET", "/route", None, Some("x.example:443"))));
        assert_eq!(got["apiServer"], "https://rusthinq.lan:443");
        assert_eq!(got["mqttServer"], "ssl://rusthinq.lan:8883");
        let mut requested = routes();
        requested.advertise_requested_host = true;
        let ask = |requested: &Routes, host| {
            let head = requested.head("GET", "/route", None, host, None, None, MAX_BODY);
            result(reply(head))["mqttServer"].clone()
        };
        assert_eq!(
            ask(&requested, Some("x.example:443")),
            "ssl://x.example:8883"
        );
        assert_eq!(
            ask(&requested, Some("x.example:0")),
            "ssl://rusthinq.lan:8883"
        );
        assert_eq!(ask(&requested, Some("10.0.0.1")), "ssl://rusthinq.lan:8883");
        requested.mqtt_server = Some("ssl://proxy:1".into());
        assert_eq!(ask(&requested, None), "ssl://proxy:1");
        assert_eq!(reply(head("POST", "/route", None, None)).status, 405);
    }

    #[test]
    fn root_certificate_by_name_or_list() {
        let result = |query| {
            reply(head("GET", "/route/certificate", query, None))
                .json
                .unwrap()["result"]
                .clone()
        };
        assert_eq!(result(None), json!(["common-server", "aws-iot"]));
        assert_eq!(result(Some("na%6De=aws-iot"))["certificatePem"], "ROOT");
        assert_eq!(result(Some("names=x")), json!(["common-server", "aws-iot"]));
    }

    #[test]
    fn certificate_requests_are_checked_before_the_body() {
        let at = |method, path: &str, kind: Option<&str>, length| {
            routes().head(method, path, None, None, kind, length, 100)
        };
        let json = Some("application/vnd.lg+json; charset=utf-8");
        assert_eq!(
            at("POST", "/device/a%2Db%20c/certificate", json, Some(100)),
            Head::Body {
                device: "a-b c".into()
            }
        );
        assert_eq!(
            reply(at("GET", "/device/a/certificate", json, None)).status,
            405
        );
        for path in [
            "/device/certificate",
            "/device//certificate",
            "/device/a%2Fb/certificate",
            "/device/%ff/certificate",
        ] {
            assert_eq!(reply(at("POST", path, json, None)).status, 400, "{path}");
        }
        assert_eq!(
            reply(at(
                "POST",
                "/device/a/certificate",
                Some("text/plain"),
                None
            ))
            .status,
            415
        );
        assert_eq!(
            reply(at("POST", "/device/a/certificate", None, None)).status,
            415
        );
        assert_eq!(
            reply(at("POST", "/device/a/certificate", json, Some(101))).status,
            413
        );
    }

    #[test]
    fn bodies_and_signatures() {
        let device = || "d".to_string();
        assert_eq!(
            body(device(), Ok(br#"{"csr":"PEM"}"#)),
            Body::Sign {
                device: device(),
                csr: "PEM".into()
            }
        );
        let status = |result| match result {
            Body::Reply(reply) => reply.status,
            other => panic!("{other:?}"),
        };
        assert_eq!(status(body(device(), Ok(b"{}"))), 422);
        assert_eq!(status(body(device(), Ok(b"{"))), 400);
        assert_eq!(status(body(device(), Err(Unread::TooLarge))), 413);
        assert_eq!(status(body(device(), Err(Unread::TimedOut))), 408);
        let ok = signed(Ok("CERT".into()));
        assert_eq!(
            ok.json.unwrap(),
            json!({"resultCode": "0000", "result": {"certificatePem": "CERT"}})
        );
        assert_eq!(signed(Err(Unsigned::Busy)).status, 503);
        assert_eq!(
            signed(Err(Unsigned::Refused)),
            Reply {
                status: 200,
                json: Some(json!({"resultCode": "9999"}))
            }
        );
    }

    #[test]
    fn other_paths_are_reported_and_cut() {
        let long = format!("/{}é", "a".repeat(MAX_REPORTED_PATH - 2));
        match head("PUT", &long, None, Some("Lg.example:8443")) {
            Head::Unhandled { path, host } => {
                assert_eq!(path.len(), MAX_REPORTED_PATH - 1);
                assert_eq!(host.as_deref(), Some("Lg.example"));
            }
            other => panic!("{other:?}"),
        }
        assert!(routes().valid());
        let mut bad = routes();
        bad.api_server = Some("a\nb".into());
        assert!(!bad.valid());
    }
}
