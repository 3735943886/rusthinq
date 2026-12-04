//! ThinQ1 appliances' XML requests over HTTPS (`/lgehadm/`), without I/O. The host reads the
//! request and its body within its own limits and deadlines, and writes the [`Reply`].
//!
//! 1. [`head`] with the method, path and headers.
//! 2. For [`Head::Body`], read the body, then [`body`] with the time of day.
//! 3. Hand the [`Metadata`] on, if any; when it cannot be taken, answer 503 instead.
use crate::provisioning::Unread;
use quick_xml::{Reader, XmlVersion, events::Event};

/// The largest body a host may read (and the default).
pub const MAX_BODY: usize = 1_000_000;
const XML_HEADER: &str = r#"<?xml version="1.0" encoding="utf-8" standalone="yes"?>"#;
const OK: &str = "<returnCd>0000</returnCd><returnMsg>OK</returnMsg>";
const TOTAL: &str = "/lgehadm/api/Device/TotalDeviceInfoSvc";
const POWER: &str = "/lgehadm/api/Grid/PowerSavingInfoSvc";
const FIRMWARE: &str = "/lgehadm/api/Rtos/FWInfoSettingSvc";
const DIAGNOSTICS: &str = "/lgehadm/report/diagmon";

/// What a ThinQ1 appliance told about itself over HTTP, before its session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    pub device_id: String,
    pub model_name: String,
    pub device_type: String,
    pub model_id: String,
    pub sw_version: String,
}

/// An HTTP response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub status: u16,
    pub content_type: &'static str,
    pub body: String,
}

/// A request whose body is to be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending {
    pub path: String,
    pub device_id: Option<String>,
    pub device_type: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Head {
    Reply(Reply),
    /// Read at most `max_body` bytes, then call [`body`].
    Body(Pending),
}

/// Whether a request is ThinQ1's; the others are provisioning's.
pub fn is_thinq1(path: &str) -> bool {
    path.starts_with("/lgehadm/")
}

/// The answer to a request's head. `device_id` and `device_type` are the `x-lgedm-deviceid`
/// and `x-lgedm-devicetype` headers (a value that is not text as `""`); `content_length` the
/// header's value, when it is a number.
pub fn head(
    method: &str,
    path: &str,
    device_id: Option<&str>,
    device_type: Option<&str>,
    content_length: Option<u64>,
    max_body: usize,
) -> Head {
    if ![TOTAL, POWER, FIRMWARE, DIAGNOSTICS].contains(&path) {
        return Head::Reply(reply(200, "application/json", "{}".into()));
    }
    if method != "POST" {
        return Head::Reply(empty(405));
    }
    let id = device_id.and_then(|value| field(value, 256));
    let kind = device_type.and_then(|value| field(value, 128));
    if path == TOTAL && (id.is_none() || (device_type.is_some() && kind.is_none())) {
        return Head::Reply(empty(400));
    }
    if content_length.is_some_and(|length| length > max_body as u64) {
        return Head::Reply(empty(413));
    }
    Head::Body(Pending {
        path: path.to_owned(),
        device_id: id,
        device_type: kind,
    })
}

/// The answer once the body was read, or could not be, and what the appliance told about
/// itself. `now_ms` is the time of day (Unix, ms), when the host has it.
pub fn body(
    pending: Pending,
    body: Result<&[u8], Unread>,
    now_ms: Option<u64>,
) -> (Reply, Option<Metadata>) {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(Unread::TooLarge) => return (empty(413), None),
        Err(Unread::TimedOut) => return (empty(408), None),
        Err(Unread::Malformed) => return (empty(400), None),
    };
    match pending.path.as_str() {
        POWER => (
            xml("<returnCd>0108</returnCd><returnMsg>No Saving Data.</returnMsg>"),
            None,
        ),
        FIRMWARE => (xml(OK), None),
        DIAGNOSTICS => (empty(200), None),
        _ => {
            let Ok(parsed) = parse(bytes) else {
                return (empty(400), None);
            };
            let inner = match parsed.item.as_deref() {
                Some("DM_SETTING_INFO_GET_URI") => format!(
                    "{OK}<itemList><elementList><elementCode>settingInfoList</elementCode><elementValueList><code>BlackBox</code><value>N</value></elementValueList></elementList><item>DM_SETTING_INFO_GET_URI</item><returnCode>0000</returnCode></itemList>"
                ),
                Some("THINQ_TIME_SYNC_URI") => {
                    let Some(time) = now_ms.and_then(utc) else {
                        return (empty(503), None);
                    };
                    format!(
                        "{OK}<itemList><elementList><elementCode>utcTime</elementCode><elementValue>{time}</elementValue></elementList><elementList><elementCode>timezone</elementCode><elementValue>0</elementValue></elementList><item>THINQ_TIME_SYNC_URI</item><returnCode>0000</returnCode></itemList>"
                    )
                }
                _ => OK.into(),
            };
            let metadata = match (parsed.model, pending.device_type, pending.device_id) {
                (Some(model_name), Some(device_type), Some(device_id)) => Some(Metadata {
                    device_id,
                    model_name,
                    device_type,
                    model_id: parsed.model_id.unwrap_or_default(),
                    sw_version: parsed.sw_version.unwrap_or_default(),
                }),
                _ => None,
            };
            (xml(&inner), metadata)
        }
    }
}

/// The answer when the host could not take the [`Metadata`].
pub fn unavailable() -> Reply {
    empty(503)
}

/// `YYYY-MM-DD HH:MM:SS`, UTC.
fn utc(ms: u64) -> Option<String> {
    let seconds = i64::try_from(ms / 1000).ok()?;
    let time = chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0)?;
    use chrono::{Datelike, Timelike};
    Some(format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        time.year(),
        time.month(),
        time.day(),
        time.hour(),
        time.minute(),
        time.second()
    ))
}
fn field(value: &str, maximum: usize) -> Option<String> {
    (!value.is_empty() && value.len() <= maximum && !value.chars().any(char::is_control))
        .then(|| value.to_owned())
}
fn empty(status: u16) -> Reply {
    reply(status, "text/plain", String::new())
}
fn reply(status: u16, content_type: &'static str, body: String) -> Reply {
    Reply {
        status,
        content_type,
        body,
    }
}
fn xml(inner: &str) -> Reply {
    reply(
        200,
        "text/xml;charset=utf-8",
        format!("{XML_HEADER}<lgedmRoot>{inner}</lgedmRoot>"),
    )
}
#[derive(Default)]
struct Parsed {
    model: Option<String>,
    item: Option<String>,
    model_id: Option<String>,
    sw_version: Option<String>,
}
fn parse(bytes: &[u8]) -> Result<Parsed, ()> {
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    if text.chars().any(|character| !xml_character(character)) {
        return Err(());
    }
    let mut reader = Reader::from_str(text);
    reader.config_mut().expand_empty_elements = true;
    let mut seen = [false; 4];
    let mut stack: Vec<Vec<u8>> = Vec::new();
    let mut parsed = Parsed::default();
    let mut value = String::new();
    let mut root = false;
    loop {
        match reader.read_event().map_err(|_| ())? {
            Event::Start(element) => {
                if target(&stack).is_some() {
                    return Err(());
                }
                for attribute in element.attributes() {
                    let attribute = attribute.map_err(|_| ())?;
                    attribute
                        .normalized_value(XmlVersion::Implicit1_0)
                        .map_err(|_| ())?;
                }
                if stack.is_empty() {
                    if root || element.name().as_ref() != "lgedmRoot" {
                        return Err(());
                    }
                    root = true;
                }
                if stack.len() == 16 {
                    return Err(());
                }
                stack.push(element.name().as_ref().as_bytes().to_vec());
                if let Some(model) = target(&stack) {
                    let index = model;
                    if seen[index] {
                        return Err(());
                    }
                    seen[index] = true;
                    value.clear();
                }
            }
            Event::Empty(_) => return Err(()),
            Event::Text(text) => {
                append(&mut value, &stack, &text)?;
            }
            Event::CData(text) => {
                if stack.is_empty() {
                    return Err(());
                }
                append(&mut value, &stack, &text)?;
            }
            Event::GeneralRef(reference) => {
                let encoded = format!("&{};", &*reference);
                let decoded = quick_xml::escape::unescape(&encoded).map_err(|_| ())?;
                append(&mut value, &stack, &decoded)?;
            }
            Event::End(element) => {
                if stack.last().map(Vec::as_slice) != Some(element.name().as_ref().as_bytes()) {
                    return Err(());
                }
                if let Some(model) = target(&stack) {
                    let slot = match model {
                        0 => &mut parsed.model,
                        1 => &mut parsed.item,
                        2 => &mut parsed.model_id,
                        _ => &mut parsed.sw_version,
                    };
                    if slot.is_some() {
                        return Err(());
                    }
                    let text = value.trim().to_owned();
                    if model >= 2 && (text.len() > 256 || text.chars().any(char::is_control)) {
                        return Err(());
                    }
                    if !text.is_empty() {
                        *slot = Some(text);
                    }
                }
                stack.pop();
            }
            Event::DocType(_) => return Err(()),
            Event::Eof => {
                return if root && stack.is_empty() {
                    Ok(parsed)
                } else {
                    Err(())
                };
            }
            _ => {}
        }
    }
}
fn xml_character(character: char) -> bool {
    matches!(character as u32, 9 | 10 | 13 | 0x20..=0xd7ff | 0xe000..=0xfffd | 0x10000..=0x10ffff)
}
fn append(value: &mut String, stack: &[Vec<u8>], decoded: &str) -> Result<(), ()> {
    if decoded.chars().any(|character| !xml_character(character)) {
        return Err(());
    }
    if target(stack).is_some() {
        if value.len() + decoded.len() > 1024 {
            return Err(());
        }
        value.push_str(decoded);
    } else if stack.is_empty() && !decoded.trim().is_empty() {
        return Err(());
    }
    Ok(())
}
fn target(stack: &[Vec<u8>]) -> Option<usize> {
    if stack.len() == 2 && stack[0] == b"lgedmRoot" && stack[1] == b"modelName" {
        Some(0)
    } else if stack.len() == 3
        && stack[0] == b"lgedmRoot"
        && stack[1] == b"itemList"
        && stack[2] == b"item"
    {
        Some(1)
    } else if stack.len() == 2 && stack[0] == b"lgedmRoot" && stack[1] == b"modelId" {
        Some(2)
    } else if stack.len() == 2 && stack[0] == b"lgedmRoot" && stack[1] == b"swVersion" {
        Some(3)
    } else {
        None
    }
}
