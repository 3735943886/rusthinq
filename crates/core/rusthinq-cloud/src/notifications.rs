//! A read-only subscription to the LG account's notifications: the MQTT handshake, QoS 0/1
//! delivery and keepalive, fed bytes and ticked on the host's clock. It never provisions
//! appliances. The host owns the socket, its 10 s write limit, stopping, and what happens when
//! its consumer cannot keep up.
use rusthinq_protocol::mqtt;
use serde_json::{Value, json};
use std::{borrow::Cow, fmt, time::Duration};

const MAX: usize = 65536;
const HANDSHAKE: Duration = Duration::from_secs(15);
const READ: Duration = Duration::from_secs(60);
const PING: Duration = Duration::from_secs(25);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// LG sent something a read-only subscriber does not accept.
    Invalid,
    /// The handshake or a read took too long.
    TimedOut,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub kind: Kind,
    pub message: Cow<'static, str>,
}
impl Error {
    fn invalid() -> Self {
        Self {
            kind: Kind::Invalid,
            message: "invalid notification MQTT response".into(),
        }
    }
    fn timed_out(message: &'static str) -> Self {
        Self {
            kind: Kind::TimedOut,
            message: message.into(),
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}

#[derive(Debug, PartialEq)]
pub enum Output {
    /// Bytes for LG, in order.
    Write(Vec<u8>),
    /// Subscribed: notifications follow.
    Ready,
    /// One notification: `topic`, `raw`, `payload` (the JSON if it parses) and `duplicate`. Any
    /// `Write` after it acknowledges it, so a host that cannot take it should stop first.
    Notification(Value),
}

#[derive(Debug)]
enum Phase {
    Connecting,
    Subscribing,
    Ready { next_ping: Duration },
}
#[derive(Debug)]
pub struct Observer {
    filters: Vec<String>,
    phase: Phase,
    buffer: Vec<u8>,
    /// The handshake's end, then a minute after the last packet.
    deadline: Duration,
}
fn string(body: &mut Vec<u8>, value: &str) -> Result<(), Error> {
    let length: u16 = value.len().try_into().map_err(|_| Error::invalid())?;
    body.extend_from_slice(&length.to_be_bytes());
    body.extend_from_slice(value.as_bytes());
    Ok(())
}
fn packet(header: u8, body: &[u8]) -> Result<Vec<u8>, Error> {
    mqtt::frame(header, body, MAX).map_err(|_| Error::invalid())
}
impl Observer {
    /// Validate the subscription and return the CONNECT to send.
    pub fn start(
        client_id: &str,
        filters: &[String],
        now: Duration,
    ) -> Result<(Self, Vec<u8>), Error> {
        if client_id.is_empty()
            || client_id.len() > 128
            || filters.is_empty()
            || filters.len() > 64
            || filters.iter().any(|s| !mqtt::valid_filter(s))
        {
            return Err(Error::invalid());
        }
        let mut connect = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60];
        string(&mut connect, client_id)?;
        Ok((
            Self {
                filters: filters.to_vec(),
                phase: Phase::Connecting,
                buffer: Vec::new(),
                deadline: now + HANDSHAKE,
            },
            packet(0x10, &connect)?,
        ))
    }
    pub fn ready(&self) -> bool {
        matches!(self.phase, Phase::Ready { .. })
    }
    pub fn next_deadline(&self) -> Duration {
        match self.phase {
            Phase::Ready { next_ping } => next_ping.min(self.deadline),
            _ => self.deadline,
        }
    }
    pub fn tick(&mut self, now: Duration) -> Result<Vec<Output>, Error> {
        if now >= self.deadline {
            return Err(Error::timed_out(if self.ready() {
                "notification read timed out"
            } else {
                "notification handshake timed out"
            }));
        }
        let mut out = Vec::new();
        if let Phase::Ready { next_ping } = &mut self.phase
            && now >= *next_ping
        {
            *next_ping = now + PING;
            out.push(Output::Write(vec![0xc0, 0]));
        }
        Ok(out)
    }
    pub fn feed(&mut self, bytes: &[u8], now: Duration) -> Result<Vec<Output>, Error> {
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        while let Some(length) = mqtt::length(&self.buffer, MAX).map_err(|_| Error::invalid())? {
            if self.buffer.len() < length {
                break;
            }
            let frame: Vec<u8> = self.buffer.drain(..length).collect();
            self.frame(&frame, now, &mut out)?;
            if self.ready() {
                self.deadline = now + READ;
            }
        }
        Ok(out)
    }
    fn frame(&mut self, frame: &[u8], now: Duration, out: &mut Vec<Output>) -> Result<(), Error> {
        match self.phase {
            Phase::Connecting => {
                if frame != [0x20, 2, 0, 0] {
                    return Err(Error::invalid());
                }
                let mut body = vec![0, 1];
                for filter in &self.filters {
                    string(&mut body, filter)?;
                    body.push(1);
                }
                out.push(Output::Write(packet(0x82, &body)?));
                self.phase = Phase::Subscribing;
            }
            Phase::Subscribing => {
                let offset = 1
                    + frame[1..]
                        .iter()
                        .position(|b| b & 128 == 0)
                        .ok_or_else(Error::invalid)?
                    + 1;
                if frame[0] != 0x90
                    || frame.get(offset..offset + 2) != Some(&[0, 1])
                    || frame.len() != offset + 2 + self.filters.len()
                    || frame[offset + 2..].iter().any(|q| *q > 1)
                {
                    return Err(Error::invalid());
                }
                self.phase = Phase::Ready {
                    next_ping: now + PING,
                };
                out.push(Output::Ready);
            }
            Phase::Ready { .. } => {
                if frame == [0xd0, 0] {
                    return Ok(());
                }
                let mqtt::Packet::Publish {
                    topic,
                    payload,
                    id,
                    qos,
                    duplicate,
                } = mqtt::decode(frame, MAX).map_err(|_| Error::invalid())?
                else {
                    return Err(Error::invalid());
                };
                if qos > 1
                    || !self
                        .filters
                        .iter()
                        .any(|filter| mqtt::matches(filter, &topic))
                {
                    return Err(Error::invalid());
                }
                let raw = String::from_utf8(payload).map_err(|_| Error::invalid())?;
                let value = serde_json::from_str::<Value>(&raw).ok();
                out.push(Output::Notification(
                    json!({"topic":topic,"raw":raw,"payload":value,"duplicate":duplicate}),
                ));
                if let Some(id) = id {
                    let [a, b] = id.to_be_bytes();
                    out.push(Output::Write(vec![0x40, 2, a, b]));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn s(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }
    fn subscribed(filters: &[&str]) -> Observer {
        let filters: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
        let (mut observer, connect) = Observer::start("observer", &filters, s(0)).unwrap();
        assert!(matches!(
            mqtt::decode(&connect, MAX).unwrap(),
            mqtt::Packet::Connect { client, .. } if client == "observer"
        ));
        let out = observer.feed(&[0x20, 2, 0, 0], s(1)).unwrap();
        let [Output::Write(subscribe)] = &out[..] else {
            panic!("{out:?}")
        };
        assert!(matches!(
            mqtt::decode(subscribe, MAX).unwrap(),
            mqtt::Packet::Subscribe { id: 1, filters: f } if f == filters
        ));
        let mut suback = vec![0x90, 2 + filters.len() as u8, 0, 1];
        suback.extend(std::iter::repeat_n(1, filters.len()));
        assert_eq!(observer.feed(&suback, s(2)).unwrap(), [Output::Ready]);
        observer
    }
    #[test]
    fn notifications_are_delivered_then_acknowledged_from_partial_frames() {
        let mut observer = subscribed(&["account/+/state"]);
        let mut body = Vec::new();
        string(&mut body, "account/d/state").unwrap();
        body.extend_from_slice(&7u16.to_be_bytes());
        body.extend_from_slice(br#"{"deviceId":"d"}"#);
        let publish = packet(0x32, &body).unwrap();
        assert!(observer.feed(&publish[..5], s(3)).unwrap().is_empty());
        let out = observer.feed(&publish[5..], s(3)).unwrap();
        let [Output::Notification(event), Output::Write(ack)] = &out[..] else {
            panic!("{out:?}")
        };
        assert_eq!(event["payload"]["deviceId"], "d");
        assert_eq!(event["topic"], "account/d/state");
        assert_eq!(ack, &[0x40, 2, 0, 7]);
        // A topic outside the subscription ends it.
        let mut body = Vec::new();
        string(&mut body, "other").unwrap();
        assert_eq!(
            observer.feed(&packet(0x30, &body).unwrap(), s(4)),
            Err(Error::invalid())
        );
    }
    #[test]
    fn a_refused_subscription_never_reports_ready() {
        let (mut observer, _) = Observer::start("o", &["feed/#".into()], s(0)).unwrap();
        observer.feed(&[0x20, 2, 0, 0], s(0)).unwrap();
        assert_eq!(
            observer.feed(&[0x90, 3, 0, 1, 0x80], s(0)),
            Err(Error::invalid())
        );
        assert!(!observer.ready());
    }
    #[test]
    fn handshake_and_reads_time_out_and_keepalive_pings_every_25_seconds() {
        let (mut observer, _) = Observer::start("o", &["a".into()], s(0)).unwrap();
        assert_eq!(observer.next_deadline(), s(15));
        assert_eq!(observer.tick(s(15)).unwrap_err().kind, Kind::TimedOut);
        let mut observer = subscribed(&["a"]);
        assert_eq!(observer.next_deadline(), s(27));
        assert_eq!(
            observer.tick(s(27)).unwrap(),
            [Output::Write(vec![0xc0, 0])]
        );
        assert!(observer.feed(&[0xd0, 0], s(30)).unwrap().is_empty());
        assert_eq!(observer.next_deadline(), s(52));
        observer.tick(s(52)).unwrap();
        observer.tick(s(77)).unwrap();
        // A minute after the last packet.
        let error = observer.tick(s(90)).unwrap_err();
        assert_eq!(
            (error.kind, error.to_string().as_str()),
            (Kind::TimedOut, "notification read timed out")
        );
    }
}
