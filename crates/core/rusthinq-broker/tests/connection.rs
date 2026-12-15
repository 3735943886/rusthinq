//! The connection core driven by a simulated host that follows the documented action rules.
use rusthinq_broker::{
    Action, BadPacket, Clock, Connection, Delivery, Disconnect, DownlinkRefusal, Event,
    MqttDiagnostic, MqttFailure, Registry, Sample, Settings, encode_publish,
};
use rusthinq_protocol::mqtt;
use serde_json::{Value, json};
use std::time::Duration;

struct FixedClock;
impl Clock for FixedClock {
    fn sample(&self) -> std::io::Result<Sample> {
        Ok(Sample { mid: 1790831167000 })
    }
}

fn settings() -> Settings {
    Settings {
        max_payload: 1_000_000,
        outbound_capacity: 4,
        idle_timeout: Duration::from_secs(30),
    }
}

/// What the host saw, in order.
#[derive(Debug, PartialEq)]
enum Seen {
    Wrote(Vec<u8>),
    Event(Event),
    Diagnostic(MqttDiagnostic),
    Resolved(u64, Delivery),
    Replaced(u32),
    GenerationChanged(u64, u64),
    FailQueued,
    Closed(Disconnect),
}

/// A host: one registry, connections addressed by an index that doubles as their handle.
struct Host {
    registry: Registry<u32>,
    connections: Vec<Connection>,
    seen: Vec<Seen>,
    now: Duration,
    /// Fail the n-th write from now (1 = the next one), having written `.1` bytes.
    fail_write: Option<(usize, usize)>,
}
impl Host {
    fn new() -> Self {
        Self {
            registry: Registry::new(0, u64::MAX, 8),
            connections: Vec::new(),
            seen: Vec::new(),
            now: Duration::ZERO,
            fail_write: None,
        }
    }
    fn open(&mut self) -> u32 {
        let generation = self.registry.admit().unwrap();
        self.connections
            .push(Connection::new(generation, settings()));
        (self.connections.len() - 1) as u32
    }
    /// Execute a batch, then poll until idle. False once the connection ended.
    fn run(&mut self, conn: u32, mut batch: Vec<Action<u32>>) -> bool {
        loop {
            for action in batch {
                match action {
                    Action::Write { frame, receipt } => {
                        if let Some((n, written)) = self.fail_write.as_mut() {
                            *n -= 1;
                            if *n == 0 {
                                let written = *written;
                                self.fail_write = None;
                                if let Some(receipt) = receipt {
                                    let delivery = if written == 0 {
                                        Delivery::Failed
                                    } else {
                                        Delivery::Unknown
                                    };
                                    self.seen.push(Seen::Resolved(receipt, delivery));
                                }
                                self.finish(conn, Disconnect::WriteTimeout);
                                return false;
                            }
                        }
                        self.seen.push(Seen::Wrote(frame));
                    }
                    Action::Resolve(receipt, delivery) => {
                        self.seen.push(Seen::Resolved(receipt, delivery))
                    }
                    Action::Event(event) => self.seen.push(Seen::Event(event)),
                    Action::Diagnostic(diagnostic) => self.seen.push(Seen::Diagnostic(diagnostic)),
                    Action::Replaced(entry) => self.seen.push(Seen::Replaced(entry.handle)),
                    Action::GenerationChanged { from, to } => {
                        self.seen.push(Seen::GenerationChanged(from, to))
                    }
                    Action::FailQueued => self.seen.push(Seen::FailQueued),
                    Action::Close(reason) => {
                        self.finish(conn, reason);
                        return false;
                    }
                }
            }
            let connection = &mut self.connections[conn as usize];
            match connection.poll(&mut self.registry, &conn, self.now, &FixedClock) {
                Some(next) => batch = next,
                None => return true,
            }
        }
    }
    fn finish(&mut self, conn: u32, reason: Disconnect) {
        let actions = self.connections[conn as usize].finish(&mut self.registry, reason.clone());
        for action in actions {
            match action {
                Action::Event(event) => self.seen.push(Seen::Event(event)),
                Action::Diagnostic(diagnostic) => self.seen.push(Seen::Diagnostic(diagnostic)),
                other => panic!("finish produced {other:?}"),
            }
        }
        self.seen.push(Seen::Closed(reason));
    }
    /// Feed bytes one at a time: framing must not depend on how reads split.
    fn send(&mut self, conn: u32, bytes: &[u8]) -> bool {
        for byte in bytes {
            self.connections[conn as usize].feed(&[*byte]);
            if !self.run(conn, Vec::new()) {
                return false;
            }
        }
        true
    }
    fn take(&mut self) -> Vec<Seen> {
        std::mem::take(&mut self.seen)
    }
    fn tick(&mut self, conn: u32) -> bool {
        let batch = self.connections[conn as usize].tick(self.now);
        self.run(conn, batch)
    }
}

fn connect(client: &str, keep_alive: u16) -> Vec<u8> {
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2];
    body.extend_from_slice(&keep_alive.to_be_bytes());
    body.extend_from_slice(&(client.len() as u16).to_be_bytes());
    body.extend_from_slice(client.as_bytes());
    mqtt::frame(0x10, &body, 4096).unwrap()
}
fn subscribe(id: u16, filters: &[&str]) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    for filter in filters {
        body.extend_from_slice(&(filter.len() as u16).to_be_bytes());
        body.extend_from_slice(filter.as_bytes());
        body.push(0);
    }
    mqtt::frame(0x82, &body, 4096).unwrap()
}
fn publish(topic: &str, payload: &Value) -> Vec<u8> {
    mqtt::publish(topic, payload.to_string().as_bytes(), 2_000_000).unwrap()
}
fn publish_qos(topic: &str, payload: &[u8], qos: u8, id: u16) -> Vec<u8> {
    let mut body = (topic.len() as u16).to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    body.extend_from_slice(&id.to_be_bytes());
    body.extend_from_slice(payload);
    mqtt::frame(0x30 | (qos << 1), &body, 2_000_000).unwrap()
}
fn deploy(did: &str, cmd: &str) -> Vec<u8> {
    publish(
        &format!("clip/provisioning/devices/{did}"),
        &json!({"did":did,"cmd":cmd,"kind":"model","data":{}}),
    )
}
fn ack(did: &str) -> Vec<u8> {
    publish(
        &format!("clip/message/devices/{did}"),
        &json!({"did":did,"cmd":"completeProvisioning_ack"}),
    )
}
fn payload_of(frame: &[u8]) -> Value {
    let mqtt::Packet::Publish { payload, .. } = mqtt::decode(frame, 2_000_000).unwrap() else {
        panic!("not a publish: {frame:?}")
    };
    serde_json::from_slice(&payload).unwrap()
}
fn writes(seen: &[Seen]) -> Vec<&Vec<u8>> {
    seen.iter()
        .filter_map(|seen| match seen {
            Seen::Wrote(frame) => Some(frame),
            _ => None,
        })
        .collect()
}
/// CONNECT and SUBSCRIBE `lime/devices/{did}`.
fn setup(host: &mut Host, conn: u32, did: &str) {
    assert!(host.send(conn, &connect("x", 60)));
    assert!(host.send(conn, &subscribe(1, &[&format!("lime/devices/{did}")])));
    let seen = host.take();
    assert_eq!(
        writes(&seen),
        [&vec![0x20, 2, 0, 0], &vec![0x90, 3, 0, 1, 0]]
    );
}
fn ready(host: &mut Host, conn: u32, did: &str) -> rusthinq_broker::SessionId {
    setup(host, conn, did);
    assert!(host.send(conn, &deploy(did, "deploy")));
    assert!(host.send(conn, &ack(did)));
    host.take()
        .iter()
        .find_map(|seen| match seen {
            Seen::Event(Event::Up(id)) => Some(id.clone()),
            _ => None,
        })
        .expect("up")
}

#[test]
fn provisioning_is_answered_in_order_and_readiness_follows_the_ack() {
    let mut host = Host::new();
    let conn = host.open();
    assert!(host.send(conn, &connect("client", 60)));
    let seen = host.take();
    assert_eq!(
        seen,
        [
            Seen::Diagnostic(MqttDiagnostic::Connected {
                generation: 1,
                client: "client".into()
            }),
            Seen::Wrote(vec![0x20, 2, 0, 0]),
        ]
    );
    assert!(host.send(conn, &subscribe(1, &["lime/devices/d"])));
    host.take();
    assert!(host.send(conn, &deploy("d", "deploy")));
    let seen = host.take();
    let written = writes(&seen);
    assert_eq!(written.len(), 1, "{seen:?}");
    let response = payload_of(written[0]);
    assert_eq!(response["cmd"], "completeProvisioning");
    assert_eq!(response["mid"], 1_790_831_167_000u64);
    assert_eq!(response["data"]["provisioningType"], "deploy");
    assert!(
        !seen
            .iter()
            .any(|seen| matches!(seen, Seen::Event(Event::Up(_)))),
        "not ready before the ack"
    );
    assert!(host.registry.snapshot().is_empty());
    assert!(host.send(conn, &ack("d")));
    let seen = host.take();
    let id = rusthinq_broker::SessionId {
        device: "d".into(),
        generation: 1,
    };
    assert!(
        matches!(&seen[..], [Seen::Event(Event::Up(up)), Seen::Event(Event::Ready(ready, _))] if *up == id && *ready == id),
        "{seen:?}"
    );
    assert_eq!(host.registry.snapshot(), [id]);
}

#[test]
fn timesync_is_answered_with_the_clock_and_published_as_sent() {
    let mut host = Host::new();
    let conn = host.open();
    let id = ready(&mut host, conn, "d");
    assert!(host.send(
        conn,
        &publish(
            "clip/message/devices/d",
            &json!({"did":"d","cmd":"req_timesync"})
        )
    ));
    let seen = host.take();
    let [Seen::Wrote(frame), Seen::Event(Event::Sent(sent, payload))] = &seen[..] else {
        panic!("{seen:?}")
    };
    let sync = payload_of(frame);
    assert_eq!(sync["cmd"], "resp_timesync");
    assert_eq!(sync["data"], "GgkBBQYHBA==");
    assert_eq!(*sent, id);
    assert_eq!(serde_json::from_slice::<Value>(payload).unwrap(), sync);
    // PINGREQ is answered and keeps the session.
    assert!(host.send(conn, &[0xc0, 0]));
    assert_eq!(host.take(), [Seen::Wrote(vec![0xd0, 0])]);
}

#[test]
fn an_answered_pre_deploy_is_followed_up_after_four_seconds_unless_a_deploy_comes_first() {
    let mut host = Host::new();
    let conn = host.open();
    setup(&mut host, conn, "d");
    host.now = Duration::from_secs(1);
    assert!(host.send(conn, &deploy("d", "preDeploy")));
    host.take();
    assert_eq!(
        host.connections[conn as usize].next_deadline(),
        Duration::from_secs(5)
    );
    host.now = Duration::from_secs(5);
    assert!(host.tick(conn));
    let seen = host.take();
    let [Seen::Wrote(frame), Seen::Event(Event::Sent(..))] = &seen[..] else {
        panic!("{seen:?}")
    };
    assert_eq!(
        payload_of(frame),
        json!({"did":"d","mid":0,"cmd":"newProvisioning","type":0,"data":null})
    );
    // Fired once.
    assert!(host.tick(conn));
    assert!(host.take().is_empty());
    // A deploy within the delay cancels the follow-up.
    assert!(host.send(conn, &deploy("d", "preDeploy")));
    host.now = Duration::from_secs(6);
    assert!(host.send(conn, &deploy("d", "deploy")));
    host.take();
    host.now = Duration::from_secs(20);
    assert!(host.tick(conn));
    assert!(writes(&host.take()).is_empty());
}

#[test]
fn protocol_violations_close_with_their_reason() {
    let cases: [(&[u8], Disconnect); 4] = [
        (&[0xc0, 0], Disconnect::Mqtt(MqttFailure::BeforeConnect)),
        (
            &[0xff, 0],
            Disconnect::Mqtt(MqttFailure::Malformed(mqtt::Error::Unsupported)),
        ),
        (&[0xe0, 0], Disconnect::Mqtt(MqttFailure::BeforeConnect)),
        (
            &[0x10, 0],
            Disconnect::Mqtt(MqttFailure::Malformed(mqtt::Error::Malformed(
                mqtt::Check::Truncated,
            ))),
        ),
    ];
    for (bytes, reason) in cases {
        let mut host = Host::new();
        let conn = host.open();
        assert!(!host.send(conn, bytes));
        assert_eq!(host.seen.last(), Some(&Seen::Closed(reason)), "{bytes:?}");
    }
    let mut host = Host::new();
    let conn = host.open();
    assert!(host.send(conn, &connect("x", 0)));
    assert!(!host.send(conn, &connect("x", 0)));
    assert_eq!(
        host.seen.last(),
        Some(&Seen::Closed(Disconnect::Mqtt(
            MqttFailure::DuplicateConnect
        )))
    );
    let mut host = Host::new();
    let conn = host.open();
    assert!(host.send(conn, &connect("x", 0)));
    // The bound is on the filters held, across SUBSCRIBEs.
    let filters: Vec<String> = (0..17).map(|n| format!("f/{n}")).collect();
    let filters: Vec<&str> = filters.iter().map(String::as_str).collect();
    assert!(host.send(conn, &subscribe(1, &filters[..10])));
    assert!(
        host.send(conn, &subscribe(2, &filters[..10])),
        "repeated filters are not counted twice"
    );
    assert!(!host.send(conn, &subscribe(3, &filters[10..])));
    assert_eq!(
        host.seen.last(),
        Some(&Seen::Closed(Disconnect::Mqtt(MqttFailure::TooManyFilters)))
    );
}

#[test]
fn a_malformed_packet_is_described_when_the_connection_closes() {
    let connect = connect("x", 0);
    let filler = "a".repeat(40);
    let bad_filter = subscribe(1, &[&format!("#/{filler}")]);
    let cases = [
        // A bad packet with a length: the head is bounded, the packet before it is named.
        (
            bad_filter.clone(),
            mqtt::Check::Filter,
            Some(bad_filter.len()),
            0,
        ),
        // A fixed header without a usable length.
        (vec![0x30, 0x80, 0], mqtt::Check::LengthEncoding, None, 3),
    ];
    for (bytes, check, length, buffered) in cases {
        let mut host = Host::new();
        let conn = host.open();
        assert!(host.send(conn, &connect));
        assert!(!host.send(conn, &bytes));
        let reason = Disconnect::Mqtt(MqttFailure::Malformed(mqtt::Error::Malformed(check)));
        assert_eq!(host.seen.last(), Some(&Seen::Closed(reason)));
        let bad_packet = host.seen.iter().find_map(|seen| match seen {
            Seen::Diagnostic(MqttDiagnostic::Closed { bad_packet, .. }) => bad_packet.clone(),
            _ => None,
        });
        let head: String = bytes
            .iter()
            .take(BadPacket::HEAD)
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            bad_packet,
            Some(BadPacket {
                head,
                length,
                buffered,
                decoded: 1,
                previous: Some((0x10, connect.len())),
            })
        );
    }
}

#[test]
fn eof_is_clean_between_packets_and_truncation_inside_one() {
    let mut connection = Connection::new(1, settings());
    assert_eq!(connection.eof(), Disconnect::Eof);
    connection.feed(&connect("x", 0)[..3]);
    assert_eq!(connection.eof(), Disconnect::Mqtt(MqttFailure::Truncated));
}

#[test]
fn qos2_publishes_are_stored_until_release_and_delivered_once() {
    let mut host = Host::new();
    let conn = host.open();
    ready(&mut host, conn, "d");
    let data = json!({"did":"d","cmd":"device_packet","data": rusthinq_protocol::thinq2::encode_hex(&rusthinq_protocol::aabb::wrap(&[0xf0, 1, 4]).unwrap())}).to_string();
    let frame = publish_qos("clip/message/devices/d", data.as_bytes(), 2, 7);
    assert!(host.send(conn, &frame));
    assert_eq!(host.take(), [Seen::Wrote(vec![0x50, 2, 0, 7])]);
    // A retransmission is acknowledged again, not delivered.
    assert!(host.send(conn, &frame));
    assert_eq!(host.take(), [Seen::Wrote(vec![0x50, 2, 0, 7])]);
    assert!(host.send(conn, &[0x62, 2, 0, 7]));
    let seen = host.take();
    // As for every packet, the reply is written before the packet's actions run.
    assert!(
        matches!(&seen[..], [Seen::Wrote(pubcomp), Seen::Event(Event::Data(..)), Seen::Event(Event::CloudBound(..))] if *pubcomp == [0x70, 2, 0, 7]),
        "{seen:?}"
    );
    // An unknown or repeated PUBREL completes without replaying.
    assert!(host.send(conn, &[0x62, 2, 0, 7]));
    assert_eq!(host.take(), [Seen::Wrote(vec![0x70, 2, 0, 7])]);
    // A different message under a pending identifier is a conflict.
    assert!(host.send(conn, &publish_qos("clip/message/devices/d", b"{}", 2, 9)));
    host.take();
    assert!(!host.send(conn, &publish_qos("clip/message/devices/d", b"{ }", 2, 9)));
    assert_eq!(
        host.seen.last(),
        Some(&Seen::Closed(Disconnect::Mqtt(MqttFailure::Qos2Conflict)))
    );
}

#[test]
fn the_idle_deadline_follows_keep_alive_with_the_appliance_grace() {
    let mut host = Host::new();
    let conn = host.open();
    // Before CONNECT: the configured idle timeout.
    assert_eq!(host.connections[0].next_deadline(), Duration::from_secs(30));
    assert!(host.send(conn, &connect("x", 600)));
    host.take();
    assert_eq!(
        host.connections[0].next_deadline(),
        Duration::from_secs(900)
    );
    host.now = Duration::from_secs(899);
    assert!(host.tick(conn));
    host.now = Duration::from_secs(900);
    assert!(!host.tick(conn));
    assert_eq!(
        host.seen.last(),
        Some(&Seen::Closed(Disconnect::IdleTimeout))
    );
    // A packet that arrives after the deadline closes too.
    let mut host = Host::new();
    let conn = host.open();
    host.now = Duration::from_secs(31);
    assert!(!host.send(conn, &connect("x", 0)));
    assert_eq!(
        host.seen.last(),
        Some(&Seen::Closed(Disconnect::IdleTimeout))
    );
}

#[test]
fn a_failed_provisioning_write_registers_nothing_further() {
    let mut host = Host::new();
    let conn = host.open();
    setup(&mut host, conn, "d");
    host.fail_write = Some((1, 0));
    assert!(!host.send(conn, &deploy("d", "deploy")));
    let seen = host.take();
    assert!(
        !seen
            .iter()
            .any(|seen| matches!(seen, Seen::Wrote(_) | Seen::Event(Event::Up(_)))),
        "{seen:?}"
    );
    assert_eq!(seen.last(), Some(&Seen::Closed(Disconnect::WriteTimeout)));
    assert!(host.registry.snapshot().is_empty());
    // The identity it took is released with the connection.
    assert!(!host.registry.is_active(1));
}

#[test]
fn commands_are_written_then_reported_sent_then_resolved() {
    let mut host = Host::new();
    let conn = host.open();
    let id = ready(&mut host, conn, "d");
    let payload = json!({"did":"d","cmd":"packet","type":1,"data":"00"}).to_string();
    let frame = encode_publish("lime/devices/d", payload.as_bytes(), &settings()).unwrap();
    let batch = host.connections[0].command(
        &host.registry,
        frame.clone(),
        payload.clone().into_bytes(),
        42,
    );
    assert!(host.run(conn, batch));
    assert_eq!(
        host.take(),
        [
            Seen::Wrote(frame.clone()),
            Seen::Event(Event::Sent(id.clone(), payload.clone().into_bytes())),
            Seen::Resolved(42, Delivery::Sent),
        ]
    );
    // A partial write resolves Unknown and ends the connection.
    host.fail_write = Some((1, 3));
    let batch = host.connections[0].command(&host.registry, frame, payload.into_bytes(), 43);
    assert!(!host.run(conn, batch));
    let seen = host.take();
    assert_eq!(seen[0], Seen::Resolved(43, Delivery::Unknown));
    assert!(seen.contains(&Seen::Event(Event::Down(id, Disconnect::WriteTimeout))));
}

#[test]
fn a_command_to_an_unsubscribed_topic_is_refused_once_per_kind() {
    let mut host = Host::new();
    let conn = host.open();
    ready(&mut host, conn, "d");
    // UNSUBSCRIBE is acknowledged and the connection stays usable.
    assert!(
        host.send(
            conn,
            &mqtt::frame(
                0xa2,
                &[
                    0, 5, 0, 14, b'l', b'i', b'm', b'e', b'/', b'd', b'e', b'v', b'i', b'c', b'e',
                    b's', b'/', b'd'
                ],
                4096
            )
            .unwrap()
        )
    );
    assert_eq!(host.take(), [Seen::Wrote(vec![0xb0, 2, 0, 5])]);
    let payload = json!({"did":"d","cmd":"packet"}).to_string().into_bytes();
    for receipt in [1, 2] {
        let batch = host.connections[0].command(&host.registry, vec![], payload.clone(), receipt);
        assert!(host.run(conn, batch));
    }
    let seen = host.take();
    assert!(
        matches!(
            &seen[..],
            [
                Seen::Diagnostic(MqttDiagnostic::DownlinkRefused { reason: DownlinkRefusal::NotSubscribed, cmd: Some(cmd), .. }),
                Seen::Resolved(1, Delivery::Failed),
                Seen::Resolved(2, Delivery::Failed),
            ] if cmd == "packet"
        ),
        "{seen:?}"
    );
}

#[test]
fn a_newer_connection_replaces_the_session_and_the_old_one_closes_quietly() {
    let mut host = Host::new();
    let old = host.open();
    let first = ready(&mut host, old, "d");
    let new = host.open();
    setup(&mut host, new, "d");
    assert!(host.send(new, &deploy("d", "deploy")));
    let seen = host.take();
    assert_eq!(seen[0], Seen::Replaced(old), "{seen:?}");
    // The host would close the old connection; its next packet finds it stale anyway.
    assert!(!host.send(old, &[0xc0, 0]));
    let seen = host.take();
    assert!(
        !seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Down(..)) | Seen::Event(Event::Will { .. })
        )),
        "the replaced session was already reported by the replacement: {seen:?}"
    );
    assert!(!host.registry.owns(&first));
}

#[test]
fn provisioning_again_on_one_connection_moves_it_to_a_new_generation() {
    let mut host = Host::new();
    let conn = host.open();
    let first = ready(&mut host, conn, "d");
    assert!(host.send(conn, &deploy("d", "deploy")));
    let seen = host.take();
    assert_eq!(
        &seen[..3],
        [
            Seen::GenerationChanged(1, 2),
            Seen::Event(Event::Down(first, Disconnect::Closed)),
            Seen::FailQueued,
        ]
    );
    assert!(matches!(seen.last(), Some(Seen::Wrote(_))));
    assert_eq!(host.connections[0].generation(), 2);
    assert!(host.registry.is_active(2) && !host.registry.is_active(1));
}

#[test]
fn the_will_is_reported_unless_the_appliance_disconnected_cleanly_or_was_closed() {
    let body = [
        0, 4, b'M', b'Q', b'T', b'T', 4, 0x2e, 0, 60, 0, 0, 0, 1, b't', 0, 2, 0, 255,
    ];
    let with_will = mqtt::frame(0x10, &body, 8192).unwrap();
    for (ending, expect_will) in [(0, true), (1, false), (2, false)] {
        let mut host = Host::new();
        let conn = host.open();
        assert!(host.send(conn, &with_will));
        host.take();
        match ending {
            0 => {
                let reason = host.connections[0].eof();
                host.finish(conn, reason);
            }
            1 => assert!(!host.send(conn, &[0xe0, 0])),
            _ => host.finish(conn, Disconnect::Closed),
        }
        let seen = host.take();
        let will = seen.iter().any(|seen| matches!(seen, Seen::Event(Event::Will { session: None, message, .. }) if message.topic == "t" && message.payload == [0, 255]));
        assert_eq!(will, expect_will, "ending {ending}: {seen:?}");
        assert!(
            seen.iter()
                .any(|seen| matches!(seen, Seen::Diagnostic(MqttDiagnostic::Closed { .. })))
        );
    }
}

#[test]
fn the_calendar_is_utc_from_the_wall_clock() {
    let at = |mid| rusthinq_broker::Sample { mid }.calendar();
    assert_eq!(at(0), [70, 0, 1, 0, 0, 0, 4]);
    // 2026-10-01 05:06:07 UTC, a Thursday.
    assert_eq!(at(1_790_831_167_000), [26, 9, 1, 5, 6, 7, 4]);
    // 2000-02-29 23:59:59 UTC, a Tuesday; 2100-03-01 00:00:00 UTC, a Monday.
    assert_eq!(at(951_868_799_000), [0, 1, 29, 23, 59, 59, 2]);
    assert_eq!(at(4_107_542_400_000), [0, 2, 1, 0, 0, 0, 1]);
}
