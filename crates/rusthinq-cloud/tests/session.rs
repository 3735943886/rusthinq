//! The cloud session cores on a clock the test holds: no sockets, no runtime.
use rusthinq_cloud::session::{
    DEADLINE, Identity, Kind, MqttConfig, Output, RtiUplink, Thinq1, Thinq2, Trace,
};
use rusthinq_protocol::{mqtt, thinq1};
use serde_json::{Value, json};
use std::time::Duration;

const S: Duration = Duration::from_secs(1);

fn identity() -> Identity {
    Identity {
        device: "d".into(),
        model: "MODEL".into(),
    }
}
fn config() -> MqttConfig {
    MqttConfig {
        identity: identity(),
        publish: "up".into(),
        provisioning: "prov".into(),
        subscribe: "down".into(),
        deploy: json!({"did":"d","data":{"appInfo":{},"platformInfo":{}}}),
    }
}
fn writes(outputs: &[Output]) -> Vec<Vec<u8>> {
    outputs
        .iter()
        .filter_map(|o| match o {
            Output::Write(bytes) => Some(bytes.clone()),
            _ => None,
        })
        .collect()
}
fn publish(topic: &str, payload: &Value, id: Option<u16>, flags: u8) -> Vec<u8> {
    let mut body = (topic.len() as u16).to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    if let Some(id) = id {
        body.extend_from_slice(&id.to_be_bytes());
    }
    body.extend_from_slice(payload.to_string().as_bytes());
    let qos = if id.is_some() { 2 } else { 0 };
    mqtt::frame(0x30 | qos | flags, &body, 1 << 20).unwrap()
}
fn decoded(bytes: &[u8]) -> (String, Value) {
    let mqtt::Packet::Publish { topic, payload, .. } = mqtt::decode(bytes, 1 << 21).unwrap() else {
        panic!("not a publish")
    };
    (topic, serde_json::from_slice(&payload).unwrap())
}
/// Through CONNACK, SUBACK, PUBACK of preDeploy and completeProvisioning: ready at `now`.
fn ready(now: Duration) -> Thinq2 {
    let (mut session, connect) = Thinq2::start(config(), now).unwrap();
    assert_eq!(connect[0], 0x10);
    // CONNACK and SUBACK in one read: the SUBSCRIBE and preDeploy follow in order.
    let out = session
        .feed(&[0x20, 2, 0, 0, 0x90, 3, 0, 1, 1], now)
        .unwrap();
    let w = writes(&out);
    assert_eq!(w[0][0], 0x82);
    let (topic, pre) = decoded(&w[1]);
    assert_eq!(
        (topic.as_str(), pre["cmd"].as_str()),
        ("prov", Some("preDeploy"))
    );
    assert!(!session.ready());
    let complete = publish(
        "down",
        &json!({"did":"d","cmd":"completeProvisioning"}),
        Some(9),
        0,
    );
    let mut bytes = vec![0x40, 2, 0, 2];
    bytes.extend(complete);
    let out = session.feed(&bytes, now).unwrap();
    let w = writes(&out);
    let (_, ack) = decoded(&w[0]);
    assert_eq!(ack["cmd"], "completeProvisioning_ack");
    assert_eq!(w[1], [0x40, 2, 0, 9]);
    assert_eq!(out.last(), Some(&Output::Ready));
    assert!(session.ready());
    session
}

#[test]
fn handshake_times_out_and_names_the_step_lg_closed_in() {
    let (mut session, _) = Thinq2::start(config(), Duration::ZERO).unwrap();
    assert_eq!(session.next_deadline(), DEADLINE);
    assert!(session.tick(DEADLINE - S).unwrap().is_empty());
    assert_eq!(session.tick(DEADLINE).unwrap_err().kind, Kind::TimedOut);
    assert!(session.eof().message.contains("before CONNACK"));
    session.feed(&[0x20, 2, 0, 0], S).unwrap();
    assert!(session.eof().message.contains("before SUBACK"));
    let (mut refused, _) = Thinq2::start(config(), Duration::ZERO).unwrap();
    assert_eq!(
        refused.feed(&[0x20, 2, 0, 5], S).unwrap_err().kind,
        Kind::InvalidData
    );
}

#[test]
fn provisioning_must_complete_within_the_deadline() {
    let (mut session, _) = Thinq2::start(config(), Duration::ZERO).unwrap();
    session.feed(&[0x20, 2, 0, 0, 0x90, 3, 0, 1, 1], S).unwrap();
    assert_eq!(session.next_deadline(), S + DEADLINE);
    let error = session.tick(S + DEADLINE).unwrap_err();
    assert_eq!(error.message, "cloud provisioning timed out");
}

#[test]
fn keepalive_pings_every_30_s_and_a_missing_pingresp_ends_the_session() {
    let mut session = ready(Duration::ZERO);
    assert_eq!(session.next_deadline(), 30 * S);
    let at = 31 * S;
    assert_eq!(writes(&session.tick(at).unwrap()), [vec![0xc0, 0]]);
    assert_eq!(session.next_deadline(), at + DEADLINE);
    session.feed(&[0xd0, 0], at + S).unwrap();
    // The next ping is 30 s after the late one, not on the original schedule.
    assert_eq!(session.next_deadline(), at + 30 * S);
    session.tick(at + 30 * S).unwrap();
    let error = session.tick(at + 30 * S + DEADLINE).unwrap_err();
    assert_eq!(error.message, "cloud PINGRESP timed out");
    // An unrequested PINGRESP is refused.
    let mut session = ready(Duration::ZERO);
    assert!(session.feed(&[0xd0, 0], S).is_err());
}

#[test]
fn a_partial_frame_has_15_s() {
    let mut session = ready(Duration::ZERO);
    let frame = publish("down", &json!({"did":"d","cmd":"x"}), None, 0);
    session.feed(&frame[..3], S).unwrap();
    assert_eq!(session.next_deadline(), S + DEADLINE);
    assert_eq!(
        session.tick(S + DEADLINE).unwrap_err().message,
        "MQTT partial frame timed out"
    );
}

#[test]
fn a_downlink_holds_the_rest_until_delivered_and_then_acks() {
    let mut session = ready(Duration::ZERO);
    let command = json!({"did":"d","cmd":"Control","data":1});
    let mut bytes = publish("down", &command, Some(5), 0);
    bytes.extend(publish("down", &json!({"did":"d","cmd":"Other"}), None, 0));
    let out = session.feed(&bytes, S).unwrap();
    assert!(matches!(out[0], Output::Trace(Trace::Received { .. })));
    let Output::Downlink(payload) = &out[1] else {
        panic!("{out:?}")
    };
    assert_eq!(serde_json::from_slice::<Value>(payload).unwrap(), command);
    // Nothing more until the host delivered: the PUBACK, then the second command.
    assert_eq!(out.len(), 2);
    let out = session.delivered(2 * S).unwrap();
    assert_eq!(out[0], Output::Write(vec![0x40, 2, 0, 5]));
    assert!(matches!(out.last(), Some(Output::Downlink(_))));
    assert!(session.delivered(2 * S).unwrap().is_empty());
    assert!(session.delivered(2 * S).is_err());
}

#[test]
fn lg_messages_that_end_the_session_are_named_by_shape() {
    // A retained publish never reaches the session's check: the MQTT decoder refuses it first.
    let mut session = ready(Duration::ZERO);
    let retained = publish("down", &json!({"did":"d","cmd":"x"}), None, 1);
    assert_eq!(
        session.feed(&retained, S).unwrap_err().kind,
        Kind::InvalidData
    );
    let cases = [
        (
            publish("other", &json!({"did":"d","cmd":"x"}), None, 0),
            "topic outside the subscription",
        ),
        (
            publish("down", &json!({"did":"e","cmd":"x"}), None, 0),
            "did mismatch",
        ),
        (publish("down", &json!({"did":"d"}), None, 0), "no cmd"),
        (
            publish("down", &json!({"did":"d","cmd":"x"}), Some(3), 8),
            "duplicate of an unseen message",
        ),
    ];
    for (bytes, reason) in cases {
        let mut session = ready(Duration::ZERO);
        let error = session.feed(&bytes, S).unwrap_err();
        assert_eq!(
            error.refused.as_ref().map(|r| r.reason),
            Some(reason),
            "{error:?}"
        );
    }
    let (mut early, _) = Thinq2::start(config(), Duration::ZERO).unwrap();
    let mut bytes = vec![0x20, 2, 0, 0, 0x90, 3, 0, 1, 1];
    bytes.extend(publish(
        "down",
        &json!({"did":"d","cmd":"Control"}),
        None,
        0,
    ));
    let error = early.feed(&bytes, S).unwrap_err();
    assert_eq!(
        error.refused.unwrap().reason,
        "command before provisioning completed"
    );
}

#[test]
fn a_redelivered_message_is_acked_but_not_delivered_twice() {
    let mut session = ready(Duration::ZERO);
    let command = json!({"did":"d","cmd":"Control"});
    session
        .feed(&publish("down", &command, Some(7), 0), S)
        .unwrap();
    session.delivered(S).unwrap();
    let out = session
        .feed(&publish("down", &command, Some(7), 8), S)
        .unwrap();
    assert_eq!(out, [Output::Write(vec![0x40, 2, 0, 7])]);
}

#[test]
fn uplinks_get_lg_mid_and_kind_and_wrong_ones_fail_alone() {
    let (mut early, _) = Thinq2::start(config(), Duration::ZERO).unwrap();
    assert!(early.uplink(br#"{"did":"d","cmd":"x"}"#, None).0.is_err());
    let mut session = ready(Duration::ZERO);
    let (bytes, trace) = session.uplink(b"{\"did\":\"d\",\"cmd\":\"Report\"}\0", None);
    let (topic, value) = decoded(&bytes.unwrap());
    assert_eq!(topic, "up");
    assert_eq!(
        (value["mid"].as_u64(), value["kind"].as_str()),
        (Some(10002), Some("MODEL"))
    );
    assert!(matches!(trace, Some(Trace::Relayed { cmd: Some(_), .. })));
    let (bytes, trace) = session.uplink(br#"{"did":"d","cmd":"deploy"}"#, None);
    assert!(bytes.is_err());
    assert!(matches!(trace, Some(Trace::NotRelayed { .. })));
    let (bytes, _) = session.uplink(b"raw\0", Some("rule/topic"));
    let mqtt::Packet::Publish {
        topic, payload, id, ..
    } = mqtt::decode(&bytes.unwrap(), 1 << 21).unwrap()
    else {
        panic!()
    };
    assert_eq!(
        (topic.as_str(), payload.as_slice(), id),
        ("rule/topic", &b"raw\0"[..], None)
    );
}

fn rti(payload: &Value) -> Vec<u8> {
    thinq1::encode(payload.to_string().as_bytes(), 1 << 20).unwrap()
}
fn rti_writes(outputs: &[Output]) -> Vec<Value> {
    writes(outputs)
        .iter()
        .map(|b| serde_json::from_slice(&b[4..]).unwrap())
        .collect()
}

#[test]
fn rti_is_ready_at_once_and_alive_every_minute() {
    let (mut session, out) = Thinq1::start(identity(), Duration::ZERO).unwrap();
    assert_eq!(out, [Output::Ready]);
    assert_eq!(session.next_deadline(), Duration::ZERO);
    let alive = rti_writes(&session.tick(Duration::ZERO).unwrap());
    assert_eq!(alive[0]["Body"]["CmdWId"], "alive-1");
    assert_eq!(session.next_deadline(), 60 * S);
    assert!(session.tick(59 * S).unwrap().is_empty());
    let alive = rti_writes(&session.tick(61 * S).unwrap());
    assert_eq!(alive[0]["Body"]["CmdWId"], "alive-2");
    assert_eq!(session.next_deadline(), 121 * S);
}

#[test]
fn rti_keeps_the_latest_status_for_monitoring_and_acks_after_delivery() {
    let (mut session, _) = Thinq1::start(identity(), Duration::ZERO).unwrap();
    let status = br#"{"Body":{"Format":"B64","Data":"AQI="}}"#;
    assert_eq!(session.uplink(status).unwrap(), RtiUplink::Saved);
    assert!(matches!(
        session.uplink(b"{}").unwrap(),
        RtiUplink::Rejected(_)
    ));
    let start = json!({"Header":{"x-lgedm-deviceId":"d"},"Body":{"CmdWId":"n-d","Cmd":"Mon","CmdOpt":"Start"}});
    let out = rti_writes(&session.feed(&rti(&start), S).unwrap());
    assert_eq!(out[0]["Body"], json!({"CmdWId":"n-d","ReturnCode":"0000"}));
    assert_eq!(out[1]["Body"]["Data"], "AQI=");
    assert!(matches!(
        session.uplink(status).unwrap(),
        RtiUplink::Write(_)
    ));
    let command =
        json!({"Header":{"x-lgedm-deviceId":"d"},"Body":{"CmdWId":"remote","Cmd":"Ctrl"}});
    let out = session.feed(&rti(&command), S).unwrap();
    assert!(matches!(&out[..], [Output::Downlink(_)]));
    let ack = rti_writes(&session.delivered(S).unwrap());
    assert_eq!(ack[0]["Body"]["CmdWId"], "remote");
    let stop = json!({"Body":{"CmdWId":"s","Cmd":"Mon","CmdOpt":"Stop"}});
    session.feed(&rti(&stop), S).unwrap();
    assert_eq!(session.uplink(status).unwrap(), RtiUplink::Saved);
}

#[test]
fn rti_refuses_other_devices_and_times_out_partial_frames() {
    let (mut session, _) = Thinq1::start(identity(), Duration::ZERO).unwrap();
    let other = json!({"Header":{"x-lgedm-deviceId":"e"},"Body":{}});
    assert_eq!(
        session.feed(&rti(&other), S).unwrap_err().kind,
        Kind::InvalidData
    );
    let (mut session, _) = Thinq1::start(identity(), Duration::ZERO).unwrap();
    session.tick(Duration::ZERO).unwrap();
    session.feed(&[0, 0], S).unwrap();
    assert_eq!(session.eof().kind, Kind::UnexpectedEof);
    assert_eq!(
        session.tick(S + DEADLINE).unwrap_err().message,
        "RTI partial frame timed out"
    );
}
