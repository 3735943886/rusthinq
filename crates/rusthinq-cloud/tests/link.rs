//! The whole bridge state machine against a scripted host: HTTPS answered from a queue,
//! stores always succeeding unless held back, sockets and deliveries driven by each test.
use rusthinq_cloud::{
    account::Credentials,
    api::Response,
    bridge::Local,
    effects::{Answer, Effect, Key},
    link::{Appliance, Bridge, Command, Delivery, Now, Output, Socket, Uplink},
    pairing::Material,
    pairings::{CAPACITY, Owner, Pairings},
};
use rusthinq_protocol::mqtt;
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};

fn ok(result: Value) -> (u16, Value) {
    (200, json!({"resultCode":"0000","result":result}))
}
fn sign_in() -> Vec<(u16, Value)> {
    let api = "https://api.example/";
    vec![
        ok(
            json!({ "uris": { "empFrontBaseUri2": api, "empOauthBaseUri": api }, "thinq2Uri": api }),
        ),
        (200, json!({ "access_token": "access", "expires_in": 600 })),
        (200, json!({ "status": 1, "account": { "userNo": "user" } })),
        ok(Value::Null),
        ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
    ]
}
fn material() -> Material {
    Material::ThinQ2 {
        country: "KR".into(),
        api_server: "https://api.example".into(),
        mqtt_server: "ssl://mqtt.example:8883".into(),
        ca_certificate: "CA".into(),
        private_key: "KEY".into(),
        certificate: "CERT".into(),
        pub_topic: "clip/pub".into(),
        prov_topic: "clip/prov".into(),
        sub_topic: "clip/d/sub".into(),
    }
}
/// One enabled ThinQ2 pairing of `d` (incarnation 1) with the account `user`.
fn paired() -> Vec<u8> {
    let mut pairings = Pairings::new(CAPACITY).unwrap();
    let owner = Owner {
        device: "d".into(),
        incarnation: 1,
        account: "user".into(),
    };
    let commit = pairings.adopt(owner, material()).unwrap();
    pairings.apply(commit);
    let attempt = pairings.records()[0].attempt.clone();
    let commit = pairings.set_enabled(&attempt, true).unwrap();
    pairings.apply(commit);
    pairings.bytes()
}
fn online(session: u64) -> Appliance {
    Appliance {
        incarnation: 1,
        online: true,
        session: Some(session),
        model: Some("M".into()),
        thinq2: Some(true),
        ..Appliance::default()
    }
}
fn publish(topic: &str, payload: &Value) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    body.extend_from_slice(topic.as_bytes());
    body.extend_from_slice(payload.to_string().as_bytes());
    mqtt::frame(0x30, &body, 1 << 20).unwrap()
}

struct Host {
    bridge: Bridge,
    now: Now,
    replies: VecDeque<(u16, Value)>,
    sent: Vec<String>,
    /// Stores answered only when the test says so.
    hold: bool,
    held: Vec<u64>,
    stored: Vec<Vec<u8>>,
    /// What the host has to carry out itself.
    out: Vec<Output>,
}
impl Host {
    fn new(pairings: Option<&[u8]>, replies: Vec<(u16, Value)>) -> Self {
        let now = Now {
            mono: Duration::from_secs(1000),
            unix_ms: 1_577_836_800_000,
        };
        let credentials = Credentials {
            country: "KR".into(),
            refresh: "refresh".into(),
        };
        let bridge = Bridge::new(&"c".repeat(64), "KR", pairings, Some(credentials), now).unwrap();
        let mut host = Self {
            bridge,
            now,
            replies: replies.into(),
            sent: Vec::new(),
            hold: false,
            held: Vec::new(),
            stored: Vec::new(),
            out: Vec::new(),
        };
        host.settle();
        host
    }
    /// Answer effects and stores until only the host's own work is left.
    fn settle(&mut self) {
        loop {
            let outputs = self.bridge.take();
            if outputs.is_empty() {
                return;
            }
            for output in outputs {
                match output {
                    Output::Effect { id, effect } => {
                        let answer = self.answer(effect);
                        self.bridge.answer(id, answer, self.now);
                    }
                    Output::Store { id, bytes } if !self.hold => {
                        self.stored.push(bytes);
                        self.bridge.stored(id, Ok(()), self.now);
                    }
                    Output::Store { id, bytes } => {
                        self.stored.push(bytes);
                        self.held.push(id);
                    }
                    other => self.out.push(other),
                }
            }
        }
    }
    fn answer(&mut self, effect: Effect) -> Answer {
        match effect {
            Effect::Send(request) => {
                self.sent.push(request.step.to_string());
                let (status, body) = self.replies.pop_front().expect("no reply left");
                Answer::Response(Ok(Response {
                    status,
                    body: body.to_string().into_bytes(),
                }))
            }
            Effect::Random(count) => Answer::Random(vec![0xab; count]),
            Effect::Key(_) => Answer::Key(Ok(Key {
                private: "PRIVATE".into(),
                public: Vec::new(),
            })),
            Effect::Verify(_) => Answer::Verified(Ok(())),
            other => panic!("unexpected effect {other:?}"),
        }
    }
    /// What the host must carry out, logs aside.
    fn take(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.out)
            .into_iter()
            .filter(|o| !matches!(o, Output::Log { .. }))
            .collect()
    }
    fn advance(&mut self, by: Duration) {
        self.now.mono += by;
        self.now.unix_ms += by.as_millis() as u64;
        self.bridge.tick(self.now);
        self.settle();
    }
    fn socket(&mut self, conn: u64, socket: Socket) {
        self.bridge.socket(conn, socket, self.now);
        self.settle();
    }
    fn delivered(&mut self, receipt: u64, delivery: Delivery) {
        self.bridge.delivered(receipt, delivery, self.now);
        self.settle();
    }
}
fn connect(out: &[Output]) -> u64 {
    out.iter()
        .find_map(|o| match o {
            Output::Connect {
                conn,
                device,
                host,
                port,
                tls,
            } => {
                assert_eq!(
                    (device.as_str(), host.as_str(), *port),
                    ("d", "mqtt.example", 8883)
                );
                assert_eq!(tls.ca.as_deref(), Some("CA"));
                assert_eq!(tls.key.as_deref(), Some("KEY"));
                Some(*conn)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no connect in {out:?}"))
}
fn writes(out: &[Output]) -> usize {
    out.iter()
        .filter(|o| matches!(o, Output::Write { .. }))
        .count()
}
/// Signed in, `d` online in session 7 and its cloud session Ready: the connection.
fn bridged() -> (Host, u64) {
    let mut replies = sign_in();
    replies.push(ok(json!({ "devices": [{ "deviceId": "d" }] })));
    let mut host = Host::new(Some(&paired()), replies);
    assert!(host.bridge.account().logged_in);
    assert_eq!(host.bridge.account().account.as_deref(), Some("user"));
    let local = Local {
        device: "d".into(),
        generation: 7,
    };
    host.bridge.appliance("d", Some(online(7)), host.now);
    host.settle();
    // The appliance makes the bridge wanted: the account is reconciled as well.
    assert_eq!(host.sent.last().map(String::as_str), Some("list_devices"));
    let out = host.take();
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::Inventory(list) if list.len() == 1)),
        "{out:?}"
    );
    // Nothing is bridged before the appliance session's Ready.
    assert!(out.iter().all(|o| !matches!(o, Output::Connect { .. })));
    host.bridge.ready(
        &local,
        json!({ "data": { "appInfo": {}, "platformInfo": {} } }),
        host.now,
    );
    host.settle();
    let out = host.take();
    let conn = connect(&out);
    host.socket(conn, Socket::Connected);
    assert_eq!(writes(&host.take()), 1, "CONNECT");
    host.socket(conn, Socket::Data(vec![0x20, 2, 0, 0]));
    host.socket(conn, Socket::Data(vec![0x90, 3, 0, 1, 1]));
    host.socket(conn, Socket::Data(vec![0x40, 2, 0, 2]));
    assert_eq!(writes(&host.take()), 2, "SUBSCRIBE, preDeploy");
    host.socket(
        conn,
        Socket::Data(publish(
            "clip/d/sub",
            &json!({ "did": "d", "cmd": "completeProvisioning" }),
        )),
    );
    let out = host.take();
    let receipt = out
        .iter()
        .find_map(|o| match o {
            Output::BridgeState {
                local: l,
                generation: 2,
                active: true,
                receipt: Some(receipt),
            } if *l == local => Some(*receipt),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no activation in {out:?}"));
    assert!(!host.bridge.statuses()[0].connected);
    host.delivered(receipt, Delivery::Sent);
    assert!(host.bridge.statuses()[0].connected);
    host.take();
    (host, conn)
}

#[test]
fn a_session_is_bridged_routes_commands_and_reconnects_after_it_ends() {
    let (mut host, conn) = bridged();
    let local = Local {
        device: "d".into(),
        generation: 7,
    };
    // LG's command goes to the appliance as this bridge generation's cloud traffic; the next
    // one waits for its delivery.
    let command = json!({ "did": "d", "cmd": "control", "data": { "x": 1 } });
    host.socket(
        conn,
        Socket::Data(
            [
                publish("clip/d/sub", &command),
                publish("clip/d/sub", &json!({ "did": "d", "cmd": "second" })),
            ]
            .concat(),
        ),
    );
    let out = host.take();
    let [
        Output::Cloud {
            generation: 2,
            payload,
            receipt,
            ..
        },
    ] = &out[..]
    else {
        panic!("{out:?}")
    };
    assert_eq!(serde_json::from_slice::<Value>(payload).unwrap(), command);
    host.delivered(*receipt, Delivery::Sent);
    let out = host.take();
    assert!(
        matches!(&out[..], [Output::Cloud { payload, .. }] if payload.windows(6).any(|w| w == b"second")),
        "{out:?}"
    );
    // The appliance's bridged reply goes to LG.
    let Output::Cloud { receipt, .. } = &out[0] else {
        unreachable!()
    };
    host.delivered(*receipt, Delivery::Sent);
    host.bridge.uplink(
        &local,
        Uplink::Bridged {
            generation: 2,
            payload: br#"{"did":"d","cmd":"report","data":{}}"#.to_vec(),
        },
        host.now,
    );
    host.settle();
    assert_eq!(writes(&host.take()), 1);
    // LG closing the connection turns the bridge off and retries after the backoff.
    host.socket(
        conn,
        Socket::Closed {
            error: None,
            rejected: false,
        },
    );
    let out = host.take();
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::BridgeState {
                generation: 3,
                active: false,
                receipt: None,
                ..
            }
        )),
        "{out:?}"
    );
    let status = &host.bridge.statuses()[0];
    assert!(!status.connected);
    assert_eq!(status.error.as_deref(), Some("cloud MQTT closed"));
    host.advance(Duration::from_millis(500));
    assert!(
        host.take()
            .iter()
            .all(|o| !matches!(o, Output::Connect { .. }))
    );
    host.advance(Duration::from_secs(1));
    let next = connect(&host.take());
    assert_ne!(next, conn);
    // A rejected TLS handshake stops the bridge until it is enabled again.
    host.socket(
        next,
        Socket::Closed {
            error: Some("cloud TLS handshake rejected".into()),
            rejected: true,
        },
    );
    host.advance(Duration::from_secs(120));
    assert!(
        host.take()
            .iter()
            .all(|o| !matches!(o, Output::Connect { .. }))
    );
}

#[test]
fn an_undelivered_command_ends_the_session() {
    let (mut host, conn) = bridged();
    host.socket(
        conn,
        Socket::Data(publish(
            "clip/d/sub",
            &json!({ "did": "d", "cmd": "control" }),
        )),
    );
    host.take();
    host.advance(Duration::from_secs(15));
    let out = host.take();
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::Close { conn: c } if *c == conn))
    );
    assert_eq!(
        host.bridge.statuses()[0].error.as_deref(),
        Some("cloud downlink not delivered")
    );
}

#[test]
fn forgetting_a_device_stops_its_bridge_and_deregisters_it_with_lg() {
    let (mut host, conn) = bridged();
    // Another incarnation may not remove it.
    assert!(host.bridge.quiesce("d", Some(2)).is_err());
    assert_eq!(host.bridge.quiesce("d", Some(1)), Ok(true));
    host.settle();
    assert!(
        host.take()
            .iter()
            .any(|o| matches!(o, Output::Close { conn: c } if *c == conn))
    );
    // A stopped bridge stays stopped while the removal runs.
    host.bridge.appliance("d", Some(online(8)), host.now);
    host.settle();
    assert!(
        host.take()
            .iter()
            .all(|o| !matches!(o, Output::Connect { .. }))
    );
    host.replies.push_back(ok(Value::Null));
    host.bridge.deregister(9, "d", host.now);
    host.settle();
    assert_eq!(host.sent.last().map(String::as_str), Some("remove_device"));
    let out = host.take();
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Reply {
                request: 9,
                result: Ok(_)
            }
        )),
        "{out:?}"
    );
    // Disabled first, removed once LG confirmed.
    assert_eq!(host.stored.len(), 2);
    assert!(host.bridge.pairings().records().is_empty());
    assert!(host.bridge.statuses().is_empty());
    assert_eq!(host.bridge.quiesce("d", Some(1)), Ok(false));
}

#[test]
fn a_store_that_lands_after_its_operation_timed_out_still_takes_effect() {
    let mut host = Host::new(Some(&paired()), sign_in());
    host.bridge.appliance(
        "d",
        Some(Appliance {
            online: false,
            ..online(7)
        }),
        host.now,
    );
    host.hold = true;
    host.replies
        .push_back(ok(json!({ "devices": [{ "deviceId": "d" }] })));
    host.settle();
    host.take();
    host.bridge.command(
        1,
        Command::Enable {
            device: "d".into(),
            incarnation: 1,
            enabled: false,
        },
        host.now,
    );
    host.settle();
    assert_eq!(host.held.len(), 1);
    host.advance(Duration::from_secs(60));
    let out = host.take();
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Reply { request: 1, result: Err(f) } if f.kind == "timed_out"
        )),
        "{out:?}"
    );
    let id = host.held.remove(0);
    host.bridge.stored(id, Ok(()), host.now);
    host.settle();
    assert!(!host.bridge.pairings().records()[0].enabled);
    let restored = Pairings::load(host.stored.last().unwrap(), CAPACITY).unwrap();
    assert_eq!(&restored, host.bridge.pairings());
}

#[test]
fn signing_out_ends_the_bridge_and_refuses_operations() {
    let (mut host, conn) = bridged();
    host.bridge.command(1, Command::Logout, host.now);
    host.settle();
    let out = host.take();
    assert!(out.iter().any(|o| matches!(o, Output::Credentials(None))));
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::Close { conn: c } if *c == conn))
    );
    assert!(!host.bridge.account().logged_in);
    host.bridge.command(
        2,
        Command::Unpair {
            device: "d".into(),
            incarnation: 1,
        },
        host.now,
    );
    host.settle();
    let out = host.take();
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Reply { request: 2, result: Err(f) } if f.kind == "not_signed_in"
        )),
        "{out:?}"
    );
    host.advance(Duration::from_secs(120));
    assert!(
        host.take()
            .iter()
            .all(|o| !matches!(o, Output::Connect { .. }))
    );
}
