//! The whole bridge state machine against a scripted host: HTTPS answered from a queue,
//! stores always succeeding unless held back, sockets and deliveries driven by each test.
use rusthinq_cloud::{
    account::Credentials,
    api::Response,
    bridge::Local,
    effects::{Answer, Effect, Key},
    link::{Appliance, Bridge, Command, Delivery, Now, Output, Socket, Uplink},
    pairing::{Check, Material},
    pairings::{CAPACITY, Owner, Pairings},
};
use rusthinq_protocol::mqtt;
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};

/// A certificate as far as the bridge looks: the host parses it.
const PEM: &str = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";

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
        ca_certificate: PEM.into(),
        private_key: "KEY".into(),
        certificate: PEM.into(),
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
    /// Credentials stored, in order; held back as stores are.
    credentials: Vec<Option<Credentials>>,
    held_credentials: Vec<u64>,
    /// What the host has to carry out itself.
    out: Vec<Output>,
    /// The pairing material is not valid now.
    expired: bool,
    /// Material checked as valid now, before connecting.
    checked: usize,
}
impl Host {
    fn new(pairings: Option<&[u8]>, replies: Vec<(u16, Value)>) -> Self {
        let credentials = Credentials {
            country: "KR".into(),
            refresh: "refresh".into(),
        };
        Self::open(pairings, Some(credentials), replies)
    }
    fn open(
        pairings: Option<&[u8]>,
        credentials: Option<Credentials>,
        replies: Vec<(u16, Value)>,
    ) -> Self {
        let now = Now {
            mono: Duration::from_secs(1000),
            unix_ms: 1_577_836_800_000,
        };
        let mut bridge = Bridge::new(&"c".repeat(64), pairings, credentials, now).unwrap();
        bridge.tick(now);
        let mut host = Self {
            bridge,
            now,
            replies: replies.into(),
            sent: Vec::new(),
            hold: false,
            held: Vec::new(),
            stored: Vec::new(),
            credentials: Vec::new(),
            held_credentials: Vec::new(),
            out: Vec::new(),
            expired: false,
            checked: 0,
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
                    Output::Credentials { id, credentials } => {
                        self.credentials.push(credentials);
                        if self.hold {
                            self.held_credentials.push(id);
                        } else {
                            self.bridge.credentials_stored(id, Ok(()), self.now);
                        }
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
            Effect::Verify(Check::Material(_, true)) => {
                self.checked += 1;
                Answer::Verified(if self.expired {
                    Err(rusthinq_cloud::api::Error::InvalidResponse)
                } else {
                    Ok(())
                })
            }
            Effect::Verify(_) => Answer::Verified(Ok(())),
            // The bridge writes its flows' lines itself, as `Output::Log`.
            Effect::Log(log) => panic!("a flow's log reached the host: {log:?}"),
            other => panic!("unexpected effect {other:?}"),
        }
    }
    /// What the host must carry out, logs aside.
    fn take(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.out)
            .into_iter()
            .filter(|o| !matches!(o, Output::Log(_)))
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
                assert_eq!(tls.ca.as_deref(), Some(PEM));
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

/// `d` is missing from the homes read at sign-in and from a first account check; `homes` and
/// `devices` are what LG answers when the second check reads the account again.
fn missing_twice(homes: Value, devices: Vec<Value>) -> Host {
    let none = || ok(json!({ "devices": [] }));
    let home = json!([{ "homeId": "home", "currentHomeYn": "Y" }]);
    let mut replies = sign_in();
    replies.extend([none(), ok(json!({ "item": home })), none()]);
    let mut host = Host::new(Some(&paired()), replies);
    let offline = Appliance {
        online: false,
        ..online(7)
    };
    host.bridge.appliance("d", Some(offline), host.now);
    host.settle();
    assert!(host.replies.is_empty());
    assert_eq!(host.bridge.pairings().records().len(), 1);
    host.replies.extend([none(), ok(json!({ "item": homes }))]);
    host.replies.extend(
        devices
            .into_iter()
            .map(|list| ok(json!({ "devices": list }))),
    );
    host.take();
    host.advance(Duration::from_secs(60));
    assert!(host.replies.is_empty());
    host
}

#[test]
fn an_appliance_in_a_home_made_since_sign_in_stays_paired() {
    let mut host = missing_twice(
        json!([{ "homeId": "home", "currentHomeYn": "Y" }, { "homeId": "new" }]),
        vec![json!([]), json!([{ "deviceId": "d" }])],
    );
    assert_eq!(host.bridge.pairings().records().len(), 1);
    // One check publishes one inventory: the one that found it.
    let out = host.take();
    assert!(
        matches!(&out[..], [Output::Inventory(list)] if list.len() == 1),
        "{out:?}"
    );
}

#[test]
fn an_account_with_an_unreadable_home_unpairs_nothing() {
    let host = missing_twice(
        json!([{ "homeId": "home", "currentHomeYn": "Y" }, { "homeId": ".." }]),
        vec![],
    );
    assert_eq!(host.bridge.pairings().records().len(), 1);
}

#[test]
fn an_appliance_absent_from_every_home_twice_is_unpaired() {
    let host = missing_twice(
        json!([{ "homeId": "home", "currentHomeYn": "Y" }]),
        vec![json!([])],
    );
    assert!(host.bridge.pairings().records().is_empty());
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
    assert!(matches!(host.credentials.last(), Some(None)));
    assert!(out.iter().any(|o| matches!(
        o,
        Output::AccountReply {
            request: 1,
            result: Ok(_)
        }
    )));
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
    // The device's status says why.
    assert_eq!(
        host.bridge.statuses()[0].error.as_deref(),
        Some("cloud account is not logged in")
    );
    host.advance(Duration::from_secs(120));
    assert!(
        host.take()
            .iter()
            .all(|o| !matches!(o, Output::Connect { .. }))
    );
}

fn account_reply(out: &[Output], request: u64) -> &Result<Value, rusthinq_cloud::account::Error> {
    out.iter()
        .find_map(|o| match o {
            Output::AccountReply { request: r, result } if *r == request => Some(result),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no reply to {request} in {out:?}"))
}

#[test]
fn signing_in_stores_the_credentials_before_the_account_is_used() {
    let api = "https://api.example/";
    let mut host = Host::open(None, None, Vec::new());
    assert!(!host.bridge.account().stored);
    // Completing without a sign-in page started is refused, as is a callback from elsewhere.
    host.bridge.command(
        1,
        Command::Complete {
            url: "https://kr.m.lgaccount.com/login/iabClose?code=abc".into(),
        },
        host.now,
    );
    host.bridge.command(
        2,
        Command::Complete {
            url: "https://evil.example/login/iabClose?code=abc".into(),
        },
        host.now,
    );
    host.settle();
    let out = host.take();
    assert!(matches!(
        account_reply(&out, 1),
        Err(rusthinq_cloud::account::Error::Unavailable)
    ));
    assert!(matches!(
        account_reply(&out, 2),
        Err(rusthinq_cloud::account::Error::InvalidInput)
    ));

    host.replies.push_back(ok(
        json!({ "uris": { "empFrontBaseUri2": api, "empOauthBaseUri": api }, "thinq2Uri": api }),
    ));
    host.bridge.command(
        3,
        Command::Login {
            country: "KR".into(),
        },
        host.now,
    );
    host.settle();
    let out = host.take();
    let url = account_reply(&out, 3).as_ref().unwrap()["url"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(url.starts_with("https://api.example/signin?"), "{url}");

    host.replies.extend([
        (
            200,
            json!({ "access_token": "a", "refresh_token": "new", "expires_in": 600 }),
        ),
        (200, json!({ "access_token": "access", "expires_in": 600 })),
        (200, json!({ "status": 1, "account": { "userNo": "user" } })),
        ok(Value::Null),
        ok(json!({ "item": [{ "homeId": "home", "currentHomeYn": "Y" }] })),
    ]);
    host.hold = true;
    host.bridge.command(
        4,
        Command::Complete {
            url: "https://kr.m.lgaccount.com/login/iabClose?code=abc".into(),
        },
        host.now,
    );
    host.settle();
    assert!(host.replies.is_empty());
    let saved = host.credentials.last().unwrap().as_ref().unwrap();
    assert_eq!(
        (saved.country.as_str(), saved.refresh.as_str()),
        ("KR", "new")
    );
    // Signed in at LG, but not used until the credentials are stored.
    assert!(!host.bridge.account().logged_in);
    assert!(host.bridge.account().busy);
    let id = host.held_credentials.remove(0);
    host.bridge.credentials_stored(id, Ok(()), host.now);
    host.settle();
    let out = host.take();
    assert!(account_reply(&out, 4).is_ok());
    let status = host.bridge.account();
    assert!(status.logged_in && status.stored && !status.busy);
    assert_eq!(status.country.as_deref(), Some("KR"));
    assert_eq!(
        host.bridge.client().unwrap().account_identity(),
        Some("user")
    );
}

#[test]
fn logout_cancels_what_was_admitted_before_it_and_deletes_the_credentials() {
    let mut host = Host::new(None, sign_in());
    assert!(host.bridge.account().logged_in);
    let epoch = host.bridge.epoch();
    // A login in progress and a refresh waiting behind it.
    host.bridge.command(
        1,
        Command::Login {
            country: "KR".into(),
        },
        host.now,
    );
    host.bridge.command(2, Command::Refresh, host.now);
    host.bridge.command(3, Command::Logout, host.now);
    assert!(!host.bridge.account().logged_in);
    // The login's request was already asked for: its answer changes nothing.
    host.replies.push_back(ok(Value::Null));
    host.settle();
    let out = host.take();
    for request in [1, 2] {
        assert!(
            matches!(
                account_reply(&out, request),
                Err(rusthinq_cloud::account::Error::Cancelled)
            ),
            "{out:?}"
        );
    }
    assert!(account_reply(&out, 3).is_ok());
    assert!(matches!(host.credentials.last(), Some(None)));
    assert_eq!(host.bridge.epoch(), epoch + 1);
    let status = host.bridge.account();
    assert!(!status.logged_in && !status.stored);
    // Nothing is left to sign in with, or to complete.
    host.bridge.command(4, Command::Refresh, host.now);
    host.settle();
    let out = host.take();
    assert!(matches!(
        account_reply(&out, 4),
        Err(rusthinq_cloud::account::Error::Unavailable)
    ));
}

#[test]
fn a_renewal_lg_refuses_stops_using_the_account_but_keeps_its_credentials() {
    let mut host = Host::new(None, sign_in());
    assert!(host.bridge.account().logged_in);
    // Renewed a minute before the token's ten minutes end.
    host.replies.push_back((401, json!({})));
    host.advance(Duration::from_secs(539));
    assert!(host.replies.len() == 1);
    host.advance(Duration::from_secs(1));
    assert!(host.replies.is_empty());
    let status = host.bridge.account();
    // Not the whole status in the message: it names the account.
    assert!(!status.logged_in);
    assert!(status.stored);
    assert!(status.error.unwrap().contains("Authentication"));
    assert!(host.out.iter().any(|o| matches!(
        o,
        Output::Log(log) if log.message == "cloud account failed"
    )));
}

#[test]
fn appliance_facts_count_only_what_is_current() {
    use rusthinq_cloud::link::{Known, Stored};
    let stored = Stored {
        incarnation: 2,
        model_name: "STORED",
        device_type: "501",
        thinq2: false,
    };
    let known = Known {
        incarnation: 2,
        online: true,
        session: Some(7),
        chosen: Some((7, "CHOSEN", true)),
        driver: Some(7),
        stored: Some(stored),
        ..Known::default()
    };
    let facts = Appliance::from_known(known);
    assert_eq!(facts.model.as_deref(), Some("CHOSEN"));
    assert_eq!(facts.thinq2, Some(true));
    assert_eq!(facts.device_type.as_deref(), Some("501"));
    assert!(facts.driver && facts.online);
    // A driver chosen, or running, for an earlier session does not count.
    let facts = Appliance::from_known(Known {
        chosen: Some((6, "CHOSEN", true)),
        driver: Some(6),
        ..known
    });
    assert_eq!(facts.model.as_deref(), Some("STORED"));
    assert_eq!(facts.thinq2, Some(false));
    assert!(!facts.driver);
    // Nor what was stored for an earlier incarnation; nor empty text.
    let facts = Appliance::from_known(Known {
        chosen: Some((7, "", true)),
        stored: Some(Stored {
            incarnation: 1,
            ..stored
        }),
        ..known
    });
    assert_eq!((facts.model, facts.device_type), (None, None));
    // The type the appliance reported comes first.
    let facts = Appliance::from_known(Known {
        reported_type: Some("401"),
        ..known
    });
    assert_eq!(facts.device_type.as_deref(), Some("401"));
    let facts = Appliance::from_known(Known {
        reported_type: Some(""),
        ..known
    });
    assert_eq!(facts.device_type.as_deref(), Some("501"));
    assert!(
        !Appliance::from_known(Known {
            session: None,
            ..known
        })
        .driver
    );
}

#[test]
fn material_not_valid_now_is_never_connected_with() {
    let mut replies = sign_in();
    // The account is reconciled again meanwhile.
    for _ in 0..4 {
        replies.push(ok(json!({ "devices": [{ "deviceId": "d" }] })));
    }
    let mut host = Host::new(Some(&paired()), replies);
    host.expired = true;
    host.bridge.appliance("d", Some(online(7)), host.now);
    host.settle();
    let local = Local {
        device: "d".into(),
        generation: 7,
    };
    host.bridge.ready(
        &local,
        json!({ "data": { "appInfo": {}, "platformInfo": {} } }),
        host.now,
    );
    host.settle();
    assert_eq!(host.checked, 1);
    for _ in 0..10 {
        host.advance(Duration::from_secs(61));
    }
    let out = host.take();
    assert!(
        out.iter().all(|o| !matches!(o, Output::Connect { .. })),
        "{out:?}"
    );
    // Stopped, as when LG refuses the handshake, until it is enabled again: not tried again.
    assert_eq!(host.checked, 1);
    let status = &host.bridge.statuses()[0];
    assert!(!status.connected);
    assert!(
        status
            .error
            .as_deref()
            .is_some_and(|error| error.contains("not valid now")),
        "{status:?}"
    );
}
