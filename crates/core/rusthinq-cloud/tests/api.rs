//! LG flows run by a scripted host, as a wasm host runs them: no sockets, no runtime.
use base64::Engine as _;
use rusthinq_cloud::{
    api::{self, Client, Error, Gateway, Method, Request, Response},
    effects::{Answer, Effect, Key, Level, Log, Step, Task},
    pairing::{Check, Material},
};
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};
use url::Url;

#[derive(Default)]
struct Host {
    replies: VecDeque<(u16, Value)>,
    sent: Vec<Request>,
    clock: Duration,
    slept: Vec<Duration>,
    encrypted: Vec<Vec<u8>>,
    signed: Vec<Vec<u8>>,
    logs: Vec<Log>,
}
/// A P-256 public key (SubjectPublicKeyInfo).
const P256_SPKI: [u8; 91] = [
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08, 0x2a,
    0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00, 0x04, 0x6b, 0x17, 0xd1, 0xf2, 0xe1,
    0x2c, 0x42, 0x47, 0xf8, 0xbc, 0xe6, 0xe5, 0x63, 0xa4, 0x40, 0xf2, 0x77, 0x03, 0x7d, 0x81, 0x2d,
    0xeb, 0x33, 0xa0, 0xf4, 0xa1, 0x39, 0x45, 0xd8, 0x98, 0xc2, 0x96, 0x4f, 0xe3, 0x42, 0xe2, 0xfe,
    0x1a, 0x7f, 0x9b, 0x8e, 0xe7, 0xeb, 0x4a, 0x7c, 0x0f, 0x9e, 0x16, 0x2b, 0xce, 0x33, 0x57, 0x6b,
    0x31, 0x5e, 0xce, 0xcb, 0xb6, 0x40, 0x68, 0x37, 0xbf, 0x51, 0xf5,
];
impl Host {
    fn run<T>(&mut self, mut task: Task<T>) -> T {
        let mut answer = None;
        loop {
            match task.resume(answer.take()) {
                Step::Done(value) => return value,
                Step::Stalled => panic!("stalled"),
                Step::Effect(effect) => answer = Some(self.answer(effect)),
            }
        }
    }
    fn answer(&mut self, effect: Effect) -> Answer {
        match effect {
            Effect::Send(request) => {
                self.sent.push(request);
                Answer::Response(match self.replies.pop_front() {
                    Some((status, body)) => Ok(Response {
                        status,
                        body: body.to_string().into_bytes(),
                    }),
                    None => Err(Error::Network),
                })
            }
            Effect::Sleep(duration) => {
                self.slept.push(duration);
                self.clock += duration;
                Answer::Slept
            }
            Effect::Random(count) => Answer::Random(vec![0xab; count]),
            Effect::Now => Answer::Now {
                clock: self.clock,
                unix_ms: 1_577_836_800_000,
            },
            Effect::Key(_) => Answer::Key(Ok(Key {
                private: "PRIVATE".into(),
                public: P256_SPKI.to_vec(),
            })),
            Effect::Sign { private, data } => {
                assert_eq!(private, "PRIVATE");
                self.signed.push(data);
                Answer::Signed(Ok(vec![0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01]))
            }
            Effect::Encrypt { plain, .. } => {
                self.encrypted.push(plain);
                // As long as a 2048-bit modulus.
                Answer::Encrypted(Ok(vec![1; 256]))
            }
            Effect::Verify(Check::Certificates(_) | Check::Material(..)) => {
                Answer::Verified(Ok(()))
            }
            Effect::Link(query) => panic!("{query:?}"),
            Effect::Log(log) => {
                self.logs.push(log);
                Answer::Logged
            }
        }
    }
}
fn ok(value: Value) -> (u16, Value) {
    (200, json!({"resultCode":"0000","result":value}))
}
fn client() -> Client {
    let mut client = Client::new("KR", &"c".repeat(64)).unwrap();
    let api = Url::parse("https://api.example/").unwrap();
    *client.gateway_mut() = Some(Gateway {
        web: api.clone(),
        auth: api.clone(),
        api,
        thinq1: None,
        rti: None,
    });
    client
}
fn signed_in(host: &mut Host) -> Client {
    host.replies.extend([
        (200, json!({"access_token":"access","expires_in":600})),
        (200, json!({"status":1,"account":{"userNo":"user"}})),
        ok(Value::Null),
        ok(json!({"item":[{"homeId":"home","currentHomeYn":"Y"}]})),
    ]);
    let (client, result) = host.run(client().authenticate("refresh".into()));
    result.unwrap();
    client
}

#[test]
fn authentication_signs_oauth_and_registers_before_listing_homes() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    assert_eq!(client.account_identity(), Some("user"));
    assert!(client.authenticated(Duration::from_secs(599)));
    assert!(!client.authenticated(Duration::from_secs(600)));
    let steps: Vec<_> = host.sent.iter().map(|r| r.step).collect();
    assert_eq!(steps, ["oauth", "oauth", "register_client", "list_homes"]);
    let token = &host.sent[0];
    assert_eq!(token.method, Method::Post);
    assert_eq!(
        token.headers.get("x-lge-oauth-date"),
        Some("Wed, 01 Jan 2020 00:00:00 +0000")
    );
    assert!(token.headers.get("x-lge-oauth-signature").is_some());
    assert_eq!(host.sent[2].headers.get("x-device-type"), Some("601"));
    assert_eq!(host.sent[3].headers.get("x-emp-token"), Some("access"));
    // Every API call carries a fresh message ID from the host's random bytes.
    assert_eq!(
        host.sent[3].headers.get("x-message-id"),
        Some("abababababababababababababababab")
    );
}

#[test]
fn a_failed_sign_in_keeps_the_previous_account() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    host.replies.push_back((503, json!("busy")));
    let (after, result) = host.run(client.authenticate("other".into()));
    assert_eq!(result, Err(Error::Http(503)));
    assert_eq!(after.household(), Some("home"));
}

#[test]
fn reads_are_retried_and_mutations_are_not() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    host.replies.extend([
        (502, json!({})),
        (503, json!({})),
        ok(json!({"devices":[]})),
    ]);
    assert_eq!(host.run(client.list_devices()), Ok(vec![]));
    assert_eq!(
        host.slept,
        [Duration::from_millis(100), Duration::from_millis(200)]
    );
    host.replies.push_back((502, json!({})));
    assert_eq!(
        host.run(client.remove_device("d".into())),
        Err(Error::Http(502))
    );
    assert!(host.logs.is_empty());
    host.replies.push_back((400, json!({"resultCode":"0101"})));
    assert_eq!(host.run(client.remove_device("d".into())), Ok(()));
    // The core's lines reach the host, which writes them; nothing logs behind its back.
    assert_eq!(
        host.logs,
        [Log {
            level: Level::Info,
            device: Some("d".into()),
            message: "LG registration already absent".into(),
            fields: json!({}),
        }]
    );
}

/// A certificate as far as the core looks: the host parses it.
const PEM: &str = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";
#[test]
fn thinq2_pairing_encrypts_the_otp_envelopes_and_keeps_the_new_key() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    host.replies.extend([
        ok(json!({"devices":[{"deviceId":"d","alias":"Kitchen"}]})),
        ok(json!({"otp":"otp","publicKey":"KEY"})),
        ok(json!({"apiServer":"https://iot.example","mqttServer":"ssl://mqtt.example:8883"})),
        (200, json!({"certificatePem":PEM})),
        ok(json!({"certificatePem":PEM,"publication":{"message":"clip/m","provisioning":"clip/p"},"subscription":{"message":"lime/d"}})),
        ok(Value::Null),
    ]);
    let device = rusthinq_cloud::api::NewDevice {
        id: "d".into(),
        alias: "New".into(),
        model: "M".into(),
        device_type: "201".into(),
        platform: "thinq2".into(),
        ciphertext: None,
    };
    let route = Url::parse("https://route.example").unwrap();
    let prepared = host
        .run(client.prepare_pairing(device.clone(), route))
        .unwrap();
    let material = host.run(client.finish_pairing(device, prepared)).unwrap();
    let Material::ThinQ2 {
        private_key,
        sub_topic,
        ..
    } = &material
    else {
        panic!()
    };
    assert_eq!(
        (private_key.as_str(), sub_topic.as_str()),
        ("PRIVATE", "lime/d")
    );
    // The request the host signed is the one LG gets.
    assert_eq!(host.signed.len(), 1);
    let csr = host.sent.iter().find_map(|r| {
        let body: Value = serde_json::from_str(r.body.as_deref()?).ok()?;
        body["csr"].as_str().map(str::to_owned)
    });
    assert!(
        csr.unwrap()
            .starts_with("-----BEGIN CERTIFICATE REQUEST-----\n")
    );
    // nonce(8) ‖ otp ‖ sha256 × 3, then nonce(8) ‖ sha256(id).
    assert_eq!(host.encrypted[0].len(), 8 + 3 + 96);
    assert_eq!(host.encrypted[1].len(), 8 + 32);
    assert_eq!(&host.encrypted[0][..8], &host.encrypted[1][..8]);
    let route = host.sent.iter().find(|r| r.step == "route").unwrap();
    assert_eq!(route.timeout, Some(Duration::from_secs(5)));
    let add = host.sent.last().unwrap();
    let body: Value = serde_json::from_str(add.body.as_deref().unwrap()).unwrap();
    // The alias LG already has is kept.
    assert_eq!(body["aliasPrefix"], "Kitchen");
    assert_eq!(
        body["ciphertext"],
        base64::engine::general_purpose::STANDARD.encode([1; 256])
    );
}

#[test]
fn thinq1_setup_posts_to_the_stored_https_server() {
    // A ThinQ1 material's HTTP server is an https URL; the daemon once refused every one.
    let material = Material::ThinQ1 {
        http_server: "https://kr.lgeaic.com:46030".into(),
        rti_server: "kr.lgeaic.com:47878".into(),
    };
    material.check_structure().unwrap();
    let mut host = Host::default();
    host.replies.push_back((200, json!(null)));
    let task = rusthinq_cloud::pairing::thinq1_setup(&material, "d", "M<1>", "201").unwrap();
    assert_eq!(host.run(task), Ok(()));
    let sent = &host.sent[0];
    assert_eq!(
        sent.url.as_str(),
        "https://kr.lgeaic.com:46030/lgehadm/api/Device/TotalDeviceInfoSvc"
    );
    assert_eq!(sent.headers.get("x-lgedm-deviceid"), Some("d"));
    assert!(
        sent.body
            .as_deref()
            .unwrap()
            .contains("<modelName>M&lt;1&gt;</modelName>")
    );
    assert_eq!(sent.timeout, Some(Duration::from_secs(10)));
    host.replies.push_back((500, json!(null)));
    let task = rusthinq_cloud::pairing::thinq1_setup(&material, "d", "M", "201").unwrap();
    assert_eq!(host.run(task), Err(Error::Http(500)));
    assert!(rusthinq_cloud::pairing::thinq1_setup(&material, "", "M", "201").is_err());
}

#[test]
fn every_request_is_https_bounded_and_has_a_deadline() {
    let request = |url: &str, body: Option<String>, timeout: Option<Duration>| Request {
        step: "test",
        method: Method::Post,
        url: Url::parse(url).unwrap(),
        headers: Default::default(),
        body,
        timeout,
    };
    let mut host = Host::default();
    // Refused before any host sees it.
    for refused in [
        request("http://lg.example/", None, None),
        request(
            "https://lg.example/",
            Some("x".repeat(api::LIMIT + 1)),
            None,
        ),
    ] {
        assert_eq!(host.run(api::fetch(refused)), Err(Error::InvalidInput));
    }
    assert!(host.sent.is_empty());
    // The core's deadline, or a shorter one the request asks for; never a longer one.
    for (asked, given) in [
        (None, api::TIMEOUT),
        (Some(Duration::from_secs(10)), Duration::from_secs(10)),
        (Some(Duration::from_secs(60)), api::TIMEOUT),
    ] {
        host.replies.push_back((200, json!({})));
        let _ = host.run(api::fetch(request("https://lg.example/", None, asked)));
        assert_eq!(host.sent.pop().and_then(|sent| sent.timeout), Some(given));
    }
}

#[test]
fn key_and_certificate_limits_need_no_parsing() {
    use rusthinq_cloud::pairing::chain;
    let certificate = PEM;
    assert!(chain(certificate).is_ok());
    assert!(chain(&certificate.repeat(16)).is_ok());
    assert_eq!(chain(&certificate.repeat(17)), Err(Error::InvalidResponse));
    assert_eq!(chain("no certificate"), Err(Error::InvalidResponse));
    let padded = format!("{certificate}{}", " ".repeat(65536));
    assert_eq!(chain(&padded), Err(Error::InvalidResponse));
    let material = |private_key: String| {
        Check::Material(
            Material::ThinQ2 {
                country: "KR".into(),
                api_server: "https://api.example".into(),
                mqtt_server: "ssl://mqtt.example:8883".into(),
                pub_topic: "a".into(),
                prov_topic: "b".into(),
                sub_topic: "c".into(),
                private_key,
                certificate: certificate.into(),
                ca_certificate: certificate.into(),
            },
            true,
        )
    };
    assert!(material("k".repeat(8192)).limits().is_ok());
    assert_eq!(
        material("k".repeat(8193)).limits(),
        Err(Error::InvalidResponse)
    );
}

/// An account whose appliances are split between two homes: `home` is current, `away` is not.
fn signed_in_two_homes(host: &mut Host) -> Client {
    host.replies.extend([
        (200, json!({"access_token":"access","expires_in":600})),
        (200, json!({"status":1,"account":{"userNo":"user"}})),
        ok(Value::Null),
        ok(json!({"item":[
            {"homeId":"away","currentHomeYn":"N"},
            {"homeId":"..","currentHomeYn":"N"},
            {"homeId":"home","currentHomeYn":"Y"},
            {"homeId":"away","currentHomeYn":"N"}
        ]})),
    ]);
    let (client, result) = host.run(client().authenticate("refresh".into()));
    result.unwrap();
    client
}
fn paths(host: &Host) -> Vec<(&'static str, String)> {
    host.sent
        .iter()
        .map(|r| (r.step, r.url.path().to_owned()))
        .collect()
}

#[test]
fn sign_in_keeps_every_home_with_the_current_one_first() {
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    assert_eq!(client.household(), Some("home"));
    // A malformed or repeated home is left out; it does not fail the sign-in.
    assert_eq!(client.households(), ["home", "away"]);
    // The malformed one is reported, the repeated one is not.
    let log = host.logs.last().unwrap();
    assert_eq!((log.level, &log.fields), (Level::Warn, &json!({"homes":1})));
}

#[test]
fn homes_past_the_limit_are_left_out_and_reported() {
    let mut host = Host::default();
    let mut items = vec![json!({"homeId":"home","currentHomeYn":"Y"})];
    items.extend((0..api::MAX_HOMES + 1).map(|n| json!({"homeId":format!("h{n}")})));
    host.replies.extend([
        (200, json!({"access_token":"access","expires_in":600})),
        (200, json!({"status":1,"account":{"userNo":"user"}})),
        ok(Value::Null),
        ok(json!({ "item": items })),
    ]);
    let (client, result) = host.run(client().authenticate("refresh".into()));
    result.unwrap();
    assert_eq!(client.households().len(), api::MAX_HOMES);
    assert_eq!(host.logs.last().unwrap().fields, json!({"homes":2}));
}

#[test]
fn a_fresh_list_reads_the_homes_again_and_refuses_an_unreadable_one() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    host.sent.clear();
    host.replies.extend([
        ok(json!({"item":[{"homeId":"home","currentHomeYn":"Y"},{"homeId":"new"}]})),
        ok(json!({"devices":[]})),
        ok(json!({"devices":[{"deviceId":"d"}]})),
    ]);
    let devices = host.run(client.list_devices_afresh()).unwrap();
    assert_eq!(devices, [json!({"deviceId":"d","homeId":"new"})]);
    assert_eq!(
        paths(&host),
        [
            ("list_homes", "/service/homes".to_owned()),
            ("list_devices", "/service/homes/home".to_owned()),
            ("list_devices", "/service/homes/new".to_owned()),
        ]
    );
    for items in [
        json!([]),
        json!([{"homeId":"home","currentHomeYn":"Y"},{"homeId":".."}]),
        json!([{"homeId":"home","currentHomeYn":"Y"},{}]),
    ] {
        host.replies.push_back(ok(json!({ "item": items })));
        assert_eq!(
            host.run(client.list_devices_afresh()),
            Err(Error::InvalidResponse)
        );
    }
}

#[test]
fn one_home_lists_as_before() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    assert_eq!(client.households(), ["home"]);
    host.sent.clear();
    host.replies
        .push_back(ok(json!({"devices":[{"deviceId":"d","alias":"Kitchen"}]})));
    let devices = host.run(client.list_devices()).unwrap();
    // No home tag and one request, exactly as with a single household.
    assert_eq!(devices, [json!({"deviceId":"d","alias":"Kitchen"})]);
    assert_eq!(
        paths(&host),
        [("list_devices", "/service/homes/home".to_owned())]
    );
}

#[test]
fn appliances_of_every_home_are_listed_and_tagged() {
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    host.sent.clear();
    host.replies.extend([
        ok(json!({"devices":[{"deviceId":"tower","alias":"WashTower"}]})),
        ok(json!({"devices":[
            {"deviceId":"combo","alias":"Washer-dryer"},
            {"deviceId":"tower","alias":"WashTower"}
        ]})),
    ]);
    let devices = host.run(client.list_devices()).unwrap();
    assert_eq!(
        devices,
        [
            json!({"deviceId":"tower","alias":"WashTower","homeId":"home"}),
            json!({"deviceId":"combo","alias":"Washer-dryer","homeId":"away"}),
        ]
    );
    assert_eq!(
        paths(&host),
        [
            ("list_devices", "/service/homes/home".to_owned()),
            ("list_devices", "/service/homes/away".to_owned()),
        ]
    );
}

#[test]
fn a_home_that_fails_to_list_fails_the_whole_inventory() {
    // A partial inventory would read as appliances having left the account.
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    host.replies.extend([
        ok(json!({"devices":[{"deviceId":"tower"}]})),
        (400, json!({"resultCode":"0001"})),
    ]);
    assert!(host.run(client.list_devices()).is_err());
}

#[test]
fn removal_goes_to_the_home_the_appliance_is_in() {
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    host.sent.clear();
    host.replies.extend([
        ok(json!({"devices":[]})),
        ok(json!({"devices":[{"deviceId":"combo"}]})),
        ok(Value::Null),
    ]);
    assert_eq!(host.run(client.remove_device("combo".into())), Ok(()));
    let remove = host.sent.last().unwrap();
    assert_eq!(remove.step, "remove_device");
    assert_eq!(remove.url.path(), "/service/homes/away/devices/delete");
    let body: Value = serde_json::from_str(remove.body.as_deref().unwrap()).unwrap();
    assert_eq!(body, json!({"homeId":"away","item":[{"deviceId":"combo"}]}));
}

#[test]
fn an_unknown_appliance_is_added_to_the_current_home() {
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    host.sent.clear();
    host.replies.extend([
        ok(json!({"devices":[]})),
        ok(json!({"devices":[]})),
        ok(Value::Null),
    ]);
    let device = rusthinq_cloud::api::NewDevice {
        id: "new".into(),
        alias: "New".into(),
        model: "M".into(),
        device_type: "201".into(),
        platform: "thinq1".into(),
        ciphertext: None,
    };
    host.run(client.add_device(device)).unwrap();
    let add = host.sent.last().unwrap();
    assert_eq!(
        (add.step, add.url.path()),
        ("add_device", "/service/homes/home/devices")
    );
}

#[test]
fn pairing_registers_an_appliance_in_the_home_it_is_listed_in() {
    let mut host = Host::default();
    let client = signed_in_two_homes(&mut host);
    host.sent.clear();
    host.replies.extend([
        ok(json!({"devices":[{"deviceId":"tower","alias":"WashTower"}]})),
        ok(json!({"devices":[{"deviceId":"combo","alias":"Washer-dryer"}]})),
        ok(json!({"otp":"otp","publicKey":"KEY"})),
        ok(json!({"apiServer":"https://iot.example","mqttServer":"ssl://mqtt.example:8883"})),
        (200, json!({"certificatePem":PEM})),
        ok(json!({"certificatePem":PEM,"publication":{"message":"clip/m","provisioning":"clip/p"},"subscription":{"message":"lime/d"}})),
        ok(Value::Null),
    ]);
    let device = rusthinq_cloud::api::NewDevice {
        id: "combo".into(),
        alias: "New".into(),
        model: "M".into(),
        device_type: "201".into(),
        platform: "thinq2".into(),
        ciphertext: None,
    };
    let route = Url::parse("https://route.example").unwrap();
    let prepared = host
        .run(client.prepare_pairing(device.clone(), route))
        .unwrap();
    host.run(client.finish_pairing(device, prepared)).unwrap();
    // The home found while preparing is used; the account is not listed again after the
    // appliance's certificate has been replaced.
    let steps: Vec<_> = host.sent.iter().map(|r| r.step).collect();
    assert_eq!(steps.iter().filter(|s| **s == "list_devices").count(), 2);
    let add = host.sent.last().unwrap();
    assert_eq!(
        (add.step, add.url.path()),
        ("add_device", "/service/homes/away/devices")
    );
    let body: Value = serde_json::from_str(add.body.as_deref().unwrap()).unwrap();
    assert_eq!(body["aliasPrefix"], "Washer-dryer");
}
