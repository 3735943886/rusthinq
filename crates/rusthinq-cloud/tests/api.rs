//! LG flows run by a scripted host, as a wasm host runs them: no sockets, no runtime.
use rusthinq_cloud::{
    api::{Client, Error, Gateway, Method, Request, Response},
    effects::{Answer, Effect, KeyPair, Step, Task},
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
}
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
            Effect::Generate => Answer::Generated(Ok(KeyPair {
                private: "PRIVATE".into(),
                public: "PUBLIC".into(),
                csr: "CSR".into(),
            })),
            Effect::Encrypt { plain, .. } => {
                self.encrypted.push(plain);
                Answer::Encrypted(Ok(vec![1, 2, 3]))
            }
            Effect::Verify(Check::Certificates(_) | Check::Material(..)) => {
                Answer::Verified(Ok(()))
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
    host.replies.push_back((400, json!({"resultCode":"0101"})));
    assert_eq!(host.run(client.remove_device("d".into())), Ok(()));
}

#[test]
fn thinq2_pairing_encrypts_the_otp_envelopes_and_keeps_the_new_key() {
    let mut host = Host::default();
    let client = signed_in(&mut host);
    host.replies.extend([
        ok(json!({"devices":[{"deviceId":"d","alias":"Kitchen"}]})),
        ok(json!({"otp":"otp","publicKey":"KEY"})),
        ok(json!({"apiServer":"https://iot.example","mqttServer":"ssl://mqtt.example:8883"})),
        (200, json!({"certificatePem":"CA"})),
        ok(json!({"certificatePem":"LEAF","publication":{"message":"clip/m","provisioning":"clip/p"},"subscription":{"message":"lime/d"}})),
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
    assert_eq!(body["ciphertext"], "AQID");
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
    assert!(sent.body.as_deref().unwrap().contains("<modelName>M&lt;1&gt;</modelName>"));
    assert_eq!(sent.timeout, Some(Duration::from_secs(10)));
    host.replies.push_back((500, json!(null)));
    let task = rusthinq_cloud::pairing::thinq1_setup(&material, "d", "M", "201").unwrap();
    assert_eq!(host.run(task), Err(Error::Http(500)));
    assert!(rusthinq_cloud::pairing::thinq1_setup(&material, "", "M", "201").is_err());
}
