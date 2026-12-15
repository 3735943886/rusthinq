//! The fake LG of the bridge tests: its account API over HTTPS, a TLS MQTT side, and a local
//! ThinQ2 appliance through the daemon's front door. No real LG endpoint.
#![allow(dead_code)]
use openssl::{
    asn1::Asn1Time,
    bn::BigNum,
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::PKey,
    ssl::{Ssl, SslAcceptor, SslConnector, SslMethod},
    x509::{X509, X509NameBuilder, extension::BasicConstraints},
};
use rusthinq_app::runtime::Event;
use rusthinq_protocol::{lg_compat::TlsPolicy, mqtt};
use rusthinq_server::certificates::Authority;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::broadcast,
    time::timeout,
};
use tokio_openssl::SslStream;

pub fn authority() -> Arc<Authority> {
    static CA: OnceLock<Arc<Authority>> = OnceLock::new();
    CA.get_or_init(|| Arc::new(Authority::generate("bridge-test-ca", 2048).unwrap()))
        .clone()
}
pub fn acceptor(name: &str) -> SslAcceptor {
    let identity = authority()
        .server_identity(name, TlsPolicy::Baseline)
        .unwrap();
    let mut acceptor = SslAcceptor::mozilla_intermediate(SslMethod::tls_server()).unwrap();
    acceptor
        .set_certificate(&X509::from_pem(&identity.certificate_chain_pem).unwrap())
        .unwrap();
    acceptor
        .set_private_key(&PKey::private_key_from_pem(&identity.private_key_pem).unwrap())
        .unwrap();
    acceptor.build()
}
pub async fn accept_tls(listener: &TcpListener, acceptor: &SslAcceptor) -> SslStream<TcpStream> {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut stream = SslStream::new(Ssl::new(acceptor.context()).unwrap(), tcp).unwrap();
    Pin::new(&mut stream).accept().await.unwrap();
    stream
}
pub fn client_identity() -> (String, String) {
    let key = PKey::from_ec_key(
        EcKey::generate(&EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap()).unwrap(),
    )
    .unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "device").unwrap();
    let name = name.build();
    let mut certificate = X509::builder().unwrap();
    certificate.set_version(2).unwrap();
    certificate
        .set_serial_number(&BigNum::from_u32(7).unwrap().to_asn1_integer().unwrap())
        .unwrap();
    certificate.set_subject_name(&name).unwrap();
    certificate.set_issuer_name(&name).unwrap();
    certificate.set_pubkey(&key).unwrap();
    certificate
        .set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    certificate
        .set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    certificate
        .append_extension(BasicConstraints::new().critical().build().unwrap())
        .unwrap();
    certificate.sign(&key, MessageDigest::sha256()).unwrap();
    (
        String::from_utf8(certificate.build().to_pem().unwrap()).unwrap(),
        String::from_utf8(key.private_key_to_pem_pkcs8().unwrap()).unwrap(),
    )
}

/// The account API calls `Client::authenticate` makes, answered like LG does.
pub async fn lg_http(listener: TcpListener, inventory_id: &str) {
    let inventory = Arc::new(std::sync::Mutex::new(vec![inventory_id.to_owned()]));
    lg_http_with(listener, inventory).await
}

/// `inventory` is the account's device list; registering a device adds to it. The entries
/// `refuse-list` and `refuse-add` make LG refuse that request.
pub async fn lg_http_with(listener: TcpListener, inventory: Arc<std::sync::Mutex<Vec<String>>>) {
    lg_http_traced(listener, inventory, Default::default()).await
}

/// As [`lg_http_with`], removing devices too, each traced as `lg delete <device>`.
pub async fn lg_http_traced(
    listener: TcpListener,
    inventory: Arc<std::sync::Mutex<Vec<String>>>,
    trace: Arc<std::sync::Mutex<Vec<String>>>,
) {
    let acceptor = acceptor("lg.test");
    loop {
        let mut stream = accept_tls(&listener, &acceptor).await;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        let head = String::from_utf8(request).unwrap();
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let path = head.split(' ').nth(1).unwrap().split('?').next().unwrap();
        let response = match path {
            "/gateway" => json!({"resultCode":"0000","result":{
                "uris":{"empFrontBaseUri2":"https://lg.test/web","empOauthBaseUri":"https://lg.test/auth"},
                "thinq2Uri":"https://lg.test/api",
                "thinq1Uri":"https://lg.test/thinq1/api","rtiUri":"lg.test:5222"}}),
            "/auth/oauth/1.0/oauth2/token" => json!({"access_token":"access","expires_in":3600}),
            "/auth/users/profile" => json!({"status":1,"account":{"userNo":"user-1"}}),
            "/api/service/users/client" => json!({"resultCode":"0000","result":{}}),
            "/api/service/homes" => {
                json!({"resultCode":"0000","result":{"item":[{"homeId":"h","currentHomeYn":"Y"}]}})
            }
            "/api/service/homes/h" if inventory.lock().unwrap().iter().any(|id| id == "refuse-list") => {
                json!({"resultCode":"9999"})
            }
            "/api/service/homes/h/devices" if inventory.lock().unwrap().iter().any(|id| id == "refuse-add") => {
                json!({"resultCode":"9999"})
            }
            "/api/service/homes/h" => {
                let devices = inventory.lock().unwrap().iter().map(|id| json!({"deviceId":id,"alias":"LG room"})).collect::<Vec<_>>();
                json!({"resultCode":"0000","result":{"devices":devices}})
            }
            "/api/service/homes/h/devices/delete" => {
                let removed: Value = serde_json::from_slice(&body).unwrap();
                let device = removed["item"][0]["deviceId"].as_str().unwrap().to_owned();
                inventory.lock().unwrap().retain(|id| *id != device);
                trace.lock().unwrap().push(format!("lg delete {device}"));
                json!({"resultCode":"0000","result":{}})
            }
            "/api/service/homes/h/devices" => {
                let added: Value = serde_json::from_slice(&body).unwrap();
                inventory.lock().unwrap().push(added["deviceId"].as_str().unwrap().to_owned());
                json!({"resultCode":"0000","result":{}})
            }
            other => panic!("unexpected LG request {other}"),
        }
        .to_string();
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let _ = stream.shutdown().await;
    }
}

pub async fn packet<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    timeout(Duration::from_secs(5), async {
        let mut bytes = vec![stream.read_u8().await.unwrap()];
        loop {
            if let Some(total) = mqtt::length(&bytes, 1_004_096).unwrap() {
                let offset = bytes.len();
                bytes.resize(total, 0);
                stream.read_exact(&mut bytes[offset..]).await.unwrap();
                return bytes;
            }
            bytes.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap()
}
pub fn published(bytes: &[u8]) -> (String, Vec<u8>, Option<u16>) {
    let mqtt::Packet::Publish {
        topic, payload, id, ..
    } = mqtt::decode(bytes, 1_004_096).unwrap()
    else {
        panic!("expected PUBLISH, got {bytes:02x?}")
    };
    (topic.to_string(), payload.to_vec(), id)
}
pub async fn publish<S: AsyncWrite + Unpin>(stream: &mut S, topic: &str, payload: &[u8]) {
    stream
        .write_all(&mqtt::publish(topic, payload, 8192).unwrap())
        .await
        .unwrap();
}
/// A PINGREQ answered by the very next packet proves nothing else (an ACK) was queued.
pub async fn nothing_pending<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) {
    stream.write_all(&[0xc0, 0]).await.unwrap();
    assert_eq!(packet(stream).await, [0xd0, 0]);
}

/// One fake LG MQTT session up to Ready (the client's provisioning handshake).
pub async fn cloud_ready(stream: &mut SslStream<TcpStream>) {
    assert_eq!(packet(stream).await[0], 0x10);
    stream.write_all(&[0x20, 2, 0, 0]).await.unwrap();
    let subscribe = packet(stream).await;
    assert_eq!(subscribe[0], 0x82);
    stream
        .write_all(&[0x90, 3, subscribe[2], subscribe[3], 1])
        .await
        .unwrap();
    let (topic, payload, id) = published(&packet(stream).await);
    assert_eq!(topic, "lg/provision");
    let pre: Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(pre["cmd"], "preDeploy");
    let id = id.unwrap().to_be_bytes();
    stream.write_all(&[0x40, 2, id[0], id[1]]).await.unwrap();
    publish(
        stream,
        "lg/down",
        br#"{"did":"d","mid":8,"cmd":"completeProvisioning"}"#,
    )
    .await;
    assert_eq!(packet(stream).await[0] & 0xf0, 0x30);
}

pub async fn until(events: &mut broadcast::Receiver<Event>, predicate: impl Fn(&Event) -> bool) {
    timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await {
                Ok(event) if predicate(&event) => return,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
}

pub async fn local_device(
    local_address: SocketAddr,
    id: &str,
    events: &mut broadcast::Receiver<Event>,
) -> SslStream<TcpStream> {
    let mut connector = SslConnector::builder(SslMethod::tls_client()).unwrap();
    connector
        .cert_store_mut()
        .add_cert(X509::from_pem(authority().certificate_pem().as_bytes()).unwrap())
        .unwrap();
    let ssl = connector
        .build()
        .configure()
        .unwrap()
        .into_ssl("mqtt.example")
        .unwrap();
    let mut device = SslStream::new(ssl, TcpStream::connect(local_address).await.unwrap()).unwrap();
    Pin::new(&mut device).connect().await.unwrap();
    device
        .write_all(
            &mqtt::frame(
                0x10,
                &{
                    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0];
                    body.extend_from_slice(&(id.len() as u16).to_be_bytes());
                    body.extend_from_slice(id.as_bytes());
                    body
                },
                8192,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(packet(&mut device).await, [0x20, 2, 0, 0]);
    let topic = format!("lime/devices/{id}");
    let topic = topic.as_bytes();
    let mut body = vec![0, 1, 0, topic.len() as u8];
    body.extend_from_slice(topic);
    body.push(0);
    device
        .write_all(&mqtt::frame(0x82, &body, 8192).unwrap())
        .await
        .unwrap();
    assert_eq!(packet(&mut device).await, [0x90, 3, 0, 1, 0]);
    publish(
        &mut device,
        &format!("clip/provisioning/devices/{id}"),
        json!({"did":id,"cmd":"deploy","kind":"MODEL","data":{"appInfo":{"protocolVer":"7"},"platformInfo":{"version":"real"}}})
            .to_string()
            .as_bytes(),
    )
    .await;
    published(&packet(&mut device).await);
    publish(
        &mut device,
        &format!("clip/message/devices/{id}"),
        json!({"did":id,"cmd":"completeProvisioning_ack"})
            .to_string()
            .as_bytes(),
    )
    .await;
    until(events, |event| {
        matches!(
            event,
            Event::Lifecycle(rusthinq_lifecycle::Action::Online { id: device, .. }) if device == id
        )
    })
    .await;
    device
}

/// The next MQTT packet, or None once the stream ends or fails.
pub async fn try_packet<S: AsyncRead + Unpin>(stream: &mut S) -> Option<Vec<u8>> {
    let mut bytes = vec![stream.read_u8().await.ok()?];
    loop {
        if let Some(total) = mqtt::length(&bytes, 1_004_096).ok()? {
            let offset = bytes.len();
            bytes.resize(total, 0);
            stream.read_exact(&mut bytes[offset..]).await.ok()?;
            return Some(bytes);
        }
        bytes.push(stream.read_u8().await.ok()?);
    }
}
