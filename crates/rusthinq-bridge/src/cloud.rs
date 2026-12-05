//! The daemon's host of `rusthinq_cloud::api`: reqwest, OpenSSL and tokio's clock carry out
//! what the core's LG flows ask for. Callers own account and registration lifetimes.
//! No mutation retries, detached account tasks, credential logs or redirect forwarding.
use reqwest::{
    Client as Http,
    header::{HeaderMap, HeaderName, HeaderValue},
};
pub use rusthinq_cloud::api::{Error, Gateway, LIMIT, PreparedPairing, Token};
use rusthinq_cloud::{
    api::{self as core, IOT_BASE_URL, Method, Request, Response, refusal_body, result_code},
    effects::{Answer, Effect, Level, Step, Task},
};
use serde_json::Value;
use std::time::{Duration, SystemTime};
use url::Url;

pub(crate) use rusthinq_cloud::api::endpoint;

/// Names the request by a fixed step, never its URL, which carries home and device IDs.
/// Only the validated result code leaves the response; refusals such as `0101` can be
/// expected, so only the refusals that are normal stay below a warning.
fn log_response(step: &'static str, status: u16, bytes: &[u8], started: tokio::time::Instant) {
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let raw = serde_json::from_slice::<Value>(bytes).ok();
    let code = raw
        .as_ref()
        .and_then(|raw| raw["resultCode"].as_str())
        .filter(|code| result_code(code));
    if (200..300).contains(&status) && code.is_none() {
        tracing::debug!(step, http = status, elapsed_ms, "LG API response");
    } else {
        let code = code.unwrap_or("none");
        let body = refusal_body(step, bytes, raw.as_ref());
        if matches!(
            (step, code),
            ("remove_device", "0101") | ("add_device", "0125")
        ) {
            tracing::info!(
                step,
                http = status,
                code,
                elapsed_ms,
                ?body,
                "LG API refused"
            );
        } else {
            tracing::warn!(
                step,
                http = status,
                code,
                elapsed_ms,
                ?body,
                "LG API refused"
            );
        }
    }
}
fn random(count: usize) -> Vec<u8> {
    let mut bytes = vec![0; count];
    match openssl::rand::rand_bytes(&mut bytes) {
        Ok(()) => bytes,
        // The core reads a short answer as a crypto failure.
        Err(_) => Vec::new(),
    }
}
fn nonce() -> Result<String, Error> {
    let bytes = random(16);
    if bytes.len() != 16 {
        return Err(Error::Crypto);
    }
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// What the core cannot do itself: the network, the clock, randomness and OpenSSL.
#[derive(Clone)]
pub(crate) struct Host {
    pub(crate) http: Http,
    epoch: tokio::time::Instant,
}
impl Host {
    pub(crate) fn new() -> Result<Self, Error> {
        let http = Http::builder()
            .https_only(true)
            .dns_resolver(crate::resolver::dns_resolver())
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(2)
            .build()
            .map_err(|_| Error::Network)?;
        Ok(Self {
            http,
            epoch: tokio::time::Instant::now(),
        })
    }
    fn clock(&self) -> Duration {
        self.epoch.elapsed()
    }
    /// Runs a flow to its end. A stalled flow is a defect, reported as a crypto failure.
    pub(crate) async fn run<T>(&self, mut task: Task<T>) -> Result<T, Error> {
        let mut answer = None;
        loop {
            match task.resume(answer.take()) {
                Step::Done(value) => return Ok(value),
                Step::Stalled => return Err(Error::Crypto),
                Step::Effect(effect) => answer = Some(self.perform(effect).await),
            }
        }
    }
    async fn perform(&self, effect: Effect) -> Answer {
        match effect {
            Effect::Send(request) => Answer::Response(self.send(request).await),
            Effect::Sleep(duration) => {
                tokio::time::sleep(duration).await;
                Answer::Slept
            }
            Effect::Random(count) => Answer::Random(random(count)),
            Effect::Now => Answer::Now {
                clock: self.clock(),
                unix_ms: SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or_default(),
            },
            Effect::Key(kind) => Answer::Key(crate::pairing::key(kind)),
            Effect::Sign { private, data } => Answer::Signed(crate::pairing::sign(&private, &data)),
            Effect::Encrypt { key, plain } => {
                Answer::Encrypted(crate::pairing::encrypt(&key, &plain))
            }
            Effect::Verify(check) => Answer::Verified(crate::pairing::verify(&check)),
            // Only the link's own flows ask it; it answers them itself.
            Effect::Link(_) => Answer::Link(rusthinq_cloud::link::Reply::Done),
            Effect::Log(line) => {
                log(&line);
                Answer::Logged
            }
        }
    }
    /// A failed status wins over a failure reading its body.
    async fn send(&self, request: Request) -> Result<Response, Error> {
        let Request {
            step,
            method,
            url,
            headers,
            body,
            timeout,
        } = request;
        // Check the actual destination at the send boundary as well as enforcing
        // HTTPS on the client, including for authenticated and OAuth requests.
        if url.scheme() != "https" {
            return Err(Error::InvalidInput);
        }
        if body.as_ref().is_some_and(|body| body.len() > LIMIT) {
            return Err(Error::InvalidInput);
        }
        let mut map = HeaderMap::new();
        for (name, value) in headers.iter() {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::InvalidInput)?;
            let mut value = HeaderValue::from_str(value).map_err(|_| Error::InvalidInput)?;
            if name == "x-emp-token" || name == "authorization" {
                value.set_sensitive(true);
            }
            map.insert(name, value);
        }
        let method = match method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
        };
        let mut request = self.http.request(method, url).headers(map);
        if let Some(body) = body {
            request = request.body(body);
        }
        let exchange = async {
            let started = tokio::time::Instant::now();
            let mut response = request.send().await.map_err(|error| {
                tracing::warn!(step, error = %error.without_url(), "LG API request failed");
                Error::Network
            })?;
            let status = response.status();
            let mut bytes = Vec::new();
            let read = async {
                if response.content_length().is_some_and(|n| n > LIMIT as u64) {
                    return Err(Error::ResponseExceeded);
                }
                while let Some(chunk) = response.chunk().await.map_err(|_| Error::Network)? {
                    if chunk.len() > LIMIT - bytes.len() {
                        return Err(Error::ResponseExceeded);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(())
            }
            .await;
            log_response(step, status.as_u16(), &bytes, started);
            if status.is_success() {
                read?;
            }
            Ok(Response {
                status: status.as_u16(),
                body: bytes,
            })
        };
        match timeout {
            Some(limit) => tokio::time::timeout(limit, exchange)
                .await
                .map_err(|_| Error::Network)?,
            None => exchange.await,
        }
    }
}

#[derive(Clone)]
pub struct Client {
    host: Host,
    core: core::Client,
}
/// An appliance to register, as callers name it.
#[derive(Clone, Copy)]
pub struct NewDevice<'a> {
    pub id: &'a str,
    pub alias: &'a str,
    pub model: &'a str,
    pub device_type: &'a str,
    pub platform: &'a str,
    pub ciphertext: Option<&'a str>,
}
impl From<NewDevice<'_>> for core::NewDevice {
    fn from(device: NewDevice<'_>) -> Self {
        Self {
            id: device.id.into(),
            alias: device.alias.into(),
            model: device.model.into(),
            device_type: device.device_type.into(),
            platform: device.platform.into(),
            ciphertext: device.ciphertext.map(Into::into),
        }
    }
}
impl Client {
    pub fn new(country: &str) -> Result<Self, Error> {
        if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err(Error::InvalidInput);
        }
        let host = Host::new()?;
        let core = core::Client::new(country, &format!("{}{}", nonce()?, nonce()?))?;
        Ok(Self { host, core })
    }
    /// Test seam: an LG-compatible service at `gateway`, trusted by `root_pem`, with
    /// `names` resolved to `address`. Headers, OAuth and request flows are unchanged.
    #[cfg(feature = "test-support")]
    pub fn with_test_service(
        country: &str,
        gateway: &str,
        root_pem: &str,
        names: &[&str],
        address: std::net::SocketAddr,
    ) -> Result<Self, Error> {
        let mut client = Self::new(country)?;
        let mut http = Http::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(5))
            .add_root_certificate(
                reqwest::Certificate::from_pem(root_pem.as_bytes())
                    .map_err(|_| Error::InvalidInput)?,
            );
        for name in names {
            http = http.resolve(name, address);
        }
        client.host.http = http.build().map_err(|_| Error::Network)?;
        client.core = client.core.with_gateway(gateway)?;
        Ok(client)
    }
    /// Runs a flow that may change the account; its new state is kept either way, as the core
    /// decides what of it changed.
    async fn mutate<T>(
        &mut self,
        task: Task<(core::Client, Result<T, Error>)>,
    ) -> Result<T, Error> {
        let (core, result) = self.host.run(task).await?;
        self.core = core;
        result
    }
    pub async fn sign_in_url(&mut self) -> Result<String, Error> {
        self.mutate(self.core.sign_in_url()).await
    }
    pub async fn exchange_code(&mut self, code: &str, now_ms: u64) -> Result<Token, Error> {
        self.mutate(self.core.exchange_code(code.into(), now_ms))
            .await
    }
    /// Stage a new account and publish it atomically only after all required calls succeed.
    pub async fn authenticate(&mut self, refresh: &str) -> Result<(), Error> {
        self.mutate(self.core.authenticate(refresh.into())).await
    }
    /// Exchange the code from LG's callback and sign in with the token. `now_ms` is the wall
    /// clock the token's lifetime starts at.
    pub async fn complete_sign_in(
        &mut self,
        code: String,
        now_ms: u64,
    ) -> Result<Token, rusthinq_cloud::account::Error> {
        let task = rusthinq_cloud::account::complete(self.core.clone(), code, now_ms);
        let (core, result) = self
            .host
            .run(task)
            .await
            .map_err(rusthinq_cloud::account::Error::Remote)?;
        self.core = core;
        result
    }
    pub fn country(&self) -> &str {
        self.core.country()
    }
    pub fn account_identity(&self) -> Option<&str> {
        self.core.account_identity()
    }
    pub fn expires_at(&self) -> Option<tokio::time::Instant> {
        self.core
            .expires_at()
            .map(|expires| self.host.epoch + expires)
    }
    pub fn authenticated(&self) -> bool {
        self.core.authenticated(self.host.clock())
    }
    pub fn logout(&mut self) {
        self.core.logout();
    }
    pub async fn list_devices(&self) -> Result<Vec<Value>, Error> {
        self.host.run(self.core.list_devices()).await?
    }
    /// Success requires a confirmed remote acknowledgement; never best-effort.
    pub async fn remove_device(&self, device: &str) -> Result<(), Error> {
        self.host
            .run(self.core.remove_device(device.into()))
            .await?
    }
    /// Fresh account observer identity; no certificate/client ID is persisted or shared with devices.
    pub async fn notification_subscription(
        &self,
        private_key: String,
        csr: String,
    ) -> Result<crate::notifications::Subscription, Error> {
        self.notification_subscription_at(private_key, csr, endpoint(IOT_BASE_URL)?)
            .await
    }
    pub async fn notification_subscription_at(
        &self,
        private_key: String,
        csr: String,
        route: Url,
    ) -> Result<crate::notifications::Subscription, Error> {
        self.host
            .run(self.core.notification_subscription(private_key, csr, route))
            .await?
    }
    pub async fn certificate_otp(&self) -> Result<(String, String), Error> {
        self.host.run(self.core.certificate_otp()).await?
    }
    /// Read what pairing needs. This changes nothing on the appliance or the account, so a failure
    /// here leaves nothing to reconcile.
    pub async fn prepare_pairing(&self, device: NewDevice<'_>) -> Result<PreparedPairing, Error> {
        let route = endpoint(IOT_BASE_URL)?;
        self.host
            .run(self.core.prepare_pairing(device.into(), route))
            .await?
    }
    /// Pair and register without deleting an existing appliance or changing its alias. From the
    /// first request on, the outcome can be unknown: the caller records its intent before this.
    pub async fn finish_pairing(
        &self,
        device: NewDevice<'_>,
        prepared: PreparedPairing,
    ) -> Result<crate::pairing::Material, Error> {
        self.host
            .run(self.core.finish_pairing(device.into(), prepared))
            .await?
    }
    pub async fn add_device(&self, device: NewDevice<'_>) -> Result<Value, Error> {
        self.host.run(self.core.add_device(device.into())).await?
    }
    #[cfg(test)]
    pub(crate) async fn run<T>(&self, task: Task<T>) -> Result<T, Error> {
        self.host.run(task).await
    }
}

/// A captured authenticated account for L6's confirmed deregistration contract.
/// Account replacement does not silently redirect an already admitted removal.
pub struct CloudDeregistration(std::sync::Arc<Client>);
impl CloudDeregistration {
    pub fn new(client: std::sync::Arc<Client>) -> Result<Self, Error> {
        if !client.authenticated() {
            return Err(Error::NotAuthenticated);
        }
        Ok(Self(client))
    }
}
impl crate::devices::Deregistration for CloudDeregistration {
    fn deregister(
        &self,
        registration: crate::devices::Registration,
    ) -> crate::devices::DeregisterFuture {
        let client = self.0.clone();
        Box::pin(async move {
            client
                .remove_device(&registration.device)
                .await
                .map_err(std::io::Error::other)
        })
    }
}

/// Writes a log line of the core's, at the level it chose.
pub fn log(line: &rusthinq_cloud::effects::Log) {
    let device = line.device.as_deref().unwrap_or("");
    let (message, fields) = (&line.message, &line.fields);
    match line.level {
        Level::Debug => tracing::debug!(device, %fields, "{message}"),
        Level::Info => tracing::info!(device, %fields, "{message}"),
        Level::Warn => tracing::warn!(device, %fields, "{message}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pairing::Validate;
    use base64::Engine;
    use rusthinq_cloud::api::{Headers, fetch, inventory_summary};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    fn get(url: Url) -> Request {
        Request {
            step: "test",
            method: Method::Get,
            url,
            headers: Headers::default(),
            body: None,
            timeout: None,
        }
    }
    #[test]
    fn gateway_inputs_require_https_and_no_embedded_secrets() {
        for url in [
            "http://lg.example/",
            "https://u:p@lg.example/",
            "https://lg.example/?token=a",
            "https://lg.example/#f",
            "file:///tmp/x",
        ] {
            assert!(endpoint(url).is_err());
        }
        assert!(endpoint("https://lg.example:46030/v1").is_ok());
        assert!(Client::new("kr").is_err());
        assert!(Client::new("KRR").is_err());
    }
    #[tokio::test]
    async fn request_rejects_cleartext_before_sending_credentials() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let mut client = Client::new("KR").unwrap();
        // Even a mistakenly permissive HTTP client cannot bypass the request guard.
        client.host.http = Http::builder().no_proxy().build().unwrap();
        let mut headers = Headers::default();
        headers
            .insert("authorization", "Bearer private-access")
            .unwrap();
        let request = Request {
            method: Method::Post,
            headers,
            body: Some("refresh_token=private-refresh".into()),
            ..get(url)
        };
        assert_eq!(
            client.host.run(fetch(request)).await.unwrap().unwrap_err(),
            Error::InvalidInput,
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    fn mock_tls() -> &'static (openssl::ssl::SslAcceptor, String) {
        use openssl::{
            pkey::PKey,
            ssl::{SslAcceptor, SslMethod},
            x509::X509,
        };
        use rusthinq_server::certificates::Authority;
        static TLS: std::sync::OnceLock<(SslAcceptor, String)> = std::sync::OnceLock::new();
        TLS.get_or_init(|| {
            let ca = Authority::generate("cloud-fixture-ca.example", 2048).unwrap();
            let identity = ca
                .server_identity("cloud.example", Default::default())
                .unwrap();
            let mut acceptor = SslAcceptor::mozilla_intermediate(SslMethod::tls_server()).unwrap();
            acceptor
                .set_certificate(&X509::from_pem(&identity.certificate_chain_pem).unwrap())
                .unwrap();
            acceptor
                .set_private_key(&PKey::private_key_from_pem(&identity.private_key_pem).unwrap())
                .unwrap();
            (acceptor.build(), ca.certificate_pem().to_owned())
        })
    }

    async fn mock(replies: Vec<(u16, String)>) -> (Client, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url = Url::parse(&format!("https://cloud.example:{}/", address.port())).unwrap();
        let (acceptor, root) = mock_tls();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in replies {
                let (stream, _) = listener.accept().await.unwrap();
                let ssl = openssl::ssl::Ssl::new(acceptor.context()).unwrap();
                let mut stream = tokio_openssl::SslStream::new(ssl, stream).unwrap();
                std::pin::Pin::new(&mut stream).accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                    assert!(request.len() < 32768);
                }
                let headers = String::from_utf8(request.clone()).unwrap();
                let size = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|n| n.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                let mut data = vec![0; size];
                stream.read_exact(&mut data).await.unwrap();
                request.extend_from_slice(&data);
                requests.push(String::from_utf8(request).unwrap());
                // Oversized-response tests intentionally close the client after headers.
                let _ = stream.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await;
                let _ = stream.shutdown().await;
            }
            requests
        });
        let mut client = Client::new("KR").unwrap();
        client.host.http = Http::builder()
            .https_only(true)
            .no_proxy()
            .resolve("cloud.example", address)
            .add_root_certificate(reqwest::Certificate::from_pem(root.as_bytes()).unwrap())
            .timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .unwrap();
        *client.core.gateway_mut() = Some(Gateway {
            web: url.clone(),
            auth: url.clone(),
            api: url,
            thinq1: None,
            rti: None,
        });
        (client, task)
    }
    fn ok(value: Value) -> (u16, String) {
        (200, json!({"resultCode":"0000","result":value}).to_string())
    }
    fn auth_replies() -> Vec<(u16, String)> {
        vec![
            (200, json!({"access_token":"private-access"}).to_string()),
            (
                200,
                json!({"status":1,"account":{"userNo":"user"}}).to_string(),
            ),
            ok(Value::Null),
            ok(json!({"item":[{"homeId":"h/a","currentHomeYn":"Y"}]})),
        ]
    }
    #[tokio::test]
    async fn observer_certificate_uses_isolated_identity_and_never_sends_private_key() {
        let mut replies = auth_replies();
        replies.push(ok(Value::Null));
        replies.push(ok(json!({"certificatePem":"invalid","subscriptions":[]})));
        let (mut client, task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        let account_id = client
            .core
            .account_header("x-client-id")
            .unwrap()
            .to_owned();
        let (key, csr) = crate::notifications::identity().unwrap();
        assert_eq!(
            client
                .notification_subscription_at(
                    key.clone(),
                    csr.clone(),
                    endpoint("https://route.example").unwrap()
                )
                .await
                .unwrap_err(),
            Error::InvalidResponse
        );
        assert_eq!(
            client.core.account_header("x-client-id").unwrap(),
            account_id
        );
        let requests = task.await.unwrap();
        assert!(requests[4].starts_with("POST /service/users/client "));
        assert!(requests[5].starts_with("POST /service/users/client/certificate "));
        let id = |request: &str| {
            request
                .lines()
                .find_map(|line| line.strip_prefix("x-client-id: "))
                .unwrap()
                .to_string()
        };
        assert_ne!(id(&requests[2]), id(&requests[4]));
        assert_eq!(id(&requests[4]), id(&requests[5]));
        assert!(!requests.iter().any(|value| value.contains(&key)));
        let body: Value =
            serde_json::from_str(requests[5].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body["csr"], csr);
        let request = openssl::x509::X509Req::from_pem(csr.as_bytes()).unwrap();
        assert!(
            request
                .verify(&openssl::pkey::PKey::private_key_from_pem(key.as_bytes()).unwrap())
                .unwrap()
        );
    }
    #[tokio::test]
    async fn account_registration_listing_and_confirmed_removal() {
        let mut replies = auth_replies();
        replies.push(ok(json!({"devices":[{"deviceId":"d"}]})));
        replies.push((200, json!({"resultCode":"0125","result":null}).to_string()));
        replies.push((
            200,
            json!({"resultCode":"9999","result":"private-secret"}).to_string(),
        ));
        replies.push(ok(Value::Null));
        replies.push((400, json!({"resultCode":"0101"}).to_string()));
        replies.push((405, String::new()));
        replies.push((400, "not json".into()));
        let (mut client, task) = mock(replies).await;
        assert_eq!(
            client.list_devices().await.unwrap_err(),
            Error::NotAuthenticated
        );
        client.authenticate("refresh&secret").await.unwrap();
        assert_eq!(client.list_devices().await.unwrap()[0]["deviceId"], "d");
        assert_eq!(
            client
                .add_device(NewDevice {
                    id: "d",
                    alias: "Kitchen",
                    model: "model",
                    device_type: "type",
                    platform: "thinq2",
                    ciphertext: None
                })
                .await
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            client.remove_device("d/a").await.unwrap_err(),
            Error::Api("9999".into())
        );
        client.remove_device("d/a").await.unwrap();
        client.remove_device("absent").await.unwrap();
        assert_eq!(
            client.remove_device("d/a").await.unwrap_err(),
            Error::Http(405)
        );
        assert_eq!(
            client.remove_device("d/a").await.unwrap_err(),
            Error::Http(400)
        );
        client.logout();
        assert!(client.core.household().is_none());
        assert_eq!(
            client.list_devices().await.unwrap_err(),
            Error::NotAuthenticated
        );
        let requests = task.await.unwrap();
        assert_eq!(requests.len(), 11);
        for request in &requests {
            let destination = request.lines().next().unwrap();
            assert!(!destination.contains("private-access"));
            assert!(!destination.contains("refresh%26secret"));
            assert!(!destination.contains("refresh_token"));
        }
        assert!(requests[0].contains("refresh_token=refresh%26secret"));
        assert!(requests[1].contains("authorization: Bearer private-access"));
        assert!(requests[2].contains("x-device-type: 601"));
        assert!(requests[4].starts_with("GET /service/homes/h%2Fa "));
        assert!(requests[5].contains("\"initDevice\":false"));
        assert!(requests[6].starts_with("POST /service/homes/h%2Fa/devices/delete "));
        let body: Value =
            serde_json::from_str(requests[6].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body, json!({"homeId":"h/a","item":[{"deviceId":"d/a"}]}));
    }
    #[test]
    fn refusal_body_hides_secrets_and_keeps_the_rest() {
        let raw = json!({
            "resultCode":"0005","message":"why","otp":"private","publicKey":"private",
            "result":{"certificatePem":"private","other":"-----BEGIN private","kept":1}
        });
        let body = refusal_body("add_device", raw.to_string().as_bytes(), Some(&raw)).unwrap();
        assert!(!body.contains("private"), "{body}");
        assert!(body.contains("why") && body.contains("0005") && body.contains("kept"));
        assert_eq!(refusal_body("oauth", b"{}", Some(&json!({}))), None);
        assert_eq!(refusal_body("route", b"-----BEGIN x", None), None);
        assert_eq!(
            refusal_body("route", b"not json", None).unwrap(),
            "not json"
        );
    }
    #[test]
    fn inventory_summary_keeps_named_fields_only() {
        let summary = inventory_summary(&[json!({
            "deviceId":"a","deviceType":221,"combinedProductYn":"Y",
            "alias":"private","ssid":"private","snapshot":{"private":true}
        })]);
        assert_eq!(
            serde_json::from_str::<Value>(&summary).unwrap(),
            json!([{"deviceId":"a","deviceType":221,"combinedProductYn":"Y"}])
        );
    }
    #[tokio::test]
    async fn refusal_0005_keeps_pairing_only_for_a_device_the_home_lists() {
        let refused = || (400, json!({"resultCode":"0005","result":""}).to_string());
        let mut replies = auth_replies();
        replies.extend([
            refused(),
            refused(),
            (200, json!({"resultCode":"9999"}).to_string()),
        ]);
        let (mut client, task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        let device = || NewDevice {
            id: "d",
            alias: "Washer",
            model: "FAKPK21021",
            device_type: "221",
            platform: "thinq2",
            ciphertext: Some("cipher"),
        };
        client
            .host
            .run(
                client
                    .core
                    .register_paired_device(device().into(), true, String::new()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            client
                .host
                .run(
                    client
                        .core
                        .register_paired_device(device().into(), false, String::new())
                )
                .await
                .unwrap()
                .unwrap_err(),
            Error::Api("0005".into())
        );
        assert_eq!(
            client
                .host
                .run(
                    client
                        .core
                        .register_paired_device(device().into(), true, String::new())
                )
                .await
                .unwrap()
                .unwrap_err(),
            Error::Api("9999".into())
        );
        let requests = task.await.unwrap();
        assert!(requests[4].contains("\"initDevice\":false"));
    }
    #[tokio::test]
    async fn thinq1_pairing_keeps_existing_alias_and_registration() {
        let mut replies = auth_replies();
        replies.push(ok(json!({"devices":[{"deviceId":"d","alias":"Kitchen"}]})));
        replies.push(ok(Value::Null));
        let (mut client, task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        let gateway = client.core.gateway_mut().as_mut().unwrap();
        gateway.thinq1 = Some(endpoint("https://thinq1.example/api").unwrap());
        gateway.rti = Some("rti.example:5222".into());
        let device = || NewDevice {
            id: "d",
            alias: "Replacement",
            model: "model",
            device_type: "type",
            platform: "thinq1",
            ciphertext: None,
        };
        let Ok(prepared) = client.prepare_pairing(device()).await else {
            panic!("prepare failed");
        };
        let material = client.finish_pairing(device(), prepared).await.unwrap();
        match material {
            crate::pairing::Material::ThinQ1 {
                http_server,
                rti_server,
            } => {
                assert_eq!(http_server, "https://thinq1.example/");
                assert_eq!(rti_server, "rti.example:5222");
            }
            _ => panic!("wrong platform"),
        }
        let requests = task.await.unwrap();
        assert_eq!(requests.len(), 6);
        assert!(requests[5].contains("\"aliasPrefix\":\"Kitchen\""));
        assert!(!requests.iter().any(|request| request.starts_with("DELETE")));
    }
    #[tokio::test]
    async fn thinq2_pairing_uses_verified_regional_https_and_revalidates_restored_keys() {
        use openssl::{
            asn1::Asn1Time,
            hash::MessageDigest,
            pkey::PKey,
            ssl::{SslAcceptor, SslMethod},
            x509::{X509, X509Req},
        };
        use rusthinq_protocol::lg_compat::TlsPolicy;
        use rusthinq_server::certificates::Authority;
        let ca = Authority::generate("pair-ca.example", 2048).unwrap();
        let identity = ca
            .server_identity("iot.example", TlsPolicy::Baseline)
            .unwrap();
        let ca_pem = ca.certificate_pem().to_owned();
        let client_ca = Authority::generate("client-ca.example", 2048).unwrap();
        let root = X509::from_pem(client_ca.certificate_pem().as_bytes()).unwrap();
        let ca_key = PKey::private_key_from_pem(&client_ca.private_key_pem().unwrap()).unwrap();
        let mut acceptor = SslAcceptor::mozilla_intermediate(SslMethod::tls()).unwrap();
        acceptor
            .set_certificate(&X509::from_pem(&identity.certificate_chain_pem).unwrap())
            .unwrap();
        acceptor
            .set_private_key(&PKey::private_key_from_pem(&identity.private_key_pem).unwrap())
            .unwrap();
        let acceptor = acceptor.build();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("https://iot.example:{}/", address.port());
        let route = Url::parse(&base).unwrap();
        let otp = openssl::rsa::Rsa::generate(2048).unwrap();
        let public = String::from_utf8(otp.public_key_to_pem().unwrap()).unwrap();
        let trusted = ca_pem.clone();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for step in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let ssl = openssl::ssl::Ssl::new(acceptor.context()).unwrap();
                let mut stream = tokio_openssl::SslStream::new(ssl, stream).unwrap();
                std::pin::Pin::new(&mut stream).accept().await.unwrap();
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") {
                    headers.push(stream.read_u8().await.unwrap());
                    assert!(headers.len() < 32768);
                }
                let headers = String::from_utf8(headers).unwrap();
                let n = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|s| s.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                let mut body = vec![0; n];
                stream.read_exact(&mut body).await.unwrap();
                requests.push(headers);
                let response=match step {
                    0=>json!({"resultCode":"0000","result":{"apiServer":base,"mqttServer":"ssl://broker.example:8883"}}),
                    1=>json!({"certificatePem":ca_pem}),
                    _=>{
                        let body:Value=serde_json::from_slice(&body).unwrap();let csr=X509Req::from_pem(body["csr"].as_str().unwrap().as_bytes()).unwrap();let public=csr.public_key().unwrap();assert!(csr.verify(&public).unwrap());
                        let mut plaintext=vec![0;256];let n=otp.private_decrypt(&base64::engine::general_purpose::STANDARD.decode(body["ciphertext"].as_str().unwrap()).unwrap(),&mut plaintext,openssl::rsa::Padding::PKCS1).unwrap();assert_eq!(n,8+3+96);assert_eq!(&plaintext[8..11],b"otp");
                        let mut leaf=X509::builder().unwrap();leaf.set_version(2).unwrap();leaf.set_serial_number(&openssl::bn::BigNum::from_u32(2).unwrap().to_asn1_integer().unwrap()).unwrap();leaf.set_subject_name(csr.subject_name()).unwrap();leaf.set_issuer_name(root.subject_name()).unwrap();leaf.set_pubkey(&public).unwrap();leaf.set_not_before(&Asn1Time::days_from_now(0).unwrap()).unwrap();leaf.set_not_after(&Asn1Time::days_from_now(1).unwrap()).unwrap();leaf.sign(&ca_key,MessageDigest::sha256()).unwrap();
                        json!({"certificatePem":String::from_utf8(leaf.build().to_pem().unwrap()).unwrap(),"publication":{"message":"clip/message/d","provisioning":"clip/provisioning/d"},"subscription":{"message":"lime/devices/d"}})
                    }
                }.to_string();
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            response.len(),
                            response
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
            requests
        });
        let mut client = Client::new("KR").unwrap();
        client.host.http = Http::builder()
            .https_only(true)
            .no_proxy()
            .resolve("iot.example", address)
            .add_root_certificate(reqwest::Certificate::from_pem(trusted.as_bytes()).unwrap())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let prepare = rusthinq_cloud::pairing::prepare_certificate(
            route,
            "KR".into(),
            "d/a".into(),
            "otp".into(),
            public.clone(),
        );
        let Ok(Ok(request)) = client.host.run(prepare).await else {
            panic!("prepare failed");
        };
        let issue = rusthinq_cloud::pairing::issue_certificate("d/a".into(), request);
        let Ok(Ok(paired)) = client.host.run(issue).await else {
            panic!("certificate request failed");
        };
        paired.material.validate().unwrap();
        let restored: crate::pairing::Material =
            serde_json::from_slice(&serde_json::to_vec(&paired.material).unwrap()).unwrap();
        restored.validate().unwrap();
        let requests = server.await.unwrap();
        assert!(requests[0].starts_with("GET /route "));
        assert!(requests[1].starts_with("GET /route/certificate?name=aws-iot "));
        assert!(requests[2].starts_with("POST /device/d%2Fa/certificate "));
        let mut mismatch = paired.material.clone();
        if let crate::pairing::Material::ThinQ2 { private_key, .. } = &mut mismatch {
            *private_key = String::from_utf8(
                PKey::from_rsa(openssl::rsa::Rsa::generate(2048).unwrap())
                    .unwrap()
                    .private_key_to_pem_pkcs8()
                    .unwrap(),
            )
            .unwrap();
        }
        assert!(mismatch.validate().is_err());
        let mut altered = restored;
        if let crate::pairing::Material::ThinQ2 { private_key, .. } = &mut altered {
            *private_key = "invalid".into();
        }
        assert!(altered.validate().is_err());
    }
    #[tokio::test]
    async fn certificate_otp_accepts_the_multi_line_pem_lg_sends() {
        let rsa = openssl::rsa::Rsa::generate(2048).unwrap();
        let pem = String::from_utf8(rsa.public_key_to_pem().unwrap()).unwrap();
        assert!(pem.lines().count() > 2);
        let mut replies = auth_replies();
        replies.push(ok(json!({"otp":"otp","publicKey":pem})));
        replies.push(ok(json!({"otp":"otp\nsplit","publicKey":pem})));
        let (mut client, _task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        let (otp, key) = client.certificate_otp().await.unwrap();
        assert_eq!(otp, "otp");
        assert_eq!(key, pem);
        assert_eq!(
            client.certificate_otp().await.unwrap_err(),
            Error::InvalidResponse
        );
    }
    #[tokio::test]
    async fn refresh_lifetime_stops_expired_requests_before_wire_delivery() {
        let mut replies = auth_replies();
        replies[0] = (
            200,
            json!({"access_token":"private-access","expires_in":"600"}).to_string(),
        );
        let (mut client, task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        assert_eq!(task.await.unwrap().len(), 4);
        assert!(client.authenticated());
        let remaining = client
            .expires_at()
            .unwrap()
            .saturating_duration_since(tokio::time::Instant::now());
        assert!(remaining <= Duration::from_secs(600));
        assert!(remaining > Duration::from_secs(590));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(600)).await;
        assert!(!client.authenticated());
        assert_eq!(
            client.remove_device("d").await.unwrap_err(),
            Error::NotAuthenticated
        );
        assert_eq!(
            client.certificate_otp().await.unwrap_err(),
            Error::NotAuthenticated
        );
    }
    #[tokio::test]
    async fn invalid_refresh_lifetime_does_not_register_a_client() {
        let (mut client, task) = mock(vec![(
            200,
            json!({"access_token":"private-access","expires_in":"0"}).to_string(),
        )])
        .await;
        assert_eq!(
            client.authenticate("refresh").await.unwrap_err(),
            Error::InvalidResponse
        );
        assert!(!client.authenticated());
        assert_eq!(task.await.unwrap().len(), 1);
    }
    #[tokio::test]
    async fn failed_auth_does_not_replace_existing_account_or_retry_mutations() {
        let mut replies = auth_replies();
        replies.extend(auth_replies().into_iter().take(2));
        replies.push((503, "private-secret".into()));
        let (mut client, task) = mock(replies).await;
        client.authenticate("first").await.unwrap();
        assert_eq!(
            client.authenticate("second").await.unwrap_err(),
            Error::Http(503)
        );
        assert_eq!(client.core.household(), Some("h/a"));
        assert_eq!(task.await.unwrap().len(), 7);
    }
    #[tokio::test]
    async fn body_limits_redirects_and_invalid_json_fail_closed() {
        let (client, task) = mock(vec![
            (200, "x".repeat(LIMIT + 1)),
            (302, "private-secret".into()),
            (200, "not json".into()),
        ])
        .await;
        let mut core = client.core.clone();
        let url = core.gateway_mut().as_ref().unwrap().api.clone();
        let fetched = |url: &Url| client.host.run(fetch(get(url.clone())));
        assert_eq!(
            fetched(&url).await.unwrap().unwrap_err(),
            Error::ResponseExceeded
        );
        assert_eq!(fetched(&url).await.unwrap().unwrap_err(), Error::Http(302));
        assert_eq!(
            fetched(&url).await.unwrap().unwrap_err(),
            Error::InvalidResponse
        );
        assert_eq!(task.await.unwrap().len(), 3);
    }
    #[tokio::test]
    async fn deregistration_adapter_requires_authentication_and_remote_confirmation() {
        use crate::devices::{Deregistration, Registration};
        assert!(matches!(
            CloudDeregistration::new(std::sync::Arc::new(Client::new("KR").unwrap())),
            Err(Error::NotAuthenticated)
        ));
        let mut replies = auth_replies();
        replies.push((200, json!({"resultCode":"9999","result":null}).to_string()));
        replies.push(ok(Value::Null));
        let (mut client, task) = mock(replies).await;
        client.authenticate("refresh").await.unwrap();
        let adapter = CloudDeregistration::new(std::sync::Arc::new(client)).unwrap();
        let registration = Registration {
            device: "d".into(),
            incarnation: 1,
            generation: 1,
        };
        assert!(adapter.deregister(registration.clone()).await.is_err());
        adapter.deregister(registration).await.unwrap();
        assert_eq!(task.await.unwrap().len(), 6);
    }
    #[tokio::test]
    async fn gateway_discovery_retries_reads_and_caches_valid_routes() {
        let routes = json!({"uris":{"empFrontBaseUri2":"https://login.example/base/","empOauthBaseUri":"https://auth.example"},"thinq2Uri":"https://api.example"});
        let (mut client, task) = mock(vec![(503, "temporary".into()), ok(routes)]).await;
        let api = client.core.gateway_mut().as_ref().unwrap().api.clone();
        client.core.set_gateway_url(api);
        *client.core.gateway_mut() = None;
        let first = client.sign_in_url().await.unwrap();
        assert!(first.starts_with("https://login.example/base/signin?"));
        assert_eq!(client.sign_in_url().await.unwrap(), first);
        assert_eq!(task.await.unwrap().len(), 2);
    }
    #[tokio::test]
    async fn authorization_code_exchange_and_login_url() {
        for country in ["KR", "US", "DE"] {
            let (mut client, task) = mock(vec![(
                200,
                json!({"access_token":"access","refresh_token":"refresh","expires_in":"60"})
                    .to_string(),
            )])
            .await;
            client.core.set_country(country).unwrap();
            let login = Url::parse(&client.sign_in_url().await.unwrap()).unwrap();
            assert_eq!(login.path(), "/signin");
            let query: std::collections::BTreeMap<_, _> = login.query_pairs().collect();
            assert_eq!(query["country"], country);
            // rethink uses the same registered redirect even for non-Korean accounts.
            assert_eq!(
                query["callback_url"],
                "https://kr.m.lgaccount.com/login/iabClose"
            );
            assert_eq!(query["redirect_url"], query["callback_url"]);
            assert_eq!(
                client
                    .exchange_code("code&value", 1000)
                    .await
                    .unwrap()
                    .valid_until_ms,
                61000
            );
            let requests = task.await.unwrap();
            assert!(requests[0].contains("code=code%26value"));
            assert!(
                requests[0]
                    .contains("redirect_uri=https%3A%2F%2Fkr.m.lgaccount.com%2Flogin%2FiabClose")
            );
            assert!(requests[0].contains("x-lge-oauth-signature:"));
        }
    }
}
