//! The LG HTTP/OAuth API as flows over [`crate::effects`]: gateway discovery, sign-in, token
//! exchange and refresh, the device list, removal, the certificate OTP, pairing and the account
//! observer's subscription. No mutation retries, credential logs or redirect forwarding.
//!
//! LG app identity and routing constants match anszom/rethink at
//! 0e570698713b038ea0a25da3cc36fd97aea84813 (bridge/thinqApi.ts and bridge/oauth2.ts).
//! https://github.com/anszom/rethink/tree/0e570698713b038ea0a25da3cc36fd97aea84813/bridge
//!
//! The Korean callback is the shared OAuth redirect for every country, not the account's
//! regional API. Keep it identical for sign-in and code exchange. Regional web/auth/API
//! endpoints come from gateway discovery using country headers. These values identify the
//! emulated LG app; they are not user credentials.
use crate::{
    effects::{Io, Level, Task},
    pairing::{self, CertificateRequest, Check, Material},
};
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use std::{fmt, time::Duration};
use url::Url;

pub const GATEWAY: &str = "https://route.lgthinq.com:46030/v1/service/application/gateway-uri";
pub const CALLBACK: &str = "https://kr.m.lgaccount.com/login/iabClose";
pub const IOT_BASE_URL: &str = "https://common.lgthinq.com";
pub const APP_KEY: &str = "LGAO221A02";
pub const SERVICE_CODE: &str = "SVC202";
const OAUTH_SIGNING_KEY: &[u8] = b"c053c2a6ddeb7ad97cb0eed0dcb31cf8";
const APP_HEADERS: &[(&str, &str)] = &[
    ("accept", "application/json"),
    ("x-thinq-app-ver", "4.1.5000"),
    ("x-thinq-app-type", "NUTS"),
    ("x-thinq-app-level", "PRD"),
    ("x-thinq-app-os", "ANDROID"),
    ("x-service-code", SERVICE_CODE),
    ("x-service-phase", "OP"),
    ("x-origin", "app-web-ANDROID"),
    ("x-thinq-app-logintype", "LGE"),
    ("x-api-key", "VGhpblEyLjAgU0VSVklDRQ=="),
];
/// The largest request or response body.
pub const LIMIT: usize = 1_048_576;
/// The longest an LG request may take; a request may ask for less.
pub const TIMEOUT: Duration = Duration::from_secs(15);
/// The longest reaching LG's server may take, within [`TIMEOUT`].
pub const CONNECT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidInput,
    Network,
    Http(u16),
    ResponseExceeded,
    InvalidResponse,
    Api(String),
    NotAuthenticated,
    Crypto,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LG API error: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}
/// Header names are lowercase. `x-emp-token` and `authorization` carry credentials: a host
/// marks them sensitive and never logs them.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Headers(Vec<(String, String)>);
impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|(name, _)| name))
            .finish()
    }
}
impl Headers {
    /// Visible ASCII, spaces and tabs only, as an HTTP header value must be. Replaces.
    pub fn insert(&mut self, name: &str, value: &str) -> Result<(), Error> {
        if !value
            .bytes()
            .all(|b| b == b'\t' || (0x20..0x7f).contains(&b))
        {
            return Err(Error::InvalidInput);
        }
        self.0.retain(|(n, _)| n != name);
        self.0.push((name.into(), value.into()));
        Ok(())
    }
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(n, v)| (n.as_str(), v.as_str()))
    }
}
#[derive(Clone, Debug)]
pub struct Request {
    /// A fixed name for logs: the URL carries home and device IDs.
    pub step: &'static str,
    pub method: Method,
    pub url: Url,
    pub headers: Headers,
    pub body: Option<String>,
    /// A deadline shorter than [`TIMEOUT`], for this request. The effect a host gets always
    /// has one.
    pub timeout: Option<Duration>,
}
/// A response as read. A failed status wins over a failure reading its body: the host answers
/// with what it read.
#[derive(Clone, Debug)]
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Clone)]
pub struct Token {
    access: String,
    refresh: String,
    pub valid_until_ms: u64,
}
impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Token")
            .field("credentials", &"<redacted>")
            .field("valid_until_ms", &self.valid_until_ms)
            .finish()
    }
}
impl Token {
    pub fn access_token(&self) -> &str {
        &self.access
    }
    pub fn refresh_token(&self) -> &str {
        &self.refresh
    }
}

pub fn text(value: &str, max: usize) -> Result<(), Error> {
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        Err(Error::InvalidInput)
    } else {
        Ok(())
    }
}
/// A home ID that can be one URL path segment.
fn home_id(value: &str) -> bool {
    text(value, 256).is_ok() && !matches!(value, "." | "..")
}
/// The home IDs of LG's list, `first` leading, and how many homes had to be left out: those
/// with an unusable ID and those past [`MAX_HOMES`]. A repeated home is not left out.
fn home_ids(items: &[Value], first: Option<&str>) -> (Vec<String>, usize) {
    let mut homes: Vec<String> = first.map(str::to_owned).into_iter().collect();
    let mut left_out = 0;
    for item in items {
        match item["homeId"].as_str().filter(|id| home_id(id)) {
            Some(id) if homes.iter().any(|known| known == id) => {}
            Some(id) if homes.len() < MAX_HOMES => homes.push(id.to_owned()),
            _ => left_out += 1,
        }
    }
    (homes, left_out)
}
pub fn endpoint(value: &str) -> Result<Url, Error> {
    if value.len() > 4096 {
        return Err(Error::InvalidResponse);
    }
    let url = Url::parse(value).map_err(|_| Error::InvalidResponse)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::InvalidResponse);
    }
    Ok(url)
}
pub fn append(base: &Url, path: &str) -> Result<Url, Error> {
    Url::parse(&format!(
        "{}/{}",
        base.as_str().trim_end_matches('/'),
        path.trim_start_matches('/')
    ))
    .map_err(|_| Error::InvalidInput)
}
/// A refusal code LG may send: not `0000`, short and alphanumeric.
pub fn result_code(code: &str) -> bool {
    code != "0000" && code.len() <= 32 && code.bytes().all(|b| b.is_ascii_alphanumeric())
}
/// What the account listed when pairing started, for reading a refusal. Named fields only:
/// entries also carry the alias, SSID, MAC addresses and appliance state.
pub fn inventory_summary(devices: &[Value]) -> String {
    const FIELDS: [&str; 11] = [
        "deviceId",
        "deviceType",
        "modelName",
        "platformType",
        "online",
        "deviceState",
        "combinedProductYn",
        "iotGroupDeviceYn",
        "subDeviceCount",
        "registrationFailCode",
        "regDtUtc",
    ];
    let entries = devices.iter().take(32).map(|entry| {
        FIELDS
            .iter()
            .filter_map(|field| Some((field.to_string(), entry.get(field)?.clone())))
            .collect::<serde_json::Map<_, _>>()
    });
    Value::from_iter(entries.map(Value::Object)).to_string()
}
/// A refusal's body with anything secret-shaped hidden. OAuth is left out whole, and text that
/// is not JSON is only kept when it holds no PEM block.
pub fn refusal_body(step: &str, bytes: &[u8], raw: Option<&Value>) -> Option<String> {
    const LIMIT: usize = 1024;
    if step == "oauth" {
        return None;
    }
    let text = match raw {
        Some(raw) => {
            let mut value = raw.clone();
            redact(&mut value);
            value.to_string()
        }
        None => {
            let text = String::from_utf8_lossy(bytes);
            if text.contains("BEGIN ") {
                return None;
            }
            text.into_owned()
        }
    };
    Some(text.chars().take(LIMIT).collect())
}
fn redact(value: &mut Value) {
    const SECRET: [&str; 8] = [
        "token", "secret", "password", "otp", "key", "cert", "csr", "cipher",
    ];
    match value {
        Value::Object(map) => {
            for (name, field) in map {
                let name = name.to_ascii_lowercase();
                if SECRET.iter().any(|secret| name.contains(secret)) {
                    *field = json!("<redacted>");
                } else {
                    redact(field);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact),
        Value::String(text) if text.contains("BEGIN ") => *text = "<redacted>".into(),
        _ => {}
    }
}
/// `x-lge-oauth-signature`: HMAC-SHA1 with the app's signing key, base64.
pub fn signature(path: &str, body: Option<&str>, date: &str) -> Result<String, Error> {
    let mut mac =
        Hmac::<sha1::Sha1>::new_from_slice(OAUTH_SIGNING_KEY).map_err(|_| Error::Crypto)?;
    let signed = match body {
        Some(body) => format!("{path}?{body}\n{date}"),
        None => format!("{path}\n{date}"),
    };
    mac.update(signed.as_bytes());
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}
/// RFC 7231 date with `+0000` for `GMT`, as LG's OAuth expects.
pub fn oauth_date(unix_ms: u64) -> String {
    let time = std::time::UNIX_EPOCH + Duration::from_millis(unix_ms);
    httpdate::fmt_http_date(time).replace("GMT", "+0000")
}
fn parse_token(raw: &Value, now_ms: u64) -> Result<Token, Error> {
    let access = raw["access_token"].as_str().ok_or(Error::InvalidResponse)?;
    let refresh = raw["refresh_token"]
        .as_str()
        .ok_or(Error::InvalidResponse)?;
    text(access, 8192).map_err(|_| Error::InvalidResponse)?;
    text(refresh, 8192).map_err(|_| Error::InvalidResponse)?;
    let seconds = raw["expires_in"]
        .as_u64()
        .or_else(|| raw["expires_in"].as_str()?.parse().ok())
        .filter(|s| *s > 0)
        .ok_or(Error::InvalidResponse)?;
    let valid_until_ms = seconds
        .checked_mul(1000)
        .and_then(|s| now_ms.checked_add(s))
        .ok_or(Error::InvalidResponse)?;
    Ok(Token {
        access: access.into(),
        refresh: refresh.into(),
        valid_until_ms,
    })
}

/// What a pair line reports, so one line is enough to read a failure.
#[derive(Clone, Copy)]
struct PairLog<'a> {
    device: &'a str,
    model: &'a str,
    device_type: &'a str,
    platform: &'a str,
    listed: Option<bool>,
    inventory: Option<&'a str>,
}
impl<'a> PairLog<'a> {
    fn new(device: &'a NewDevice) -> Self {
        Self {
            device: &device.id,
            model: &device.model,
            device_type: &device.device_type,
            platform: &device.platform,
            listed: None,
            inventory: None,
        }
    }
    fn with_account(self, listed: bool, inventory: &'a str) -> Self {
        Self {
            listed: Some(listed),
            inventory: Some(inventory),
            ..self
        }
    }
    /// Passes `result` through, logging a failure first. `certificate_replaced`: the
    /// appliance's own certificate no longer works.
    async fn check<T>(
        self,
        io: &Io,
        step: &'static str,
        certificate_replaced: bool,
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        if let Err(error) = &result {
            let fields = json!({
                "step": step,
                "error": format!("{error:?}"),
                "certificate_replaced": certificate_replaced,
                "listed": self.listed,
                "model": self.model,
                "device_type": self.device_type,
                "platform": self.platform,
                "inventory": self.inventory,
            });
            io.log(Level::Warn, Some(self.device), "LG pairing stopped", fields)
                .await;
        }
        result
    }
}

#[derive(Clone)]
pub struct Gateway {
    pub web: Url,
    pub auth: Url,
    pub api: Url,
    pub thinq1: Option<Url>,
    pub rti: Option<String>,
}
#[derive(Clone)]
struct Account {
    headers: Headers,
    /// On the host's clock.
    expires: Duration,
}
/// An appliance to register with the account.
#[derive(Clone, Debug)]
pub struct NewDevice {
    pub id: String,
    pub alias: String,
    pub model: String,
    pub device_type: String,
    pub platform: String,
    pub ciphertext: Option<String>,
}
/// The result of [`Client::prepare_pairing`], for [`Client::finish_pairing`].
pub struct PreparedPairing {
    alias: String,
    listed: bool,
    /// The home the device is registered in, else the current home: where it is added.
    home: String,
    inventory: String,
    step: PreparedStep,
}
enum PreparedStep {
    ThinQ2(CertificateRequest),
    ThinQ1(Material),
}
/// The account observer's subscription: a fresh client ID and certificate, never shared with
/// appliances or persisted.
pub struct Subscription {
    pub client_id: String,
    pub filters: Vec<String>,
    pub material: Material,
}
impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NotificationSubscription(<redacted>)")
    }
}

/// One account's API state. Cheap to clone: a flow runs on its own copy, and a flow that
/// changes the account returns the new state with its result.
#[derive(Clone)]
pub struct Client {
    country: String,
    headers: Headers,
    gateway_url: Url,
    gateway: Option<Gateway>,
    account: Option<Account>,
    // Routing metadata is separate from authentication headers: URL construction
    // must never receive the account's credential-bearing state.
    household_id: Option<String>,
    /// Every home of the account, the current one first. An account can keep its appliances
    /// in several homes; the ThinQ app's current home is only the one it shows.
    households: Vec<String>,
}
/// At most this many homes are read for one account.
pub const MAX_HOMES: usize = 64;
/// A request whose answer is LG's JSON. LG reports some typed refusals, such as `0101`, with
/// HTTP 400.
async fn api_request(io: &Io, request: Request) -> Result<Value, Error> {
    let response = io.send(request).await?;
    let raw = serde_json::from_slice::<Value>(&response.body);
    match (response.status, raw) {
        (200..=299, raw) => raw.map_err(|_| Error::InvalidResponse),
        (400, Ok(raw)) if raw["resultCode"].as_str().is_some_and(result_code) => Ok(raw),
        (status, _) => Err(Error::Http(status)),
    }
}
/// A request that needs a 2xx and JSON.
pub(crate) async fn request(io: &Io, request: Request) -> Result<Value, Error> {
    let response = io.send(request).await?;
    if !(200..300).contains(&response.status) {
        return Err(Error::Http(response.status));
    }
    serde_json::from_slice(&response.body).map_err(|_| Error::InvalidResponse)
}
/// One request that needs a 2xx and JSON, outside any account.
pub fn fetch(request: Request) -> Task<Result<Value, Error>> {
    Task::new(move |io| async move { self::request(&io, request).await })
}
/// The ThinQ2 API: a fresh message ID; reads are tried three times, mutations once.
async fn api(
    io: &Io,
    step: &'static str,
    url: Url,
    method: Method,
    mut headers: Headers,
    body: Option<Value>,
) -> Result<Value, Error> {
    headers.insert("x-message-id", &io.nonce().await?)?;
    headers.insert("content-type", "application/json")?;
    let body = body.map(|v| v.to_string());
    if body.as_ref().is_some_and(|body| body.len() > LIMIT) {
        return Err(Error::InvalidInput);
    }
    let attempts = if method == Method::Get { 3 } else { 1 };
    let mut attempt = 0;
    let raw = loop {
        attempt += 1;
        let request = Request {
            step,
            method,
            url: url.clone(),
            headers: headers.clone(),
            body: body.clone(),
            timeout: None,
        };
        match api_request(io, request).await {
            Ok(raw) => break raw,
            Err(error)
                if attempt < attempts
                    && matches!(
                        error,
                        Error::Network | Error::InvalidResponse | Error::Http(502..=504)
                    ) =>
            {
                io.sleep(Duration::from_millis(100 * attempt)).await;
            }
            Err(error) => return Err(error),
        }
    };
    let code = raw["resultCode"].as_str().ok_or(Error::InvalidResponse)?;
    if code != "0000" {
        if !result_code(code) {
            return Err(Error::InvalidResponse);
        }
        return Err(Error::Api(code.into()));
    }
    raw.get("result").cloned().ok_or(Error::InvalidResponse)
}
/// The account observer's key and certificate request (RSA 2048, `CN=AWS IoT Certificate,
/// O=Amazon`), for [`Client::notification_subscription`]: `(private key PEM, request PEM)`.
pub fn observer_identity() -> Task<Result<(String, String), Error>> {
    Task::new(|io| async move {
        let pair = io
            .generate(
                crate::effects::KeyKind::Rsa2048,
                &[("CN", "AWS IoT Certificate"), ("O", "Amazon")],
            )
            .await?;
        Ok((pair.private, pair.csr))
    })
}
impl Client {
    /// `client_id` is 64 random hex digits, the app installation's identity.
    pub fn new(country: &str, client_id: &str) -> Result<Self, Error> {
        if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err(Error::InvalidInput);
        }
        let mut headers = Headers::default();
        for &(key, value) in APP_HEADERS {
            headers.insert(key, value)?;
        }
        headers.insert("x-country-code", country)?;
        headers.insert("x-language-code", &format!("en-{country}"))?;
        headers.insert("x-client-id", client_id)?;
        Ok(Self {
            country: country.into(),
            headers,
            gateway_url: endpoint(GATEWAY)?,
            gateway: None,
            account: None,
            household_id: None,
            households: Vec::new(),
        })
    }
    /// Test seam: an LG-compatible gateway.
    pub fn with_gateway(mut self, gateway: &str) -> Result<Self, Error> {
        self.gateway_url = endpoint(gateway)?;
        Ok(self)
    }
    pub fn country(&self) -> &str {
        &self.country
    }
    #[doc(hidden)]
    pub fn gateway_mut(&mut self) -> &mut Option<Gateway> {
        &mut self.gateway
    }
    #[doc(hidden)]
    pub fn household(&self) -> Option<&str> {
        self.household_id.as_deref()
    }
    /// Every home read at sign-in, the current one first.
    #[doc(hidden)]
    pub fn households(&self) -> &[String] {
        &self.households
    }
    #[doc(hidden)]
    pub fn account_header(&self, name: &str) -> Option<&str> {
        self.account.as_ref()?.headers.get(name)
    }
    #[doc(hidden)]
    pub fn set_gateway_url(&mut self, url: Url) {
        self.gateway_url = url;
    }
    #[doc(hidden)]
    pub fn set_country(&mut self, country: &str) -> Result<(), Error> {
        self.country = country.into();
        self.headers.insert("x-country-code", country)
    }
    pub fn account_identity(&self) -> Option<&str> {
        self.account.as_ref()?.headers.get("x-user-no")
    }
    /// On the host's clock.
    pub fn expires_at(&self) -> Option<Duration> {
        self.account.as_ref().map(|account| account.expires)
    }
    pub fn authenticated(&self, now: Duration) -> bool {
        self.expires_at().is_some_and(|expires| now < expires)
    }
    pub fn logout(&mut self) {
        self.account = None;
        self.household_id = None;
        self.households.clear();
    }
    async fn gateway(&mut self, io: &Io) -> Result<Gateway, Error> {
        if let Some(gateway) = &self.gateway {
            return Ok(gateway.clone());
        }
        let raw = api(
            io,
            "gateway",
            self.gateway_url.clone(),
            Method::Get,
            self.headers.clone(),
            None,
        )
        .await?;
        let gateway = Gateway {
            web: endpoint(
                raw.pointer("/uris/empFrontBaseUri2")
                    .and_then(Value::as_str)
                    .ok_or(Error::InvalidResponse)?,
            )?,
            auth: endpoint(
                raw.pointer("/uris/empOauthBaseUri")
                    .and_then(Value::as_str)
                    .ok_or(Error::InvalidResponse)?,
            )?,
            api: endpoint(raw["thinq2Uri"].as_str().ok_or(Error::InvalidResponse)?)?,
            thinq1: raw
                .get("thinq1Uri")
                .map(|value| endpoint(value.as_str().ok_or(Error::InvalidResponse)?))
                .transpose()?,
            rti: raw
                .get("rtiUri")
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .ok_or(Error::InvalidResponse)
                })
                .transpose()?,
        };
        self.gateway = Some(gateway.clone());
        Ok(gateway)
    }
    /// Runs `flow` on a copy of this client and returns the copy with the result: the gateway is
    /// kept once discovered, the account only when the whole flow succeeded.
    fn mutate<T, F, Fut>(&self, flow: F) -> Task<(Client, Result<T, Error>)>
    where
        F: FnOnce(Client, Io) -> Fut + Send + 'static,
        Fut: Future<Output = (Client, Result<T, Error>)> + Send + 'static,
    {
        let client = self.clone();
        Task::new(move |io| flow(client, io))
    }
    fn read<T, F, Fut>(&self, flow: F) -> Task<Result<T, Error>>
    where
        F: FnOnce(Client, Io) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, Error>> + Send + 'static,
    {
        let client = self.clone();
        Task::new(move |io| flow(client, io))
    }
    pub fn sign_in_url(&self) -> Task<(Client, Result<String, Error>)> {
        self.mutate(|mut client, io| async move {
            let result = async {
                let mut url = append(&client.gateway(&io).await?.web, "signin")?;
                url.query_pairs_mut().extend_pairs([
                    ("callback_url", CALLBACK),
                    ("redirect_url", CALLBACK),
                    ("client_id", APP_KEY),
                    ("country", &client.country),
                    ("language", "en"),
                    ("svc_integrated", "Y"),
                    ("state", "signin"),
                    ("svc_code", SERVICE_CODE),
                ]);
                Ok(url.into())
            }
            .await;
            (client, result)
        })
    }
    async fn oauth(
        io: &Io,
        url: Url,
        body: Option<String>,
        extra: &[(&'static str, String)],
    ) -> Result<Value, Error> {
        let (_, unix_ms) = io.now().await?;
        let date = oauth_date(unix_ms);
        let mut headers = Headers::default();
        for (key, value) in [
            ("accept", "application/json"),
            ("x-lge-appkey", APP_KEY),
            ("x-lge-app-os", "ANDROID"),
            ("x-application-key", APP_KEY),
            ("lgemp-x-app-key", APP_KEY),
            (
                "content-type",
                "application/x-www-form-urlencoded;charset=UTF-8",
            ),
        ] {
            headers.insert(key, value)?;
        }
        headers.insert("x-lge-oauth-date", &date)?;
        headers.insert(
            "x-lge-oauth-signature",
            &signature(url.path(), body.as_deref(), &date)?,
        )?;
        for (key, value) in extra {
            headers.insert(key, value)?;
        }
        if body.as_ref().is_some_and(|body| body.len() > LIMIT) {
            return Err(Error::InvalidInput);
        }
        let method = if body.is_some() {
            Method::Post
        } else {
            Method::Get
        };
        let request = Request {
            step: "oauth",
            method,
            url,
            headers,
            body,
            timeout: None,
        };
        self::request(io, request).await
    }
    /// `now_ms` is the wall clock the token's lifetime starts at.
    pub fn exchange_code(&self, code: String, now_ms: u64) -> Task<(Client, Result<Token, Error>)> {
        self.mutate(move |mut client, io| async move {
            let result = async {
                text(&code, 8192)?;
                let auth = client.gateway(&io).await?.auth;
                let sso_id = io.nonce().await?;
                let body = url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs([
                        ("code", code.as_str()),
                        ("grant_type", "authorization_code"),
                        ("redirect_uri", CALLBACK),
                        ("sso_id", &sso_id),
                    ])
                    .finish();
                let raw = Self::oauth(
                    &io,
                    append(&auth, "oauth/1.0/oauth2/token")?,
                    Some(body),
                    &[],
                )
                .await?;
                parse_token(&raw, now_ms)
            }
            .await;
            (client, result)
        })
    }
    /// Stage a new account and publish it atomically only after all required calls succeed.
    pub fn authenticate(&self, refresh: String) -> Task<(Client, Result<(), Error>)> {
        self.mutate(move |mut client, io| async move {
            let result = client.authenticate_with(&io, &refresh).await;
            (client, result)
        })
    }
    async fn authenticate_with(&mut self, io: &Io, refresh: &str) -> Result<(), Error> {
        text(refresh, 8192)?;
        let gateway = self.gateway(io).await?;
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs([("grant_type", "refresh_token"), ("refresh_token", refresh)])
            .finish();
        let raw = Self::oauth(
            io,
            append(&gateway.auth, "oauth/1.0/oauth2/token")?,
            Some(body),
            &[],
        )
        .await?;
        let access = raw["access_token"].as_str().ok_or(Error::InvalidResponse)?;
        text(access, 8192).map_err(|_| Error::InvalidResponse)?;
        let seconds = match raw.get("expires_in") {
            None => 3600,
            Some(value) => value
                .as_u64()
                .or_else(|| value.as_str()?.parse().ok())
                .filter(|seconds| *seconds > 0)
                .ok_or(Error::InvalidResponse)?,
        };
        let (now, _) = io.now().await?;
        let expires = now
            .checked_add(Duration::from_secs(seconds))
            .ok_or(Error::InvalidResponse)?;
        let profile = Self::oauth(
            io,
            append(&gateway.auth, "users/profile")?,
            None,
            &[
                ("authorization", format!("Bearer {access}")),
                ("x-device-type", "M01".into()),
                ("x-device-platform", "ADR".into()),
            ],
        )
        .await?;
        if profile["status"].as_i64() != Some(1) {
            return Err(Error::InvalidResponse);
        }
        let user = profile
            .pointer("/account/userNo")
            .and_then(Value::as_str)
            .ok_or(Error::InvalidResponse)?;
        text(user, 256).map_err(|_| Error::InvalidResponse)?;
        let mut headers = self.headers.clone();
        headers.insert("x-user-no", user)?;
        headers.insert("x-emp-token", access)?;
        let mut registration = headers.clone();
        registration.insert("x-device-type", "601")?;
        api(
            io,
            "register_client",
            append(&gateway.api, "service/users/client")?,
            Method::Post,
            registration,
            None,
        )
        .await?;
        let homes = api(
            io,
            "list_homes",
            append(&gateway.api, "service/homes")?,
            Method::Get,
            headers.clone(),
            None,
        )
        .await?;
        let items = homes["item"].as_array().ok_or(Error::InvalidResponse)?;
        let home = items
            .iter()
            .find(|home| home["currentHomeYn"] == "Y")
            .and_then(|home| home["homeId"].as_str())
            .ok_or(Error::InvalidResponse)?;
        if !home_id(home) {
            return Err(Error::InvalidResponse);
        }
        // The current home routes additions; the others are read too, so an appliance kept in
        // another home is still found. An unreadable other home is left out rather than failing
        // the sign-in; `list_devices_afresh` refuses such a list instead.
        let (households, left_out) = home_ids(items, Some(home));
        if left_out > 0 {
            let message = "LG homes left out; their appliances are not listed";
            let fields = json!({ "homes": left_out });
            io.log(Level::Warn, None, message, fields).await;
        }
        let (now, _) = io.now().await?;
        if now >= expires {
            return Err(Error::InvalidResponse);
        }
        self.account = Some(Account { headers, expires });
        self.household_id = Some(home.into());
        self.households = households;
        Ok(())
    }
    async fn home_url(&self, io: &Io, household_id: &str) -> Result<Url, Error> {
        let (now, _) = io.now().await?;
        if !self.authenticated(now) {
            return Err(Error::NotAuthenticated);
        }
        let mut url = append(
            &self.gateway.as_ref().ok_or(Error::NotAuthenticated)?.api,
            "service/homes",
        )?;
        url.path_segments_mut()
            .map_err(|_| Error::InvalidInput)?
            .push(household_id);
        Ok(url)
    }
    fn current_home(&self) -> Result<&str, Error> {
        self.household_id.as_deref().ok_or(Error::NotAuthenticated)
    }
    /// The home `device` is registered in, else the current home. With one home there is
    /// nothing to look up.
    async fn device_home(&self, io: &Io, device: &str) -> Result<String, Error> {
        let current = self.current_home()?.to_owned();
        if self.households.len() <= 1 {
            return Ok(current);
        }
        let devices = self.devices(io).await?;
        Ok(devices
            .iter()
            .find(|entry| entry["deviceId"] == device)
            .and_then(|entry| entry["homeId"].as_str())
            .filter(|home| self.households.iter().any(|known| known == home))
            .map_or(current, str::to_owned))
    }
    fn account_headers(&self) -> Result<Headers, Error> {
        Ok(self
            .account
            .as_ref()
            .ok_or(Error::NotAuthenticated)?
            .headers
            .clone())
    }
    /// The appliances of every home, the current home's first. With several homes each entry
    /// carries the `homeId` it was listed under, and an appliance listed twice is kept once.
    async fn devices(&self, io: &Io) -> Result<Vec<Value>, Error> {
        let current = self.current_home()?;
        let homes: Vec<&str> = if self.households.is_empty() {
            vec![current]
        } else {
            self.households.iter().map(String::as_str).collect()
        };
        let tag = homes.len() > 1;
        let mut all: Vec<Value> = Vec::new();
        for home in homes {
            let raw = api(
                io,
                "list_devices",
                self.home_url(io, home).await?,
                Method::Get,
                self.account_headers()?,
                None,
            )
            .await?;
            let devices = raw["devices"]
                .as_array()
                .filter(|devices| devices.len() <= 4096)
                .ok_or(Error::InvalidResponse)?;
            for device in devices {
                if tag
                    && all
                        .iter()
                        .any(|known| known["deviceId"] == device["deviceId"])
                {
                    continue;
                }
                let mut device = device.clone();
                if tag && let Some(entry) = device.as_object_mut() {
                    entry.insert("homeId".into(), json!(home));
                }
                all.push(device);
            }
            if all.len() > 4096 {
                return Err(Error::InvalidResponse);
            }
        }
        Ok(all)
    }
    pub fn list_devices(&self) -> Task<Result<Vec<Value>, Error>> {
        self.read(|client, io| async move { client.devices(&io).await })
    }
    /// [`Client::list_devices`] over the homes the account has now, not those read at sign-in.
    /// A home that cannot be read fails the list, so an appliance absent from it has left the
    /// account.
    pub fn list_devices_afresh(&self) -> Task<Result<Vec<Value>, Error>> {
        self.read(|mut client, io| async move {
            let (now, _) = io.now().await?;
            if !client.authenticated(now) {
                return Err(Error::NotAuthenticated);
            }
            let gateway = client.gateway.as_ref().ok_or(Error::NotAuthenticated)?;
            let homes = api(
                &io,
                "list_homes",
                append(&gateway.api, "service/homes")?,
                Method::Get,
                client.account_headers()?,
                None,
            )
            .await?;
            let items = homes["item"].as_array().ok_or(Error::InvalidResponse)?;
            let (households, left_out) = home_ids(items, None);
            if households.is_empty() || left_out > 0 {
                return Err(Error::InvalidResponse);
            }
            client.households = households;
            client.devices(&io).await
        })
    }
    /// Success requires a confirmed remote acknowledgement; never best-effort.
    pub fn remove_device(&self, device: String) -> Task<Result<(), Error>> {
        self.read(move |client, io| async move {
            text(&device, 256)?;
            let home = client.device_home(&io, &device).await?;
            let mut url = client.home_url(&io, &home).await?;
            url.path_segments_mut()
                .map_err(|_| Error::InvalidInput)?
                .push("devices")
                .push("delete");
            match api(
                &io,
                "remove_device",
                url,
                Method::Post,
                client.account_headers()?,
                Some(json!({"homeId":home,"item":[{"deviceId":device}]})),
            )
            .await
            {
                // The device is not registered, which is the outcome removal asks for.
                Err(Error::Api(code)) if code == "0101" => {
                    let message = "LG registration already absent";
                    io.log(Level::Info, Some(&device), message, json!({})).await;
                    Ok(())
                }
                Ok(_) => {
                    let message = "LG registration removed";
                    io.log(Level::Info, Some(&device), message, json!({})).await;
                    Ok(())
                }
                Err(error) => Err(error),
            }
        })
    }
    /// Fresh account observer identity; no certificate/client ID is persisted or shared with
    /// devices. `route` is LG's IoT routing service, [`IOT_BASE_URL`] outside tests.
    pub fn notification_subscription(
        &self,
        private_key: String,
        csr: String,
        route: Url,
    ) -> Task<Result<Subscription, Error>> {
        self.read(move |client, io| async move {
            let mut headers = client.account_headers()?;
            let client_id = format!("{}{}", io.nonce().await?, io.nonce().await?);
            headers.insert("x-client-id", &client_id)?;
            let api_url = client
                .gateway
                .as_ref()
                .ok_or(Error::NotAuthenticated)?
                .api
                .clone();
            let mut registration = headers.clone();
            registration.insert("x-device-type", "601")?;
            api(
                &io,
                "register_observer",
                append(&api_url, "service/users/client")?,
                Method::Post,
                registration,
                None,
            )
            .await?;
            let certificate = api(
                &io,
                "observer_certificate",
                append(&api_url, "service/users/client/certificate")?,
                Method::Post,
                headers,
                Some(json!({"csr":csr})),
            )
            .await?;
            let filters = certificate["subscriptions"]
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 64)
                .ok_or(Error::InvalidResponse)?
                .iter()
                .map(|v| {
                    v.as_str()
                        .filter(|s| rusthinq_protocol::mqtt::valid_filter(s))
                        .map(String::from)
                        .ok_or(Error::InvalidResponse)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut headers = Headers::default();
            headers.insert("x-country-code", &client.country)?;
            headers.insert("x-service-phase", "OP")?;
            let response =
                pairing::iot(&io, "route", append(&route, "route")?, headers, None, None).await?;
            let api = endpoint(
                response["apiServer"]
                    .as_str()
                    .ok_or(Error::InvalidResponse)?,
            )?;
            let mut ca_url = append(&api, "route/certificate")?;
            ca_url.query_pairs_mut().append_pair("name", "aws-iot");
            let ca = pairing::iot(
                &io,
                "route_certificate",
                ca_url,
                Headers::default(),
                None,
                None,
            )
            .await?;
            let material = Material::ThinQ2 {
                country: client.country.clone(),
                api_server: api.to_string(),
                mqtt_server: response["mqttServer"]
                    .as_str()
                    .ok_or(Error::InvalidResponse)?
                    .into(),
                ca_certificate: ca["certificatePem"]
                    .as_str()
                    .ok_or(Error::InvalidResponse)?
                    .into(),
                private_key,
                certificate: certificate["certificatePem"]
                    .as_str()
                    .ok_or(Error::InvalidResponse)?
                    .into(),
                pub_topic: "observer/unused".into(),
                prov_topic: "observer/unused".into(),
                sub_topic: filters[0].clone(),
            };
            material.check_structure()?;
            io.verify(Check::Material(material.clone(), true)).await?;
            Ok(Subscription {
                client_id,
                filters,
                material,
            })
        })
    }
    async fn otp(&self, io: &Io) -> Result<(String, String), Error> {
        let (now, _) = io.now().await?;
        if !self.authenticated(now) {
            return Err(Error::NotAuthenticated);
        }
        let headers = self.account_headers()?;
        let api_url = &self.gateway.as_ref().ok_or(Error::NotAuthenticated)?.api;
        let raw = api(
            io,
            "otp_certificate",
            append(api_url, "service/devices/otp/certificate")?,
            Method::Post,
            headers,
            Some(json!({})),
        )
        .await?;
        let otp = raw["otp"].as_str().ok_or(Error::InvalidResponse)?;
        let key = raw["publicKey"].as_str().ok_or(Error::InvalidResponse)?;
        text(otp, 8192).map_err(|_| Error::InvalidResponse)?;
        // LG sends a multi-line PEM; encryption parses it before any use.
        if key.is_empty() || key.len() > 65536 {
            return Err(Error::InvalidResponse);
        }
        Ok((otp.into(), key.into()))
    }
    pub fn certificate_otp(&self) -> Task<Result<(String, String), Error>> {
        self.read(|client, io| async move { client.otp(&io).await })
    }
    /// Read what pairing needs. This changes nothing on the appliance or the account, so a
    /// failure here leaves nothing to reconcile. `route` as for the observer.
    pub fn prepare_pairing(
        &self,
        device: NewDevice,
        route: Url,
    ) -> Task<Result<PreparedPairing, Error>> {
        self.read(move |client, io| async move {
            let devices = client.devices(&io).await;
            let devices = PairLog::new(&device)
                .check(&io, "list_devices", false, devices)
                .await?;
            let registered = devices.iter().find(|entry| entry["deviceId"] == device.id);
            let alias = registered
                .and_then(|entry| entry["alias"].as_str())
                .unwrap_or(&device.alias)
                .to_owned();
            let listed = registered.is_some();
            let home = registered
                .and_then(|entry| entry["homeId"].as_str())
                .filter(|home| client.households.iter().any(|known| known == home))
                .map_or_else(
                    || client.current_home().map(str::to_owned),
                    |home| Ok(home.to_owned()),
                )?;
            let inventory = inventory_summary(&devices);
            let log = PairLog::new(&device).with_account(listed, &inventory);
            let step = match device.platform.as_str() {
                "thinq2" => {
                    let otp = client.otp(&io).await;
                    let (otp, key) = log.check(&io, "otp_certificate", false, otp).await?;
                    let prepared =
                        pairing::prepare_at(&io, route, &client.country, &device.id, &otp, &key)
                            .await;
                    PreparedStep::ThinQ2(log.check(&io, "route", false, prepared).await?)
                }
                "thinq1" => {
                    let gateway = client.gateway.as_ref().ok_or(Error::NotAuthenticated)?;
                    let mut http = gateway.thinq1.clone().ok_or(Error::InvalidResponse)?;
                    if let Some(path) = http.path().strip_suffix("/api") {
                        let path = path.to_owned();
                        http.set_path(&path);
                    }
                    let material = Material::ThinQ1 {
                        http_server: http.into(),
                        rti_server: gateway.rti.clone().ok_or(Error::InvalidResponse)?,
                    };
                    material.check_structure()?;
                    PreparedStep::ThinQ1(material)
                }
                _ => return Err(Error::InvalidInput),
            };
            Ok(PreparedPairing {
                alias,
                listed,
                home,
                inventory,
                step,
            })
        })
    }
    /// Pair and register without deleting an existing appliance or changing its alias. From the
    /// first request on, the outcome can be unknown: the caller records its intent before this.
    pub fn finish_pairing(
        &self,
        device: NewDevice,
        prepared: PreparedPairing,
    ) -> Task<Result<Material, Error>> {
        self.read(move |client, io| async move {
            let device = NewDevice {
                alias: prepared.alias.clone(),
                ..device
            };
            let log = PairLog::new(&device).with_account(prepared.listed, &prepared.inventory);
            match prepared.step {
                PreparedStep::ThinQ2(request) => {
                    let paired = pairing::request_certificate(&io, &device.id, request).await;
                    let paired = log.check(&io, "device_certificate", false, paired).await?;
                    let registered = client
                        .register_paired(
                            &io,
                            NewDevice {
                                ciphertext: Some(paired.registration_ciphertext.clone()),
                                ..device.clone()
                            },
                            prepared.listed,
                            &prepared.inventory,
                            Some(&prepared.home),
                        )
                        .await;
                    log.check(&io, "add_device", true, registered).await?;
                    Ok(paired.material)
                }
                PreparedStep::ThinQ1(material) => {
                    let added = client
                        .add(
                            &io,
                            NewDevice {
                                ciphertext: None,
                                ..device.clone()
                            },
                            Some(&prepared.home),
                        )
                        .await;
                    log.check(&io, "add_device", false, added).await?;
                    Ok(material)
                }
            }
        })
    }
    /// WashTower units are reported to refuse with `0005` where other appliances get `0125`.
    /// The new certificate has already replaced the appliance's own, so a device the home lists
    /// keeps it. For an unlisted device nothing shows it is registered, so the refusal stands.
    async fn register_paired(
        &self,
        io: &Io,
        device: NewDevice,
        listed: bool,
        inventory: &str,
        home: Option<&str>,
    ) -> Result<(), Error> {
        let log_device = device.clone();
        let log = PairLog::new(&log_device).with_account(listed, inventory);
        match self.add(io, device, home).await {
            Err(Error::Api(code)) if listed && code == "0005" => {
                let fields = json!({
                    "model": log.model,
                    "device_type": log.device_type,
                    "platform": log.platform,
                    "inventory": inventory,
                });
                let message = "LG refused a listed device with 0005; keeping pairing";
                io.log(Level::Warn, Some(log.device), message, fields).await;
                Ok(())
            }
            result => result.map(|_| ()),
        }
    }
    /// Add `device` to `home`, or, without one, to the home it is registered in, else the
    /// current home.
    async fn add(&self, io: &Io, device: NewDevice, home: Option<&str>) -> Result<Value, Error> {
        for value in [
            &device.id,
            &device.alias,
            &device.model,
            &device.device_type,
            &device.platform,
        ] {
            text(value, 256)?;
        }
        let headers = self.account_headers()?;
        // A device already registered in another home is added there, where LG keeps it.
        let home = match home {
            Some(home) => home.to_owned(),
            None => self.device_home(io, &device.id).await?,
        };
        let mut url = self.home_url(io, &home).await?;
        url.path_segments_mut()
            .map_err(|_| Error::InvalidInput)?
            .push("devices");
        let mut body = json!({"deviceId":device.id,"countryCode":self.country,"deviceType":device.device_type,"modelName":device.model,"aliasPrefix":device.alias,"platformType":device.platform,"initDevice":false});
        if let Some(ciphertext) = &device.ciphertext {
            text(ciphertext, 65536)?;
            body["ciphertext"] = json!(ciphertext);
        }
        match api(io, "add_device", url, Method::Post, headers, Some(body)).await {
            Err(Error::Api(code)) if code == "0125" => Ok(Value::Null),
            result => result,
        }
    }
    pub fn register_paired_device(
        &self,
        device: NewDevice,
        listed: bool,
        inventory: String,
    ) -> Task<Result<(), Error>> {
        self.read(move |client, io| async move {
            client
                .register_paired(&io, device, listed, &inventory, None)
                .await
        })
    }
    pub fn add_device(&self, device: NewDevice) -> Task<Result<Value, Error>> {
        self.read(move |client, io| async move { client.add(&io, device, None).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signing_tokens_and_secret_redaction() {
        assert_eq!(
            signature(
                "/oauth/1.0/oauth2/token",
                Some("grant_type=refresh_token&refresh_token=a%26b"),
                "Mon, 01 Jan 2020 00:00:00 +0000"
            )
            .unwrap(),
            "kRmVgswSIYjg5z5yEDm3Jz+eN5o="
        );
        assert_eq!(
            oauth_date(1_577_836_800_000),
            "Wed, 01 Jan 2020 00:00:00 +0000"
        );
        for expiry in [json!(3600), json!("3600")] {
            let token=parse_token(&json!({"access_token":"private-access","refresh_token":"private-refresh","expires_in":expiry}),1000).unwrap();
            assert_eq!(token.valid_until_ms, 3_601_000);
            assert_eq!(token.access_token(), "private-access");
            assert_eq!(token.refresh_token(), "private-refresh");
            assert!(!format!("{token:?}").contains("private"));
        }
        for raw in [
            json!({}),
            json!({"access_token":"a","refresh_token":"r","expires_in":0}),
            json!({"access_token":"a","refresh_token":"r","expires_in":u64::MAX}),
        ] {
            assert!(parse_token(&raw, 0).is_err());
        }
    }
    #[test]
    fn headers_replace_and_refuse_control_characters() {
        let mut headers = Headers::default();
        headers.insert("a", "1").unwrap();
        headers.insert("a", "2").unwrap();
        assert_eq!(headers.iter().collect::<Vec<_>>(), [("a", "2")]);
        assert_eq!(headers.insert("b", "x\ny"), Err(Error::InvalidInput));
        assert!(!format!("{headers:?}").contains('2'));
    }
}
