//! LG pairing material and the certificate request. Keys, the CSR, RSA encryption and X.509
//! checks are the host's ([`crate::effects::Effect`]); what is encrypted, sent and kept is here.
use crate::{
    api::{self, Error, Headers, Method, Request, append, endpoint},
    effects::{Io, Level},
};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fmt, time::Duration};
use url::Url;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "platform", rename_all = "lowercase", deny_unknown_fields)]
pub enum Material {
    ThinQ1 {
        http_server: String,
        rti_server: String,
    },
    ThinQ2 {
        country: String,
        api_server: String,
        mqtt_server: String,
        ca_certificate: String,
        private_key: String,
        certificate: String,
        pub_topic: String,
        prov_topic: String,
        sub_topic: String,
    },
}
impl fmt::Debug for Material {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PairingMaterial(<redacted>)")
    }
}
/// What the host checks with X.509 and key parsing.
#[derive(Debug)]
pub enum Check {
    /// The private key matches the first certificate of `certificate`, both chains parse, and
    /// with `current` the leaf is valid now. `Error::InvalidResponse` otherwise.
    Material(Material, bool),
    /// The PEM certificates parse.
    Certificates(String),
}
/// The longest key text.
const KEY: usize = 8192;
/// A certificate chain's limits: at most 64 KiB, 1 to 16 PEM certificates.
pub fn chain(pem: &str) -> Result<(), Error> {
    let certificates = pem.matches("-----BEGIN CERTIFICATE-----").count();
    if pem.len() > 65536 || !(1..=16).contains(&certificates) {
        return Err(Error::InvalidResponse);
    }
    Ok(())
}
impl Check {
    /// What needs no parsing, for every host: the key at most 8 KiB, each chain within
    /// [`chain`]'s limits. The host parses the rest.
    pub fn limits(&self) -> Result<(), Error> {
        match self {
            Self::Certificates(pem) => chain(pem),
            Self::Material(Material::ThinQ1 { .. }, _) => Ok(()),
            Self::Material(
                Material::ThinQ2 {
                    private_key,
                    certificate,
                    ca_certificate,
                    ..
                },
                _,
            ) => {
                if private_key.len() > KEY {
                    return Err(Error::InvalidResponse);
                }
                chain(certificate)?;
                chain(ca_certificate)
            }
        }
    }
}
/// An RSA public key for the OTP's encryption: at most 8 KiB of text.
pub(crate) fn encryption_key(key: &str) -> Result<(), Error> {
    if key.len() > KEY {
        return Err(Error::InvalidInput);
    }
    Ok(())
}
/// RSA PKCS#1 ciphertext is as long as the key's modulus: 2048, 3072 or 4096 bits.
pub(crate) fn encrypted(ciphertext: &[u8]) -> Result<(), Error> {
    if !matches!(ciphertext.len(), 256 | 384 | 512) {
        return Err(Error::InvalidInput);
    }
    Ok(())
}
/// An MQTT service address: `ssl://` or `mqtts://` with a host, no path, query or credentials.
pub fn service(value: &str) -> Result<Url, Error> {
    if value.len() > 4096 {
        return Err(Error::InvalidResponse);
    }
    let value = if value.contains("://") {
        value.to_owned()
    } else {
        format!("ssl://{value}")
    };
    let url = Url::parse(&value).map_err(|_| Error::InvalidResponse)?;
    if !matches!(url.scheme(), "ssl" | "mqtts")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
    {
        return Err(Error::InvalidResponse);
    }
    Ok(url)
}
pub fn topic(value: &str, filter: bool) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 1024
        || value.chars().any(char::is_control)
        || if filter {
            !rusthinq_protocol::mqtt::valid_filter(value)
        } else {
            value.contains(['#', '+'])
        }
    {
        return Err(Error::InvalidResponse);
    }
    Ok(())
}
impl Material {
    /// Everything but the certificates and key, which [`Check::Material`] covers.
    pub fn check_structure(&self) -> Result<(), Error> {
        match self {
            Self::ThinQ1 {
                http_server,
                rti_server,
            } => {
                endpoint(http_server)?;
                service(rti_server)?;
            }
            Self::ThinQ2 {
                country,
                api_server,
                mqtt_server,
                pub_topic,
                prov_topic,
                sub_topic,
                ..
            } => {
                if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
                    return Err(Error::InvalidResponse);
                }
                endpoint(api_server)?;
                service(mqtt_server)?;
                topic(pub_topic, false)?;
                topic(prov_topic, false)?;
                topic(sub_topic, true)?;
            }
        };
        Ok(())
    }
}
/// Before each ThinQ1 RTI connection: subscribe the appliance to LG's time sync. Registers
/// nothing, so it is safe to repeat. Only a 2xx matters; the body is not read.
pub fn thinq1_setup(
    material: &Material,
    device: &str,
    model: &str,
    device_type: &str,
) -> Result<crate::effects::Task<Result<(), Error>>, Error> {
    let Material::ThinQ1 { http_server, .. } = material else {
        return Err(Error::InvalidInput);
    };
    if [device, model, device_type]
        .iter()
        .any(|s| s.is_empty() || s.len() > 256 || s.chars().any(char::is_control))
    {
        return Err(Error::InvalidInput);
    }
    let mut url = endpoint(http_server).map_err(|_| Error::InvalidInput)?;
    url.set_path("/lgehadm/api/Device/TotalDeviceInfoSvc");
    let model = model
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;");
    let mut headers = Headers::default();
    for (name, value) in [
        ("accept", "text/xml"),
        ("content-type", "text/xml;charset=utf-8"),
        ("x-lgedm-userid", "lgehadmUser"),
        (
            "x-lgedm-password",
            "bxLoLAZ+rp3oJDbEzRuIfAG4YumeqwWM9l6uUH6TupQ=",
        ),
        ("x-lgedm-deviceid", device),
        ("x-lgedm-devicetype", device_type),
    ] {
        headers.insert(name, value)?;
    }
    let request = Request {
        step: "thinq1_setup",
        method: Method::Post,
        url,
        headers,
        body: Some(format!(
            "<lgedmRoot><countryCode>WW</countryCode><modelName>{model}</modelName><itemList><item>THINQ_TIME_SYNC_URI</item><elementList><elementCode>pushDetailYn</elementCode><elementValue>Y</elementValue></elementList></itemList></lgedmRoot>"
        )),
        timeout: Some(Duration::from_secs(10)),
    };
    Ok(crate::effects::Task::new(move |io| async move {
        let response = io.send(request).await?;
        if !(200..300).contains(&response.status) {
            return Err(Error::Http(response.status));
        }
        Ok(())
    }))
}
/// A new key, its CSR and the OTP envelopes.
#[doc(hidden)]
pub struct Crypto {
    pub private: String,
    pub public: String,
    pub csr: String,
    pub certificate_ciphertext: String,
    pub registration_ciphertext: String,
}
/// A new key and CSR, and the two OTP envelopes LG checks: `nonce ‖ otp ‖ sha256(id) ‖
/// sha256(csr) ‖ sha256(public key)` for the certificate and `nonce ‖ sha256(id)` for the
/// registration, both under LG's OTP key.
async fn prepare(io: &Io, id: &str, otp: &str, key: &str) -> Result<Crypto, Error> {
    if id.is_empty()
        || id.len() > 256
        || id.chars().any(char::is_control)
        || otp.is_empty()
        || otp.len() > 397
        || otp.chars().any(char::is_control)
    {
        return Err(Error::InvalidInput);
    }
    let pair = io
        .generate(
            crate::effects::KeyKind::P256,
            &[("CN", "*.clip.com"), ("O", "LGE"), ("C", "KR")],
        )
        .await?;
    let nonce = io.random(8).await?;
    let mut plain = nonce.clone();
    plain.extend_from_slice(otp.as_bytes());
    for text in [id, pair.csr.as_str(), pair.public.as_str()] {
        plain.extend_from_slice(&Sha256::digest(text.as_bytes()));
    }
    let certificate_ciphertext =
        base64::engine::general_purpose::STANDARD.encode(io.encrypt(key, plain).await?);
    let mut plain = nonce;
    plain.extend_from_slice(&Sha256::digest(id.as_bytes()));
    let registration_ciphertext =
        base64::engine::general_purpose::STANDARD.encode(io.encrypt(key, plain).await?);
    Ok(Crypto {
        private: pair.private,
        public: pair.public,
        csr: pair.csr,
        certificate_ciphertext,
        registration_ciphertext,
    })
}
pub struct ResultMaterial {
    pub material: Material,
    pub registration_ciphertext: String,
}
/// LG's IoT routing and certificate services: `result` when present, a `resultCode` other than
/// `0000` is a refusal.
pub(crate) async fn iot(
    io: &Io,
    step: &'static str,
    url: Url,
    headers: Headers,
    body: Option<Value>,
    timeout: Option<Duration>,
) -> Result<Value, Error> {
    let body = body.map(|body| body.to_string());
    if body.as_ref().is_some_and(|body| body.len() > api::LIMIT) {
        return Err(Error::InvalidInput);
    }
    let method = if body.is_some() {
        Method::Post
    } else {
        Method::Get
    };
    let raw = api::request(
        io,
        Request {
            step,
            method,
            url,
            headers,
            body,
            timeout,
        },
    )
    .await?;
    if let Some(code) = raw.get("resultCode")
        && code != "0000"
    {
        return Err(match code.as_str() {
            Some(code) if api::result_code(code) => Error::Api(code.into()),
            _ => Error::InvalidResponse,
        });
    }
    Ok(raw.get("result").cloned().unwrap_or(raw))
}
/// Everything read before the request that issues a certificate. LG invalidates the appliance's
/// own certificate when it issues a new one, so up to here nothing has changed.
pub struct CertificateRequest {
    crypto: Crypto,
    country: String,
    otp: String,
    api: Url,
    mqtt: String,
    ca: String,
}
pub(crate) async fn prepare_at(
    io: &Io,
    route: Url,
    country: &str,
    id: &str,
    otp: &str,
    key: &str,
) -> Result<CertificateRequest, Error> {
    let crypto = prepare(io, id, otp, key).await?;
    let mut headers = Headers::default();
    headers.insert("x-country-code", country)?;
    headers.insert("x-service-phase", "OP")?;
    // A request that outlives its 5 s is `Error::Network`, as before.
    let route = iot(
        io,
        "route",
        append(&route, "route")?,
        headers,
        None,
        Some(Duration::from_secs(5)),
    )
    .await?;
    let api = endpoint(route["apiServer"].as_str().ok_or(Error::InvalidResponse)?)?;
    let mqtt = route["mqttServer"]
        .as_str()
        .ok_or(Error::InvalidResponse)?
        .to_owned();
    service(&mqtt)?;
    let mut ca_url = append(&api, "route/certificate")?;
    ca_url.query_pairs_mut().append_pair("name", "aws-iot");
    let ca = iot(
        io,
        "route_certificate",
        ca_url,
        Headers::default(),
        None,
        None,
    )
    .await?;
    let ca = ca["certificatePem"]
        .as_str()
        .ok_or(Error::InvalidResponse)?
        .to_owned();
    io.verify(Check::Certificates(ca.clone())).await?;
    Ok(CertificateRequest {
        crypto,
        country: country.into(),
        otp: otp.into(),
        api,
        mqtt,
        ca,
    })
}
pub(crate) async fn request_certificate(
    io: &Io,
    id: &str,
    request: CertificateRequest,
) -> Result<ResultMaterial, Error> {
    let CertificateRequest {
        crypto,
        country,
        otp,
        api,
        mqtt,
        ca,
    } = request;
    let mut certificate_url = api.clone();
    certificate_url
        .path_segments_mut()
        .map_err(|_| Error::InvalidResponse)?
        .pop_if_empty()
        .push("device")
        .push(id)
        .push("certificate");
    let mut headers = Headers::default();
    headers.insert("x-provide-type", "immediate")?;
    headers.insert("content-type", "application/json")?;
    let result = iot(
        io,
        "device_certificate",
        certificate_url,
        headers,
        Some(json!({"otp":otp,"csr":crypto.csr,"publickey":crypto.public,"ciphertext":crypto.certificate_ciphertext})),
        None,
    )
    .await?;
    // Only `message` and `provisioning` are used; the rest would show topics the bridge never reads.
    let fields = json!({
        "publication": result["publication"],
        "subscription": result["subscription"],
    });
    io.log(
        Level::Info,
        Some(id),
        "LG issued a device certificate",
        fields,
    )
    .await;
    let material = Material::ThinQ2 {
        country,
        api_server: api.into(),
        mqtt_server: mqtt,
        ca_certificate: ca,
        private_key: crypto.private,
        certificate: result["certificatePem"]
            .as_str()
            .ok_or(Error::InvalidResponse)?
            .into(),
        pub_topic: result
            .pointer("/publication/message")
            .and_then(Value::as_str)
            .ok_or(Error::InvalidResponse)?
            .into(),
        prov_topic: result
            .pointer("/publication/provisioning")
            .and_then(Value::as_str)
            .ok_or(Error::InvalidResponse)?
            .into(),
        sub_topic: result
            .pointer("/subscription/message")
            .and_then(Value::as_str)
            .ok_or(Error::InvalidResponse)?
            .into(),
    };
    material.check_structure()?;
    io.verify(Check::Material(material.clone(), true)).await?;
    Ok(ResultMaterial {
        material,
        registration_ciphertext: crypto.registration_ciphertext,
    })
}

/// The certificate request on its own, from `route` on: for tests against a fake LG.
#[doc(hidden)]
pub fn prepare_certificate(
    route: Url,
    country: String,
    id: String,
    otp: String,
    key: String,
) -> crate::effects::Task<Result<CertificateRequest, Error>> {
    crate::effects::Task::new(move |io| async move {
        prepare_at(&io, route, &country, &id, &otp, &key).await
    })
}
#[doc(hidden)]
pub fn issue_certificate(
    id: String,
    request: CertificateRequest,
) -> crate::effects::Task<Result<ResultMaterial, Error>> {
    crate::effects::Task::new(move |io| async move { request_certificate(&io, &id, request).await })
}
#[doc(hidden)]
pub fn envelopes(
    id: String,
    otp: String,
    key: String,
) -> crate::effects::Task<Result<Crypto, Error>> {
    crate::effects::Task::new(move |io| async move { prepare(&io, &id, &otp, &key).await })
}
