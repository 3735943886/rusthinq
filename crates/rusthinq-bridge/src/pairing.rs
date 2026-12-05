//! LG pairing material: the core's, checked here with OpenSSL. Key generation, the CSR and the
//! OTP encryption the core's pairing flow asks for are done here too; no subprocesses.
use crate::cloud::Error;
use base64::Engine;
use openssl::{
    ec::{EcGroup, EcKey},
    nid::Nid,
    pkey::{PKey, Private},
    rsa::Padding,
    x509::{X509, X509NameBuilder, X509Req},
};
use rusthinq_cloud::effects::KeyPair;
pub use rusthinq_cloud::pairing::{Check, Material, service, topic};

fn certificates(value: &str) -> Result<Vec<X509>, Error> {
    if value.len() > 65536 {
        return Err(Error::InvalidResponse);
    }
    let certificates =
        X509::stack_from_pem(value.as_bytes()).map_err(|_| Error::InvalidResponse)?;
    if certificates.is_empty() || certificates.len() > 16 {
        return Err(Error::InvalidResponse);
    }
    Ok(certificates)
}
fn identity(key: &str, leaf: &str, ca: &str, current: bool) -> Result<(), Error> {
    if key.len() > 8192 {
        return Err(Error::InvalidResponse);
    }
    let key = PKey::private_key_from_pem(key.as_bytes()).map_err(|_| Error::InvalidResponse)?;
    let chain = certificates(leaf)?;
    certificates(ca)?;
    if !chain[0]
        .public_key()
        .map_err(|_| Error::InvalidResponse)?
        .public_eq(&key)
    {
        return Err(Error::InvalidResponse);
    }
    // The regional root verifies the MQTT server. AWS IoT may register a
    // client certificate issued by a different CA; do not conflate these roots.
    let now = openssl::asn1::Asn1Time::days_from_now(0).map_err(|_| Error::Crypto)?;
    if current
        && (chain[0]
            .not_before()
            .compare(&now)
            .map_err(|_| Error::InvalidResponse)?
            == std::cmp::Ordering::Greater
            || chain[0]
                .not_after()
                .compare(&now)
                .map_err(|_| Error::InvalidResponse)?
                != std::cmp::Ordering::Greater)
    {
        return Err(Error::InvalidResponse);
    }
    Ok(())
}
/// The checks the core leaves to X.509 and key parsing.
pub(crate) fn verify(check: &Check) -> Result<(), Error> {
    match check {
        Check::Certificates(pem) => certificates(pem).map(|_| ()),
        Check::Material(Material::ThinQ1 { .. }, _) => Ok(()),
        Check::Material(
            Material::ThinQ2 {
                private_key,
                certificate,
                ca_certificate,
                ..
            },
            current,
        ) => identity(private_key, certificate, ca_certificate, *current),
    }
}
/// Material is checked whole before any credential is installed in a transport.
pub trait Validate {
    /// Revalidate deserialized material before any credential is installed in a transport.
    fn validate(&self) -> Result<(), Error>;
    /// Structural recovery preserves expired credentials for explicit re-pairing.
    fn validate_stored(&self) -> Result<(), Error>;
}
impl Validate for Material {
    fn validate(&self) -> Result<(), Error> {
        self.check_structure()?;
        verify(&Check::Material(self.clone(), true))
    }
    fn validate_stored(&self) -> Result<(), Error> {
        self.check_structure()?;
        verify(&Check::Material(self.clone(), false))
    }
}
pub(crate) fn encrypt(key: &str, plain: &[u8]) -> Result<Vec<u8>, Error> {
    if key.len() > 8192 {
        return Err(Error::InvalidInput);
    }
    let public = if key.contains("BEGIN") {
        PKey::public_key_from_pem(key.as_bytes())
    } else {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(key.trim())
            .map_err(|_| Error::InvalidInput)?;
        PKey::public_key_from_der(&bytes)
    }
    .map_err(|_| Error::InvalidInput)?;
    let rsa = public.rsa().map_err(|_| Error::InvalidInput)?;
    if !matches!(rsa.size(), 256 | 384 | 512) {
        return Err(Error::InvalidInput);
    }
    let mut ciphertext = vec![0; rsa.size() as usize];
    let n = rsa
        .public_encrypt(plain, &mut ciphertext, Padding::PKCS1)
        .map_err(|_| Error::Crypto)?;
    ciphertext.truncate(n);
    Ok(ciphertext)
}
/// A P-256 key and its CSR for `CN=*.clip.com, O=LGE, C=KR`.
pub(crate) fn generate() -> Result<KeyPair, Error> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).map_err(|_| Error::Crypto)?;
    let private: PKey<Private> =
        PKey::from_ec_key(EcKey::generate(&group).map_err(|_| Error::Crypto)?)
            .map_err(|_| Error::Crypto)?;
    let public = String::from_utf8(private.public_key_to_pem().map_err(|_| Error::Crypto)?)
        .map_err(|_| Error::Crypto)?;
    let mut name = X509NameBuilder::new().map_err(|_| Error::Crypto)?;
    for (k, v) in [("CN", "*.clip.com"), ("O", "LGE"), ("C", "KR")] {
        name.append_entry_by_text(k, v).map_err(|_| Error::Crypto)?;
    }
    let mut csr = X509Req::builder().map_err(|_| Error::Crypto)?;
    csr.set_subject_name(&name.build())
        .map_err(|_| Error::Crypto)?;
    csr.set_pubkey(&private).map_err(|_| Error::Crypto)?;
    csr.sign(&private, openssl::hash::MessageDigest::sha256())
        .map_err(|_| Error::Crypto)?;
    let csr = String::from_utf8(csr.build().to_pem().map_err(|_| Error::Crypto)?)
        .map_err(|_| Error::Crypto)?;
    Ok(KeyPair {
        private: String::from_utf8(
            private
                .private_key_to_pem_pkcs8()
                .map_err(|_| Error::Crypto)?,
        )
        .map_err(|_| Error::Crypto)?,
        public,
        csr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusthinq_cloud::pairing::{Crypto, envelopes};
    async fn prepare(id: &str, otp: &str, key: &str) -> Result<Crypto, Error> {
        let client = crate::cloud::Client::new("KR").unwrap();
        client
            .run(envelopes(id.into(), otp.into(), key.into()))
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn otp_envelopes_decrypt_to_the_reference_nonce_and_hashes() {
        let rsa = openssl::rsa::Rsa::generate(2048).unwrap();
        let pem = String::from_utf8(rsa.public_key_to_pem().unwrap()).unwrap();
        let crypto = prepare("device", "otp", &pem).await.unwrap();
        let mut first = vec![0; 256];
        let n = rsa
            .private_decrypt(
                &base64::engine::general_purpose::STANDARD
                    .decode(&crypto.certificate_ciphertext)
                    .unwrap(),
                &mut first,
                Padding::PKCS1,
            )
            .unwrap();
        first.truncate(n);
        let mut second = vec![0; 256];
        let n = rsa
            .private_decrypt(
                &base64::engine::general_purpose::STANDARD
                    .decode(&crypto.registration_ciphertext)
                    .unwrap(),
                &mut second,
                Padding::PKCS1,
            )
            .unwrap();
        second.truncate(n);
        assert_eq!(&first[..8], &second[..8]);
        assert_eq!(&first[8..11], b"otp");
        assert_eq!(&first[11..43], &openssl::sha::sha256(b"device"));
        assert_eq!(&first[43..75], &openssl::sha::sha256(crypto.csr.as_bytes()));
        assert_eq!(
            &first[75..],
            &openssl::sha::sha256(crypto.public.as_bytes())
        );
        assert_eq!(&second[8..], &openssl::sha::sha256(b"device"));
        let csr = X509Req::from_pem(crypto.csr.as_bytes()).unwrap();
        let public = PKey::public_key_from_pem(crypto.public.as_bytes()).unwrap();
        assert!(csr.verify(&public).unwrap());
        assert!(public.public_eq(&PKey::private_key_from_pem(crypto.private.as_bytes()).unwrap()));
        let der =
            base64::engine::general_purpose::STANDARD.encode(rsa.public_key_to_der().unwrap());
        assert!(prepare("device", "otp", &der).await.is_ok());
    }
    #[tokio::test]
    async fn invalid_material_and_unbounded_crypto_inputs_are_rejected() {
        assert!(prepare("", "otp", "bad").await.is_err());
        assert!(prepare("d", &"o".repeat(398), "bad").await.is_err());
        assert!(prepare("d", "o", &"x".repeat(8193)).await.is_err());
        let material = Material::ThinQ1 {
            http_server: "http://cloud.example".into(),
            rti_server: "host:5222".into(),
        };
        assert!(material.validate().is_err());
        let material = Material::ThinQ1 {
            http_server: "https://cloud.example".into(),
            rti_server: "host:5222".into(),
        };
        material.validate().unwrap();
        assert_eq!(format!("{material:?}"), "PairingMaterial(<redacted>)");
        let restored: Material =
            serde_json::from_slice(&serde_json::to_vec(&material).unwrap()).unwrap();
        restored.validate().unwrap();
        for value in [
            "ssl://user:pass@broker.example",
            "ssl://broker.example?x=y",
            "ssl://broker.example/path",
            "ssl://broker.example:0",
            "http://broker.example",
        ] {
            assert!(service(value).is_err());
        }
        assert!(topic("device/+/set", true).is_ok());
        assert!(topic("device/#/set", true).is_err());
        assert!(topic("device/+", false).is_err());
    }
}
