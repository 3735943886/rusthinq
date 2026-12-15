//! The certificates as OpenSSL builds them: what `Authority` issued before
//! `rusthinq-certificates`, and what appliances are proven against.
use openssl::{
    asn1::Asn1Time,
    bn::{BigNum, MsbOption},
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::{PKey, Private},
    rsa::Rsa,
    x509::{X509, X509Builder, X509NameBuilder, X509Req, extension::*},
};

pub struct Reference {
    pub cert: X509,
    pub key: PKey<Private>,
}
impl Reference {
    pub fn generate(name: &str) -> Self {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut subject = X509NameBuilder::new().unwrap();
        subject.append_entry_by_text("CN", name).unwrap();
        let subject = subject.build();
        let mut cert = certificate(3650);
        cert.set_subject_name(&subject).unwrap();
        cert.set_issuer_name(&subject).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.append_extension(BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        cert.append_extension(
            KeyUsage::new()
                .critical()
                .key_cert_sign()
                .crl_sign()
                .build()
                .unwrap(),
        )
        .unwrap();
        let san = SubjectAlternativeName::new()
            .dns(name)
            .build(&cert.x509v3_context(None, None))
            .unwrap();
        cert.append_extension(san).unwrap();
        let subject_key = SubjectKeyIdentifier::new()
            .build(&cert.x509v3_context(None, None))
            .unwrap();
        cert.append_extension(subject_key).unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        let cert = cert.build();
        Self { cert, key }
    }
    pub fn server(&self, name: &str) -> X509 {
        // ECDSA P-256 like 0.1's rcgen leaves, which appliances are proven against; it is
        // also cheap enough to mint per requested name.
        let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
        let key = PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap();
        let mut subject = X509NameBuilder::new().unwrap();
        subject.append_entry_by_text("O", "rusthinq-leaf").unwrap();
        subject.append_entry_by_text("CN", name).unwrap();
        let mut cert = certificate(3650);
        cert.set_subject_name(&subject.build()).unwrap();
        cert.set_issuer_name(self.cert.subject_name()).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.append_extension(BasicConstraints::new().critical().build().unwrap())
            .unwrap();
        cert.append_extension(
            KeyUsage::new()
                .digital_signature()
                .key_encipherment()
                .build()
                .unwrap(),
        )
        .unwrap();
        cert.append_extension(ExtendedKeyUsage::new().server_auth().build().unwrap())
            .unwrap();
        let san = SubjectAlternativeName::new()
            .dns(name)
            .build(&cert.x509v3_context(Some(&self.cert), None))
            .unwrap();
        cert.append_extension(san).unwrap();
        let subject_key = SubjectKeyIdentifier::new()
            .build(&cert.x509v3_context(Some(&self.cert), None))
            .unwrap();
        cert.append_extension(subject_key).unwrap();
        let authority_key = AuthorityKeyIdentifier::new()
            .keyid(false)
            .issuer(true)
            .build(&cert.x509v3_context(Some(&self.cert), None))
            .unwrap();
        cert.append_extension(authority_key).unwrap();
        cert.sign(&self.key, MessageDigest::sha256()).unwrap();
        cert.build()
    }
    pub fn client(&self, request: &X509Req) -> X509 {
        let public = request.public_key().unwrap();
        let mut cert = certificate(3650);
        cert.set_subject_name(request.subject_name()).unwrap();
        cert.set_issuer_name(self.cert.subject_name()).unwrap();
        cert.set_pubkey(&public).unwrap();
        // Preserve bare openssl x509 -req behavior: never copy CSR extensions.
        cert.sign(&self.key, MessageDigest::sha256()).unwrap();
        cert.build()
    }
}
fn certificate(days: u32) -> X509Builder {
    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    let mut serial = BigNum::new().unwrap();
    serial.rand(128, MsbOption::ONE, false).unwrap();
    let serial = serial.to_asn1_integer().unwrap();
    let before = Asn1Time::days_from_now(0).unwrap();
    let after = Asn1Time::days_from_now(days).unwrap();
    cert.set_serial_number(&serial).unwrap();
    cert.set_not_before(&before).unwrap();
    cert.set_not_after(&after).unwrap();
    cert
}
