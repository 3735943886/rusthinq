//! The certificates appliances see, without keys: this builds what is to be signed, the host
//! signs it (SHA-256 with the CA's key) and [`assemble`] joins the two. Keys, random numbers,
//! the time and the check of a request's own signature are the host's.
//!
//! A test in `rusthinq-server` requires the bytes OpenSSL makes of the same fields.
use der::Sequence;
use rusthinq_protocol::client_hello::hostname;
use sha1::{Digest, Sha1};
use std::{str::FromStr, time::Duration};
use x509_cert::{
    Certificate, TbsCertificate, Version,
    der::{
        Any, AnyRef, DateTime, Decode, Encode,
        asn1::{BitString, GeneralizedTime, Ia5String, OctetString, UtcTime},
        oid::{AssociatedOid, ObjectIdentifier},
        pem::decode_vec,
    },
    ext::{
        Criticality, Extension, ToExtension,
        pkix::{
            AuthorityKeyIdentifier, BasicConstraints, ExtendedKeyUsage, KeyUsage, KeyUsages,
            SubjectAltName, SubjectKeyIdentifier, name::GeneralName,
        },
    },
    name::Name,
    request::CertReq,
    serial_number::SerialNumber,
    spki::{AlgorithmIdentifierOwned, SubjectPublicKeyInfoOwned},
    time::{Time, Validity},
};

const DAYS: u64 = 3650;
/// X.520's limit on a common name, which OpenSSL enforces too.
const MAX_NAME: usize = 64;
/// An 8192-bit RSA key takes about 1 KB.
const MAX_KEY: usize = 1200;
const MAX_REQUEST: usize = 16384;

const RSA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
const RSA_SHA256: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.11");
const EC: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
const ECDSA_SHA256: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.3.2");
const SERVER_AUTH: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.6.1.5.5.7.3.1");
const KEY_USAGE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.15");
const EXTENDED_KEY_USAGE: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.37");

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Not a hostname, or too long for a common name.
    Name,
    /// Not a public key this can issue for or with.
    Key,
    /// Not a CA certificate.
    Authority,
    /// Not a certificate request.
    Request,
    /// Anything else: a time out of range, a malformed `tbs`.
    Encoding,
}

/// What the host adds to one certificate.
#[derive(Debug, Clone, Copy)]
pub struct Issue {
    /// Random.
    pub serial: [u8; 16],
    /// Now.
    pub unix_s: u64,
}

/// A certificate request, and what the host must verify before it signs `tbs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRequest {
    pub tbs: Vec<u8>,
    /// What the requester signed.
    pub info: Vec<u8>,
    pub signature: Vec<u8>,
    /// The requester's key (SubjectPublicKeyInfo).
    pub spki: Vec<u8>,
    /// The hash of its signature: `sha1`, `sha256`, `sha384` or `sha512`.
    pub digest: &'static str,
}

/// A self-signed CA for the key `spki` (SubjectPublicKeyInfo).
pub fn authority(name: &str, spki: &[u8], issue: Issue) -> Result<Vec<u8>, Error> {
    let spki = key(spki)?;
    let subject = common_name(name, None)?;
    let mut extensions = Extensions::new(&subject);
    extensions.add(BasicConstraints {
        ca: true,
        path_len_constraint: None,
    })?;
    extensions.add(KeyUsage(KeyUsages::KeyCertSign | KeyUsages::CRLSign))?;
    extensions.add(dns(name)?)?;
    extensions.add(SubjectKeyIdentifier(key_identifier(&spki)?))?;
    let extensions = extensions.list;
    tbs(
        &spki.clone(),
        subject.clone(),
        subject,
        spki,
        extensions,
        issue,
    )
}

/// A server certificate for `name`, issued by the CA `ca` (DER).
pub fn server(ca: &[u8], name: &str, spki: &[u8], issue: Issue) -> Result<Vec<u8>, Error> {
    let ca = issuer(ca)?;
    let spki = key(spki)?;
    let subject = common_name(name, Some("rusthinq-leaf"))?;
    let mut extensions = Extensions::new(&subject);
    extensions.add(BasicConstraints {
        ca: false,
        path_len_constraint: None,
    })?;
    extensions.add(KeyUsage(
        KeyUsages::DigitalSignature | KeyUsages::KeyEncipherment,
    ))?;
    extensions.add(ExtendedKeyUsage(vec![SERVER_AUTH]))?;
    extensions.add(dns(name)?)?;
    extensions.add(SubjectKeyIdentifier(key_identifier(&spki)?))?;
    let key_identifier = ca
        .get_extension::<SubjectKeyIdentifier>()
        .map_err(|_| Error::Authority)?
        .map(|(_, identifier)| identifier.0);
    extensions.add(AuthorityKeyIdentifier {
        key_identifier,
        authority_cert_issuer: Some(vec![GeneralName::DirectoryName(ca.issuer().clone())]),
        authority_cert_serial_number: Some(ca.serial_number().clone()),
    })?;
    let mut extensions = extensions.list;
    for extension in &mut extensions {
        // As the leaves appliances are proven against.
        if matches!(extension.extn_id, KEY_USAGE | EXTENDED_KEY_USAGE) {
            extension.critical = false;
        }
    }
    tbs(
        ca.subject_public_key_info(),
        ca.subject().clone(),
        subject,
        spki,
        extensions,
        issue,
    )
}

/// An appliance's certificate for the `subject` (Name) and key of a request the host has read
/// and verified. Request extensions are never copied.
pub fn client_tbs(ca: &[u8], subject: &[u8], spki: &[u8], issue: Issue) -> Result<Vec<u8>, Error> {
    let ca = issuer(ca)?;
    if spki.len() > MAX_KEY {
        return Err(Error::Key);
    }
    tbs(
        ca.subject_public_key_info(),
        ca.subject().clone(),
        Name::from_der(subject).map_err(|_| Error::Request)?,
        SubjectPublicKeyInfoOwned::from_der(spki).map_err(|_| Error::Key)?,
        Vec::new(),
        issue,
    )
}

/// [`client_tbs`] for hosts that cannot read a request (PEM). Strict DER only: OpenSSL also
/// reads overlong lengths.
pub fn client(ca: &[u8], request_pem: &str, issue: Issue) -> Result<ClientRequest, Error> {
    if request_pem.len() > MAX_REQUEST {
        return Err(Error::Request);
    }
    // OpenSSL's older label.
    let pem = request_pem
        .trim()
        .replace(" NEW CERTIFICATE REQUEST-----", " CERTIFICATE REQUEST-----");
    // Not `CertReq::from_pem`: der 0.7's streaming reader never returns for a body this short
    // ("MA==").
    let (label, der) = decode_vec(pem.as_bytes()).map_err(|_| Error::Request)?;
    if label != "CERTIFICATE REQUEST" {
        return Err(Error::Request);
    }
    let request = CertReq::from_der(&der).map_err(|_| Error::Request)?;
    let digest = match request.algorithm.oid.to_string().as_str() {
        "1.2.840.113549.1.1.5" | "1.2.840.10045.4.1" => "sha1",
        "1.2.840.113549.1.1.11" | "1.2.840.10045.4.3.2" => "sha256",
        "1.2.840.113549.1.1.12" | "1.2.840.10045.4.3.3" => "sha384",
        "1.2.840.113549.1.1.13" | "1.2.840.10045.4.3.4" => "sha512",
        _ => return Err(Error::Request),
    };
    let encoded = |value: Result<Vec<u8>, x509_cert::der::Error>| value.map_err(|_| Error::Request);
    let spki = encoded(request.info.public_key.to_der())?;
    key(&spki)?;
    let subject = encoded(request.info.subject.to_der())?;
    Ok(ClientRequest {
        tbs: client_tbs(ca, &subject, &spki, issue)?,
        info: encoded(request.info.to_der())?,
        signature: request.signature.as_bytes().ok_or(Error::Request)?.to_vec(),
        spki,
        digest,
    })
}

/// The certificate (DER) of a `tbs` from here and its signature.
pub fn assemble(tbs: &[u8], signature: &[u8]) -> Result<Vec<u8>, Error> {
    let encoding = |_| Error::Encoding;
    let signature_algorithm = TbsCertificate::from_der(tbs)
        .map_err(encoding)?
        .signature()
        .clone();
    CertificateFields {
        tbs_certificate: AnyRef::from_der(tbs).map_err(encoding)?,
        signature_algorithm,
        signature: BitString::from_bytes(signature).map_err(encoding)?,
    }
    .to_der()
    .map_err(encoding)
}

/// The part of a certificate request its key signs (CertificationRequestInfo, DER), for the
/// key `spki` and a subject of `(type, value)` attributes in order, each its own RDN, as
/// OpenSSL appends them: `[("CN", "*.clip.com"), ("O", "LGE"), ("C", "KR")]`. `CN` and `O` are
/// UTF8String, `C` PrintableString, as OpenSSL's default string mask makes them.
pub fn request_info(subject: &[(&str, &str)], spki: &[u8]) -> Result<Vec<u8>, Error> {
    use x509_cert::{
        attr::AttributeTypeAndValue,
        der::asn1::{PrintableStringRef, SetOfVec, Utf8StringRef},
        name::RelativeDistinguishedName,
        request::{CertReqInfo, Version as RequestVersion},
    };
    const CN: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.4.3");
    const O: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.4.10");
    const C: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.4.6");
    let encoding = |_| Error::Encoding;
    let mut rdns = x509_cert::name::RdnSequence::default();
    for (kind, value) in subject {
        if value.is_empty() || value.len() > MAX_NAME {
            return Err(Error::Name);
        }
        let (oid, value) = match *kind {
            "CN" => (
                CN,
                Any::from(Utf8StringRef::new(value).map_err(|_| Error::Name)?),
            ),
            "O" => (
                O,
                Any::from(Utf8StringRef::new(value).map_err(|_| Error::Name)?),
            ),
            "C" if value.len() == 2 => (
                C,
                Any::from(PrintableStringRef::new(value).map_err(|_| Error::Name)?),
            ),
            _ => return Err(Error::Name),
        };
        let attribute = AttributeTypeAndValue { oid, value };
        let set = SetOfVec::try_from(vec![attribute]).map_err(encoding)?;
        rdns.push(RelativeDistinguishedName::from(set));
    }
    CertReqInfo {
        version: RequestVersion::V1,
        // Only UTF8String and PrintableString values, as RFC 5280 asks.
        subject: Name::hazmat_from_rdn_sequence(rdns),
        public_key: key(spki)?,
        attributes: Default::default(),
    }
    .to_der()
    .map_err(encoding)
}
/// The PEM certificate request of an `info` from [`request_info`] and its key's SHA-256
/// signature (RSA PKCS#1 v1.5, or ECDSA in DER).
pub fn request_pem(info: &[u8], signature: &[u8]) -> Result<String, Error> {
    use x509_cert::der::{EncodePem, pem::LineEnding};
    let encoding = |_| Error::Encoding;
    let info = x509_cert::request::CertReqInfo::from_der(info).map_err(encoding)?;
    let algorithm = signature_algorithm(&info.public_key)?;
    CertReq {
        info,
        algorithm,
        signature: BitString::from_bytes(signature).map_err(encoding)?,
    }
    .to_pem(LineEnding::LF)
    .map_err(encoding)
}

/// A public key (SubjectPublicKeyInfo, DER) as PEM, as OpenSSL writes it.
pub fn public_pem(spki: &[u8]) -> Result<String, Error> {
    use x509_cert::der::{EncodePem, pem::LineEnding};
    key(spki)?
        .to_pem(LineEnding::LF)
        .map_err(|_| Error::Encoding)
}

struct Extensions<'a> {
    subject: &'a Name,
    list: Vec<Extension>,
}
impl<'a> Extensions<'a> {
    fn new(subject: &'a Name) -> Self {
        Self {
            subject,
            list: Vec::new(),
        }
    }
    fn add(&mut self, extension: impl Criticality + AssociatedOid + Encode) -> Result<(), Error> {
        let extension = (&extension)
            .to_extension(self.subject, &self.list)
            .map_err(|_| Error::Encoding)?;
        self.list.push(extension);
        Ok(())
    }
}

fn key(spki: &[u8]) -> Result<SubjectPublicKeyInfoOwned, Error> {
    if spki.len() > MAX_KEY {
        return Err(Error::Key);
    }
    let spki = SubjectPublicKeyInfoOwned::from_der(spki).map_err(|_| Error::Key)?;
    signature_algorithm(&spki).map(|_| spki)
}
fn issuer(ca: &[u8]) -> Result<TbsCertificate, Error> {
    let ca = Certificate::from_der(ca)
        .map_err(|_| Error::Authority)?
        .tbs_certificate()
        .clone();
    signature_algorithm(ca.subject_public_key_info()).map_err(|_| Error::Authority)?;
    Ok(ca)
}
fn signature_algorithm(
    issuer: &SubjectPublicKeyInfoOwned,
) -> Result<AlgorithmIdentifierOwned, Error> {
    match issuer.algorithm.oid {
        RSA => Ok(AlgorithmIdentifierOwned {
            oid: RSA_SHA256,
            parameters: Some(Any::null()),
        }),
        EC => Ok(AlgorithmIdentifierOwned {
            oid: ECDSA_SHA256,
            parameters: None,
        }),
        _ => Err(Error::Key),
    }
}
fn common_name(name: &str, organization: Option<&str>) -> Result<Name, Error> {
    if !hostname(name) || name.len() > MAX_NAME {
        return Err(Error::Name);
    }
    // RFC 4514 writes the last RDN first.
    let text = match organization {
        Some(organization) => format!("CN={name},O={organization}"),
        None => format!("CN={name}"),
    };
    Name::from_str(&text).map_err(|_| Error::Name)
}
fn dns(name: &str) -> Result<SubjectAltName, Error> {
    let name = Ia5String::new(name).map_err(|_| Error::Name)?;
    Ok(SubjectAltName(vec![GeneralName::DnsName(name)]))
}
/// RFC 5280 4.2.1.2, method 1.
fn key_identifier(spki: &SubjectPublicKeyInfoOwned) -> Result<OctetString, Error> {
    let digest = Sha1::digest(spki.subject_public_key.raw_bytes());
    OctetString::new(digest.to_vec()).map_err(|_| Error::Encoding)
}
fn time(unix_s: u64) -> Result<Time, Error> {
    let date =
        DateTime::from_unix_duration(Duration::from_secs(unix_s)).map_err(|_| Error::Encoding)?;
    if date.year() < 2050 {
        let time = UtcTime::from_date_time(date).map_err(|_| Error::Encoding)?;
        Ok(Time::UtcTime(time))
    } else {
        Ok(Time::GeneralTime(GeneralizedTime::from_date_time(date)))
    }
}
fn tbs(
    issuer_key: &SubjectPublicKeyInfoOwned,
    issuer: Name,
    subject: Name,
    spki: SubjectPublicKeyInfoOwned,
    extensions: Vec<Extension>,
    issue: Issue,
) -> Result<Vec<u8>, Error> {
    let mut serial = issue.serial;
    serial[0] |= 0x80; // 128 bits, never zero
    let until = issue
        .unix_s
        .checked_add(DAYS * 86400)
        .ok_or(Error::Encoding)?;
    TbsFields {
        version: Version::V3,
        serial_number: SerialNumber::new(&serial).map_err(|_| Error::Encoding)?,
        signature: signature_algorithm(issuer_key)?,
        issuer,
        validity: Validity::new(time(issue.unix_s)?, time(until)?),
        subject,
        subject_public_key_info: spki,
        extensions: (!extensions.is_empty()).then_some(extensions),
    }
    .to_der()
    .map_err(|_| Error::Encoding)
}

/// RFC 5280's TBSCertificate without the unique identifiers, which x509-cert 0.3 builds only
/// through a signer it holds itself.
#[derive(Sequence)]
struct TbsFields {
    #[asn1(context_specific = "0", default = "Default::default")]
    version: Version,
    serial_number: SerialNumber,
    signature: AlgorithmIdentifierOwned,
    issuer: Name,
    validity: Validity,
    subject: Name,
    subject_public_key_info: SubjectPublicKeyInfoOwned,
    #[asn1(context_specific = "3", tag_mode = "EXPLICIT", optional = "true")]
    extensions: Option<Vec<Extension>>,
}
/// RFC 5280's Certificate, around the `tbs` as it was signed.
#[derive(Sequence)]
struct CertificateFields<'a> {
    tbs_certificate: AnyRef<'a>,
    signature_algorithm: AlgorithmIdentifierOwned,
    signature: BitString,
}
