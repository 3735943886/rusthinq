//! Certificates (`rusthinq-certificates`) for a host that makes keys and signatures:
//!
//! - `cert_authority {name, spki, serial, unix_s}` → `{tbs}`: a self-signed CA.
//! - `cert_server {ca, name, spki, serial, unix_s}` → `{tbs}`: a leaf for a served name.
//! - `cert_client {ca, csr_pem, serial, unix_s}` → `{tbs, info, signature, spki, digest}`. The
//!   host must verify `signature` over `info` with `spki` and `digest` before it signs.
//! - `cert_assemble {tbs, signature}` → `{der}`. The signature is SHA-256 with the CA's key
//!   (PKCS #1 v1.5, or ECDSA as DER).
//!
//! Binary fields are base64: `spki`, `ca`, `tbs` and `der` DER, `serial` 16 random bytes.

use crate::{Failure, failure, invalid, string, unsigned};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rusthinq_certificates::{Error, Issue, assemble, authority, client, server};
use serde_json::{Map, Value, json};

pub(crate) fn dispatch(op: &str, request: &Map<String, Value>) -> Option<Result<Value, Failure>> {
    Some(match op {
        "cert_authority" => new_authority(request),
        "cert_server" => new_server(request),
        "cert_client" => new_client(request),
        "cert_assemble" => join(request),
        _ => return None,
    })
}

fn bytes(request: &Map<String, Value>, name: &str) -> Result<Vec<u8>, Failure> {
    STANDARD
        .decode(string(request, name)?)
        .map_err(|_| invalid(format!("`{name}` is not base64")))
}
fn issue(request: &Map<String, Value>) -> Result<Issue, Failure> {
    Ok(Issue {
        serial: bytes(request, "serial")?
            .try_into()
            .map_err(|_| invalid("`serial` must be 16 bytes"))?,
        unix_s: unsigned(request, "unix_s")?,
    })
}
fn refused(error: Error) -> Failure {
    let message = match error {
        Error::Name => "not a name a certificate can have",
        Error::Key => "not an RSA or EC public key",
        Error::Authority => "not a CA certificate with an RSA or EC key",
        Error::Request => "not a certificate request",
        Error::Encoding => "cannot be encoded",
    };
    failure("certificate", message)
}

fn new_authority(request: &Map<String, Value>) -> Result<Value, Failure> {
    let name = string(request, "name")?;
    let tbs = authority(name, &bytes(request, "spki")?, issue(request)?).map_err(refused)?;
    Ok(json!({ "tbs": STANDARD.encode(tbs) }))
}
fn new_server(request: &Map<String, Value>) -> Result<Value, Failure> {
    let name = string(request, "name")?;
    let (ca, spki) = (bytes(request, "ca")?, bytes(request, "spki")?);
    let tbs = server(&ca, name, &spki, issue(request)?).map_err(refused)?;
    Ok(json!({ "tbs": STANDARD.encode(tbs) }))
}
fn new_client(request: &Map<String, Value>) -> Result<Value, Failure> {
    let csr = string(request, "csr_pem")?;
    let made = client(&bytes(request, "ca")?, csr, issue(request)?).map_err(refused)?;
    Ok(json!({
        "tbs": STANDARD.encode(made.tbs),
        "info": STANDARD.encode(made.info),
        "signature": STANDARD.encode(made.signature),
        "spki": STANDARD.encode(made.spki),
        "digest": made.digest,
    }))
}
fn join(request: &Map<String, Value>) -> Result<Value, Failure> {
    let der = assemble(&bytes(request, "tbs")?, &bytes(request, "signature")?).map_err(refused)?;
    Ok(json!({ "der": STANDARD.encode(der) }))
}
