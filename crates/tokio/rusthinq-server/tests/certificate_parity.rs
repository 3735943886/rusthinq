//! `rusthinq-certificates` issues the bytes OpenSSL does, and `Authority` what it builds.
mod reference;
use openssl::{
    bn::BigNum,
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::{PKey, Private},
    rsa::Rsa,
    sign::{Signer as Sign, Verifier},
    x509::{X509, X509Builder, X509NameBuilder, X509Req, extension::*},
};
use reference::Reference;
use rusthinq_certificates::{Error, Issue, assemble, authority, client, server};
use rusthinq_server::certificates::{Authority, Config, SignError, Signer};
use std::sync::Arc;

fn issue_of(cert: &X509) -> Issue {
    let serial = cert.serial_number().to_bn().unwrap().to_vec();
    let epoch = openssl::asn1::Asn1Time::from_unix(0).unwrap();
    let since = epoch.diff(cert.not_before()).unwrap();
    Issue {
        serial: serial.try_into().unwrap(),
        unix_s: since.days as u64 * 86400 + since.secs as u64,
    }
}
fn spki(cert: &X509) -> Vec<u8> {
    cert.public_key().unwrap().public_key_to_der().unwrap()
}
/// `tbs` with `cert`'s own signature must be `cert`: then every signed byte is the same.
fn same(tbs: &[u8], cert: &X509) {
    let joined = assemble(tbs, cert.signature().as_slice()).unwrap();
    assert_eq!(joined, cert.to_der().unwrap());
}
fn ec() -> PKey<Private> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
    PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap()
}
fn rsa() -> PKey<Private> {
    PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap()
}
/// A CA made elsewhere: other names, with or without a key identifier.
fn imported(key: &PKey<Private>, identifier: bool) -> Authority {
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("C", "KR").unwrap();
    name.append_entry_by_text("O", "Ünï ö, \"quoted\"").unwrap();
    name.append_entry_by_text("CN", "imported ca").unwrap();
    let name = name.build();
    let mut cert = X509Builder::new().unwrap();
    cert.set_version(2).unwrap();
    let serial = BigNum::from_u32(0x80).unwrap().to_asn1_integer().unwrap();
    cert.set_serial_number(&serial).unwrap();
    cert.set_subject_name(&name).unwrap();
    cert.set_issuer_name(&name).unwrap();
    cert.set_pubkey(key).unwrap();
    let now = openssl::asn1::Asn1Time::days_from_now(0).unwrap();
    cert.set_not_before(&now).unwrap();
    let after = openssl::asn1::Asn1Time::days_from_now(9000).unwrap(); // past 2050
    cert.set_not_after(&after).unwrap();
    cert.append_extension(BasicConstraints::new().critical().ca().build().unwrap())
        .unwrap();
    if identifier {
        let extension = SubjectKeyIdentifier::new()
            .build(&cert.x509v3_context(None, None))
            .unwrap();
        cert.append_extension(extension).unwrap();
    }
    cert.sign(key, MessageDigest::sha256()).unwrap();
    Authority::from_pem(
        &cert.build().to_pem().unwrap(),
        &key.private_key_to_pem_pkcs8().unwrap(),
    )
    .unwrap()
}
fn authorities() -> Vec<Authority> {
    vec![
        Authority::generate("rusthinq.lan", 2048).unwrap(),
        imported(&rsa(), true),
        imported(&rsa(), false),
        imported(&ec(), true),
    ]
}
fn reference(authority: &Authority) -> Reference {
    Reference {
        cert: X509::from_pem(authority.certificate_pem().as_bytes()).unwrap(),
        key: PKey::private_key_from_pem(&authority.private_key_pem().unwrap()).unwrap(),
    }
}
/// What `Authority` issued is what the crate builds, signed.
fn issued(tbs: &[u8], cert: &X509, ca: &Reference) {
    same(tbs, cert);
    assert!(cert.verify(&ca.key).unwrap());
}
fn der(authority: &Authority) -> Vec<u8> {
    X509::from_pem(authority.certificate_pem().as_bytes())
        .unwrap()
        .to_der()
        .unwrap()
}

#[test]
fn a_new_ca() {
    let tbs = |cert: &X509| authority("rusthinq.lan", &spki(cert), issue_of(cert)).unwrap();
    let cert = Reference::generate("rusthinq.lan").cert;
    same(&tbs(&cert), &cert);
    let ca = Authority::generate("rusthinq.lan", 2048).unwrap();
    let ours = reference(&ca);
    issued(&tbs(&ours.cert), &ours.cert, &ours);
    let pem = ca.certificate_pem().as_bytes();
    assert!(Authority::from_pem(pem, &ca.private_key_pem().unwrap()).is_ok());
}

#[test]
fn server_certificates() {
    for ca in authorities() {
        let reference = reference(&ca);
        for name in ["common.lgthinq.com", "a", "KIC-service.LGthinq.com"] {
            let tbs = |cert: &X509| server(&der(&ca), name, &spki(cert), issue_of(cert)).unwrap();
            let cert = reference.server(name);
            same(&tbs(&cert), &cert);
            let identity = ca.server_identity(name, Default::default()).unwrap();
            let cert = X509::from_pem(&identity.certificate_chain_pem).unwrap();
            issued(&tbs(&cert), &cert, &reference);
        }
    }
}

#[test]
fn names_openssl_refuses_are_refused() {
    let ca = Authority::generate("rusthinq.lan", 2048).unwrap();
    let key = ec().public_key_to_der().unwrap();
    let issue = Issue {
        serial: [1; 16],
        unix_s: 0,
    };
    let long = format!("{}.{}", "a".repeat(40), "b".repeat(24));
    for name in [long.as_str(), "", "a b", "a,O=x", "10.0.0.1", "*.x"] {
        assert!(ca.server_identity(name, Default::default()).is_err());
        assert_eq!(server(&der(&ca), name, &key, issue), Err(Error::Name));
    }
}

fn request(key: &PKey<Private>, digest: MessageDigest) -> Vec<u8> {
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "AWS IoT Certificate")
        .unwrap();
    name.append_entry_by_text("OU", "LG é").unwrap();
    let mut request = X509Req::builder().unwrap();
    request.set_subject_name(&name.build()).unwrap();
    request.set_pubkey(key).unwrap();
    let mut extensions = openssl::stack::Stack::new().unwrap();
    extensions
        .push(BasicConstraints::new().critical().ca().build().unwrap())
        .unwrap();
    request.add_extensions(&extensions).unwrap();
    request.sign(key, digest).unwrap();
    request.build().to_pem().unwrap()
}

#[tokio::test]
async fn appliance_certificates() {
    for ca in authorities() {
        let ca = Arc::new(ca);
        let reference = reference(&ca);
        let (signer, handle) = Signer::new(ca.clone(), Config::default()).unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let running = tokio::spawn(signer.run(stopped));
        for (key, digest, name) in [
            (rsa(), MessageDigest::sha256(), "sha256"),
            (ec(), MessageDigest::sha256(), "sha256"),
            (rsa(), MessageDigest::sha1(), "sha1"),
            (ec(), MessageDigest::sha384(), "sha384"),
        ] {
            let pem = request(&key, digest);
            let cert = reference.client(&X509Req::from_pem(&pem).unwrap());
            let text = String::from_utf8(pem).unwrap();
            let ours = client(&der(&ca), &text, issue_of(&cert)).unwrap();
            same(&ours.tbs, &cert);
            let signed = handle.sign("device", text.as_bytes()).await.unwrap();
            let signed = X509::from_pem(signed.as_bytes()).unwrap();
            let again = client(&der(&ca), &text, issue_of(&signed)).unwrap();
            issued(&again.tbs, &signed, &reference);
            assert_eq!(ours.digest, name);
            let public = PKey::public_key_from_der(&ours.spki).unwrap();
            let mut verifier = Verifier::new(digest, &public).unwrap();
            assert!(
                verifier
                    .verify_oneshot(&ours.signature, &ours.info)
                    .unwrap()
            );
            // Appliances may send other line ends, and OpenSSL's older label.
            let other = text.replace("CERTIFICATE REQUEST", "NEW CERTIFICATE REQUEST");
            for variant in [other, text.replace('\n', "\r\n"), format!("\n{text}\n\n")] {
                assert_eq!(
                    client(&der(&ca), &variant, issue_of(&cert)).as_ref(),
                    Ok(&ours)
                );
            }
        }
        stop.send(true).unwrap();
        running.await.unwrap();
    }
}

/// Requests only OpenSSL reads: the daemon still signs them, as it did.
#[tokio::test]
async fn requests_openssl_alone_reads() {
    fn tlv(tag: u8, long: bool, body: &[u8]) -> Vec<u8> {
        let length = u16::try_from(body.len()).unwrap().to_be_bytes();
        let mut out = vec![tag];
        match body.len() {
            0..=127 if !long => out.push(length[1]),
            _ => out.extend([0x82, length[0], length[1]]),
        }
        out.extend(body);
        out
    }
    let ca = Arc::new(Authority::generate("rusthinq.lan", 2048).unwrap());
    let reference = reference(&ca);
    let (signer, handle) = Signer::new(ca.clone(), Config::default()).unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(signer.run(stopped));
    let key = ec();
    // The length is overlong of: the request, its subject, its common name.
    for long in [
        [true, false, false],
        [false, true, false],
        [false, false, true],
    ] {
        let oid = tlv(6, false, &[0x55, 4, 3]);
        let name = [oid, tlv(0x0c, long[2], b"device")].concat();
        let subject = tlv(0x30, long[1], &tlv(0x31, false, &tlv(0x30, false, &name)));
        let parts = [
            vec![2, 1, 0],
            subject,
            key.public_key_to_der().unwrap(),
            vec![0xa0, 0],
        ];
        let info = tlv(0x30, false, &parts.concat());
        let mut sign = Sign::new(MessageDigest::sha256(), &key).unwrap();
        let signature = sign.sign_oneshot_to_vec(&info).unwrap();
        let algorithm = [0x30, 10, 6, 8, 0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 2];
        let bits = tlv(3, false, &[vec![0], signature].concat());
        let body = [info, algorithm.to_vec(), bits].concat();
        let request = X509Req::from_der(&tlv(0x30, long[0], &body)).unwrap();
        assert!(request.verify(&key).unwrap());
        let body = openssl::base64::encode_block(&tlv(0x30, true, &body));
        let pem = format!(
            "-----BEGIN CERTIFICATE REQUEST-----\n{}\n-----END CERTIFICATE REQUEST-----\n",
            body.as_bytes()
                .chunks(64)
                .map(|line| std::str::from_utf8(line).unwrap())
                .collect::<Vec<_>>()
                .join("\n")
        );
        let signed = handle.sign("device", pem.as_bytes()).await;
        let signed = X509::from_pem(
            signed
                .unwrap_or_else(|e| panic!("{long:?}: {e:?}"))
                .as_bytes(),
        )
        .unwrap();
        assert!(signed.verify(&reference.key).unwrap());
        assert!(signed.public_key().unwrap().public_eq(&key));
    }
    assert_eq!(
        handle.sign("device", b"junk").await,
        Err(SignError::InvalidCsr)
    );
    stop.send(true).unwrap();
    running.await.unwrap();
}

/// CAs a strict reader might refuse. Only a serial beyond RFC 5280's 20 bytes is.
#[test]
fn unusual_authorities() {
    let key = rsa();
    for (version, serial) in [
        (0, vec![1]),
        (2, vec![0xff; 20]),
        (2, vec![1; 24]),
        (2, vec![0]),
    ] {
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "odd").unwrap();
        let name = name.build();
        let mut cert = X509Builder::new().unwrap();
        cert.set_version(version).unwrap();
        let number = BigNum::from_slice(&serial).unwrap();
        cert.set_serial_number(&number.to_asn1_integer().unwrap())
            .unwrap();
        cert.set_subject_name(&name).unwrap();
        cert.set_issuer_name(&name).unwrap();
        cert.set_pubkey(&key).unwrap();
        let day = |days| openssl::asn1::Asn1Time::days_from_now(days).unwrap();
        cert.set_not_before(&day(0)).unwrap();
        cert.set_not_after(&day(9)).unwrap();
        if version == 2 {
            cert.append_extension(BasicConstraints::new().critical().ca().build().unwrap())
                .unwrap();
        }
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        let cert = cert.build();
        let pem = key.private_key_to_pem_pkcs8().unwrap();
        let ca = Authority::from_pem(&cert.to_pem().unwrap(), &pem).unwrap();
        let made = ca.server_identity("a.example", Default::default());
        assert_eq!(made.is_ok(), serial.len() <= 20, "{version} {serial:?}");
    }
}

/// Mutated requests never panic or hang (that would end a wasm host). Some are accepted that
/// OpenSSL would refuse, a subject with an odd OID for one: only the requester gets that.
#[test]
fn hostile_requests() {
    let ca = der(&Authority::generate("rusthinq.lan", 2048).unwrap());
    let issue = Issue {
        serial: [7; 16],
        unix_s: 1_800_000_000,
    };
    let pem = request(&ec(), MessageDigest::sha256());
    let good = X509Req::from_pem(&pem).unwrap().to_der().unwrap();
    let encode = |der: &[u8]| {
        let body = openssl::base64::encode_block(der);
        let lines = body.as_bytes().chunks(64);
        let lines: Vec<_> = lines.map(|l| std::str::from_utf8(l).unwrap()).collect();
        format!(
            "-----BEGIN CERTIFICATE REQUEST-----\n{}\n-----END CERTIFICATE REQUEST-----\n",
            lines.join("\n")
        )
    };
    assert!(client(&ca, &encode(&good), issue).is_ok());
    let mut accepted = 0;
    for index in 0..good.len() {
        for value in [0, 1, 0x30, 0x7f, 0x80, 0x84, 0xff, good[index] ^ 1] {
            let mut bad = good.clone();
            bad[index] = value;
            if let Ok(ours) = client(&ca, &encode(&bad), issue) {
                accepted += 1;
                assemble(&ours.tbs, b"x").unwrap();
            }
        }
        assert!(client(&ca, &encode(&good[..index]), issue).is_err());
    }
    assert!(accepted > 0);
    for text in [
        "",
        "-----BEGIN CERTIFICATE REQUEST-----",
        &"x".repeat(20000),
    ] {
        assert_eq!(client(&ca, text, issue), Err(Error::Request));
    }
    assert_eq!(
        client(b"junk", &encode(&good), issue),
        Err(Error::Authority)
    );
    assert_eq!(server(&ca, "a.example", b"junk", issue), Err(Error::Key));
    assert_eq!(assemble(b"junk", b"x"), Err(Error::Encoding));
}

#[test]
fn a_signature_made_for_tbs_verifies() {
    let key = ec();
    let public = key.public_key_to_der().unwrap();
    let issue = Issue {
        serial: [0; 16],
        unix_s: 1_800_000_000,
    };
    let tbs = authority("ca.example", &public, issue).unwrap();
    let mut sign = Sign::new(MessageDigest::sha256(), &key).unwrap();
    let signature = sign.sign_oneshot_to_vec(&tbs).unwrap();
    let cert = X509::from_der(&assemble(&tbs, &signature).unwrap()).unwrap();
    assert!(cert.verify(&key).unwrap());
    let mut far = issue;
    far.unix_s = u64::MAX;
    assert_eq!(authority("ca.example", &public, far), Err(Error::Encoding));
}

/// The bridge's certificate requests (rusthinq-cloud): the bytes OpenSSL makes of the same
/// subject and key, and a request OpenSSL verifies.
#[test]
fn bridge_requests() {
    use rusthinq_certificates::{request_info, request_pem};
    let ca = der(&Authority::generate("rusthinq.lan", 2048).unwrap());
    let issue = Issue {
        serial: [1; 16],
        unix_s: 1_800_000_000,
    };
    for (key, subject) in [
        (ec(), &[("CN", "*.clip.com"), ("O", "LGE"), ("C", "KR")][..]),
        (rsa(), &[("CN", "AWS IoT Certificate"), ("O", "Amazon")][..]),
    ] {
        let mut name = X509NameBuilder::new().unwrap();
        for (kind, value) in subject {
            name.append_entry_by_text(kind, value).unwrap();
        }
        let mut reference = X509Req::builder().unwrap();
        reference.set_subject_name(&name.build()).unwrap();
        reference.set_pubkey(&key).unwrap();
        reference.sign(&key, MessageDigest::sha256()).unwrap();
        let reference = reference.build();
        let parsed = client(
            &ca,
            &String::from_utf8(reference.to_pem().unwrap()).unwrap(),
            issue,
        )
        .unwrap();
        let info = request_info(subject, &key.public_key_to_der().unwrap()).unwrap();
        assert_eq!(info, parsed.info);
        // With OpenSSL's own signature, the whole request is OpenSSL's.
        let joined = request_pem(&info, &parsed.signature).unwrap();
        assert_eq!(
            X509Req::from_pem(joined.as_bytes())
                .unwrap()
                .to_der()
                .unwrap(),
            reference.to_der().unwrap()
        );
        assert_eq!(
            joined,
            String::from_utf8(reference.to_pem().unwrap()).unwrap()
        );
        assert_eq!(
            rusthinq_certificates::public_pem(&key.public_key_to_der().unwrap()).unwrap(),
            String::from_utf8(key.public_key_to_pem().unwrap()).unwrap()
        );
        // Signed by the host, it verifies.
        let mut signer = Sign::new(MessageDigest::sha256(), &key).unwrap();
        let signature = signer.sign_oneshot_to_vec(&info).unwrap();
        let made = X509Req::from_pem(request_pem(&info, &signature).unwrap().as_bytes()).unwrap();
        assert!(made.verify(&made.public_key().unwrap()).unwrap());
    }
    assert!(request_info(&[("OU", "x")], &ec().public_key_to_der().unwrap()).is_err());
}
