// The CA appliances trust, and the TLS server options they need. The module builds the
// certificates; keys and signatures are Node's, so no key enters it.
//
//   const authority = await Authority.generate(engine, 'rusthinq.lan');
//   store(authority.certificatePem, authority.privateKeyPem);   // later: Authority.load
//   tls.createServer(tlsOptions(authority, 'rusthinq.lan'), (socket) => host.serve(socket));
//
// After a trap give it the new engine: `authority.engine = engine`.
import { X509Certificate, createPrivateKey, createPublicKey, generateKeyPair, generateKeyPairSync, randomBytes, sign, verify } from 'node:crypto';
import { createSecureContext } from 'node:tls';
import { promisify } from 'node:util';

const base64 = (bytes) => Buffer.from(bytes).toString('base64');
const spki = (key) => base64(key.export({ type: 'spki', format: 'der' }));
const pem = (b64) => `-----BEGIN CERTIFICATE-----\n${b64.match(/.{1,64}/g).join('\n')}\n-----END CERTIFICATE-----\n`;
const issue = () => ({ serial: base64(randomBytes(16)), unix_s: Math.floor(Date.now() / 1000) });

export class Authority {
  /** @type {import('./rusthinq-wasm.mjs').RusthinqWasm} */
  engine;
  #key;
  #certificate;

  constructor(engine, certificate, key) {
    this.engine = engine;
    this.#certificate = certificate;
    this.#key = key;
  }

  /** A new CA, with an RSA key as the daemon's. Keep its PEMs: appliances trust only this one. */
  static async generate(engine, name, { bits = 2048 } = {}) {
    const { publicKey, privateKey } = await promisify(generateKeyPair)('rsa', { modulusLength: bits });
    const { tbs } = engine.call('cert_authority', { name, spki: spki(publicKey), ...issue() });
    return Authority.load(engine, pem(join(engine, tbs, privateKey)), privateKey.export({ type: 'pkcs8', format: 'pem' }));
  }

  /** Exactly this material; throws when it is not a valid CA with its key. */
  static load(engine, certificatePem, privateKeyPem) {
    const certificate = new X509Certificate(certificatePem);
    const key = createPrivateKey(privateKeyPem);
    if (!certificate.checkPrivateKey(key)) throw new Error('CA key/certificate mismatch');
    if (!['rsa', 'ec'].includes(key.asymmetricKeyType)) throw new Error('not an RSA or EC key');
    const now = Date.now();
    if (!certificate.ca || !certificate.verify(createPublicKey(key)) || now < Date.parse(certificate.validFrom) || now > Date.parse(certificate.validTo)) {
      throw new Error('invalid or expired certificate authority');
    }
    return new Authority(engine, certificate, key);
  }

  get certificatePem() { return pem(base64(this.#certificate.raw)); }
  get privateKeyPem() { return this.#key.export({ type: 'pkcs8', format: 'pem' }); }

  /** A server certificate for a name, with its chain and a key of its own (P-256). */
  server(name) {
    const { publicKey, privateKey } = generateKeyPairSync('ec', { namedCurve: 'P-256' });
    const { tbs } = this.engine.call('cert_server', { ca: base64(this.#certificate.raw), name, spki: spki(publicKey), ...issue() });
    return { cert: pem(join(this.engine, tbs, this.#key)) + this.certificatePem, key: privateKey.export({ type: 'pkcs8', format: 'pem' }) };
  }

  /** An appliance's certificate (PEM) for its request (PEM). Throws for a request it did not sign. */
  sign(csrPem) {
    const made = this.engine.call('cert_client', { ca: base64(this.#certificate.raw), csr_pem: csrPem, ...issue() });
    const bytes = (b64) => Buffer.from(b64, 'base64');
    const key = createPublicKey({ key: bytes(made.spki), format: 'der', type: 'spki' });
    const { modulusLength = 0 } = key.asymmetricKeyDetails ?? {};
    if (modulusLength > 8192 || !verify(made.digest, bytes(made.info), key, bytes(made.signature))) {
      throw new Error('the request is not signed by its key');
    }
    return pem(join(this.engine, made.tbs, this.#key));
  }
}

function join(engine, tbs, key) {
  const signature = base64(sign('sha256', Buffer.from(tbs, 'base64'), key));
  return engine.call('cert_assemble', { tbs, signature }).der;
}

/** Distinct names a server mints for; beyond it, the default certificate (as the daemon). */
const MAX_NAMES = 64;

/**
 * Options for `tls.createServer`: TLS 1.0 and the old suites some appliances need, and a
 * certificate for whatever name is asked for (DNAT setups keep the appliance's LG names).
 * Appliances that name none get `hostname`'s.
 */
export function tlsOptions(authority, hostname) {
  const policy = { minVersion: 'TLSv1', ciphers: 'DEFAULT:@SECLEVEL=0', honorCipherOrder: true };
  const fallback = { ...authority.server(hostname), ...policy };
  const contexts = new Map();
  const context = (name) => {
    const known = contexts.get(name);
    if (known || contexts.size >= MAX_NAMES) return known;
    const made = createSecureContext({ ...authority.server(name), ...policy });
    contexts.set(name, made);
    return made;
  };
  return {
    ...fallback,
    handshakeTimeout: 10_000,
    SNICallback(name, done) {
      let found;
      try {
        found = context(name.toLowerCase());
      } catch {
        // Not a hostname, or the engine is gone: the default certificate.
      }
      done(null, found);
    },
  };
}
