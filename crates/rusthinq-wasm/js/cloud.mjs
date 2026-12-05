// The LG side of the bridge for Node: what rusthinq-wasm's `lg_*` ops ask the host for.
// HTTPS, randomness, keys, signatures, RSA and X.509 checks answer `lg_effect`; LG's TLS
// connections serve `lg_connect`, `lg_write` and `lg_close`. RuntimeHost (`runtime.mjs`)
// drives both; the core decides everything else.
//
// HTTPS follows the daemon's client: https only, no redirects followed, 10 s to connect, 15 s
// in all unless the request says less, and at most 1 MiB either way. A failed status is
// answered with whatever was read.
import crypto from 'node:crypto';
import https from 'node:https';
import net from 'node:net';
import tls from 'node:tls';

const LIMIT = 1_048_576;
const base64 = (bytes) => Buffer.from(bytes).toString('base64');
const fromBase64 = (text) => Buffer.from(text, 'base64');

/** One HTTPS exchange: `{response: {status, body}}` or `{error: {kind}}`. */
export function send({ method, url, headers, body, timeout_ms }, { request = https.request } = {}) {
  let target;
  try {
    target = new URL(url);
  } catch {
    return Promise.resolve({ error: { kind: 'invalid_input' } });
  }
  if (target.protocol !== 'https:' || (body != null && Buffer.byteLength(body) > LIMIT)) {
    return Promise.resolve({ error: { kind: 'invalid_input' } });
  }
  const limit = Math.min(timeout_ms ?? 15_000, 15_000);
  return new Promise((resolve) => {
    let settled = false;
    const done = (answer) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      req.destroy();
      resolve(answer);
    };
    const timer = setTimeout(() => done({ error: { kind: 'network' } }), limit);
    const req = request(target, { method, headers: Object.fromEntries(headers) }, (response) => {
      const status = response.statusCode;
      const success = status >= 200 && status < 300;
      const chunks = [];
      let size = 0;
      const declared = Number(response.headers['content-length']);
      if (success && declared > LIMIT) {
        done({ error: { kind: 'response_exceeded' } });
        return;
      }
      response.on('data', (chunk) => {
        if (chunk.length > LIMIT - size) {
          // A failed status is answered with what was read.
          done(success ? { error: { kind: 'response_exceeded' } } : { response: { status, body: base64(Buffer.concat(chunks)) } });
          return;
        }
        size += chunk.length;
        chunks.push(chunk);
      });
      response.on('end', () => done({ response: { status, body: base64(Buffer.concat(chunks)) } }));
      response.on('error', () => done(success ? { error: { kind: 'network' } } : { response: { status, body: base64(Buffer.concat(chunks)) } }));
    });
    req.setTimeout(10_000, () => done({ error: { kind: 'network' } }));
    req.on('error', () => done({ error: { kind: 'network' } }));
    req.end(body ?? undefined);
  });
}

/** The PEM blocks of a certificate chain, 1 to 16 of them, at most 64 KiB. */
function certificates(pem) {
  if (typeof pem !== 'string' || pem.length > 65536) throw new Error('invalid certificates');
  const blocks = pem.match(/-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/g) ?? [];
  if (blocks.length === 0 || blocks.length > 16) throw new Error('invalid certificates');
  return blocks.map((block) => new crypto.X509Certificate(block));
}
/** The daemon's material check: the key matches the leaf, the CA parses, and when `current`
 * the leaf is valid now. ThinQ1 material has nothing to check. */
function verifyMaterial(material, current) {
  if (!material.private_key) return;
  if (material.private_key.length > 8192) throw new Error('invalid key');
  const key = crypto.createPrivateKey(material.private_key);
  const [leaf] = certificates(material.certificate);
  certificates(material.ca_certificate);
  if (!leaf.checkPrivateKey(key)) throw new Error('key does not match');
  if (current) {
    const now = Date.now();
    if (Date.parse(leaf.validFrom) > now || Date.parse(leaf.validTo) <= now) throw new Error('not valid now');
  }
}
function publicKey(key) {
  if (typeof key !== 'string' || key.length > 8192) throw new Error('invalid key');
  return key.includes('BEGIN')
    ? crypto.createPublicKey(key)
    : crypto.createPublicKey({ key: fromBase64(key.trim()), format: 'der', type: 'spki' });
}

/** The answer to an `lg_effect` (without its id). */
export async function answer(effect, options = {}) {
  if (effect.send) return send(effect.send, options);
  if (effect.random != null) return { random: base64(crypto.randomBytes(effect.random)) };
  try {
    if (effect.key) {
      const { privateKey, publicKey: pub } = effect.key === 'p256'
        ? crypto.generateKeyPairSync('ec', { namedCurve: 'prime256v1' })
        : crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
      return {
        key: {
          private: privateKey.export({ type: 'pkcs8', format: 'pem' }),
          public: base64(pub.export({ type: 'spki', format: 'der' })),
        },
      };
    }
    if (effect.sign) {
      return { signed: base64(crypto.sign('sha256', fromBase64(effect.sign.data), effect.sign.private)) };
    }
    if (effect.encrypt) {
      const key = publicKey(effect.encrypt.key);
      if (![256, 384, 512].includes(key.asymmetricKeyDetails?.modulusLength / 8)) {
        return { error: { kind: 'invalid_input' } };
      }
      const encrypted = crypto.publicEncrypt(
        { key, padding: crypto.constants.RSA_PKCS1_PADDING }, fromBase64(effect.encrypt.plain));
      return { encrypted: base64(encrypted) };
    }
  } catch {
    return { error: { kind: effect.encrypt ? 'invalid_input' : 'crypto' } };
  }
  if (effect.verify) {
    try {
      if (effect.verify.certificates != null) certificates(effect.verify.certificates);
      else verifyMaterial(effect.verify.material, effect.verify.current);
      return {};
    } catch {
      return { error: { kind: 'invalid_response' } };
    }
  }
  throw new Error(`unknown LG effect ${Object.keys(effect).join(',')}`);
}

/**
 * LG's connections: TCP and TLS 1.2 or later, the server verified against the material's CA
 * (the system roots without one) for its host name, the client certificate presented. Each
 * reports `connected`, `data` and once `closed`, unless closed from here.
 */
export class LgSockets {
  #sockets = new Map();
  #connect;
  #report;

  /**
   * @param {(conn: number, event: {event: string, b64?: string, error?: string, rejected?: boolean}) => void} report
   * @param {{ connect?: typeof tls.connect }} options `connect` replaces `tls.connect` (tests)
   */
  constructor(report, { connect = tls.connect } = {}) {
    this.#report = report;
    this.#connect = connect;
  }

  open({ conn, host, port, ca, certificate, key }) {
    let state = 'connecting';
    let tcp = false;
    const socket = this.#connect({
      host, port,
      servername: net.isIP(host) ? undefined : host,
      ca: ca ?? undefined,
      cert: certificate ?? undefined,
      key: key ?? undefined,
      minVersion: 'TLSv1.2',
      rejectUnauthorized: true,
    });
    const entry = { socket, timer: null };
    this.#sockets.set(conn, entry);
    const end = (error, rejected = false) => {
      if (!this.#sockets.has(conn)) return;
      this.#sockets.delete(conn);
      clearTimeout(entry.timer);
      socket.destroy();
      this.#report(conn, { event: 'closed', error, rejected });
    };
    entry.timer = setTimeout(() => end('cloud TCP/TLS connect timed out'), 10_000);
    entry.timer.unref?.();
    socket.once('connect', () => { tcp = true; });
    socket.once('secureConnect', () => {
      state = 'open';
      clearTimeout(entry.timer);
      if (this.#sockets.has(conn)) this.#report(conn, { event: 'connected' });
    });
    socket.on('data', (data) => {
      if (this.#sockets.has(conn)) this.#report(conn, { event: 'data', b64: base64(data) });
    });
    socket.on('error', (error) => {
      // LG refusing the handshake stops the bridge until it is enabled again, as the daemon's.
      if (state === 'connecting') {
        end(tcp ? 'cloud TLS handshake rejected' : 'cloud TCP/TLS connect failed', tcp);
      } else {
        end(String(error?.message ?? error));
      }
    });
    socket.on('close', () => end(state === 'connecting' ? 'cloud TCP/TLS connect failed' : undefined));
  }

  write(conn, b64) {
    const entry = this.#sockets.get(conn);
    entry?.socket.write(fromBase64(b64));
  }

  close(conn) {
    const entry = this.#sockets.get(conn);
    if (!entry) return;
    this.#sockets.delete(conn);
    clearTimeout(entry.timer);
    entry.socket.destroy();
  }

  closeAll() {
    for (const conn of [...this.#sockets.keys()]) this.close(conn);
  }

  get size() {
    return this.#sockets.size;
  }
}
