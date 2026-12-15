// node --test crates/wasm/rusthinq-wasm/js/authority.test.mjs   (RUSTHINQ_WASM as in test.mjs)
// That the certificates are the daemon's is rusthinq-server/tests/certificate_parity.rs.
import assert from 'node:assert/strict';
import { X509Certificate, createPublicKey, generateKeyPairSync, randomBytes, sign } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import tls from 'node:tls';
import { Authority, tlsOptions } from './authority.mjs';
import { RusthinqError, RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const needsWasm = { skip: !module && 'RUSTHINQ_WASM not set' };
const engineOf = () => RusthinqWasm.load(module);

const der = (tag, ...parts) => {
  const body = Buffer.concat(parts);
  const size = body.length < 128 ? Buffer.from([body.length])
    : body.length < 256 ? Buffer.from([0x81, body.length]) : Buffer.from([0x82, body.length >> 8, body.length & 255]);
  return Buffer.concat([Buffer.from([tag]), size, body]);
};
/** A CSR with an empty subject, made by hand: Node cannot make one. */
function csr(pair, { tamper = false } = {}) {
  const info = der(0x30, Buffer.from([2, 1, 0]), der(0x30), pair.publicKey.export({ type: 'spki', format: 'der' }), Buffer.from([0xa0, 0]));
  const signature = sign('sha256', info, pair.privateKey);
  if (tamper) signature[10] ^= 1;
  const oid = pair.publicKey.asymmetricKeyType === 'rsa' ? '300d06092a864886f70d01010b0500' : '300a06082a8648ce3d040302';
  const body = der(0x30, info, Buffer.from(oid, 'hex'), der(0x03, Buffer.from([0]), signature)).toString('base64');
  return `-----BEGIN CERTIFICATE REQUEST-----\n${body.match(/.{1,64}/g).join('\n')}\n-----END CERTIFICATE REQUEST-----\n`;
}
const pairs = {
  rsa: () => generateKeyPairSync('rsa', { modulusLength: 2048 }),
  ec: () => generateKeyPairSync('ec', { namedCurve: 'P-256' }),
};

async function serve(authority) {
  const server = tls.createServer(tlsOptions(authority, 'rusthinq.lan'), (socket) => socket.on('error', () => {}));
  server.on('tlsClientError', () => {});
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const connect = (options = {}) => new Promise((resolve, reject) => {
    const socket = tls.connect({ port: server.address().port, host: '127.0.0.1', ca: authority.certificatePem, ciphers: 'DEFAULT:@SECLEVEL=0', minVersion: 'TLSv1', ...options }, () => {
      const result = { protocol: socket.getProtocol(), authorized: socket.authorized, names: socket.getPeerCertificate().subjectaltname, serial: socket.getPeerCertificate().serialNumber };
      socket.destroy();
      resolve(result);
    });
    socket.on('error', reject);
  });
  return { connect, close: () => server.close() };
}

test('a server answers any name, over every TLS version', needsWasm, async () => {
  const authority = await Authority.generate(await engineOf(), 'rusthinq.lan');
  const { connect, close } = await serve(authority);
  for (const version of ['TLSv1', 'TLSv1.2', 'TLSv1.3']) {
    const result = await connect({ servername: 'common.lgthinq.com', minVersion: version, maxVersion: version });
    assert.deepEqual([result.protocol, result.authorized, result.names], [version, true, 'DNS:common.lgthinq.com']);
  }
  const [once, again] = [await connect({ servername: 'kic.LGThinQ.com' }), await connect({ servername: 'KIC.lgthinq.com' })];
  assert.equal(once.serial, again.serial); // minted once
  // Without a name, and for one no certificate can have: the default.
  assert.equal((await connect({ checkServerIdentity: () => undefined })).names, 'DNS:rusthinq.lan');
  assert.equal((await connect({ servername: 'under_score', checkServerIdentity: () => undefined })).names, 'DNS:rusthinq.lan');
  // A root that is not ours.
  const other = await Authority.generate(authority.engine, 'rusthinq.lan');
  await assert.rejects(connect({ servername: 'a.example', ca: other.certificatePem }));
  close();
});

test('names are bounded', needsWasm, async () => {
  const authority = await Authority.generate(await engineOf(), 'rusthinq.lan');
  const { SNICallback } = tlsOptions(authority, 'rusthinq.lan');
  const ask = (name) => new Promise((resolve) => SNICallback(name, (_, context) => resolve(context)));
  for (let index = 0; index < 64; index += 1) assert.ok(await ask(`n${index}.example`));
  assert.equal(await ask('n64.example'), undefined);
  assert.ok(await ask('n0.example'));
});

test('the CA is kept and loaded again', needsWasm, async () => {
  const engine = await engineOf();
  const one = await Authority.generate(engine, 'rusthinq.lan');
  const two = Authority.load(await engineOf(), one.certificatePem, one.privateKeyPem);
  assert.equal(two.certificatePem, one.certificatePem);
  const leaf = new X509Certificate(two.server('a.example').cert);
  assert.ok(leaf.verify(createPublicKey(one.certificatePem)));
  const other = await Authority.generate(engine, 'rusthinq.lan');
  assert.throws(() => Authority.load(engine, one.certificatePem, other.privateKeyPem), /mismatch/);
  const { cert, key } = one.server('a.example');
  assert.throws(() => Authority.load(engine, cert, key), /authority/); // a leaf is no CA
  assert.throws(() => Authority.load(engine, 'x', one.privateKeyPem));
});

test('appliance certificates', needsWasm, async () => {
  const authority = await Authority.generate(await engineOf(), 'rusthinq.lan');
  for (const make of Object.values(pairs)) {
    const pair = make();
    const certificate = new X509Certificate(authority.sign(csr(pair)));
    assert.ok(certificate.checkPrivateKey(pair.privateKey));
    assert.ok(certificate.verify(createPublicKey(authority.certificatePem)));
    assert.equal(certificate.ca, false);
    assert.throws(() => authority.sign(csr(pair, { tamper: true })), /not signed/);
  }
  assert.throws(() => authority.sign('x'), (error) => error instanceof RusthinqError && error.kind === 'certificate');
});

test('bad requests are errors, not traps', needsWasm, async () => {
  const engine = await engineOf();
  const good = { name: 'a.example', spki: pairs.ec().publicKey.export({ type: 'spki', format: 'der' }).toString('base64'), serial: randomBytes(16).toString('base64'), unix_s: 1 };
  assert.ok(engine.call('cert_authority', good).tbs);
  for (const bad of [{ name: 'a b' }, { spki: 'AA==' }, { spki: '!' }, { serial: 'AA==' }, { unix_s: -1 }, { unix_s: Number.MAX_SAFE_INTEGER }]) {
    assert.throws(() => engine.call('cert_authority', { ...good, ...bad }), RusthinqError, JSON.stringify(bad));
  }
  const ed = generateKeyPairSync('ed25519').publicKey.export({ type: 'spki', format: 'der' }).toString('base64');
  assert.throws(() => engine.call('cert_authority', { ...good, spki: ed }), RusthinqError);
  assert.throws(() => engine.call('cert_assemble', { tbs: 'AA==', signature: '' }), RusthinqError);
  assert.equal(engine.trapped, null);
});
