// node --test crates/wasm/rusthinq-wasm/js/https.test.mjs   (RUSTHINQ_WASM as in test.mjs)
// The answers themselves are rusthinq-protocol's tests (provisioning, thinq1_http), which the daemon shares.
import assert from 'node:assert/strict';
import { X509Certificate, generateKeyPairSync, sign } from 'node:crypto';
import { readFileSync } from 'node:fs';
import nodeHttps from 'node:https';
import { test } from 'node:test';
import { Authority, tlsOptions } from './authority.mjs';
import { https } from './https.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const needsWasm = { skip: !module && 'RUSTHINQ_WASM not set' };

const der = (tag, ...parts) => {
  const body = Buffer.concat(parts);
  const size = body.length < 128 ? Buffer.from([body.length])
    : body.length < 256 ? Buffer.from([0x81, body.length]) : Buffer.from([0x82, body.length >> 8, body.length & 255]);
  return Buffer.concat([Buffer.from([tag]), size, body]);
};
function csr(pair) {
  const info = der(0x30, Buffer.from([2, 1, 0]), der(0x30), pair.publicKey.export({ type: 'spki', format: 'der' }), Buffer.from([0xa0, 0]));
  const oid = Buffer.from('300a06082a8648ce3d040302', 'hex');
  const body = der(0x30, info, oid, der(0x03, Buffer.from([0]), sign('sha256', info, pair.privateKey))).toString('base64');
  return `-----BEGIN CERTIFICATE REQUEST-----\n${body.match(/.{1,64}/g).join('\n')}\n-----END CERTIFICATE REQUEST-----\n`;
}

async function serve(t, options) {
  const engine = await RusthinqWasm.load(module);
  const authority = await Authority.generate(engine, 'rusthinq.lan');
  const unhandled = [];
  const metadata = [];
  const handle = https(authority, { hostname: 'rusthinq.lan', https_port: 443, mqtts_port: 8883 }, {
    onUnhandled: (request) => unhandled.push(request), onMetadata: (m) => metadata.push(m), ...options,
  });
  const server = nodeHttps.createServer(tlsOptions(authority, 'rusthinq.lan'), handle);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const ask = (method, path, { body, headers = {} } = {}) => new Promise((resolve, reject) => {
    const request = nodeHttps.request({
      host: '127.0.0.1', port: server.address().port, method, path, servername: 'common.lgthinq.com',
      ca: authority.certificatePem, headers: { host: 'common.lgthinq.com', ...headers }, agent: false,
    }, (response) => {
      const parts = [];
      response.on('data', (part) => parts.push(part));
      response.on('end', () => {
        const text = Buffer.concat(parts).toString();
        const json = text && response.headers['content-type'] === 'application/json' ? JSON.parse(text) : undefined;
        resolve({ status: response.statusCode, type: response.headers['content-type'], json, text });
      });
    });
    request.on('error', reject);
    request.end(body);
  });
  return { authority, ask, unhandled, metadata };
}

test('route, root and an appliance certificate over HTTPS', needsWasm, async (t) => {
  const { authority, ask, unhandled } = await serve(t);
  const route = await ask('GET', '/route');
  assert.deepEqual(route.json, { resultCode: '0000', result: { apiServer: 'https://rusthinq.lan:443', mqttServer: 'ssl://rusthinq.lan:8883' } });
  assert.equal((await ask('GET', '/route/certificate?name=aws-iot')).json.result.certificatePem, authority.certificatePem);
  assert.equal((await ask('POST', '/route')).status, 405);

  const pair = generateKeyPairSync('ec', { namedCurve: 'P-256' });
  const json = { 'content-type': 'application/json' };
  const issued = await ask('POST', '/device/dev%201/certificate', { body: JSON.stringify({ csr: csr(pair) }), headers: json });
  assert.equal(issued.json.resultCode, '0000');
  const cert = new X509Certificate(issued.json.result.certificatePem);
  assert.ok(cert.verify(new X509Certificate(authority.certificatePem).publicKey));
  assert.ok(cert.publicKey.equals(pair.publicKey));

  assert.deepEqual((await ask('POST', '/device/d/certificate', { body: '{"csr":"junk"}', headers: json })), { status: 200, type: 'application/json', json: { resultCode: '9999' }, text: '{"resultCode":"9999"}' });
  assert.equal((await ask('POST', '/device/d/certificate', { body: '{}', headers: json })).status, 422);
  assert.equal((await ask('POST', '/device/d/certificate', { body: '{}', headers: { 'content-type': 'text/plain' } })).status, 415);

  const other = await ask('GET', '/other?y=1');
  assert.deepEqual([other.status, other.type, other.json], [200, 'text/xml;charset=utf-8', undefined]);
  assert.deepEqual(unhandled, [{ method: 'GET', path: '/other', host: 'common.lgthinq.com' }]);
});

test('bodies are bounded in size and time', needsWasm, async (t) => {
  const { ask } = await serve(t, { timeout: 200 });
  const json = { 'content-type': 'application/json' };
  const big = 'x'.repeat(65537);
  assert.equal((await ask('POST', '/device/d/certificate', { body: big, headers: json })).status, 413);
  // Chunked, so the length is only known while reading.
  const chunked = { ...json, 'transfer-encoding': 'chunked' };
  assert.equal((await ask('POST', '/device/d/certificate', { body: big, headers: chunked })).status, 413);
});

test('ThinQ1 XML: metadata is handed on, the time is told', needsWasm, async (t) => {
  const { ask, metadata } = await serve(t);
  const xml = (inner) => `<?xml version="1.0"?><lgedmRoot>${inner}</lgedmRoot>`;
  const headers = { 'x-lgedm-deviceid': 'thinq1-device', 'x-lgedm-devicetype': '201', 'content-type': 'text/xml' };
  const total = '/lgehadm/api/Device/TotalDeviceInfoSvc';
  const info = await ask('POST', total, { body: xml('<modelName>F1234</modelName><modelId>ID</modelId><swVersion>1.0</swVersion>'), headers });
  assert.equal(info.status, 200);
  assert.match(info.text, /<returnCd>0000<\/returnCd>/);
  assert.deepEqual(metadata, [{ device_id: 'thinq1-device', model_name: 'F1234', device_type: '201', model_id: 'ID', sw_version: '1.0' }]);
  const time = await ask('POST', total, { body: xml('<itemList><item>THINQ_TIME_SYNC_URI</item></itemList>'), headers });
  const year = new Date().getUTCFullYear();
  assert.match(time.text, new RegExp(`<elementValue>${year}-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d</elementValue>`));
  assert.equal((await ask('POST', total, { body: 'not xml', headers })).status, 400);
  assert.equal((await ask('POST', total, { body: xml(''), headers: { 'content-type': 'text/xml' } })).status, 400);
  assert.equal((await ask('GET', total, { headers })).status, 405);
  const unknown = await ask('GET', '/lgehadm/other');
  assert.deepEqual([unknown.status, unknown.json], [200, {}]);
});

test('metadata that cannot be taken is a 503', needsWasm, async (t) => {
  const { ask } = await serve(t, { onMetadata: () => { throw new Error('full'); } });
  const headers = { 'x-lgedm-deviceid': 'd', 'x-lgedm-devicetype': '201' };
  const body = '<lgedmRoot><modelName>F1234</modelName></lgedmRoot>';
  assert.equal((await ask('POST', '/lgehadm/api/Device/TotalDeviceInfoSvc', { body, headers })).status, 503);
});
