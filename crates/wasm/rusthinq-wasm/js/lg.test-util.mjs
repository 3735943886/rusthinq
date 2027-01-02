// The simulated LG of the bridge tests: its HTTPS account API and its MQTT server.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import net from 'node:net';
import { Readable } from 'node:stream';
import { Appliance, connect, open, publish, subscribe } from './appliance.test-util.mjs';

export const api = 'https://api.example/';
export const ok = (result) => [200, { resultCode: '0000', result }];
/** LG's home list with the one home `home`; every account operation reads it first. */
export const homes = () => ok({ item: [{ homeId: 'home', currentHomeYn: 'Y' }] });
export const signIn = () => [
  ok({ uris: { empFrontBaseUri2: api, empOauthBaseUri: api }, thinq2Uri: api }),
  [200, { access_token: 'access', expires_in: 600 }],
  [200, { status: 1, account: { userNo: 'user' } }],
  ok(null),
  homes(),
];
/** `https.request` answering from `replies`, recording what was sent. */
export function fakeRequest(replies, sent) {
  return (target, { method, headers }, callback) => {
    const request = new EventEmitter();
    request.setTimeout = () => request;
    request.destroy = () => {};
    request.end = (body) => {
      sent.push({ method, url: target.href, headers, body });
      const [status, json] = replies.shift() ?? [503, {}];
      setImmediate(() => {
        const response = Readable.from([Buffer.from(JSON.stringify(json))]);
        response.statusCode = status;
        response.headers = {};
        callback(response);
      });
    };
    return request;
  };
}

/**
 * LG's MQTT side of one bridged device: provisions it, then records what it relays. With
 * `trace`, also `lg connect`, `lg closed` and `lg <topic> <cmd>` there.
 */
export class FakeLg {
  constructor({ trace = [], sub = 'clip/d/sub' } = {}) {
    this.trace = trace;
    this.sub = sub;
    this.sockets = [];
    this.received = [];
    this.server = net.createServer((socket) => this.#serve(socket));
    open.push({ close: () => this.server.close() });
  }
  listen() {
    return new Promise((resolve) => this.server.listen(0, '127.0.0.1', () => resolve(this.server.address().port)));
  }
  #serve(socket) {
    this.sockets.push(socket);
    open.push(socket);
    this.trace.push('lg connect');
    socket.on('close', () => this.trace.push('lg closed'));
    socket.on('error', () => {});
    let buffer = Buffer.alloc(0);
    socket.on('data', (data) => {
      buffer = Buffer.concat([buffer, data]);
      for (;;) {
        let length = 0, multiplier = 1, index = 1;
        for (; index < buffer.length; index += 1) {
          length += (buffer[index] & 127) * multiplier;
          multiplier *= 128;
          if (!(buffer[index] & 128)) break;
        }
        if (index >= buffer.length || buffer.length < index + 1 + length) return;
        const first = buffer[0];
        const body = buffer.subarray(index + 1, index + 1 + length);
        buffer = buffer.subarray(index + 1 + length);
        this.#packet(socket, first, body);
      }
    });
  }
  #packet(socket, first, body) {
    switch (first >> 4) {
      case 1: socket.write(Buffer.from([0x20, 2, 0, 0])); break;
      case 8: socket.write(Buffer.from([0x90, 3, body[0], body[1], 1])); break;
      case 3: {
        const topicLength = body.readUInt16BE(0);
        const topic = body.subarray(2, 2 + topicLength).toString();
        const qos = (first >> 1) & 3;
        const offset = 2 + topicLength + (qos ? 2 : 0);
        const payload = JSON.parse(body.subarray(offset).toString().replace(/\0$/, ''));
        this.received.push({ topic, payload });
        this.trace.push(`lg ${topic} ${payload.cmd}`);
        if (qos) socket.write(Buffer.from([0x40, 2, body[2 + topicLength], body[3 + topicLength]]));
        if (payload.cmd === 'preDeploy') this.command({ did: 'd', cmd: 'completeProvisioning' });
        break;
      }
      case 12: socket.write(Buffer.from([0xd0, 0])); break;
      default: break;
    }
  }
  command(payload) {
    this.sockets.at(-1).write(publish(this.sub, payload));
  }
  /** Close LG's side of the current connection. */
  drop() {
    this.sockets.at(-1).destroy();
  }
}

/**
 * The pairing file: `d` paired as incarnation 1 and enabled, served by LG on `mqttPort`. `keys`
 * (`ca_certificate`, `private_key`, `certificate`) replace placeholders the bridge refuses to
 * connect with, as an enable does.
 */
export function pairings(mqttPort, { pub = 'clip/pub', prov = 'clip/prov', sub = 'clip/d/sub' } = {}, keys = {}) {
  return Buffer.from(JSON.stringify({
    schema: 1,
    next: 1,
    records: {
      d: {
        attempt: { owner: { device: 'd', incarnation: 1, account: 'user' }, sequence: 1 },
        material: {
          platform: 'thinq2', country: 'KR', api_server: 'https://api.example',
          mqtt_server: `ssl://127.0.0.1:${mqttPort}`, ca_certificate: 'CA', private_key: 'KEY',
          certificate: 'CERT', pub_topic: pub, prov_topic: prov, sub_topic: sub, ...keys,
        },
        enabled: true,
      },
    },
  }));
}

/** A ThinQ2 appliance that provisions with a deploy the cloud session can replay. */
export async function provision(port) {
  const appliance = new Appliance(port);
  appliance.send(connect('x'));
  await appliance.next();
  appliance.send(subscribe(1, 'lime/devices/d'));
  await appliance.next();
  appliance.send(publish('clip/provisioning/devices/d', {
    did: 'd', cmd: 'deploy', kind: 'MODEL', data: { appInfo: { a: 1 }, platformInfo: { p: 1 } },
  }));
  assert.equal((await appliance.nextPublish()).payload.cmd, 'completeProvisioning');
  appliance.send(publish('clip/message/devices/d', { did: 'd', cmd: 'completeProvisioning_ack' }));
  return appliance;
}

/**
 * `https.request` answering as LG's account API does, by path: sign-in, the home and its
 * device list (`devices`), and device removal, traced as `lg delete <device>`.
 */
export function lgRequest(devices, trace) {
  const reply = (url, body) => {
    const path = new URL(url).pathname;
    if (path.endsWith('/oauth2/token')) return [200, { access_token: 'access', expires_in: 3600 }];
    if (path.endsWith('/users/profile')) return [200, { status: 1, account: { userNo: 'user' } }];
    if (path.endsWith('/service/users/client')) return ok(null);
    if (path.endsWith('/service/homes')) return homes();
    if (path.endsWith('/service/homes/home')) return ok({ devices: devices.map((deviceId) => ({ deviceId })) });
    if (path.endsWith('/devices/delete')) {
      const device = JSON.parse(body).item[0].deviceId;
      trace.push(`lg delete ${device}`);
      const at = devices.indexOf(device);
      if (at >= 0) devices.splice(at, 1);
      return ok(null);
    }
    return ok({ uris: { empFrontBaseUri2: api, empOauthBaseUri: api }, thinq2Uri: api });
  };
  return (target, { method, headers }, callback) => {
    const request = new EventEmitter();
    request.setTimeout = () => request;
    request.destroy = () => {};
    request.end = (body) => {
      const [status, json] = reply(target.href, body);
      setImmediate(() => {
        const response = Readable.from([Buffer.from(JSON.stringify(json))]);
        response.statusCode = status;
        response.headers = {};
        callback(response);
      });
    };
    return request;
  };
}
