// A simulated ThinQ2 appliance on a plain TCP socket, for the tests.
import assert from 'node:assert/strict';
import net from 'node:net';
import { afterEach } from 'node:test';

function frame(first, body) {
  const length = [];
  let n = body.length;
  do {
    let byte = n % 128;
    n = Math.floor(n / 128);
    if (n > 0) byte |= 0x80;
    length.push(byte);
  } while (n > 0);
  return Buffer.concat([Buffer.from([first, ...length]), Buffer.from(body)]);
}
const string = (text) => {
  const bytes = Buffer.from(text);
  return Buffer.concat([Buffer.from([bytes.length >> 8, bytes.length & 255]), bytes]);
};
export const connect = (client, keepAlive = 60) => frame(0x10, Buffer.concat([
  Buffer.from([0, 4, 0x4d, 0x51, 0x54, 0x54, 4, 2, keepAlive >> 8, keepAlive & 255]), string(client),
]));
export const subscribe = (id, filter) => frame(0x82, Buffer.concat([Buffer.from([id >> 8, id & 255]), string(filter), Buffer.from([0])]));
export const publish = (topic, payload) => frame(0x30, Buffer.concat([string(topic), Buffer.from(JSON.stringify(payload))]));

/** Closed after each test. */
export const open = [];
afterEach(() => {
  for (const handle of open.splice(0)) handle.destroy?.() ?? handle.close?.();
});

/** An appliance: writes frames, reads packets in order. */
export class Appliance {
  constructor(port) {
    this.socket = net.connect(port, '127.0.0.1');
    open.push(this.socket);
    this.buffer = Buffer.alloc(0);
    this.waiting = [];
    this.packets = [];
    this.closed = new Promise((resolve) => this.socket.on('close', resolve));
    this.socket.on('data', (data) => {
      this.buffer = Buffer.concat([this.buffer, data]);
      for (;;) {
        let length = 0, multiplier = 1, index = 1;
        for (; index < this.buffer.length; index += 1) {
          length += (this.buffer[index] & 127) * multiplier;
          multiplier *= 128;
          if (!(this.buffer[index] & 128)) break;
        }
        if (index >= this.buffer.length || this.buffer.length < index + 1 + length) return;
        const packet = { first: this.buffer[0], body: this.buffer.subarray(index + 1, index + 1 + length) };
        this.buffer = this.buffer.subarray(index + 1 + length);
        const waiter = this.waiting.shift();
        if (waiter) waiter(packet); else this.packets.push(packet);
      }
    });
  }
  send(bytes) { this.socket.write(bytes); }
  next() {
    const packet = this.packets.shift();
    if (packet) return Promise.resolve(packet);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('no packet')), 3000);
      this.waiting.push((value) => { clearTimeout(timer); resolve(value); });
    });
  }
  async nextPublish() {
    const { first, body } = await this.next();
    assert.equal(first >> 4, 3, 'a PUBLISH');
    const topicLength = body.readUInt16BE(0);
    return { topic: body.subarray(2, 2 + topicLength).toString(), payload: JSON.parse(body.subarray(2 + topicLength).toString()) };
  }
}

export const waitFor = async (check, what = 'condition') => {
  for (let i = 0; i < 300 && !check(); i += 1) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(check(), `${what} not reached`);
};
export async function provision(port, did) {
  const appliance = new Appliance(port);
  appliance.send(connect('x'));
  await appliance.next();
  appliance.send(subscribe(1, `lime/devices/${did}`));
  await appliance.next();
  appliance.send(publish(`clip/provisioning/devices/${did}`, { did, cmd: 'deploy', kind: 'MODEL', data: {} }));
  assert.equal((await appliance.nextPublish()).payload.cmd, 'completeProvisioning');
  appliance.send(publish(`clip/message/devices/${did}`, { did, cmd: 'completeProvisioning_ack' }));
  return appliance;
}
export const packet = (did, data) => publish(`clip/message/devices/${did}`, { did, cmd: 'device_packet', type: 2, data });
