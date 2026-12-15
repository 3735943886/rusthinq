// The HTTPS port's front door, as the daemon's: a firmware download LG pointed an appliance to
// is relayed, untouched, to LG's real server, and everything else goes to `server` (the
// `https`/`tls` server answering appliances, `tlsOptions`). The module decides
// (`host.firmwareRoute`, `rusthinq_cloud::firmware`); this reads the ClientHello and pipes.
//
//   const local = node_https.createServer(tlsOptions(authority, name), https(authority, ...));
//   frontDoor(host, local).listen(443);
//
// `connect(host)` opens the TCP connection to LG's real `host`:443. The default resolves with
// the system's resolver; where the network's DNS points LG's names at this host (rather than
// redirecting their addresses), give one that resolves elsewhere, or downloads loop back here.
import net from 'node:net';

/**
 * @param {{ firmwareRoute(hello: Buffer): object, firmwareHandshake(name: string, ok: boolean): object }} host
 * @param {import('node:tls').Server} server
 */
export function frontDoor(host, server, {
  connect = (name) => net.connect(443, name),
  timeout,
  onDiagnostic = () => {},
} = {}) {
  // The core's limits; `timeout` replaces its (tests).
  const limits = host.firmwareLimits();
  const MAX_RELAYS = limits.relays;
  timeout ??= limits.timeout_ms;
  // What each connection handed to `server` asked for, until its handshake ends: with
  // `secureConnection`, or with the connection closing first.
  const names = new Map();
  const key = (socket) => `${socket.remoteAddress}:${socket.remotePort}`;
  const ended = (name, ok) => {
    try {
      const { error } = host.firmwareHandshake(name, ok);
      if (error) onDiagnostic(`firmware: handshake for ${name} not recorded: ${error}`);
    } catch (error) {
      onDiagnostic(`firmware: ${error?.message ?? error}`);
    }
  };
  server.on('secureConnection', (socket) => {
    const id = key(socket);
    const name = names.get(id);
    if (name === undefined) return;
    names.delete(id);
    ended(name, true);
  });
  let relays = 0;

  const relay = (socket, hello, name) => {
    if (relays >= MAX_RELAYS) {
      onDiagnostic(`firmware: relay to ${name} refused: ${MAX_RELAYS} already open`);
      return socket.destroy();
    }
    relays += 1;
    let done = false;
    const remote = connect(name);
    const finish = (error) => {
      if (done) return;
      done = true;
      relays -= 1;
      if (error) onDiagnostic(`firmware: relay to ${name} failed: ${error?.message ?? error}`);
      socket.destroy();
      remote.destroy();
    };
    remote.setTimeout(timeout, () => finish(new Error('connect timed out')));
    remote.once('connect', () => {
      remote.setTimeout(0);
      remote.write(hello);
      socket.pipe(remote);
      remote.pipe(socket);
      socket.resume();
    });
    remote.on('error', finish);
    socket.on('error', finish);
    remote.on('close', () => finish());
    socket.on('close', () => finish());
  };

  return net.createServer((socket) => {
    let hello = Buffer.alloc(0);
    socket.on('error', () => {});
    socket.setTimeout(timeout, () => socket.destroy());
    const read = (chunk) => {
      hello = Buffer.concat([hello, chunk]);
      let route;
      try {
        route = host.firmwareRoute(hello);
      } catch (error) {
        onDiagnostic(`firmware: ${error?.message ?? error}`);
        return socket.destroy();
      }
      if (route.incomplete) return;
      socket.off('data', read);
      socket.pause();
      socket.setTimeout(0);
      if (route.refuse) return socket.destroy();
      if (route.relay) return relay(socket, hello, route.relay);
      if (route.local) {
        const id = key(socket);
        const name = route.local;
        names.set(id, name);
        socket.once('close', () => {
          if (names.get(id) !== name) return;
          names.delete(id);
          ended(name, false);
        });
      }
      socket.unshift(hello);
      server.emit('connection', socket);
    };
    socket.on('data', read);
  });
}
