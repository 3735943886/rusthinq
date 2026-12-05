// Serve appliance connections (ThinQ2 MQTT, ThinQ1) from Node sockets through rusthinq-wasm's
// broker core.
// The sockets come from the caller: TLS (and its legacy profile) and listening stay in the
// host. The core decides everything else; this file only moves bytes and time.
//
//   const broker = new ApplianceBroker(engine, { onEvent });
//   tls.createServer(options, (socket) => broker.serve(socket)).listen(8883);
//   tls.createServer(options, (socket) => broker.serve(socket, { protocol: 'thinq1' })).listen(47878);
//   await broker.send(session, JSON.stringify(command));   // 'sent' | 'failed' | 'unknown'
//
// The action rules are rusthinq_broker::Connection's: actions run in order, a write is the
// last of its batch, and the core is polled again only after the write succeeded. Each
// connection runs one task at a time, so its inputs are handled in arrival order.

/** The time sample the core uses for completeProvisioning and resp_timesync (UTC). */
export function systemClock() {
  const now = new Date();
  return {
    mid: now.getTime(),
    calendar: [
      now.getUTCFullYear() % 100, now.getUTCMonth(), now.getUTCDate(),
      now.getUTCHours(), now.getUTCMinutes(), now.getUTCSeconds(), now.getUTCDay(),
    ],
  };
}

export class ApplianceBroker {
  #engine;
  #onEvent;
  #onDiagnostic;
  #onEnd;
  #clock;
  #writeTimeoutMs;
  #connections = new Map();
  #receipts = new Map();
  #nextReceipt = 0;

  /**
   * @param {import('./rusthinq-wasm.mjs').RusthinqWasm} engine
   * @param {{ onEvent?: (event: object) => void, onDiagnostic?: (text: string) => void, onEnd?: (conn: number) => void,
   *           clock?: () => { mid: number, calendar: number[] }, writeTimeoutMs?: number }} options
   */
  constructor(engine, { onEvent = () => {}, onDiagnostic = () => {}, onEnd = () => {}, clock = systemClock, writeTimeoutMs = 10_000 } = {}) {
    this.#engine = engine;
    this.#onEvent = onEvent;
    this.#onDiagnostic = onDiagnostic;
    this.#onEnd = onEnd;
    this.#clock = clock;
    this.#writeTimeoutMs = writeTimeoutMs;
  }

  /** Before the first connection: `{max_payload, outbound_capacity, idle_timeout_ms, max_connections, ...}`. */
  configure(settings) {
    return this.#engine.call('broker_configure', settings);
  }

  /**
   * Take over an accepted socket. Returns its connection id, or null when admission failed
   * (stopped, too many connections, generations exhausted): the socket is then closed.
   * `protocol` is 'thinq2' (MQTT, the default) or 'thinq1'.
   */
  serve(socket, { protocol = 'thinq2' } = {}) {
    let opened;
    try {
      opened = this.#engine.request({ op: 'conn_open', protocol });
    } catch (error) {
      // Called from a server's connection event: there is nobody to throw to.
      opened = { error: { kind: String(error?.message ?? error) } };
    }
    if (opened.error) {
      this.#onDiagnostic(`connection refused: ${opened.error.kind}`);
      socket.destroy();
      return null;
    }
    const { conn, next_deadline_ms: deadline } = opened;
    const connection = { conn, socket, opened: performance.now(), chain: Promise.resolve(), timer: null, ended: false, incarnation: 0 };
    this.#connections.set(conn, connection);
    this.#schedule(connection, deadline);
    socket.on('data', (data) => {
      socket.pause();
      this.#enqueue(connection, async () => {
        if (connection.ended) return;
        this.#engine.call('conn_feed', { conn, b64: Buffer.from(data).toString('base64') });
        await this.#drain(connection);
        if (!connection.ended) socket.resume();
      });
    });
    socket.on('end', () => this.#enqueue(connection, async () => {
      if (!connection.ended) await this.#run(connection, this.#engine.call('conn_eof', { conn, now_ms: this.#now(connection) }));
    }));
    socket.on('error', () => this.#enqueue(connection, () => this.#finish(connection, 'io')));
    socket.on('close', () => this.#enqueue(connection, () => this.#finish(connection, 'closed')));
    return conn;
  }

  /**
   * Send a command (a JSON string) to an appliance session. Rejects with RusthinqError for a
   * stale or stopped session; resolves with the delivery once the frame was written.
   */
  async send(session, payload) {
    const { conn } = this.#engine.call('route', session);
    const connection = this.#connections.get(conn);
    if (!connection) return Promise.resolve('failed');
    const incarnation = connection.incarnation;
    return new Promise((resolve) => {
      const receipt = ++this.#nextReceipt;
      this.#receipts.set(receipt, resolve);
      this.#enqueue(connection, async () => {
        // Commands queued before a second provisioning belong to the previous incarnation.
        if (connection.ended || connection.incarnation !== incarnation) {
          this.#resolve(receipt, 'failed');
          return;
        }
        const reply = this.#engine.request({ op: 'conn_command', conn, payload, receipt });
        if (reply.error) {
          this.#resolve(receipt, 'failed');
          return;
        }
        if (await this.#run(connection, reply)) await this.#drain(connection);
      });
    });
  }

  /** The core has work for this connection (the LG bridge's, `{poll: conn}`): run it. */
  wake(conn) {
    const connection = this.#connections.get(conn);
    if (connection) this.#enqueue(connection, () => this.#drain(connection));
  }

  /** Close exactly this session (as the daemon's `close`). */
  close(session) {
    const { conn, event } = this.#engine.call('session_close', session);
    this.#onEvent(event);
    this.#connections.get(conn)?.socket.destroy();
  }

  /** Destroy a connection's socket, for a session the core already closed. */
  destroy(conn) {
    this.#connections.get(conn)?.socket.destroy();
  }

  /** Refuse new connections and close every open one. */
  stop() {
    const { conns } = this.#engine.call('broker_stop');
    for (const conn of conns) this.#connections.get(conn)?.socket.destroy();
  }

  /** The engine trapped: drop every connection without asking it. */
  abandon() {
    for (const connection of this.#connections.values()) {
      connection.ended = true;
      clearTimeout(connection.timer);
      connection.socket.destroy();
    }
    this.#connections.clear();
    for (const resolve of this.#receipts.values()) resolve('unknown');
    this.#receipts.clear();
  }

  /** Connections that have not ended. */
  get size() {
    return this.#connections.size;
  }

  sessions() {
    return this.#engine.call('sessions').sessions;
  }

  #now(connection) {
    return Math.floor(performance.now() - connection.opened);
  }

  #enqueue(connection, task) {
    connection.chain = connection.chain.then(task).catch((error) => {
      // A trap poisons the engine; the owner sees it through `engine.onTrap`.
      this.#onDiagnostic(`rusthinq-wasm broker task failed: ${error?.message ?? error}`);
      connection.socket.destroy();
    });
  }

  #schedule(connection, deadline) {
    clearTimeout(connection.timer);
    if (connection.ended || deadline == null) return;
    const delay = Math.max(0, deadline - this.#now(connection));
    connection.timer = setTimeout(() => this.#enqueue(connection, async () => {
      if (connection.ended) return;
      const reply = this.#engine.call('conn_tick', { conn: connection.conn, now_ms: this.#now(connection) });
      if (await this.#run(connection, reply)) await this.#drain(connection);
    }), delay);
    connection.timer.unref?.();
  }

  async #drain(connection) {
    while (!connection.ended) {
      const reply = this.#engine.call('conn_poll', {
        conn: connection.conn, now_ms: this.#now(connection), clock: this.#clock(),
      });
      if (!reply.actions) {
        this.#schedule(connection, reply.next_deadline_ms);
        return;
      }
      if (!(await this.#run(connection, reply))) return;
    }
  }

  async #finish(connection, reason) {
    if (connection.ended) return;
    await this.#run(connection, this.#engine.call('conn_finish', { conn: connection.conn, reason }));
  }

  /** Run one reply's actions. False once the connection ended. */
  async #run(connection, reply) {
    for (const action of reply.actions ?? []) {
      switch (action.type) {
        case 'write': {
          const outcome = await this.#write(connection.socket, Buffer.from(action.b64, 'base64'));
          if (outcome !== 'ok') {
            if (action.receipt != null) this.#resolve(action.receipt, outcome === 'unwritable' ? 'failed' : 'unknown');
            await this.#finish(connection, outcome === 'timeout' ? 'write_timeout' : 'io');
            return false;
          }
          break;
        }
        case 'resolve': this.#resolve(action.receipt, action.delivery); break;
        case 'event': this.#onEvent(action.event); break;
        case 'diagnostic': this.#onDiagnostic(action.text); break;
        case 'replaced': this.#connections.get(action.conn)?.socket.destroy(); break;
        case 'fail_queued': connection.incarnation += 1; break;
        case 'generation_changed': break;
        case 'closed':
          this.#end(connection);
          break;
        default: throw new Error(`unknown action ${action.type}`);
      }
    }
    if (reply.ended) {
      this.#end(connection);
      return false;
    }
    this.#schedule(connection, reply.next_deadline_ms);
    return true;
  }

  #end(connection) {
    if (connection.ended) return;
    connection.ended = true;
    clearTimeout(connection.timer);
    this.#connections.delete(connection.conn);
    connection.socket.destroy();
    this.#onEnd(connection.conn);
  }

  #resolve(receipt, delivery) {
    const resolve = this.#receipts.get(receipt);
    this.#receipts.delete(receipt);
    resolve?.(delivery);
  }

  /** Write and wait until Node handed the bytes on: 'ok', 'unwritable', 'timeout' or 'io'. */
  #write(socket, bytes) {
    if (socket.destroyed || !socket.writable) return Promise.resolve('unwritable');
    return new Promise((resolve) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        resolve('timeout');
      }, this.#writeTimeoutMs);
      socket.write(bytes, (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(error ? 'io' : 'ok');
      });
    });
  }
}
