// What appliances ask over HTTPS: ThinQ2 provisioning (where the MQTT server is, the root
// they trust, their certificate) and ThinQ1's XML requests. The module decides every answer;
// this reads requests, signs, and hands ThinQ1 metadata on.
//
//   const handle = https(authority, { hostname: 'rusthinq.lan', https_port: 443, mqtts_port: 8883 },
//     { onMetadata: (metadata) => host.metadata(metadata) });
//   node_https.createServer(tlsOptions(authority, 'rusthinq.lan'), handle).listen(8443);
//
// Ports are the ones appliances reach (after any port forwarding), not necessarily the bound ones.

/**
 * A request handler for `https.createServer`. `routes.root` defaults to the CA.
 * @param {import('./authority.mjs').Authority} authority
 */
export function https(authority, routes, { timeout = 10_000, onUnhandled, onMetadata } = {}) {
  const call = (op, request) => authority.engine.call(op, request);
  const all = { root: authority.certificatePem, ...routes };
  return (request, response) => {
    response.shouldKeepAlive = false;
    const send = ({ status, content_type: type, text }) => {
      response.writeHead(status, type ? { 'content-type': type } : {}).end(text ?? '');
    };
    const answer = (made) => {
      if (made.reply) {
        if (made.metadata && onMetadata) {
          try {
            onMetadata(made.metadata);
          } catch {
            return fail(response);
          }
        }
        return send(made.reply);
      }
      let signed;
      try {
        signed = { pem: authority.sign(made.sign.csr) };
      } catch {
        signed = { unsigned: 'refused' };
      }
      return send(call('https_signed', signed).reply);
    };
    try {
      const [path, query] = splitUrl(request.url ?? '/');
      const length = Number(request.headers['content-length']);
      const header = (name) => request.headers[name] ?? null;
      const head = call('https_head', {
        routes: all,
        method: request.method,
        path,
        query,
        host: header('host'),
        content_type: header('content-type'),
        content_length: Number.isSafeInteger(length) && length >= 0 ? length : null,
        device_id: header('x-lgedm-deviceid'),
        device_type: header('x-lgedm-devicetype'),
      });
      if (head.unhandled) {
        onUnhandled?.({ method: request.method, ...head.unhandled });
        return response.writeHead(200, { 'content-type': 'text/xml;charset=utf-8' }).end();
      }
      if (!head.body) return answer(head);
      readBody(request, head.body.max_body, timeout).then(
        (body) => ({ body: body.toString('base64') }),
        (unread) => ({ unread }),
      ).then((read) => {
        try {
          answer(call('https_body', { pending: head.body, ...read, unix_ms: Date.now() }));
        } catch {
          fail(response);
        }
      });
    } catch {
      fail(response);
    }
  };
}

function fail(response) {
  if (!response.headersSent) response.writeHead(503);
  response.end();
}

function splitUrl(url) {
  const at = url.indexOf('?');
  return at < 0 ? [url, null] : [url.slice(0, at), url.slice(at + 1)];
}

/** The body, or why not: `too_large`, `timed_out` or `malformed`. */
function readBody(request, max, timeout) {
  return new Promise((resolve, reject) => {
    const parts = [];
    let size = 0;
    const done = (error, body) => {
      clearTimeout(timer);
      request.removeAllListeners('data');
      if (error) {
        request.resume();
        reject(error);
      } else resolve(body);
    };
    const timer = setTimeout(() => done('timed_out'), timeout);
    request.on('data', (part) => {
      size += part.length;
      if (size > max) return done('too_large');
      parts.push(part);
    });
    request.on('end', () => done(null, Buffer.concat(parts)));
    request.on('error', () => done('malformed'));
    request.on('aborted', () => done('malformed'));
  });
}
