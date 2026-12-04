import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Authority } from './authority.mjs';

export interface Routes {
  /** The name appliances are told to use, unless `advertise_requested_host`. */
  hostname: string;
  /** The ports appliances reach: 443 and 8883 by default. */
  https_port?: number;
  mqtts_port?: number;
  advertise_requested_host?: boolean;
  /** Verbatim endpoints instead, e.g. a reverse proxy. */
  api_server?: string;
  mqtt_server?: string;
  /** PEM served to appliances as their root: the CA by default. */
  root?: string;
}
/** What a ThinQ1 appliance told about itself. */
export interface Metadata {
  device_id: string;
  model_name: string;
  device_type: string;
  model_id: string;
  sw_version: string;
}
export declare function https(
  authority: Authority,
  routes: Routes,
  options?: {
    timeout?: number;
    /** A request no route answers (it gets an empty 200). */
    onUnhandled?(request: { method: string; path: string; host: string | null }): void;
    /** Throw when it cannot be taken: the appliance gets 503 and asks again. */
    onMetadata?(metadata: Metadata): void;
  },
): (request: IncomingMessage, response: ServerResponse) => void;
