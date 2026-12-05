import type { Socket } from './broker.mjs';
import type { ClockSample, RusthinqWasm, Session } from './rusthinq-wasm.mjs';

export interface Publication {
  device: string;
  /** The driver's script generation. */
  generation: number;
  /** The driver's text: `{topic, payload, retain}` as JSON for `publish_raw`. */
  payload: string;
  /** Held `on_drop` output, published once the device was reported offline. */
  retired: boolean;
}
export type RuntimeEvent =
  | { type: 'online' | 'offline' | 'removed'; device: string }
  | { type: 'devices' }
  | { type: 'forget_failed' | 'rejected'; device: string; reason: string }
  | { type: 'store_failed' | 'generation_refill_failed'; reason: string }
  | { type: 'executed'; device: string; generation: number; error: string | null }
  | { type: 'script_stopped'; device: string; error: string | null }
  | { type: 'lost'; transport_events: number }
  | { type: 'lg_status'; device: string }
  | { type: 'lg_account' }
  | { type: 'lg_inventory'; devices: unknown[] }
  | { type: 'lg_log'; level: 'debug' | 'info' | 'warn'; device: string | null; message: string; fields: Record<string, unknown> };
export interface RuntimeDevice {
  id: string;
  online: boolean;
  generation: number | null;
  incarnation: number;
  removing: boolean;
  model: string | null;
  model_name: string | null;
  sw_version: string | null;
  device_type: string | null;
  last_seen_unix: number | null;
  driver: { generation: number; failed: boolean; identity: unknown } | null;
}
/** The LG account's stored sign-in: secret. */
export interface LgCredentials {
  country: string;
  refresh: string;
}
export interface LgOptions {
  /** Two capital letters; the stored credentials' country wins. */
  country: string;
  /** What `savePairings` and `saveCredentials` last stored; either may be null. */
  load: () =>
    | Promise<{ pairings?: Uint8Array | null; credentials?: LgCredentials | null } | null>
    | { pairings?: Uint8Array | null; credentials?: LgCredentials | null }
    | null;
  /** Replace the pairings (device keys: secret) atomically; resolve only once durable. */
  savePairings: (bytes: Uint8Array) => Promise<void> | void;
  /** Store the credentials, or delete them for null. */
  saveCredentials: (credentials: LgCredentials | null) => Promise<void> | void;
  /** Replaces `https.request` (tests). */
  request?: typeof import('node:https').request;
  /** Replaces `tls.connect` for LG's MQTT servers (tests). */
  connect?: typeof import('node:tls').connect;
}
export type LgCommand =
  | ['sign_in_url', { country?: string }]
  | ['sign_in', { callback: string }]
  | ['logout', {}]
  | ['pair', { device: string; alias: string; model?: string; device_type?: string; thinq2?: boolean; incarnation?: number }]
  | ['adopt', { device: string; archive: unknown; incarnation?: number }]
  | ['enable', { device: string; enabled: boolean; incarnation?: number }]
  | ['unpair', { device: string; incarnation?: number }];
export interface LgStatus {
  account: { loggedIn: boolean; account: string | null; country: string; busy: boolean; error: string | null };
  devices: {
    device: string;
    incarnation: number;
    attempt: number;
    paired: boolean;
    enabled: boolean;
    connected: boolean;
    error: string | null;
  }[];
}
export interface RuntimeOptions {
  /** The bytes last saved, or null. */
  load: () => Promise<Uint8Array | null> | Uint8Array | null;
  /** Replace them atomically; resolve only once durable. */
  save: (bytes: Uint8Array) => Promise<void> | void;
  onPublish?: (publication: Publication) => void;
  onEvent?: (event: RuntimeEvent) => void;
  onDiagnostic?: (text: string) => void;
  /** The instance trapped; open a new engine from the last saved bytes. */
  onTrap?: (error: unknown) => void;
  clock?: () => ClockSample;
  writeTimeoutMs?: number;
  /** Run the LG bridge too. */
  lg?: LgOptions;
  settings?: {
    capacity?: number;
    grace_ms?: number;
    event_capacity?: number;
    reservation?: number;
    low_water?: number;
    /** Prepare drivers automatically (default true). */
    drivers?: boolean;
  };
}
export declare class RuntimeHost {
  static open(engine: RusthinqWasm, options: RuntimeOptions): Promise<RuntimeHost>;
  serve(socket: Socket, options?: { protocol?: 'thinq1' | 'thinq2' }): number | null;
  metadata(metadata: import('./https.mjs').Metadata): void;
  command(device: string, prop: string, value: unknown): Promise<number>;
  reload(device: string): Promise<number | null>;
  forget(device: string): Promise<null>;
  devices(): RuntimeDevice[];
  /** `sign_in_url` resolves `{url}`, `sign_in` `{account}`, the others `{}`. */
  lg<C extends LgCommand>(command: C[0], fields?: C[1]): Promise<Record<string, unknown>>;
  lgStatus(): LgStatus;
  sessions(): Session[];
  stop(): Promise<void>;
}
