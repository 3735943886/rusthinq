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
  | { type: 'lost'; transport_events: number };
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
  sessions(): Session[];
  stop(): Promise<void>;
}
