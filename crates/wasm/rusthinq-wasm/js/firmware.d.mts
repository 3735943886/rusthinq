import type { Server as NetServer, Socket } from 'node:net';
import type { Server as TlsServer } from 'node:tls';

export interface FirmwareHost {
  firmwareRoute(hello: Buffer): { incomplete?: true; refuse?: true; relay?: string; local?: string | null };
  firmwareHandshake(name: string, ok: boolean): { error?: string };
  /** The core's relay limits. */
  firmwareLimits(): { relays: number; timeout_ms: number };
}

/**
 * The HTTPS port's front door: firmware downloads LG pointed an appliance to are relayed,
 * untouched, to LG's real server; the rest goes to `server`.
 */
export function frontDoor(
  host: FirmwareHost,
  server: TlsServer,
  options?: {
    /** TCP to LG's real `host`:443; resolve it so it does not reach this host. */
    connect?: (host: string) => Socket;
    /** Replaces the core's connect timeout (tests). */
    timeout?: number;
    onDiagnostic?: (text: string) => void;
  },
): NetServer;
