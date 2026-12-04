import type { SecureContext } from 'node:tls';
import type { RusthinqWasm } from './rusthinq-wasm.mjs';

export declare class Authority {
  /** Set the new engine after a trap. */
  engine: RusthinqWasm;
  static generate(engine: RusthinqWasm, name: string, options?: { bits?: 2048 | 3072 | 4096 }): Promise<Authority>;
  /** Throws when it is not a valid CA with its key. */
  static load(engine: RusthinqWasm, certificatePem: string, privateKeyPem: string): Authority;
  readonly certificatePem: string;
  /** PKCS #8, unencrypted. */
  readonly privateKeyPem: string;
  server(name: string): { cert: string; key: string };
  sign(csrPem: string): string;
}
export declare function tlsOptions(authority: Authority, hostname: string): {
  cert: string;
  key: string;
  minVersion: 'TLSv1';
  ciphers: string;
  honorCipherOrder: boolean;
  handshakeTimeout: number;
  SNICallback(name: string, done: (error: Error | null, context?: SecureContext) => void): void;
};
