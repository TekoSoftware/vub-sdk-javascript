/* Имена Node, которыми пользуются index.js и conformance/driver.mjs, для tsc (checkJs): пакета @types/node в
 * репозитории нет. Файл дополняет examples/node.d.ts. В пакет npm не входит. */
declare module 'node:fs' {
  export function readFileSync(path: string, encoding: 'utf8'): string;
  export function readFileSync(path: string): { length: number; byteLength: number };
  export function createWriteStream(path: string): unknown;
}
declare module 'node:fs/promises' {
  export function mkdir(path: string, options: { recursive: boolean }): Promise<void>;
  export function rename(from: string, to: string): Promise<void>;
  export function open(path: string): Promise<{
    read(buffer: Uint8Array, offset: number, length: number, position: null): Promise<{ bytesRead: number }>;
    close(): Promise<void>;
  }>;
}
declare module 'node:path' {
  export function dirname(path: string): string;
  export function join(...parts: string[]): string;
}
declare module 'node:crypto' {
  interface Hash {
    update(data: { length: number }): Hash;
    digest(encoding: 'hex'): string;
  }
  export function createHash(algorithm: 'sha256'): Hash;
}
declare module 'node:v8' {
  export function getHeapStatistics(): { used_heap_size: number };
  export function setFlagsFromString(flags: string): void;
}
