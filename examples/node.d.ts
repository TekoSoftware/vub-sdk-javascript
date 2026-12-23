/* Имена Node, которыми пользуется vub-video.mjs, для tsc (checkJs): пакета @types/node в репозитории нет.
 * `process` объявляется в вашем проекте (пакет @types/node). */
declare module 'node:crypto' {
  interface Hash {
    update(data: string): Hash;
    digest(encoding: 'hex'): string;
  }
  export function createHash(algorithm: 'sha256'): Hash;
}
declare module 'node:fs' {
  export function createReadStream(path: string): AsyncIterable<Uint8Array>;
  export const constants: { R_OK: number };
}
declare module 'node:fs/promises' {
  export function stat(path: string): Promise<{ size: number; isFile(): boolean }>;
  export function access(path: string, mode: number): Promise<void>;
  export function readFile(path: string, encoding: 'utf8'): Promise<string>;
  export function writeFile(path: string, data: string): Promise<void>;
  export function mkdir(path: string, options: { recursive: boolean }): Promise<string | undefined>;
  export function rename(from: string, to: string): Promise<void>;
  export function rm(path: string, options: { force: boolean }): Promise<void>;
}
declare module 'node:http' {
  interface Response {
    statusCode?: number;
    resume(): void;
  }
  interface Request {
    setTimeout(ms: number, listener: () => void): void;
    destroy(error: Error): void;
    on(event: 'error', listener: (error: Error) => void): void;
    on(event: 'close', listener: () => void): void;
  }
  const http: {
    request(url: string, options: object, listener: (response: Response) => void): Request;
  };
  export default http;
}
declare module 'node:https' {
  import http from 'node:http';
  export default http;
}
declare module 'node:path' {
  export function extname(path: string): string;
  export function join(...parts: string[]): string;
}
declare module 'node:stream/promises' {
  export function pipeline(source: unknown, destination: unknown): Promise<void>;
}
declare module 'node:url' {
  export function pathToFileURL(path: string): URL;
}
