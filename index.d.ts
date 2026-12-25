// Типы библиотеки vub-video. Сроки (`timeout`, `pollInterval`, `retryDelay`) - в секундах.

export interface VubErrorExtra {
  code?: string;
  status?: number | null;
  field?: string | null;
  retryAfter?: number | null;
  task?: string | null;
  requestId?: string | null;
}

/** Основа всех ошибок. `kind` - вид (одно имя во всех языках); `code` - код сервера; `text` - текст сервера. */
export class VubError extends Error {
  constructor(message: string, extra?: VubErrorExtra);
  kind: string;
  text: string;
  code: string;
  status: number | null;
  field: string | null;
  /** Срок до новой попытки в секундах. */
  retryAfter: number | null;
  task: string | null;
  /** Идентификатор запроса от сервера: его называют поддержке вместе с номером задания. */
  requestId: string | null;
  /** Отмена пачкой, оборванная ошибкой: результаты уже сделанных отмен. */
  items: CancelItem[];
}
export class InvalidKeyError extends VubError {}
export class AccessDeniedError extends VubError {}
/**
 * Не хватает кредитов: `price` (цена по расчёту сервера; резерв равен цене), `reserve` (всегда пусто: резерва по
 * размеру файла нет), `balance`, `retryAfter`, `liftedByTopUp`.
 */
export class InsufficientCreditsError extends VubError {
  price: number | null;
  reserve: number | null;
  balance: number | null;
  remaining: number | null;
  liftedByTopUp: boolean;
}
export class DailyLimitError extends InsufficientCreditsError {}
export class CreditTimeoutError extends VubError {
  liftedByTopUp: boolean;
}
export class TooManyCancelsError extends VubError {}
export class CancelTimeoutError extends VubError {}
export class BusyError extends VubError {}
export class RateLimitedError extends VubError {}
export class FileRejectedError extends VubError {}
export class TaskFailedError extends VubError {
  /** `failed`, `cancelled` или `expired`. */
  state: string;
}
export class ConnectionLostError extends VubError {}
export class WaitTimeoutError extends VubError {}
export function fromResponse(status: number, error: Record<string, unknown>, pause: number | null): VubError;

export interface Progress {
  percent: number;
  state: string;
  text: string | null;
  queuePosition: number | null;
  task: string;
}
export type OnProgress = (event: Progress) => void;

export interface ClientOptions {
  /** API-ключ `vub_...`; не указан - переменная окружения `VUB_KEY`. */
  key?: string;
  project: number;
  baseUrl?: string;
  /** Пауза между запросами хода; не короче 2 секунд (опрос одного задания чаще сервер отклоняет). */
  pollInterval?: number;
  /** Нижняя граница паузы, 2 секунды; меньшее значение нужно только проверкам библиотеки. */
  minPollInterval?: number;
  retryDelay?: number;
  maxAttempts?: number;
  busyAttempts?: number;
  waitCreditTimeout?: boolean;
}
export interface CreateOptions {
  files?: Record<string, string>;
  project?: number;
  onProgress?: OnProgress;
  timeout?: number;
}
export interface Project {
  number: number;
  name: string;
}
export interface Upload {
  task: string;
  state: string;
  expiresAt: string | null;
}
export interface Quote {
  price: number;
  reserve: number;
  balance: number;
  remaining: number | null;
  enough: boolean;
}
export interface Confirmation {
  task: string;
  state: string;
  price: number;
  balance: number;
  queuePosition: number | null;
  warnings: unknown[];
}
export interface Task {
  task: string;
  state: string;
  progress: number;
  statusText: string | null;
  queueAhead: number;
  queuePosition: number | null;
  price: number | null;
  spent: number | null;
  fileName: string | null;
  url: string | null;
  urlExpiresAt: string | null;
  expiresAt: string | null;
  reason: { code: string; text: string } | null;
  retryAfter: number | null;
}
export interface CancelItem {
  task: string;
  state: string | null;
  refunded: number;
  error: string | null;
}
export type ManyItem = string | [string, Record<string, string>];
export interface Outcome {
  file: string;
  task?: Task;
  error?: VubError;
}

export class VubClient {
  constructor(options: ClientOptions);
  /** Проекты аккаунта (не более 100). */
  projects(): Promise<Project[]>;
  balance(): Promise<{ balance: number; remaining: number | null }>;
  upload(file: string, options?: Pick<CreateOptions, 'files' | 'project' | 'onProgress'>): Promise<Upload>;
  quote(task: string): Promise<Quote>;
  confirm(task: string): Promise<Confirmation>;
  create(file: string, options?: CreateOptions): Promise<Confirmation>;
  status(task: string): Promise<Task>;
  wait(task: string, options?: { onProgress?: OnProgress; timeout?: number }): Promise<Task>;
  createAndWait(file: string, options?: CreateOptions): Promise<Task>;
  download(taskOrUrl: string, path: string): Promise<string>;
  cancel(task: string): Promise<{ task: string; state: string; refunded: number; balance: number }>;
  cancelMany(tasks: Iterable<string>): Promise<{ items: CancelItem[]; balance: number }>;
  createMany(
    files: Iterable<ManyItem> | AsyncIterable<ManyItem>,
    options?: { concurrency?: number; timeout?: number; onProgress?: OnProgress },
  ): AsyncGenerator<Outcome>;
}
