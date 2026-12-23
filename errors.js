// Ошибки библиотеки: у каждой есть текст, код сервера и `kind` - одно и то же имя во всех пяти языках.

export class VubError extends Error {
  /**
   * @param {string} message
   * @param {{ code?: string, status?: number | null, field?: string | null, retryAfter?: number | null,
   *   task?: string | null, requestId?: string | null }} [extra]
   */
  constructor(message, extra = {}) {
    const text = extra.code ? `${extra.code}: ${message}` : message;
    super(extra.requestId ? `${text} (request_id: ${extra.requestId})` : text);
    this.name = new.target.name;
    /** @type {string} */
    this.kind = 'request_failed';
    this.text = message;
    this.code = extra.code ?? '';
    this.status = extra.status ?? null;
    this.field = extra.field ?? null;
    this.retryAfter = extra.retryAfter ?? null;
    this.task = extra.task ?? null;
    /**
     * Отмена пачкой, оборванная ошибкой: результаты уже сделанных отмен.
     * @type {{ task: string, state: string | null, refunded: number, error: string | null }[]}
     */
    this.items = [];
    /** Идентификатор запроса от сервера: его называют поддержке вместе с номером задания. */
    this.requestId = extra.requestId ?? null;
  }
}

/** API-ключ не указан или сервер его не принял. */
export class InvalidKeyError extends VubError {
  kind = 'invalid_key';
}
/** У API-ключа нет права на метод или доступ к API закрыт. */
export class AccessDeniedError extends VubError {
  kind = 'access_denied';
}
/**
 * Не хватает кредитов: `price` (цена по расчёту сервера; резерв равен цене), `reserve` (всегда пусто: резерва по
 * размеру файла нет), `balance`, `retryAfter`, `liftedByTopUp`. Файл удалён сервером.
 */
export class InsufficientCreditsError extends VubError {
  kind = 'insufficient_credits';
  /**
   * @param {string} message
   * @param {ConstructorParameters<typeof VubError>[1] & { price?: number | null, balance?: number | null,
   *   remaining?: number | null, reserve?: number | null, liftedByTopUp?: boolean }} [extra]
   */
  constructor(message, extra = {}) {
    super(message, extra);
    this.reserve = extra.reserve ?? null;
    this.price = extra.price ?? null;
    this.balance = extra.balance ?? null;
    this.remaining = extra.remaining ?? null;
    this.liftedByTopUp = extra.liftedByTopUp ?? true;
  }
}
/** Суточный предел API-ключа исчерпан (`remaining`); пополнение не помогает. */
export class DailyLimitError extends InsufficientCreditsError {
  kind = 'key_daily_limit';
}
/** Выдача адресов остановлена после отказа по кредитам; `retryAfter` - срок, пополнение снимает его. */
export class CreditTimeoutError extends VubError {
  kind = 'credit_timeout';
  /**
   * @param {string} message
   * @param {ConstructorParameters<typeof VubError>[1] & { liftedByTopUp?: boolean }} [extra]
   */
  constructor(message, extra = {}) {
    super(message, extra);
    this.liftedByTopUp = extra.liftedByTopUp ?? true;
  }
}
export class TooManyCancelsError extends VubError {
  kind = 'too_many_cancels';
}
/** Серия быстрых отмен: новые подтверждения ждут `retryAfter`; отмена остаётся доступной. */
export class CancelTimeoutError extends VubError {
  kind = 'cancel_timeout';
}
/** Сервер занят и после повторов: повторить через `retryAfter`. */
export class BusyError extends VubError {
  kind = 'busy';
}
export class RateLimitedError extends VubError {
  kind = 'rate_limited';
}
/** Файл не принят (слишком большой, не видео, не загружен): `code` и `field` называют причину. */
export class FileRejectedError extends VubError {
  kind = 'file_rejected';
}
/** Задание закончилось без видео: `state` - `failed`, `cancelled` или `expired`. */
export class TaskFailedError extends VubError {
  kind = 'task_failed';
  /**
   * @param {string} message
   * @param {ConstructorParameters<typeof VubError>[1] & { state: string }} extra
   */
  constructor(message, extra) {
    super(message, extra);
    this.state = extra.state;
  }
}
/** Нет связи после всех повторов; повтор безопасен: второго списания не будет. */
export class ConnectionLostError extends VubError {
  kind = 'connection_lost';
}
/** Срок ожидания, заданный человеком, вышел; задание продолжается: `client.wait(task)` дождётся его дальше. */
export class WaitTimeoutError extends VubError {
  kind = 'wait_timeout';
}

const FILE = new Set(['too_large', 'upload_missing', 'file_missing', 'unexpected_file', 'invalid_field']);
const ACCESS = new Set(['insufficient_rights', 'access_closed', 'api_disabled']);
const RATE = new Set(['rate_limited', 'too_many_uploads']);

/**
 * Ошибки с числами о кредитах: нехватка кредитов и суточный предел.
 * @param {string} code
 * @param {string} text
 * @param {Record<string, any>} error
 * @param {Record<string, any>} common
 * @returns {VubError}
 */
function creditsError(code, text, error, common) {
  const facts = {
    ...common,
    price: error.price ?? null,
    reserve: error.reserve ?? null,
    balance: error.balance ?? null,
    remaining: error.remaining ?? null,
    liftedByTopUp: Boolean(error.lifted_by_top_up ?? code === 'insufficient_credits'),
  };
  return code === 'key_daily_limit' ? new DailyLimitError(text, facts) : new InsufficientCreditsError(text, facts);
}

/** @type {Record<string, new (text: string, facts: Record<string, any>) => VubError>} */
const BY_CODE = {
  invalid_key: InvalidKeyError,
  too_many_cancels: TooManyCancelsError,
  cancel_timeout: CancelTimeoutError,
  busy: BusyError,
  storage_unavailable: BusyError,
};
for (const code of ACCESS) BY_CODE[code] = AccessDeniedError;
for (const code of RATE) BY_CODE[code] = RateLimitedError;
for (const code of FILE) BY_CODE[code] = FileRejectedError;

/**
 * Ошибка по ответу сервера `{"error": {"code", "message", "field", ...}}`.
 * @param {number} status
 * @param {Record<string, any>} error
 * @param {number | null} pause значение заголовка Retry-After
 * @returns {VubError}
 */
export function fromResponse(status, error, pause) {
  const code = String(error.code || `http_${status}`);
  const text = String(error.message || code);
  const common = {
    code,
    status,
    field: error.field ?? null,
    retryAfter: typeof error.retry_after === 'number' ? error.retry_after : pause,
    requestId: typeof error.request_id === 'string' ? error.request_id : null,
  };
  if (code === 'insufficient_credits' || code === 'key_daily_limit') return creditsError(code, text, error, common);
  if (code === 'credit_timeout') {
    return new CreditTimeoutError(text, { ...common, liftedByTopUp: Boolean(error.lifted_by_top_up ?? true) });
  }
  const Kind = BY_CODE[code] ?? VubError;
  return new Kind(text, common);
}
