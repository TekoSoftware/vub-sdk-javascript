// Клиент публичного API «Видео»: порядок «адрес - передача файла - подтверждение - ход - ссылка».
//
// Библиотека не считает и не присылает хэш, размер, тип, расширение и имя файла, ключа повтора нет: она передаёт файл
// потоком и называет серверу только номер проекта, названия настроек и номера заданий.
// Сроки (`timeout`, `pollInterval`, `retryDelay`) - в секундах.

import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, open, rename, stat } from 'node:fs/promises';
import http from 'node:http';
import https from 'node:https';
import { dirname } from 'node:path';
import { pipeline } from 'node:stream/promises';
import {
  ConnectionLostError,
  CreditTimeoutError,
  FileRejectedError,
  InvalidKeyError,
  RateLimitedError,
  TaskFailedError,
  VubError,
  WaitTimeoutError,
  fromResponse,
} from './errors.js';

export * from './errors.js';

const DEFAULT_URL = 'https://cloud.videouniquebooster.com';
// Сервер отвечает на опрос одного задания не чаще раза в 2 секунды: пауза между запросами хода не меньше.
const MIN_POLL_SECONDS = 2;
const API = '/api/v1';
const RECONNECTING = 'Переподключаюсь';
const BATCH = 100;
const CONFIRM_REPEATS = 60;
const MAX_SERVER_PAUSE = 60;
// Пауза после отказа по пределу, если сервер не назвал срок.
const LIMIT_PAUSE = 60;

/** @param {number} seconds */
const sleep = (seconds) => new Promise((done) => setTimeout(done, Math.max(seconds, 0) * 1000));

/**
 * Берёт новые файлы череды, пока есть место и нет паузы предела.
 * @param {Iterator<string | [string, Record<string, string>]> | AsyncIterator<string | [string, Record<string, string>]>} source
 * @param {() => boolean} room
 * @param {(item: string | [string, Record<string, string>]) => void} start
 * @returns {Promise<boolean>} череда файлов кончилась
 */
async function takeFiles(source, room, start) {
  while (room()) {
    const next = await source.next();
    if (next.done) return true;
    start(next.value);
  }
  return false;
}

/**
 * Отказ сервера по ответу: с телом - вид по коду сервера, без тела - по коду HTTP.
 * @param {{ status: number, pause: number | null, data: Json | null }} answer
 */
function refusalOf({ status, pause, data }) {
  if (data) return fromResponse(status, data.error ?? {}, pause);
  return new VubError(`HTTP ${status}`, { code: `http_${status}`, status });
}

/**
 * Ошибка чтения своего файла - не обрыв связи: повтор её не исправит.
 * @param {string} path
 * @param {unknown} cause
 * @param {string} [field]
 */
function unreadable(path, cause, field) {
  const reason = cause instanceof Error ? cause.message : String(cause);
  return new FileRejectedError(`the file cannot be read: ${path}: ${reason}`, { code: 'file_unreadable', field });
}

/**
 * Файл есть и читается.
 * @param {string} name
 * @param {string} path
 */
async function checkSource(name, path) {
  const missing = () => new FileRejectedError(`file not found: ${path}`, { code: 'file_missing', field: name });
  let handle;
  try {
    if (!(await stat(path)).isFile()) throw missing();
    handle = await open(path);
    await handle.read(new Uint8Array(1), 0, 1, null);
  } catch (error) {
    if (error instanceof FileRejectedError) throw error;
    const { code } = /** @type {{ code?: string }} */ (error);
    if (code === 'ENOENT' || code === 'ENOTDIR') throw missing();
    throw unreadable(path, error, name);
  } finally {
    await handle?.close();
  }
}

/**
 * Любая ошибка после выдачи номера задания несёт этот номер.
 * @template T
 * @param {string} task
 * @param {() => Promise<T>} step
 * @returns {Promise<T>}
 */
async function ofTask(task, step) {
  try {
    return await step();
  } catch (error) {
    if (error instanceof VubError) error.task ??= task;
    throw error;
  }
}

/** Общая пауза череды после отказа по пределу: пока срок сервера не вышел, новые файлы не берутся и шаги ждут. */
class Gate {
  until = 0;
  stopped = false;
  /** @type {Set<() => void>} */
  wakers = new Set();

  /** Сколько секунд паузы осталось; 0 - паузы нет. */
  left() {
    return Math.max(this.until - Date.now(), 0) / 1000;
  }

  /** @param {number} seconds */
  hold(seconds) {
    this.until = Math.max(this.until, Date.now() + seconds * 1000);
  }

  /** Ждёт конца паузы. `false` - ожидание прервано остановкой череды. */
  async wait() {
    while (this.left() > 0) {
      if (this.stopped) return false;
      await new Promise((done) => {
        const wake = () => {
          clearTimeout(timer);
          this.wakers.delete(wake);
          done(undefined);
        };
        const timer = setTimeout(wake, this.left() * 1000);
        this.wakers.add(wake);
      });
    }
    return true;
  }

  stop() {
    this.stopped = true;
    for (const wake of [...this.wakers]) wake();
  }
}

/**
 * @typedef {{ percent: number, state: string, text: string | null, queuePosition: number | null, task: string }} Progress
 * @typedef {(event: Progress) => void} OnProgress
 * @typedef {Record<string, any>} Json
 */

export class VubClient {
  /**
   * @param {{ key?: string, project: number, baseUrl?: string, pollInterval?: number, minPollInterval?: number,
   *   retryDelay?: number, maxAttempts?: number, busyAttempts?: number, waitCreditTimeout?: boolean }} options
   *   `key` - API-ключ `vub_...`; не указан - переменная окружения `VUB_KEY`. `project` - номер проекта.
   *   `pollInterval` - пауза между запросами хода (по умолчанию срок сервера); не короче 2 секунд: сервер отвечает
   *   `rate_limited` на опрос одного задания чаще. `minPollInterval` - нижняя граница паузы (2 секунды; меньшее
   *   значение нужно только проверкам самой библиотеки). `waitCreditTimeout: true` - после
   *   `credit_timeout` библиотека сама ждёт срок сервера и повторяет запрос адреса.
   */
  constructor(options) {
    const key = options.key || process.env.VUB_KEY || '';
    if (!key) throw new InvalidKeyError('no API key: pass key or set VUB_KEY', { code: 'no_key' });
    this.project = options.project;
    this.pollInterval = options.pollInterval ?? null;
    this.minPollInterval = options.minPollInterval ?? MIN_POLL_SECONDS;
    this.waitCreditTimeout = options.waitCreditTimeout ?? false;
    this.retryDelay = options.retryDelay ?? 1;
    this.maxAttempts = options.maxAttempts ?? 10;
    this.busyAttempts = options.busyAttempts ?? 4;
    this.root = (options.baseUrl || process.env.VUB_API_URL || DEFAULT_URL).replace(/\/+$/, '');
    this.key = key;
  }

  /** @param {number} attempt */
  backoff(attempt) {
    return Math.min(this.retryDelay * 2 ** (attempt - 1), this.retryDelay * 32);
  }

  /**
   * Один запрос без повторов.
   * @param {string} method
   * @param {string} path
   * @param {Json | undefined} body
   * @returns {Promise<{ status: number, pause: number | null, data: Json | null }>}
   */
  async once(method, path, body) {
    /** @type {Record<string, string>} */
    const headers = { Authorization: `Bearer ${this.key}`, 'User-Agent': 'vub-video-js/0.1' };
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    const reply = await fetch(this.root + API + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(90_000),
    });
    const text = await reply.text();
    const after = Number.parseFloat(reply.headers.get('retry-after') ?? '');
    /** @type {Json | null} */
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = null;
    }
    // Идентификатор запроса из заголовка, если в теле ошибки его нет.
    const ident = reply.headers.get('x-request-id');
    if (ident && data && typeof data === 'object' && data.error && typeof data.error === 'object') {
      data.error.request_id ??= ident;
    }
    return { status: reply.status, pause: Number.isFinite(after) ? after : null, data };
  }

  /**
   * Запрос API с повторами: обрыв связи и 502/504 - `attempts` раз; «сервер занят» - `busyAttempts` раз по срокам
   * сервера; «подтверждение ещё идёт» - по сроку сервера. Повтор безопасен (подтверждение идемпотентно по номеру).
   * @param {string} method
   * @param {string} path
   * @param {Json} [body]
   * @param {number} [attempts]
   * @returns {Promise<{ status: number, data: Json }>}
   */
  async call(method, path, body, attempts = this.maxAttempts) {
    let lost = 0;
    let broken = 0;
    let waited = 0;
    for (;;) {
      const answer = await this.attempt(method, path, body);
      if (answer instanceof ConnectionLostError) {
        lost += 1;
        if (lost >= attempts) throw answer;
        await sleep(this.backoff(lost));
        continue;
      }
      if (answer.status < 400) return { status: answer.status, data: answer.data ?? {} };
      if (answer.status === 500 && method === 'GET' && broken + 1 < attempts) {
        broken += 1;
        // Пауза с двух `retryDelay`: задание сервер отвечает не чаще раза в 2 секунды.
        await sleep(this.backoff(broken + 1));
        continue;
      }
      const error = refusalOf(answer);
      const pause = this.serverPause(error, waited);
      if (pause === null) throw error;
      waited += 1;
      await sleep(pause);
    }
  }

  /**
   * Одна попытка запроса: ответ или ошибка `ConnectionLostError` при обрыве связи и ответах шлюза 502/504.
   * @param {string} method
   * @param {string} path
   * @param {Json} [body]
   * @returns {Promise<{ status: number, pause: number | null, data: Json | null } | ConnectionLostError>}
   */
  async attempt(method, path, body) {
    try {
      const answer = await this.once(method, path, body);
      if (answer.status === 502 || answer.status === 504 || (answer.status === 503 && !answer.data)) {
        throw new Error(`HTTP ${answer.status}`);
      }
      return answer;
    } catch (failure) {
      const cause = /** @type {Error & { cause?: Error }} */ (failure);
      return new ConnectionLostError(`no connection to the server: ${cause.cause?.message ?? cause.message}`, {
        code: 'network',
      });
    }
  }

  /**
   * @param {VubError} error
   * @param {number} waited
   * @returns {number | null}
   */
  serverPause(error, waited) {
    if (error.code === 'confirm_in_progress' && waited < CONFIRM_REPEATS) return Math.min(error.retryAfter || 1, 5);
    if (error.kind === 'busy' && waited + 1 < this.busyAttempts) {
      return Math.min(error.retryAfter ?? this.backoff(waited + 1), MAX_SERVER_PAUSE);
    }
    return null;
  }

  // --- шаги -----------------------------------------------------------------------------------------------------

  /**
   * Проекты аккаунта (не более 100): номер и название каждого.
   * @returns {Promise<{ number: number, name: string }[]>}
   */
  async projects() {
    const { data } = await this.call('GET', '/projects');
    return data.projects.map((/** @type {{ number: number, name: string }} */ item) => ({ number: item.number, name: item.name }));
  }

  /** Свободные кредиты и остаток суточного предела API-ключа (`remaining`; `null` - предела нет). */
  async balance() {
    const { data } = await this.call('GET', '/balance');
    return { balance: data.balance, remaining: data.remaining ?? null };
  }

  /**
   * Запрашивает адреса и передаёт файлы потоком. Задание не запущено, кредиты не списаны: дальше `confirm`.
   * `files` - файлы настроек «из запроса»: `{ watermark: 'wm.png' }`.
   * @param {string} file
   * @param {{ files?: Record<string, string>, project?: number, onProgress?: OnProgress }} [options]
   */
  async upload(file, options = {}) {
    const extra = options.files ?? {};
    const names = Object.keys(extra).sort();
    /** @type {[string, string][]} */
    const sources = [['video', file], ...names.map((name) => /** @type {[string, string]} */ ([name, extra[name]]))];
    // До первого запроса: нечитаемый файл не заводит задание и не выдаётся за обрыв связи.
    for (const [name, path] of sources) await checkSource(name, path);
    /** @type {Json} */
    const body = { project: options.project ?? this.project };
    if (names.length) body.files = names;
    const data = await this.issue(body, options.onProgress);
    const slots = { video: data.upload.video, ...data.upload.files };
    await ofTask(String(data.task), async () => {
      for (const [name, path] of sources) await this.put(slots[name], path);
    });
    return { task: String(data.task), state: String(data.state), expiresAt: data.expires_at ?? null };
  }

  /**
   * @param {Json} body
   * @param {OnProgress | undefined} onProgress
   * @returns {Promise<Json>}
   */
  async issue(body, onProgress) {
    for (;;) {
      try {
        return (await this.call('POST', '/uploads', body)).data;
      } catch (refusal) {
        if (!(refusal instanceof CreditTimeoutError) || !this.waitCreditTimeout) throw refusal;
        onProgress?.({ percent: 0, state: 'credit_timeout', text: refusal.text, queuePosition: null, task: '' });
        await sleep(refusal.retryAfter || 1);
      }
    }
  }

  /**
   * Файл запросом `PUT` по адресу из ответа сервера; оборванная передача повторяется по тому же адресу.
   * @param {{ url: string, headers?: Record<string, string> }} slot
   * @param {string} path
   */
  async put(slot, path) {
    for (let attempt = 1; ; attempt += 1) {
      const failure = await this.putOnce(slot, path);
      if (failure === null) return;
      if (attempt >= this.maxAttempts) {
        throw new ConnectionLostError(`the file was not delivered: ${failure.message}`, { code: 'network' });
      }
      await sleep(this.backoff(attempt));
    }
  }

  /**
   * @param {{ url: string, headers?: Record<string, string> }} slot
   * @param {string} path
   * @returns {Promise<Error | null>} причина обрыва (повторить) или `null`; окончательный отказ - ошибкой
   */
  async putOnce(slot, path) {
    const { size } = await stat(path).catch((error) => {
      throw unreadable(path, error);
    });
    /** @type {Error | null} */
    let disk = null;
    const client = slot.url.startsWith('https:') ? https : http;
    /** @type {Error | null} */
    let failure = null;
    /** @type {number} */
    let status = 0;
    await new Promise((resolve) => {
      const request = client.request(slot.url, { method: 'PUT', headers: { ...slot.headers, 'Content-Length': size } }, (reply) => {
        status = Number(reply.statusCode);
        reply.resume();
      });
      request.setTimeout(120_000, () => request.destroy(new Error('timeout')));
      request.on('error', (error) => {
        failure = error;
        resolve(undefined);
      });
      request.on('close', () => {
        if (!status) failure ??= new Error('connection closed');
        resolve(undefined);
      });
      const source = createReadStream(path);
      // Первый обработчик: ошибка чтения своего файла запоминается раньше, чем она оборвёт запрос.
      const watched = /** @type {{ once(event: 'error', listener: (error: Error) => void): void }} */ (
        /** @type {unknown} */ (source)
      );
      watched.once('error', (error) => {
        disk = error;
      });
      pipeline(source, request).catch((error) => {
        failure ??= error;
        resolve(undefined);
      });
    });
    if (disk) throw unreadable(path, disk);
    if (failure) return failure;
    if (status < 300) return null;
    if (status < 500 && status !== 408 && status !== 429) {
      throw new VubError(`the storage refused the file: HTTP ${status}`, { code: `storage_${status}`, status });
    }
    return new Error(`HTTP ${status}`);
  }

  /**
   * Цена задания после загрузки, без списания.
   * @param {string} task
   */
  async quote(task) {
    const { data } = await ofTask(task, () => this.call('POST', '/quote', { task }));
    return {
      price: data.price,
      reserve: data.reserve,
      balance: data.balance,
      remaining: data.remaining ?? null,
      enough: data.enough,
      warnings: data.warnings ?? [],
    };
  }

  /**
   * «Файл на месте»: сервер проверяет файл, считает цену, списывает кредиты и запускает задание. Ответ 202 -
   * задание ждёт свободного потока (`waiting`): повторять подтверждение не нужно. Повтор после обрыва безопасен.
   * @param {string} task
   */
  async confirm(task) {
    const { data } = await ofTask(task, () => this.call('POST', `/tasks/${task}/confirm`));
    return {
      task: String(data.task),
      state: String(data.state),
      price: data.price,
      balance: data.balance,
      queuePosition: data.queue_position ?? null,
      warnings: data.warnings ?? [],
    };
  }

  /**
   * Адрес, передача и подтверждение: задание запущено или ждёт в очереди.
   * @param {string} file
   * @param {{ files?: Record<string, string>, project?: number, onProgress?: OnProgress }} [options]
   */
  async create(file, options = {}) {
    return this.confirm((await this.upload(file, options)).task);
  }

  /** @param {Json} data */
  static task(data) {
    return {
      task: String(data.task),
      state: String(data.state),
      progress: Number(data.progress ?? 0),
      statusText: data.status_text ?? null,
      queuePosition: data.queue_position ?? null,
      queueAhead: Number(data.queue_ahead ?? 0),
      price: data.price ?? null,
      spent: data.spent ?? null,
      fileName: data.file_name ?? null,
      url: data.url ?? null,
      urlExpiresAt: data.url_expires_at ?? null,
      expiresAt: data.expires_at ?? null,
      reason: data.reason ?? null,
      retryAfter: data.retry_after ?? null,
    };
  }

  /** @param {string} task */
  async status(task) {
    return VubClient.task((await ofTask(task, () => this.call('GET', `/tasks/${task}`))).data);
  }

  /**
   * Ждёт готовности. По умолчанию без предела по времени, в том числе в очереди (`waiting`); `timeout` - свой срок
   * в секундах (`WaitTimeoutError`, задание продолжается). Обрыв связи и ответы 500-504 не ошибка: запросы хода
   * повторяются.
   * @param {string} task
   * @param {{ onProgress?: OnProgress, timeout?: number }} [options]
   */
  async wait(task, options = {}) {
    const deadline = options.timeout === undefined ? null : Date.now() + options.timeout * 1000;
    const watch = new Watch(task, options.onProgress);
    let lost = 0;
    for (;;) {
      /** @type {Json} */
      let data;
      try {
        data = (await this.call('GET', `/tasks/${task}`, undefined, 1)).data;
      } catch (failure) {
        const again = this.retryPoll(failure, task, lost);
        if (again.lost > lost) watch.emit(watch.percent, 'reconnecting', RECONNECTING, null);
        lost = again.lost;
        await this.pause(again.seconds, deadline, task);
        continue;
      }
      lost = 0;
      const current = VubClient.task(data);
      watch.ofStatus(current);
      if (current.state === 'done') return current;
      if (['failed', 'cancelled', 'expired'].includes(current.state)) throw failed(current, task);
      await this.pause(Math.max(this.pollInterval ?? current.retryAfter ?? 15, this.minPollInterval), deadline, task);
    }
  }

  /**
   * Отказ опроса: через сколько секунд повторить и сколько сбоев подряд. Сбой связи и сервера не теряет оплаченное
   * задание; остальные отказы - ошибкой с номером задания.
   * @param {unknown} failure
   * @param {string} task
   * @param {number} lost
   * @returns {{ seconds: number, lost: number }}
   */
  retryPoll(failure, task, lost) {
    // Опрос чаще раза в 2 секунды: выполнить пожелание сервера (`retryAfter`), а не падать.
    if (failure instanceof RateLimitedError) {
      return { seconds: Math.max(failure.retryAfter ?? 0, this.minPollInterval), lost };
    }
    if (!(failure instanceof VubError)) throw failure;
    const broken = (failure.status ?? 0) >= 500;
    if (!broken && !(failure instanceof ConnectionLostError)) {
      failure.task ??= task;
      throw failure;
    }
    const seconds = this.backoff(Math.min(lost + 1, 6));
    return { seconds: broken ? Math.max(seconds, this.minPollInterval) : seconds, lost: lost + 1 };
  }

  /**
   * @param {number} seconds
   * @param {number | null} deadline
   * @param {string} task
   */
  async pause(seconds, deadline, task) {
    if (deadline !== null && Date.now() + seconds * 1000 >= deadline) {
      throw new WaitTimeoutError(`the wait limit is over, the task goes on: ${task}`, { code: 'wait_timeout', task });
    }
    await sleep(seconds);
  }

  /**
   * Главный вызов: создать видео и дождаться. `url` результата - ссылка на созданное видео (живёт 24 часа).
   * @param {string} file
   * @param {{ files?: Record<string, string>, project?: number, onProgress?: OnProgress, timeout?: number }} [options]
   */
  async createAndWait(file, options = {}) {
    const { task } = await this.create(file, options);
    return this.wait(task, options);
  }

  /**
   * Скачивает созданное видео в `path` потоком. Принимает номер готового задания или ссылку из `url`.
   * @param {string} taskOrUrl
   * @param {string} path
   */
  async download(taskOrUrl, path) {
    if (/^https?:\/\//.test(taskOrUrl)) return this.save(taskOrUrl, path);
    let current;
    for (;;) {
      try {
        current = await this.status(taskOrUrl);
        break;
      } catch (failure) {
        // Сразу после `wait` этот запрос статуса идёт раньше, чем разрешает сервер: пауза та же, что в `wait`.
        if (!(failure instanceof RateLimitedError)) throw failure;
        await sleep(this.retryPoll(failure, taskOrUrl, 0).seconds);
      }
    }
    if (current.state !== 'done' || !current.url) {
      throw new VubError(`the video is not ready: ${current.state}`, { code: 'not_ready', task: taskOrUrl });
    }
    const link = current.url;
    return ofTask(taskOrUrl, () => this.save(link, path));
  }

  /**
   * Скачивание по ссылке с повторами.
   * @param {string} link
   * @param {string} path
   */
  async save(link, path) {
    await mkdir(dirname(path), { recursive: true });
    for (let attempt = 1; ; attempt += 1) {
      const failure = await this.downloadOnce(link, path);
      if (failure === null) return path;
      if (attempt >= this.maxAttempts) {
        throw new ConnectionLostError(`the download was interrupted: ${failure.message}`, { code: 'network' });
      }
      await sleep(this.backoff(attempt));
    }
  }

  /**
   * Одна попытка скачивания: `null` при успехе или причина обрыва (повторить); отказ сервера - ошибкой.
   * @param {string} link
   * @param {string} path
   * @returns {Promise<Error | null>}
   */
  async downloadOnce(link, path) {
    try {
      const reply = await fetch(link, { signal: AbortSignal.timeout(600_000) });
      if (reply.status >= 500) {
        await reply.body?.cancel();
        return new Error(`HTTP ${reply.status}`);
      }
      if (!reply.ok || !reply.body) {
        throw new VubError(`download refused: HTTP ${reply.status}`, { code: `download_${reply.status}`, status: reply.status });
      }
      await pipeline(/** @type {any} */ (reply.body), createWriteStream(`${path}.part`));
      await rename(`${path}.part`, path);
      return null;
    } catch (failure) {
      if (failure instanceof VubError) throw failure;
      return /** @type {Error} */ (failure);
    }
  }

  /**
   * Отмена одного задания; повтор даёт те же значения. `refunded` - возвращённые кредиты.
   * @param {string} task
   */
  async cancel(task) {
    const { data } = await ofTask(task, () => this.call('POST', `/tasks/${task}/cancel`));
    return { task: String(data.task), state: String(data.state), refunded: data.refunded, balance: data.balance };
  }

  /**
   * Отмена пачкой: до 100 номеров за запрос, длинный список библиотека делит сама. Отказ по номеру (`not_found`) - в
   * поле `error` результата, а не исключение. Отказ запроса очередной пачки - исключение; результаты уже отменённых
   * заданий - в его поле `items`.
   * @param {Iterable<string>} tasks
   */
  async cancelMany(tasks) {
    /** @type {{ task: string, state: string | null, refunded: number, error: string | null }[]} */
    const items = [];
    let balance = 0;
    let batch = /** @type {string[]} */ ([]);
    const send = async () => {
      const { data } = await this.call('POST', '/tasks/cancel', { tasks: batch });
      for (const row of data.results) {
        items.push({ task: row.task, state: row.state ?? null, refunded: Number(row.refunded ?? 0), error: row.error?.code ?? null });
      }
      balance = Number(data.balance ?? 0);
      batch = [];
    };
    try {
      for (const task of tasks) {
        batch.push(task);
        if (batch.length === BATCH) await send();
      }
      if (batch.length) await send();
    } catch (error) {
      if (error instanceof VubError) error.items = items;
      throw error;
    }
    return { items, balance };
  }

  // --- много файлов ---------------------------------------------------------------------------------------------

  /**
   * Создаёт видео из череды файлов (массив, генератор, асинхронный генератор любой длины). Одновременно идёт не больше
   * `concurrency` заданий (по умолчанию 100 - пул потоков аккаунта); файлы берутся по одному, память от числа файлов
   * не растёт. Итоги отдаются по мере готовности: `{ file, task }` или `{ file, error }` (номер задания -
   * `error.task`). Выход из цикла останавливает выдачу новых заданий, идущие дождутся конца.
   *
   * Отказ по пределу (`rate_limited`, `too_many_uploads`) - не ошибка файла:
   * библиотека ждёт срок сервера и повторяет тот же шаг, новые файлы на это время не берёт. Функция обратной
   * связи получает состояние `rate_limited`. Выход из цикла прерывает это ожидание.
   * @param {Iterable<string | [string, Record<string, string>]> | AsyncIterable<string | [string, Record<string, string>]>} files
   * @param {{ concurrency?: number, timeout?: number, onProgress?: OnProgress }} [options]
   * @returns {AsyncGenerator<{ file: string, task?: ReturnType<typeof VubClient.task>, error?: VubError }>}
   */
  async *createMany(files, options = {}) {
    const limit = Math.max(1, options.concurrency ?? 100);
    const source = Symbol.asyncIterator in files ? files[Symbol.asyncIterator]() : files[Symbol.iterator]();
    /** @type {Map<number, Promise<{ id: number, outcome: { file: string, task?: ReturnType<typeof VubClient.task>, error?: VubError } }>>} */
    const pending = new Map();
    const gate = new Gate();
    let ended = false;
    let id = 0;
    const start = (/** @type {string | [string, Record<string, string>]} */ item) => {
      const number = id;
      id += 1;
      pending.set(number, this.one(item, options, gate).then((outcome) => ({ id: number, outcome })));
    };
    try {
      for (;;) {
        if (!ended) ended = await takeFiles(source, () => pending.size < limit && !gate.left(), start);
        if (pending.size === 0) {
          if (ended) return;
          await gate.wait();
          continue;
        }
        const first = await this.firstDone([...pending.values()], ended ? 0 : gate.left());
        if (first === null) continue;
        pending.delete(first.id);
        yield first.outcome;
      }
    } finally {
      gate.stop();
      await Promise.allSettled(pending.values());
    }
  }

  /**
   * Первый готовый из идущих или `null`, когда вышел срок паузы `left` и пора брать новые файлы.
   * @template T
   * @param {Promise<T>[]} running
   * @param {number} left
   * @returns {Promise<T | null>}
   */
  async firstDone(running, left) {
    if (!left) return Promise.race(running);
    /** @type {ReturnType<typeof setTimeout> | undefined} */
    let timer;
    const open = /** @type {Promise<null>} */ (new Promise((done) => {
      timer = setTimeout(() => done(null), left * 1000);
    }));
    try {
      return await Promise.race([...running, open]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Шаг череды через общую паузу: отказ по пределу ждёт срок сервера и повторяет тот же шаг.
   * @template T
   * @param {Gate} gate
   * @param {() => Promise<T>} step
   * @param {OnProgress | undefined} onProgress
   * @param {string} [task]
   * @returns {Promise<T>}
   */
  async through(gate, step, onProgress, task = '') {
    /** @type {RateLimitedError | null} */
    let refusal = null;
    for (;;) {
      if (!(await gate.wait())) {
        throw refusal ?? new RateLimitedError('the run was stopped during the pause of the limit', { code: 'rate_limited', task: task || null });
      }
      try {
        return await step();
      } catch (error) {
        if (!(error instanceof RateLimitedError)) throw error;
        refusal = error;
        gate.hold(Math.max(error.retryAfter || LIMIT_PAUSE, this.retryDelay));
        onProgress?.({ percent: 0, state: 'rate_limited', text: error.text, queuePosition: null, task });
      }
    }
  }

  /**
   * @param {string | [string, Record<string, string>]} item
   * @param {{ timeout?: number, onProgress?: OnProgress }} options
   * @param {Gate} gate
   */
  async one(item, options, gate) {
    const [path, files] = typeof item === 'string' ? [item, undefined] : item;
    const { timeout, onProgress } = options;
    try {
      const { task } = await this.through(gate, () => this.upload(path, { files, onProgress }), onProgress);
      await this.through(gate, () => this.confirm(task), onProgress, task);
      return { file: path, task: await this.wait(task, { timeout, onProgress }) };
    } catch (error) {
      if (error instanceof VubError) return { file: path, error };
      throw error;
    }
  }
}

/** Вызов функции обратной связи при каждом изменении процента, состояния, текста или места в очереди. */
class Watch {
  /**
   * @param {string} task
   * @param {OnProgress | undefined} callback
   */
  constructor(task, callback) {
    this.task = task;
    this.callback = callback;
    /** @type {Progress | null} */
    this.last = null;
  }

  get percent() {
    return this.last?.percent ?? 0;
  }

  /** @param {ReturnType<typeof VubClient.task>} current */
  ofStatus(current) {
    const percent = current.state === 'done' ? 100 : current.progress;
    this.emit(percent, current.state, current.statusText, current.state === 'waiting' ? current.queuePosition : null);
  }

  /**
   * @param {number} percent
   * @param {string} state
   * @param {string | null} text
   * @param {number | null} queuePosition
   */
  emit(percent, state, text, queuePosition) {
    const event = { percent, state, text, queuePosition, task: this.task };
    const previous = this.last;
    this.last = event;
    const same = previous && previous.percent === percent && previous.state === state && previous.text === text && previous.queuePosition === queuePosition;
    if (this.callback && !same) this.callback(event);
  }
}

/**
 * @param {ReturnType<typeof VubClient.task>} current
 * @param {string} task
 */
function failed(current, task) {
  const reason = current.reason ?? {};
  return new TaskFailedError(String(reason.text ?? `the task is ${current.state}`), {
    state: current.state,
    code: String(reason.code ?? current.state),
    task,
  });
}
