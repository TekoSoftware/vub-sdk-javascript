// Клиент публичного API «Видео»: порядок «адрес - передача файла - подтверждение - ход - ссылка».
//
// Библиотека не считает и не присылает хэш, размер, тип, расширение и имя файла, ключа повтора нет: она передаёт файл
// потоком и называет серверу только номер проекта, названия настроек и номера заданий.
// Сроки (`timeout`, `pollInterval`, `retryDelay`) - в секундах.

import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, rename, stat } from 'node:fs/promises';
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
const API = '/api/v1/video';
const RECONNECTING = 'Переподключаюсь';
const BATCH = 100;
const CONFIRM_REPEATS = 60;
const MAX_SERVER_PAUSE = 60;

/** @param {number} seconds */
const sleep = (seconds) => new Promise((done) => setTimeout(done, Math.max(seconds, 0) * 1000));

/**
 * @typedef {{ percent: number, state: string, text: string | null, queuePosition: number | null, task: string }} Progress
 * @typedef {(event: Progress) => void} OnProgress
 * @typedef {Record<string, any>} Json
 */

export class VubClient {
  /**
   * @param {{ key?: string, project: number, baseUrl?: string, pollInterval?: number, minPollInterval?: number,
   *   retryDelay?: number, maxAttempts?: number, busyAttempts?: number, waitCreditTimeout?: boolean }} options
   *   `key` - ключ `vub_...`; не указан - переменная окружения `VUB_KEY`. `project` - номер проекта.
   *   `pollInterval` - пауза между запросами хода (по умолчанию срок сервера); не короче 2 секунд: сервер отвечает
   *   `rate_limited` на опрос одного задания чаще. `minPollInterval` - нижняя граница паузы (2 секунды; меньшее
   *   значение нужно только проверкам самой библиотеки). `waitCreditTimeout: true` - после
   *   `credit_timeout` библиотека сама ждёт срок сервера и повторяет запрос адреса.
   */
  constructor(options) {
    const key = options.key || process.env.VUB_KEY || '';
    if (!key) throw new InvalidKeyError('no key: pass key or set VUB_KEY', { code: 'no_key' });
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
      const error = answer.data
        ? fromResponse(answer.status, answer.data.error ?? {}, answer.pause)
        : new VubError(`HTTP ${answer.status}`, { code: `http_${answer.status}`, status: answer.status });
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

  /** Свободные кредиты и остаток суточного предела ключа (`remaining`; `null` - предела нет). */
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
    for (const [name, path] of sources) {
      const found = await stat(path).then((info) => info.size >= 0, () => false);
      if (!found) throw new FileRejectedError(`file not found: ${path}`, { code: 'file_missing', field: name });
    }
    /** @type {Json} */
    const body = { project: options.project ?? this.project };
    if (names.length) body.files = names;
    const data = await this.issue(body, options.onProgress);
    const slots = { video: data.upload.video, ...data.upload.files };
    for (const [name, path] of sources) await this.put(slots[name], path);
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
    const { size } = await stat(path);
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
      pipeline(createReadStream(path), request).catch((error) => {
        failure ??= error;
        resolve(undefined);
      });
    });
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
    const { data } = await this.call('POST', '/quote', { task });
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
    const { data } = await this.call('POST', `/tasks/${task}/confirm`);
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
    return VubClient.task((await this.call('GET', `/tasks/${task}`)).data);
  }

  /**
   * Ждёт готовности. По умолчанию без предела по времени, в том числе в очереди (`waiting`); `timeout` - свой срок
   * в секундах (`WaitTimeoutError`, задание продолжается). Обрыв связи не ошибка: запросы хода повторяются.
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
        if (failure instanceof RateLimitedError) {
          // Опрос чаще раза в 2 секунды: выполнить пожелание сервера (`retryAfter`), а не падать.
          await this.pause(Math.max(failure.retryAfter ?? 0, this.minPollInterval), deadline, task);
          continue;
        }
        if (!(failure instanceof ConnectionLostError)) throw failure;
        lost += 1;
        watch.emit(watch.percent, 'reconnecting', RECONNECTING, null);
        await this.pause(this.backoff(Math.min(lost, 6)), deadline, task);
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
    let link = taskOrUrl;
    if (!/^https?:\/\//.test(taskOrUrl)) {
      const current = await this.status(taskOrUrl);
      if (current.state !== 'done' || !current.url) {
        throw new VubError(`the video is not ready: ${current.state}`, { code: 'not_ready', task: taskOrUrl });
      }
      link = current.url;
    }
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
    const { data } = await this.call('POST', `/tasks/${task}/cancel`);
    return { task: String(data.task), state: String(data.state), refunded: data.refunded, balance: data.balance };
  }

  /**
   * Отмена пачкой: до 100 номеров за запрос, длинный список библиотека делит сама. Отказ по номеру (`not_found`) - в
   * поле `error` результата, а не исключение.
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
    for (const task of tasks) {
      batch.push(task);
      if (batch.length === BATCH) await send();
    }
    if (batch.length) await send();
    return { items, balance };
  }

  // --- много файлов ---------------------------------------------------------------------------------------------

  /**
   * Создаёт видео из череды файлов (массив, генератор, асинхронный генератор любой длины). Одновременно идёт не больше
   * `concurrency` заданий (по умолчанию 100 - пул потоков аккаунта); файлы берутся по одному, память от числа файлов
   * не растёт. Итоги отдаются по мере готовности: `{ file, task }` или `{ file, error }`. Выход из цикла
   * останавливает выдачу новых заданий, идущие дождутся конца.
   * @param {Iterable<string | [string, Record<string, string>]> | AsyncIterable<string | [string, Record<string, string>]>} files
   * @param {{ concurrency?: number, timeout?: number, onProgress?: OnProgress }} [options]
   * @returns {AsyncGenerator<{ file: string, task?: ReturnType<typeof VubClient.task>, error?: VubError }>}
   */
  async *createMany(files, options = {}) {
    const limit = Math.max(1, options.concurrency ?? 100);
    const source = Symbol.asyncIterator in files ? files[Symbol.asyncIterator]() : files[Symbol.iterator]();
    /** @type {Map<number, Promise<{ id: number, outcome: { file: string, task?: ReturnType<typeof VubClient.task>, error?: VubError } }>>} */
    const pending = new Map();
    let ended = false;
    let id = 0;
    try {
      for (;;) {
        while (!ended && pending.size < limit) {
          const next = await source.next();
          if (next.done) {
            ended = true;
            break;
          }
          const number = id;
          id += 1;
          pending.set(number, this.one(next.value, options).then((outcome) => ({ id: number, outcome })));
        }
        if (pending.size === 0) return;
        const { id: finished, outcome } = await Promise.race(pending.values());
        pending.delete(finished);
        yield outcome;
      }
    } finally {
      await Promise.allSettled(pending.values());
    }
  }

  /**
   * @param {string | [string, Record<string, string>]} item
   * @param {{ timeout?: number, onProgress?: OnProgress }} options
   */
  async one(item, options) {
    const [path, files] = typeof item === 'string' ? [item, undefined] : item;
    try {
      return { file: path, task: await this.createAndWait(path, { files, timeout: options.timeout, onProgress: options.onProgress }) };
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
