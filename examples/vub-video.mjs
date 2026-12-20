//ru Video Unique Booster: готовое видео из одного ролика по настройкам проекта.
//en Video Unique Booster: a ready video from one clip with the settings of a project.
//
//ru ЧТО ИЗМЕНИТЬ. Остальной код менять не нужно:
//en WHAT TO CHANGE. The rest of the code stays as it is:
//ru PROJECT - число: номер проекта. Замените 0 своим номером.
//en PROJECT - a number: the project number. Replace 0 with your number.
//ru FROM_REQUEST - список названий: настройки, файл которых идёт вместе с запросом. Пустой список - таких настроек нет.
//en FROM_REQUEST - a list of names: the settings whose file goes with the request. An empty list means there are none.
//ru Ключ - строка вида vub_...: пример берёт её из переменной окружения VUB_KEY. В код ключ не вписывается.
//en The key - a string like vub_...: the example reads it from the VUB_KEY environment variable. Do not type the key in the code.
const PROJECT = 0;
//ru Список настроек с файлом из запроса: пустой список - файлов из запроса нет.
//en The settings with a file from the request: an empty list means no files from the request.
/** @type {string[]} */
const FROM_REQUEST = [];
//
//ru Как задать ключ в окне, где запускается пример (ключ действует, пока окно открыто):
//en How to set the key in the window where the example runs (the key lasts while the window is open):
//ru   Windows PowerShell:         $env:VUB_KEY = "vub_..."
//en   Windows PowerShell:           $env:VUB_KEY = "vub_..."
//ru   Windows, командная строка:  set VUB_KEY=vub_...
//en   Windows, command prompt:      set VUB_KEY=vub_...
//ru   macOS и Linux (bash, zsh):  export VUB_KEY=vub_...
//en   macOS and Linux (bash, zsh):  export VUB_KEY=vub_...
//
//ru Нужно: Node.js 18 или новее, ключ в переменной окружения VUB_KEY.
//en Needs: Node.js 18 or newer, the key in the VUB_KEY environment variable.
//ru Ключ хранится только на сервере, не в коде страницы и не у посетителей.
//en The key stays on the server only: not in page code, not with visitors.
//ru Создание занимает минуты: makeVideo вызывается из фоновой задачи.
//en Creation takes minutes: call makeVideo from a background job.
//ru Номер задания хранится рядом с номером заказа (файл vub-orders.json; на сайте - ваша база данных).
//en The task number is kept next to the order number (the file vub-orders.json; on a site - your database).
//ru Повтор с тем же номером заказа не передаёт файл и не списывает кредиты второй раз.
//en A repeat with the same order number does not send the file and does not charge a second time.
//
//ru Проверка из командной строки (сохранить как vub-video.mjs):
//en Command line check (save as vub-video.mjs):
//   node vub-video.mjs clip.mp4 order-1001
//ru Вместо clip.mp4 - путь к файлу видео, вместо order-1001 - номер заказа.
//en Instead of clip.mp4 - the path of the video file, instead of order-1001 - the order number.
//ru В своём коде: const url = await makeVideo('clip.mp4', 'order-1001', files);
//en In your code: const url = await makeVideo('clip.mp4', 'order-1001', files);

import { createReadStream } from 'node:fs';
import { readFile, stat, writeFile } from 'node:fs/promises';
import http from 'node:http';
import https from 'node:https';
import { extname } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { pathToFileURL } from 'node:url';

const API = `${process.env.VUB_API_URL || 'https://cloud.videouniquebooster.com'}/api/v1/video`;
//ru Файл с номерами заданий по номерам заказов. На сайте это таблица вашей базы данных.
//en The file with task numbers by order numbers. On a site this is a table of your database.
const ORDERS = process.env.VUB_ORDERS || 'vub-orders.json';
//ru Проверка до первого запроса: расширения, которые принимает сервис. Сервер расширение не получает.
//en A check before the first request: the extensions the service takes. The server does not receive the extension.
const EXTENSIONS = new Set([
  'mp4', 'm4v', 'mov', 'webm', 'mkv', 'avi', 'wmv', 'flv', 'mpg', 'mpeg', 'ts', 'm2ts', '3gp',
  'png', 'jpg', 'jpeg', 'webp', 'gif', 'mp3', 'wav', 'aac', 'm4a', 'ogg', 'opus', 'flac', 'wma',
]);
//ru Отказы, после которых тот же запрос повторяется через срок сервера.
//en Refusals after which the same request is sent again after the server term.
const WAIT = ['busy', 'confirm_in_progress', 'rate_limited', 'too_many_uploads', 'storage_unavailable'];
const AGAIN = 'run again with the same order number: no second charge';

/**
 * @typedef {{ error?: { code?: string, message?: string }, state?: string, task?: string, url?: string,
 *   retry_after?: number, reason?: { code: string, text: string },
 *   upload?: { video: Slot, files: Record<string, Slot> } }} Answer
 * @typedef {{ url: string, headers?: Record<string, string> }} Slot
 * @typedef {Record<string, { task: string, uploaded: boolean }>} Orders
 */

/** @param {number} seconds */
const sleep = (seconds) => new Promise((done) => setTimeout(done, seconds * 1000));

//ru Обрыв связи: запрос повторяется около двух минут. Повтор безопасен: подтверждение по номеру задания не списывает второй раз.
//en Connection loss: the request is sent again for about two minutes. A repeat is safe: confirming a task number never charges twice.
/**
 * @param {string} method
 * @param {string} path
 * @param {object} [body]
 * @returns {Promise<{ response: Response, data: Answer }>}
 */
async function send(method, path, body) {
  for (let attempt = 1; ; attempt += 1) {
    try {
      const response = await fetch(API + path, {
        method,
        headers: { Authorization: `Bearer ${process.env.VUB_KEY}`, 'Content-Type': 'application/json' },
        body: body && JSON.stringify(body),
        signal: AbortSignal.timeout(90_000),
      });
      return { response, data: await response.json() };
    } catch (error) {
      const { message, cause } = /** @type {Error & { cause?: Error }} */ (error);
      if (attempt >= 10) throw new Error(`connection_lost: ${cause?.message ?? message} - ${AGAIN}`);
      await sleep(attempt * 3);
    }
  }
}

/**
 * @param {string} method
 * @param {string} path
 * @param {object} [body]
 * @returns {Promise<Answer>}
 */
async function api(method, path, body) {
  for (let attempt = 1; ; attempt += 1) {
    const { response, data } = await send(method, path, body);
    if (response.ok) return data;
    const code = data.error?.code ?? `http_${response.status}`;
    const pause = Number(response.headers.get('retry-after')) || 15;
    if (!WAIT.includes(code) || pause > 60 || attempt >= 30) throw new Error(`${code}: ${data.error?.message}`);
    await sleep(pause);
  }
}

/**
 * @param {Slot} slot
 * @param {string} path
 * @param {number} size
 * @returns {Promise<void>}
 */
function putOnce(slot, path, size) {
  return new Promise((resolve, reject) => {
    const client = slot.url.startsWith('https:') ? https : http;
    const options = { method: 'PUT', headers: { ...slot.headers, 'Content-Length': size } };
    const request = client.request(slot.url, options, (response) => {
      response.resume();
      if (Number(response.statusCode) < 300) resolve();
      else reject(Object.assign(new Error(`upload_failed: HTTP ${response.statusCode}`), { final: true }));
    });
    //ru Node проверяет молчание соединения в два приёма: передача без движения обрывается за одну-две минуты.
    //en Node checks a silent connection in two steps: a transfer with no progress stops after one to two minutes.
    request.setTimeout(60_000, () => request.destroy(new Error('timeout')));
    //ru Хранилище может принять файл и оборвать соединение без ответа: без этих строк скрипт молча завершается.
    //en Storage can take the file and drop the connection with no reply: without these lines the script just exits.
    request.on('error', reject);
    request.on('close', () => reject(new Error('connection closed')));
    pipeline(createReadStream(path), request).catch(reject);
  });
}

//ru Файл уходит потоком, без чтения в память. Оборванная передача повторяется по тому же адресу.
//en The file goes as a stream, not read into memory. A broken transfer is repeated to the same address.
/**
 * @param {Slot} slot
 * @param {string} path
 */
async function put(slot, path) {
  const { size } = await stat(path);
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await putOnce(slot, path, size);
    } catch (error) {
      if (/** @type {{ final?: boolean }} */ (error).final) throw error;
      if (attempt >= 5) throw new Error(`connection_lost: ${/** @type {Error} */ (error).message} - ${AGAIN}`);
      await sleep(attempt * 3);
    }
  }
}

/** @returns {Promise<Orders>} */
async function loadOrders() {
  return JSON.parse(await readFile(ORDERS, 'utf8').catch(() => '{}'));
}

/**
 * @param {string} order
 * @param {{ task: string, uploaded: boolean } | null} entry
 */
async function saveOrder(order, entry) {
  const found = await loadOrders();
  if (entry) found[order] = entry;
  else delete found[order];
  await writeFile(ORDERS, JSON.stringify(found));
}

/**
 * @param {string} orderId
 * @param {string} task
 * @returns {Promise<string>}
 */
async function waitFor(orderId, task) {
  for (;;) {
    const status = await api('GET', `/tasks/${task}`);
    if (status.state === 'done' && status.url) return status.url;
    if (['failed', 'cancelled', 'expired'].includes(String(status.state))) {
      await saveOrder(orderId, null);
      throw new Error(`${status.reason?.code ?? status.state}: ${status.reason?.text ?? 'no video'}`);
    }
    await sleep(status.retry_after ?? 15);
  }
}

/**
 * @param {string} role
 * @param {string | undefined} path
 */
async function check(role, path) {
  if (!path || !(await stat(path).then((info) => info.isFile(), () => false))) throw new Error(`file_missing: ${role}`);
  if (!EXTENSIONS.has(extname(path).slice(1).toLowerCase())) throw new Error(`unsupported_file: ${path}`);
}

/**
 * @param {string} orderId
 * @param {string} task
 */
async function confirm(orderId, task) {
  //ru 2. Подтвердить: сервер проверяет файл, считает цену, списывает кредиты и запускает или ставит в очередь.
  //ru Ответ 200 (запущено) и 202 (в очереди) - оба успех. Повтор подтверждения не списывает второй раз.
  //en 2. Confirm: the server checks the file, counts the price, charges and starts or queues the video.
  //en The answers 200 (started) and 202 (queued) are both a success. A repeated confirm does not charge again.
  try {
    await api('POST', `/tasks/${task}/confirm`);
  } catch (error) {
    if (!/** @type {Error} */ (error).message.startsWith('connection_lost')) await saveOrder(orderId, null);
    throw error;
  }
}

/**
 * @param {string} orderId
 * @param {Record<string, string | undefined>} sources
 * @returns {Promise<string>}
 */
async function sendFiles(orderId, sources) {
  //ru 1. Получить адреса и передать ролик и файлы настроек
  //en 1. Get the addresses and send the clip and the setting files
  const place = await api('POST', '/uploads', FROM_REQUEST.length ? { project: PROJECT, files: FROM_REQUEST } : { project: PROJECT });
  const task = String(place.task);
  await saveOrder(orderId, { task, uploaded: false });
  await put(/** @type {Slot} */ (place.upload?.video), String(sources.video));
  for (const setting of FROM_REQUEST) await put(/** @type {Slot} */ (place.upload?.files[setting]), String(sources[setting]));
  await saveOrder(orderId, { task, uploaded: true });
  return task;
}

/**
 * @param {string} videoPath
 * @param {string} orderId
 * @param {Record<string, string>} [files]
 * @returns {Promise<string>}
 */
export async function makeVideo(videoPath, orderId, files = {}) {
  if (!process.env.VUB_KEY) throw new Error('no_key: VUB_KEY is not set');
  if (!orderId) throw new Error('no_order: the order number is empty');
  /** @type {Record<string, string | undefined>} */
  const sources = { video: videoPath };
  for (const setting of FROM_REQUEST) sources[setting] = files[setting];
  for (const [role, path] of Object.entries(sources)) await check(role, path);

  //ru Повтор того же заказа: номер задания уже записан, файл второй раз не передаётся.
  //en A repeat of the same order: the task number is already saved, the file is not sent again.
  const saved = (await loadOrders())[orderId];
  let task = saved?.task ?? '';
  const state = task ? (await api('GET', `/tasks/${task}`)).state : '';
  if (['done', 'queued', 'waiting', 'processing'].includes(String(state))) return waitFor(orderId, task);
  if (!(state === 'awaiting_upload' && saved?.uploaded)) task = await sendFiles(orderId, sources);

  await confirm(orderId, task);
  //ru 3. Проверять, пока видео не готово
  //en 3. Check until the video is ready
  return waitFor(orderId, task);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [videoPath, orderId, ...rest] = process.argv.slice(2);
  const files = Object.fromEntries(FROM_REQUEST.map((setting, i) => [setting, rest[i]]));
  makeVideo(videoPath, orderId, files).then(
    (url) => process.stdout.write(`${url}\n`),
    (error) => {
      process.stderr.write(`${error.message}\n`);
      process.exitCode = 1;
    },
  );
}
