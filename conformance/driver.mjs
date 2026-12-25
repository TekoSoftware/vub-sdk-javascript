// Ведущая программа общих сценариев (`conformance/scenarios.json`) для библиотеки JavaScript.
// Читает описание сценария (файл из аргумента), выполняет вызовы библиотеки и печатает одну строку JSON: результаты
// операций, ход выполнения и ошибки в виде, общем для всех пяти языков.

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import v8 from 'node:v8';
import vm from 'node:vm';
import { VubClient, VubError } from '../index.js';

/** @type {Record<string, any>} */
const spec = JSON.parse(readFileSync(process.argv[2], 'utf8'));
const work = spec.workdir;
/** @type {any[]} */
const events = [];
/** @type {Record<string, VubClient>} */
const clients = {};

/** @param {string} name */
function clientOf(name) {
  if (!clients[name]) {
    const conf = spec.clients[name];
    const o = spec.options;
    clients[name] = new VubClient({
      key: conf.key,
      project: conf.project,
      baseUrl: spec.base_url,
      pollInterval: o.poll_interval,
      minPollInterval: o.min_poll_interval ?? 0,
      retryDelay: o.retry_delay,
      maxAttempts: o.max_attempts,
      busyAttempts: o.busy_attempts,
      waitCreditTimeout: o.wait_credit_timeout,
    });
  }
  return clients[name];
}

/** @param {any} event */
const onProgress = (event) => events.push([event.percent, event.state, event.queuePosition, event.text]);

/** @param {any} t */
const plainTask = (t) => ({ ...t, queue_position: t.queuePosition, file_name: t.fileName, status_text: t.statusText, expires_at: t.expiresAt });

/** @param {VubError} e */
const errorOf = (e) => {
  const x = /** @type {any} */ (e);
  return {
    kind: x.kind,
    code: x.code,
    status: x.status,
    message: x.text,
    field: x.field,
    retry_after: x.retryAfter,
    task: x.task,
    state: x.state ?? null,
    price: x.price ?? null,
    balance: x.balance ?? null,
    remaining: x.remaining ?? null,
    reserve: x.reserve ?? null,
    lifted_by_top_up: x.liftedByTopUp ?? null,
    request_id: x.requestId ?? null,
    items_done: x.items?.length ?? 0,
  };
};

/**
 * @param {any} op
 * @param {VubClient} client
 */
async function many(op, client) {
  const count = Number(op.count);
  const probe = Boolean(op.memory_probe);
  let heapQuarter = 0;
  let done = 0;
  let errors = 0;
  // Сборка мусора перед замером: без неё куча качается на мегабайты и скрывает рост.
  v8.setFlagsFromString('--expose-gc');
  const gc = /** @type {() => void} */ (vm.runInContext('gc', vm.createContext({})));
  function* source() {
    for (let i = 0; i < count; i += 1) yield join(work, op.file);
  }
  let number = 0;
  for await (const outcome of client.createMany(source(), { concurrency: Number(op.concurrency ?? 100) })) {
    if (outcome.task) done += 1;
    else errors += 1;
    number += 1;
    if (probe && number === Math.floor(count / 4)) {
      gc();
      heapQuarter = v8.getHeapStatistics().used_heap_size;
    }
  }
  /** @type {Record<string, any>} */
  const value = { count, done, errors };
  if (probe) {
    gc();
    Object.assign(value, { heap_quarter: heapQuarter, heap_end: v8.getHeapStatistics().used_heap_size });
  }
  return value;
}

/** @param {any} op */
async function run(op) {
  const client = clientOf(op.client ?? 'main');
  /** @type {Record<string, string>} */
  const files = {};
  for (const [name, path] of Object.entries(op.files ?? {})) files[name] = join(work, String(path));
  switch (op.op) {
    case 'create_and_wait':
      return plainTask(await client.createAndWait(join(work, op.file), { files, onProgress, timeout: op.timeout }));
    case 'upload':
      return await client.upload(join(work, op.file), { files });
    case 'quote':
      return await client.quote(op.task);
    case 'confirm':
      return { ...(await client.confirm(op.task)), queue_position: null };
    case 'status':
      return plainTask(await client.status(op.task));
    case 'wait':
      return plainTask(await client.wait(op.task, { onProgress, timeout: op.timeout }));
    case 'download': {
      const path = await client.download(op.task, join(work, op.path));
      const data = readFileSync(path);
      return { path: op.path, size: data.length, sha256: createHash('sha256').update(data).digest('hex') };
    }
    case 'cancel':
      return await client.cancel(op.task);
    case 'cancel_many':
      return await client.cancelMany(op.tasks);
    case 'projects':
      return { projects: await client.projects() };
    case 'balance':
      return await client.balance();
    case 'create_many':
      return await many(op, client);
    default:
      throw new Error(`unknown op ${op.op}`);
  }
}

function peakKib() {
  const line = readFileSync('/proc/self/status', 'utf8').split('\n').find((row) => row.startsWith('VmHWM:'));
  return line ? Number(line.split(/\s+/)[1]) : 0;
}

/** @type {any[]} */
const results = [];
for (const op of spec.ops) {
  try {
    results.push({ ok: true, value: await run(op) });
  } catch (error) {
    if (!(error instanceof VubError)) throw error;
    results.push({ ok: false, error: errorOf(error) });
  }
}
process.stdout.write(`${JSON.stringify({ results, events, peak_kib: peakKib() })}\n`);
