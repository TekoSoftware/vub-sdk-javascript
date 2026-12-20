// Сценарии библиотеки JavaScript против тестового сервера. Запуск: `node --test`.
// Сервер и сравнение - скрипт conformance/run_conformance.py (нужен Python 3.10 или новее: python3 в PATH).
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import assert from 'node:assert/strict';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const python = process.env.VUB_TEST_PYTHON || 'python3';

const probe = spawnSync(python, ['-I', '-c', 'import sys; print(sys.version_info >= (3, 10))'], { encoding: 'utf8' });
const hasPython = probe.status === 0 && probe.stdout.trim() === 'True';

test('scenarios against the contract server', { skip: !hasPython && 'нужен python3 версии 3.10 или новее' }, () => {
  const done = spawnSync(python, ['-I', '-B', join(root, 'conformance', 'run_conformance.py'), 'javascript'], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  assert.equal(done.status, 0, `${done.stdout}\n${done.stderr}`);
});

test('a file of 256 MiB is streamed and a long run keeps memory flat', { skip: !hasPython && 'нужен python3' }, () => {
  const done = spawnSync(python, ['-I', '-B', join(root, 'conformance', 'run_conformance.py'), 'javascript', '--extended', 'create_and_wait'], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
    timeout: 900000,
  });
  assert.equal(done.status, 0, `${done.stdout}\n${done.stderr}`);
});
