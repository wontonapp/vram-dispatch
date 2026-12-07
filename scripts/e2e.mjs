#!/usr/bin/env node
// End-to-end proof with two fake workers. Run from the repository root after
// `cd control-plane && npm run build`; CI does exactly that.
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

const API = 'Bearer e2e-api-token-000000'
const WORKER = 'e2e-worker-token-0000'
const BASE = `http://127.0.0.1:${process.env.E2E_PORT ?? 3713}`
const dir = await mkdtemp(path.join(os.tmpdir(), 'vram-e2e-'))
const children = []
let failed = false

function start(command, args, env) {
  const child = spawn(command, args, { env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] })
  child.stdout.on('data', (chunk) => process.stdout.write(`[${path.basename(command)}] ${chunk}`))
  child.stderr.on('data', (chunk) => process.stderr.write(`[${path.basename(command)}] ${chunk}`))
  children.push(child)
  return child
}

function assert(condition, message) {
  if (!condition) throw new Error(message)
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function waitFor(check, message, timeoutMs = 25_000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const value = await check()
    if (value) return value
    await sleep(250)
  }
  throw new Error(`等不到：${message}`)
}

async function call(method, url, body, userId = 'e2e-user') {
  const response = await fetch(`${BASE}${url}`, {
    method,
    headers: {
      authorization: API,
      'x-on-behalf-of': userId,
      'content-type': 'application/json',
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  return { status: response.status, body: await response.json().catch(() => null) }
}

async function submit(userId = 'e2e-user', extra = {}) {
  const response = await call('POST', '/v1/jobs', { modelKey: 'fake-image', kind: 'image', input: { prompt: 'e2e' }, ...extra }, userId)
  assert(response.status === 202, `提交失败：${response.status}`)
  return response.body.jobId
}

async function status(jobId, userId = 'e2e-user') {
  const response = await fetch(`${BASE}/v1/jobs/${jobId}/status`, {
    headers: { authorization: API, 'x-on-behalf-of': userId },
  })
  return response.json()
}

async function cleanup() {
  for (const child of children) child.kill('SIGTERM')
  await sleep(500)
  for (const child of children) child.kill('SIGKILL')
  await rm(dir, { recursive: true, force: true })
}

process.on('SIGTERM', () => {
  failed = true
})
process.on('SIGINT', () => {
  failed = true
})

try {
  const control = start('node', ['--disable-warning=ExperimentalWarning', 'control-plane/dist/index.js'], {
    HOST: '127.0.0.1',
    PORT: String(process.env.E2E_PORT ?? 3713),
    API_TOKEN: 'e2e-api-token-000000',
    WORKER_TOKEN: 'e2e-worker-token-0000',
    DB_PATH: path.join(dir, 'db.sqlite'),
    ARTIFACTS_DIR: path.join(dir, 'artifacts'),
    PUBLIC_DIR: path.resolve('control-plane/public'),
    LOG_LEVEL: 'warn',
    MAX_QUEUED_PER_USER: '20',
    DAILY_COST_UNITS: '1000',
    HEARTBEAT_SEC: '1',
    POLL_HOLD_SEC: '2',
    LEASE_SEC: '1',
    LEASE_TTL_SEC: '6',
    WORKER_LOST_SEC: '6',
    WORKER_STALE_SEC: '6',
    RETRY_BACKOFF_SEC: '1,1',
    MAX_RETRIES: '2',
    SCHEDULER_TICK_MS: '200',
    RESERVE_MIB: '2048',
  })
  let exited = false
  control.on('exit', (code) => {
    if (!exited) console.error(`控制面提前退出：${code}`)
    exited = true
  })
  await waitFor(async () => (await fetch(`${BASE}/healthz`).then((r) => r.ok).catch(() => false)), '控制面启动')

  const baseline = await fetch(`${BASE}/v1/jobs/job_missing`).then((r) => r.status)
  assert(baseline === 401, `无令牌应该 401，实际 ${baseline}`)

  const spawnWorker = (name) =>
    start(process.env.PYTHON ?? 'python3', ['fake-worker/fake_worker.py'], {
      CONTROL_PLANE_URL: BASE,
      WORKER_TOKEN: WORKER,
      FAKE_NAME: name,
      FAKE_MODELS: '[{"modelKey":"fake-image","needMib":23500}]',
      FAKE_FREE_MIB: '30000',
      FAKE_JOB_SEC: '2',
      FAKE_ADMIN_PORT: '0',
    })
  // 顺序注册，保证 clusterStatus 的 index 与本地数组一一对应。
  const workers = [spawnWorker('e2e-fake-1')]
  await waitFor(async () => {
    const response = await fetch(`${BASE}/v1/cluster/status`).then((r) => r.json())
    return response.workers.filter((worker) => worker.state !== 'offline').length === 1
  }, '第一个 worker 上线')
  await sleep(1100)
  workers.push(spawnWorker('e2e-fake-2'))
  await waitFor(async () => {
    const response = await fetch(`${BASE}/v1/cluster/status`).then((r) => r.json())
    return response.workers.filter((worker) => worker.state !== 'offline').length === 2
  }, '两个 worker 上线')

  // 双 worker 并发：四单应至少在两台机器上同时跑。
  const users = ['alice', 'bob', 'carol', 'dave']
  const ids = []
  for (const user of users) ids.push(await submit(user))
  const parallel = await waitFor(async () => {
    const response = await fetch(`${BASE}/v1/cluster/status`).then((r) => r.json())
    const running = response.workers.reduce((sum, worker) => sum + worker.running.length, 0)
    return running >= 2 ? response : null
  }, '两台机器同时跑任务')
  assert(parallel.workers.filter((worker) => worker.running.length > 0).length === 2, '任务没有分到两台机器')
  await waitFor(
    async () => (await Promise.all(ids.map((id, index) => status(id, users[index])))).every((row) => row.status === 'succeeded'),
    '四单完成',
  )

  // 排队中取消。
  const queued = await submit('cancel-user')
  const cancelQueued = await call('POST', `/v1/jobs/${queued}/cancel`, undefined, 'cancel-user')
  assert(cancelQueued.status === 200 || cancelQueued.status === 202, `排队取消响应 ${cancelQueued.status}`)

  // 运行中取消。
  const long = await submit('run-cancel')
  await waitFor(async () => {
    const row = await status(long, 'run-cancel')
    return row.status === 'running' || row.status === 'loading_model'
  }, '任务开始运行')
  const cancelRunning = await call('POST', `/v1/jobs/${long}/cancel`, undefined, 'run-cancel')
  assert(cancelRunning.status === 202, `运行取消响应 ${cancelRunning.status}`)
  await waitFor(async () => (await status(long, 'run-cancel')).status === 'cancelled', '运行中取消收尾')

  // Worker 失联：杀掉一台，在跑的任务应被另一台接走。
  const survivor = await submit('lost-user')
  const victim = await waitFor(async () => {
    const response = await fetch(`${BASE}/v1/cluster/status`).then((r) => r.json())
    const index = response.workers.findIndex((worker) => worker.running.length > 0)
    return index >= 0 ? { index } : null
  }, '任务落到某台机器')
  workers[victim.index].kill('SIGKILL')
  const retried = await waitFor(async () => {
    const row = await status(survivor, 'lost-user')
    return row.status === 'succeeded' ? row : null
  }, '失联重排后完成', 40_000)
  assert(retried.status === 'succeeded', '重排后没有成功')

  // 配额：每人 20 个活跃任务，第 21 个应 429。
  const full = []
  for (let i = 0; i < 20; i += 1) full.push(await submit('quota-user'))
  const over = await call('POST', '/v1/jobs', { modelKey: 'fake-image', input: {} }, 'quota-user')
  assert(over.status === 429 && over.body?.error?.code === 'quota_exceeded', `配额应该 429，实际 ${over.status}`)

  console.log('E2E 通过：双 worker 并发、排队/运行取消、失联重排、配额 429、鉴权 401')
} catch (error) {
  failed = true
  console.error(error instanceof Error ? error.stack : error)
} finally {
  await cleanup()
  process.exit(failed ? 1 : 0)
}
