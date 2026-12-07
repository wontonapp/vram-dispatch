import { createHash } from 'node:crypto'
import path from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { API, WORKER, WORKER_ID, completeJob, harness, job, registerWorker, submit, takeJob, type Harness } from './helpers.js'

let current: Harness | null = null
afterEach(async () => {
  await current?.close()
  current = null
})

describe('鉴权与校验', () => {
  it('客户端令牌缺失或错误返回 401', async () => {
    current = await harness()
    const response = await current.built.app.inject({ method: 'POST', url: '/v1/jobs', payload: {} })
    expect(response.statusCode).toBe(401)
    const wrong = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: 'Bearer nope' },
      payload: {},
    })
    expect(wrong.statusCode).toBe(401)
  })

  it('注册后旧共享令牌不能冒充 worker，会话令牌才可以', async () => {
    current = await harness()
    await registerWorker(current)
    const shared = await current.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/heartbeat`,
      headers: { 'x-worker-token': WORKER, 'x-worker-id': WORKER_ID },
      payload: { freeMib: 1 },
    })
    expect(shared.statusCode).toBe(401)
    const session = await current.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/heartbeat`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { freeMib: 1 },
    })
    expect(session.statusCode).toBe(200)
  })

  it('跨 worker id 用别人的会话返回 403，且不会动到对方', async () => {
    current = await harness()
    await registerWorker(current)
    const other = await current.built.app.inject({
      method: 'POST',
      url: '/internal/workers/register',
      headers: { 'x-worker-token': WORKER },
      payload: { workerId: 'wkr_otherworker001', name: 'other', gpuName: 'x', vramTotalMib: 1000, models: [] },
    })
    const otherToken = (other.json() as { sessionToken: string }).sessionToken
    const headers = { 'x-worker-token': otherToken, 'x-worker-id': 'wkr_otherworker001' }
    expect((await current.built.app.inject({ method: 'POST', url: `/internal/workers/${WORKER_ID}/heartbeat`, headers, payload: { freeMib: 1 } })).statusCode).toBe(403)
    expect((await current.built.app.inject({ method: 'POST', url: `/internal/workers/${WORKER_ID}/refresh`, headers, payload: { freeMib: 1 } })).statusCode).toBe(403)
    expect((await current.built.app.inject({ method: 'POST', url: `/internal/workers/${WORKER_ID}/poll`, headers, payload: { freeMib: 1 } })).statusCode).toBe(403)
    expect((await current.built.app.inject({ method: 'POST', url: `/internal/workers/${WORKER_ID}/unregister`, headers })).statusCode).toBe(403)
    const alive = await current.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/heartbeat`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { freeMib: 1 },
    })
    expect(alive.statusCode).toBe(200)
  })

  it('会话无效且路径不符时先回 401，再回 403', async () => {
    current = await harness()
    await registerWorker(current)
    const bad = await current.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/heartbeat`,
      headers: { 'x-worker-token': 'nope', 'x-worker-id': 'wkr_otherworker001' },
      payload: { freeMib: 1 },
    })
    expect(bad.statusCode).toBe(401)
  })

  it('同一 worker id 在线时重复注册返回 409', async () => {
    current = await harness()
    await registerWorker(current)
    const again = await current.built.app.inject({
      method: 'POST',
      url: '/internal/workers/register',
      headers: { 'x-worker-token': WORKER },
      payload: { workerId: WORKER_ID, name: 'again', gpuName: 'x', vramTotalMib: 1000, models: [] },
    })
    expect(again.statusCode).toBe(409)
  })

  it('worker 令牌缺失返回 401', async () => {
    current = await harness()
    const response = await current.built.app.inject({ method: 'POST', url: '/internal/workers/register', payload: {} })
    expect(response.statusCode).toBe(401)
  })

  it('提交字段校验和用户头冲突', async () => {
    current = await harness()
    const badModel = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'BAD MODEL', input: {} },
    })
    expect(badModel.statusCode).toBe(422)
    const conflict = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'm', userId: 'u_b' },
    })
    expect(conflict.statusCode).toBe(422)
  })

  it('超过每人排队上限返回 429 和 retryAfterSec', async () => {
    current = await harness({ maxQueuedPerUser: 2 })
    await submit(current, 'u_a')
    await submit(current, 'u_a')
    const response = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'm', input: {} },
    })
    expect(response.statusCode).toBe(429)
    expect(response.json()).toMatchObject({ error: { code: 'quota_exceeded', retryAfterSec: 30 } })
  })

  it('webhook 拒绝内网/回环地址，公网示例地址放行', async () => {
    current = await harness()
    for (const webhookUrl of ['http://127.0.0.1:9999/hook', 'http://100.64.0.1/hook', 'http://169.254.169.254/latest']) {
      const response = await current.built.app.inject({
        method: 'POST',
        url: '/v1/jobs',
        headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
        payload: { modelKey: 'fake-image', input: {}, webhookUrl },
      })
      expect(response.statusCode).toBe(422)
    }
    const ok = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'fake-image', input: {}, webhookUrl: 'http://192.0.2.10:3700/hook' },
    })
    expect(ok.statusCode).toBe(202)
  })

  it('当日额度超限返回 429', async () => {
    current = await harness({ dailyCostUnits: 1 })
    await registerWorker(current)
    const done = await takeJob(current)
    await completeJob(current, done, 'ok')
    const response = await current.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'm', input: {} },
    })
    expect(response.statusCode).toBe(429)
    expect(response.json()).toMatchObject({ error: { code: 'quota_exceeded' } })
  })
})

describe('任务归属', () => {
  it('没带用户头或用户不符都 403，匹配才放行', async () => {
    current = await harness()
    const id = await submit(current, 'u_a')
    const status = (userId?: string) =>
      current!.built.app.inject({
        method: 'GET',
        url: `/v1/jobs/${id}/status`,
        headers: userId ? { authorization: API, 'x-on-behalf-of': userId } : { authorization: API },
      })
    expect((await status()).statusCode).toBe(403)
    expect((await status('u_b')).statusCode).toBe(403)
    expect((await status('u_a')).statusCode).toBe(200)
    const other = (userId?: string) =>
      current!.built.app.inject({
        method: 'POST',
        url: `/v1/jobs/${id}/cancel`,
        headers: userId ? { authorization: API, 'x-on-behalf-of': userId } : { authorization: API },
      })
    expect((await other('u_b')).statusCode).toBe(403)
    expect((await other('u_a')).statusCode).toBe(200)
  })

  it('状态页接口要鉴权', async () => {
    current = await harness()
    const id = await submit(current, 'u_a')
    expect((await current.built.app.inject({ url: `/v1/jobs/${id}/status` })).statusCode).toBe(401)
  })
})

describe('幂等与公开视图', () => {
  it('同用户同幂等键返回原任务', async () => {
    current = await harness()
    const first = await submit(current, 'u_a', 'fake-image', { idempotencyKey: 'req-1' })
    const second = await submit(current, 'u_a', 'fake-image', { idempotencyKey: 'req-1' })
    expect(second).toBe(first)
    const row = await current.built.app.inject({
      method: 'GET',
      url: `/v1/jobs/${first}`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    expect(row.statusCode).toBe(200)
  })

  it('公开状态不含用户和 prompt', async () => {
    current = await harness()
    const id = await submit(current, 'u_secret', 'fake-image', { input: { prompt: '秘密提示词' } })
    const response = await current.built.app.inject({
      method: 'GET',
      url: `/v1/jobs/${id}/status`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_secret' },
    })
    expect(response.statusCode).toBe(200)
    expect(response.body).not.toContain('秘密提示词')
    expect(response.body).not.toContain('u_secret')
    expect((response.json() as { status: string }).status).toBe('queued')
  })
})

describe('产物', () => {
  it('上传、完成、下载与 Range', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    const text = 'abcdefghij'
    await completeJob(current, id, text)
    const row = await job(current, id)
    expect(row.status).toBe('succeeded')

    const base = await current.built.app.listen({ host: '127.0.0.1', port: 0 })
    const download = await fetch(`${base}/v1/jobs/${id}/artifacts/out.txt`, { headers: { authorization: API, 'x-on-behalf-of': 'u_a' } })
    expect(download.status).toBe(200)
    expect(await download.text()).toBe(text)

    const partial = await fetch(`${base}/v1/jobs/${id}/artifacts/out.txt`, {
      headers: { authorization: API, 'x-on-behalf-of': 'u_a', range: 'bytes=2-5' },
    })
    expect(partial.status).toBe(206)
    expect(await partial.text()).toBe('cdef')
    expect(partial.headers.get('content-range')).toBe('bytes 2-5/10')
  })

  it('别人取不存在的产物名也先 403 而不是 404', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    await completeJob(current, id, 'x')
    const wrong = await current.built.app.inject({
      url: `/v1/jobs/${id}/artifacts/nope.bin`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_b' },
    })
    expect(wrong.statusCode).toBe(403)
  })

  it('完成时产物摘要不一致返回 422', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    const bytes = Buffer.from('x')
    await current.built.app.inject({
      method: 'PUT',
      url: `/internal/jobs/${id}/artifacts/a.bin`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID, 'content-type': 'application/octet-stream' },
      payload: bytes,
    })
    const response = await current.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/complete`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { artifacts: [{ name: 'a.bin', mime: 'x/y', bytes: 1, sha256: createHash('sha256').update('y').digest('hex') }] },
    })
    expect(response.statusCode).toBe(422)
  })

  it('别的 worker 报完成被忽略', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    const other = await current.built.app.inject({
      method: 'POST',
      url: '/internal/workers/register',
      headers: { 'x-worker-token': WORKER },
      payload: { workerId: 'wkr_otherworker001', name: 'other', gpuName: 'x', vramTotalMib: 1000, models: [] },
    })
    const otherToken = (other.json() as { sessionToken: string }).sessionToken
    const response = await current.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/complete`,
      headers: { 'x-worker-token': otherToken, 'x-worker-id': 'wkr_otherworker001' },
      payload: { artifacts: [] },
    })
    expect(response.json()).toMatchObject({ ignored: true })
    expect((await job(current, id)).status).toBe('loading_model')
  })
})

describe('集群状态', () => {
  it('公开汇总不含 prompt、jobId、worker id/name 和原始错误', async () => {
    current = await harness()
    await registerWorker(current)
    await submit(current, 'u_a', 'fake-image', { input: { prompt: '外部看不到' } })
    current.built.db
      .prepare("INSERT INTO failures (job_id, model_key, code, message, at) VALUES ('job_x', 'fake-image', 'runner_crashed', '探活 http://127.0.0.1:8188 失败：/宿主机/path', ?)")
      .run(current.clock.now())
    const response = await current.built.app.inject({ method: 'GET', url: '/v1/cluster/status' })
    expect(response.statusCode).toBe(200)
    const body = response.json() as {
      queue: { total: number; jobs: Record<string, unknown>[] }
      workers: Record<string, unknown>[]
      recentFailures: Record<string, unknown>[]
    }
    expect(body.queue.total).toBe(1)
    expect(body.workers[0]?.freeMib).toBe(30_000)
    expect(body.queue.jobs[0]).toMatchObject({ modelKey: 'fake-image' })
    expect(body.queue.jobs[0]).not.toHaveProperty('jobId')
    expect(body.workers[0]).not.toHaveProperty('id')
    expect(body.workers[0]).not.toHaveProperty('name')
    expect(body.recentFailures[0]).not.toHaveProperty('message')
    expect(response.body).not.toContain('外部看不到')
    expect(response.body).not.toContain('127.0.0.1')
  })
})

describe('状态页', () => {
  it('首页和清单文件能打开', async () => {
    current = await harness({ publicDir: path.resolve('public') })
    const page = await current.built.app.inject({ method: 'GET', url: '/' })
    expect(page.statusCode).toBe(200)
    expect(page.headers['content-type']).toContain('text/html')
    expect(page.body).toContain('id="queue"')
    const manifest = await current.built.app.inject({ method: 'GET', url: '/manifest.webmanifest' })
    expect(manifest.statusCode).toBe(200)
    expect(manifest.headers['content-type']).toContain('manifest')
    expect(manifest.json()).toHaveProperty('name')
    expect(manifest.json()).toHaveProperty('icons')
  })
})

describe('状态页动作', () => {
  it('公开取消接口已移除', async () => {
    current = await harness()
    const id = await submit(current, 'u_a')
    const response = await current.built.app.inject({ method: 'POST', url: `/v1/queue/jobs/${id}/cancel` })
    expect(response.statusCode).toBe(404)
    expect((await job(current, id)).status).toBe('queued')
  })

  it('状态里带排队任务的可读信息', async () => {
    current = await harness()
    await submit(current, 'u_a')
    const response = await current.built.app.inject({ method: 'GET', url: '/v1/cluster/status' })
    const queue = (response.json() as { queue: { jobs: { modelKey: string; waitingSec: number }[] } }).queue
    expect(queue.jobs).toHaveLength(1)
    expect(queue.jobs[0]?.modelKey).toBe('fake-image')
  })
})
